package eu.kanade.tachiyomi.data.sync

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.Serializable
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import logcat.LogPriority
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okhttp3.WebSocket
import okhttp3.WebSocketListener
import eu.kanade.tachiyomi.data.sync.models.SyncFields
import eu.kanade.tachiyomi.data.sync.models.SyncItem
import eu.kanade.tachiyomi.data.sync.models.SyncManifest
import eu.kanade.tachiyomi.data.sync.models.SyncRequest
import eu.kanade.tachiyomi.data.sync.models.SyncRoot
import eu.kanade.tachiyomi.data.sync.models.SyncSource
import eu.kanade.tachiyomi.data.sync.models.category
import eu.kanade.tachiyomi.data.sync.models.state
import tachiyomi.core.common.sync.LocalSyncTrigger
import tachiyomi.core.common.sync.SyncChange
import tachiyomi.core.common.util.system.logcat
import java.io.BufferedReader
import java.io.BufferedWriter
import java.io.IOException
import java.net.ServerSocket
import java.net.Socket
import java.net.NetworkInterface
import java.net.URLEncoder
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit

class LocalNetworkSyncProvider(
    private val context: Context,
    private val syncPreferences: SyncPreferences,
    private val sources: List<SyncSource>,
) : SyncProvider {
    private fun sourceFor(repo: String): SyncSource? = sources.firstOrNull { it.repo == repo }

    override val id: String = "local_network"
    override val name: String = "Local network"
    override val isEnabled: Boolean
        get() = isStarted

    private val nsdManager: NsdManager? = context.getSystemService(Context.NSD_SERVICE) as NsdManager?
    private val _discoveredDevices = MutableStateFlow(emptyList<DiscoveredDevice>())
    val discoveredDevices: StateFlow<List<DiscoveredDevice>> = _discoveredDevices.asStateFlow()

    private val discoveredCache = ConcurrentHashMap<String, DiscoveredDevice>()
    private val offlineFingerprints = ConcurrentHashMap.newKeySet<String>()

    private fun publishDiscovered() {
        _discoveredDevices.value = discoveredCache.values.filterNot { it.fingerprint in offlineFingerprints }
    }
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var serverSocket: ServerSocket? = null
    private var serverJob: Job? = null
    private var nsdRegistration: NsdManager.RegistrationListener? = null
    private var nsdDiscovery: NsdManager.DiscoveryListener? = null
    private var isStarted = false
    private var isDiscovering = false

    private val _incomingPairing = MutableStateFlow<IncomingPairing?>(null)
    val incomingPairing: StateFlow<IncomingPairing?> = _incomingPairing.asStateFlow()

    private val _outgoingPairing = MutableStateFlow<OutgoingPairing?>(null)
    val outgoingPairing: StateFlow<OutgoingPairing?> = _outgoingPairing.asStateFlow()

    @Volatile
    private var pendingSession: PendingSession? = null

    private val sessionState = MutableStateFlow<SessionState?>(null)

    private fun publishSessionStatus(id: String, status: String) {
        sessionState.value = SessionState(id, status)
    }

    private val _pairingRevision = MutableStateFlow(0L)
    val pairingRevision: StateFlow<Long> = _pairingRevision.asStateFlow()

    private fun bumpPairedDevices() {
        _pairingRevision.value = _pairingRevision.value + 1
    }

    @Volatile
    private var applyingRemote = false

    private val pending = mutableMapOf<String, MutableSet<Long>>()
    private val pendingLock = Any()
    private var deltaJob: Job? = null
    private var softSyncJob: Job? = null
    private val serverSockets = ConcurrentHashMap<String, WebSocket>()
    private val socketJobs = ConcurrentHashMap<String, Job>()
    private val appliedHashes = ConcurrentHashMap<String, Long>()

    suspend fun start() {
        if (isStarted) return
        isStarted = true
        syncPreferences.ensureKeyPair()
        startLocalServer()
        registerService()
        startDiscovery()
        scope.launch {
            LocalSyncTrigger.changes.collect { change ->
                if (applyingRemote || !isStarted) return@collect
                val source = sourceFor(change.repo) ?: return@collect
                syncPreferences.markFields(
                    key = source.timesKey(change.id),
                    fields = mapOf(
                        SyncFields.SEEN to change.seen,
                        SyncFields.BOOKMARK to change.bookmark,
                        SyncFields.POSITION to change.position,
                    ),
                )
                logcat(LogPriority.INFO) { "Local change detected for ${change.repo} ${change.id}" }
                queuePush(change)
            }
        }

        scope.launch {
            while (true) {
                delay(SOFT_SYNC_INTERVAL_MS)
                if (!applyingRemote && isStarted) {
                    runCatching { sync() }
                }
            }
        }

        requestSync()
        openServerSockets()
    }

    private fun openServerSockets() {
        if (!isStarted) return
        syncPreferences.getPairedDevices()
            .filter { it.deviceType == DeviceType.SERVER && it.address != null }
            .forEach { device ->
                socketJobs.computeIfAbsent(device.deviceId) {
                    scope.launch { maintainSocket(device) }
                }
            }
    }

    private fun closeServerSockets() {
        socketJobs.values.forEach { it.cancel() }
        socketJobs.clear()
        serverSockets.values.forEach { runCatching { it.close(1000, "closing") } }
        serverSockets.clear()
    }

    private suspend fun maintainSocket(device: PairedDevice) {
        var attempt = 0
        while (isStarted) {
            val target = resolve(device)
            if (target == null) {
                delay(SOCKET_RETRY_MAX_MS)
                continue
            }
            val timestamp = System.currentTimeMillis().toString()
            val signature = SyncCrypto.sign(
                "ws\n$timestamp".toByteArray(Charsets.UTF_8),
                SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
            )
            val query = "key=${encode(syncPreferences.publicKey())}" +
                "&ts=$timestamp" +
                "&sig=${encode(signature)}"
            val request = Request.Builder()
                .url(endpoint(target, "/api/v1/ws?$query"))
                .build()

            val closed = CompletableDeferred<Unit>()
            val listener = object : WebSocketListener() {
                override fun onOpen(webSocket: WebSocket, response: Response) {
                    attempt = 0
                    logcat(LogPriority.INFO) { "Live channel open with ${device.deviceName}" }
                }

                override fun onMessage(webSocket: WebSocket, text: String) {
                    handleSocketMessage(device, text)
                }

                override fun onClosing(webSocket: WebSocket, code: Int, reason: String) {
                    webSocket.close(1000, null)
                }

                override fun onClosed(webSocket: WebSocket, code: Int, reason: String) {
                    logcat(LogPriority.INFO) { "Live channel closed with ${device.deviceName}: $code $reason" }
                    closed.complete(Unit)
                }

                override fun onFailure(webSocket: WebSocket, throwable: Throwable, response: Response?) {
                    logcat(LogPriority.WARN, throwable) { "Live channel failed with ${device.deviceName}" }
                    closed.complete(Unit)
                }
            }
            val socket = socketClient.newWebSocket(request, listener)
            serverSockets[device.deviceId] = socket
            closed.await()
            serverSockets.remove(device.deviceId)
            if (!isStarted) break
            attempt++
            delay(minOf(SOCKET_RETRY_BASE_MS * attempt, SOCKET_RETRY_MAX_MS))
        }
        socketJobs.remove(device.deviceId)
    }

    private fun handleSocketMessage(device: PairedDevice, text: String) {
        val message = try {
            json.decodeFromString<SocketMessage>(text)
        } catch (e: Exception) {
            logcat(LogPriority.WARN, e) { "Could not read the live message of ${device.deviceName}" }
            return
        }
        when (message.type) {
            "items" -> {
                val data = message.data.orEmpty()
                if (data.isEmpty()) return
                logcat(LogPriority.INFO) { "${device.deviceName} pushed ${data.size} item(s)" }
                scope.launch {
                    applyRemotePayload(SyncRequest(root = message.root ?: 0L, data = data))
                    syncPreferences.updateLastSynced(device.publicKey)
                }
            }
            "manifest" -> {
                val remote = message.manifest ?: return
                scope.launch {
                    val local = SyncRoot.load(sources)
                    if (local.manifest.root != remote.root) requestSync()
                }
            }
        }
    }

    private fun encode(value: String): String = URLEncoder.encode(value, "UTF-8")

    fun requestSync() {
        if (!isStarted) return
        if (softSyncJob?.isActive == true) return
        softSyncJob = scope.launch {
            delay(SOFT_SYNC_SETTLE_MS)
            if (applyingRemote) return@launch
            runCatching { sync() }
        }
    }

    private fun queuePush(change: SyncChange) {
        synchronized(pendingLock) {
            pending.getOrPut(change.repo) { mutableSetOf() }.add(change.id)
        }
        deltaJob?.cancel()
        deltaJob = scope.launch {
            delay(DELTA_COALESCE_MS)
            val batch: Map<String, Set<Long>>
            synchronized(pendingLock) {
                batch = pending.mapValues { it.value.toSet() }
                pending.clear()
            }
            if (batch.isEmpty()) return@launch
            val data = mutableListOf<SyncItem>()
            batch.forEach { (repo, ids) ->
                val source = sourceFor(repo) ?: return@forEach
                val entryIds = ids.mapNotNull { source.entryIdOf(it) }.toSet()
                if (entryIds.isNotEmpty()) {
                    data += SyncRoot.payloadFor(source.repo, source, entryIds).data
                }
            }
            val fresh = data.filterNot { item ->
                val state = item.state ?: return@filterNot false
                appliedHashes[state.url] == state.hash
            }
            if (fresh.isEmpty()) return@launch
            runCatching { pushDelta(SyncRequest(data = fresh)) }
        }
    }

    @Synchronized
    fun stop() {
        if (!isStarted) return
        isStarted = false
        stopDiscovery()
        unregisterService()
        closeServerSockets()
        serverJob?.cancel()
        serverJob = null
        try {
            serverSocket?.close()
        } catch (_: Exception) {
        }
        serverSocket = null
    }

    fun actualPort(): Int = serverSocket?.localPort?.takeIf { it > 0 } ?: syncPreferences.localPort()

    fun localAddresses(): List<String> {
        return try {
            NetworkInterface.getNetworkInterfaces()
                .toList()
                .filter { it.isUp && !it.isLoopback }
                .flatMap { it.inetAddresses.toList() }
                .filter { !it.isLoopbackAddress && !it.isLinkLocalAddress }
                .mapNotNull { it.hostAddress?.substringBefore('%') }
                .distinct()
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Could not list local addresses" }
            emptyList()
        }
    }

    fun localDeviceType(): String {
        val config = context.resources.configuration
        return if (config.smallestScreenWidthDp >= 600) DeviceType.TABLET else DeviceType.PHONE
    }

    suspend fun requestPairing(device: DiscoveredDevice): Boolean {
        return withContext(Dispatchers.IO) {
            val code = String.format("%06d", (100000..999999).random())
            _outgoingPairing.value = OutgoingPairing(
                sessionId = "",
                deviceName = device.deviceName,
                code = code,
                ipAddress = device.ipAddress,
                port = device.port,
            )
            try {
                val challenge = SyncCrypto.generateNonce()
                val payload = Json.encodeToString(
                    PairRequest(
                        publicKey = syncPreferences.publicKey(),
                        deviceName = syncPreferences.deviceName(),
                        deviceType = localDeviceType(),
                        code = code,
                        challenge = challenge,
                        signature = SyncCrypto.sign(
                            challenge.toByteArray(Charsets.UTF_8),
                            SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
                        ),
                    ),
                )

                val client = httpClient()
                val request = Request.Builder()
                    .url(endpoint(device, "/api/v1/pair/request"))
                    .post(payload.toRequestBody(JSON_MEDIA_TYPE))
                    .build()

                val sessionId = client.newCall(request).execute().use { response ->
                    if (!response.isSuccessful) return@withContext false
                    json.decodeFromString<PairResponse>(response.body.string()).session
                }

                _outgoingPairing.value = OutgoingPairing(
                    sessionId = sessionId,
                    deviceName = device.deviceName,
                    code = code,
                    ipAddress = device.ipAddress,
                    port = device.port,
                )

                val pollClient = pairingPollClient()
                val deadline = System.currentTimeMillis() + PAIRING_TIMEOUT_MS
                while (System.currentTimeMillis() < deadline) {
                    val status = fetchPairingStatus(pollClient, device, sessionId, wait = true)
                    if (status == null) {
                        delay(SOFT_POLL_INTERVAL_MS)
                        continue
                    }
                    when (status.status) {
                        "approved" -> {
                            val serverKey = status.serverPublicKey ?: return@withContext false
                            val serverSignature = status.serverSignature ?: return@withContext false
                            val valid = SyncCrypto.verify(
                                challenge.toByteArray(Charsets.UTF_8),
                                serverSignature,
                                SyncCrypto.decodePublicKey(serverKey),
                            )
                            if (!valid) {
                                logcat(LogPriority.ERROR) { "Peer challenge verification failed during pairing" }
                                return@withContext false
                            }
                            syncPreferences.addPairedDevice(
                                PairedDevice(
                                    publicKey = serverKey,
                                    deviceName = device.deviceName,
                                    deviceType = device.deviceType,
                                    lastSynced = System.currentTimeMillis(),
                                ),
                            )
                            bumpPairedDevices()
                            requestSync()
                            return@withContext true
                        }
                        "denied", "cancelled", "expired" -> return@withContext false
                        else -> delay(SOFT_POLL_INTERVAL_MS)
                    }
                }
                false
            } catch (e: Exception) {
                if (e is kotlinx.coroutines.CancellationException) throw e
                logcat(LogPriority.ERROR, e) { "Pairing with ${device.deviceName} failed" }
                false
            } finally {
                _outgoingPairing.value = null
            }
        }
    }

    fun cancelOutgoingPairing() {
        val pairing = _outgoingPairing.value ?: return
        _outgoingPairing.value = null
        if (pairing.sessionId.isBlank()) return
        scope.launch {
            try {
                val payload = Json.encodeToString(PairCancel(session = pairing.sessionId))
                val request = Request.Builder()
                    .url(endpoint(pairing.ipAddress, pairing.port, "/api/v1/pair/cancel"))
                    .post(payload.toRequestBody(JSON_MEDIA_TYPE))
                    .build()
                httpClient().newCall(request).execute().close()
            } catch (e: Exception) {
                logcat(LogPriority.DEBUG) { "Could not cancel pairing: ${e.message}" }
            }
        }
    }

    suspend fun approveIncomingPairing() {
        val pairing = _incomingPairing.value ?: return
        logcat(LogPriority.INFO) { "Approving pairing with ${pairing.deviceName}" }
        _incomingPairing.value = null
        try {
            val signature = SyncCrypto.sign(
                pairing.challenge.toByteArray(Charsets.UTF_8),
                SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
            )
            syncPreferences.addPairedDevice(
                PairedDevice(
                    publicKey = pairing.publicKey,
                    deviceName = pairing.deviceName,
                    deviceType = pairing.deviceType,
                    lastSynced = 0,
                ),
            )
            bumpPairedDevices()
            val session = pendingSession
            if (session?.id == pairing.sessionId) {
                pendingSession = session.copy(status = "approved", serverSignature = signature)
            }
            logcat(LogPriority.INFO) { "Pairing approved" }
            if (session?.id == pairing.sessionId) {
                publishSessionStatus(session.id, "approved")
            }
            requestSync()
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Pairing approval failed" }
            pendingSession = pendingSession?.copy(status = "expired")
        }
    }

    fun denyIncomingPairing() {
        val pairing = _incomingPairing.value
        if (pairing != null) logcat(LogPriority.INFO) { "Pairing denied by user" }
        _incomingPairing.value = null
        val session = pendingSession
        if (pairing != null && session?.id == pairing.sessionId) {
            pendingSession = session.copy(status = "denied")
            publishSessionStatus(session.id, "denied")
        }
    }

    fun unpairDevice(publicKey: String) {
        syncPreferences.removePairedDevice(publicKey)
        bumpPairedDevices()

        val address = discoveredCache[SyncCrypto.calculateFingerprint(publicKey)] ?: return
        scope.launch {
            try {
                val timestamp = System.currentTimeMillis().toString()
                val signature = SyncCrypto.sign(
                    "unpair\n$timestamp".toByteArray(Charsets.UTF_8),
                    SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
                )
                val request = Request.Builder()
                    .url(endpoint(address, "/api/v1/unpair"))
                    .header("X-Public-Key", syncPreferences.publicKey())
                    .header("X-Timestamp", timestamp)
                    .header("X-Signature", signature)
                    .post(ByteArray(0).toRequestBody(JSON_MEDIA_TYPE))
                    .build()
                httpClient().newCall(request).execute().close()
            } catch (e: Exception) {
                logcat(LogPriority.DEBUG) { "Could not notify peer about unpair: ${e.message}" }
            }
        }
    }

    suspend fun connect(address: String, password: String? = null): ConnectResult {
        val target = parseAddress(address) ?: return ConnectResult.Failure("invalid address")
        val info = fetchInfo(target) ?: return ConnectResult.Failure("unreachable")
        if (info.publicKey.isBlank()) return ConnectResult.Failure("no public key")

        val device = DiscoveredDevice(
            publicKey = info.publicKey,
            deviceName = info.deviceName.ifBlank { target.host },
            ipAddress = target.host,
            port = target.port,
            deviceType = DeviceType.normalize(info.deviceType),
            secure = target.secure,
        )
        if (device.fingerprint == syncPreferences.fingerprint()) {
            return ConnectResult.Failure("this device")
        }
        cacheDiscovered(device)

        return pair(device, password.orEmpty())
    }

    private suspend fun pair(device: DiscoveredDevice, password: String): ConnectResult =
        withContext(Dispatchers.IO) {
            try {
                val body = json.encodeToString(PairBody(password = password))
                val timestamp = System.currentTimeMillis().toString()
                val signature = SyncCrypto.sign(
                    "pair\n$timestamp\n$body".toByteArray(Charsets.UTF_8),
                    SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
                )
                val request = Request.Builder()
                    .url(endpoint(device, "/api/v1/pair"))
                    .deviceHeaders(timestamp, signature)
                    .post(body.toRequestBody(JSON_MEDIA_TYPE))
                    .build()

                httpClient().newCall(request).execute().use { response ->
                    val text = runCatching { response.body.string() }.getOrDefault("")
                    if (response.code == 404) {
                        logcat(LogPriority.INFO) { "${device.deviceName} has no generic pairing, listing it instead" }
                        return@withContext ConnectResult.Discovered(device)
                    }
                    val pair = try {
                        json.decodeFromString<PairServer>(text)
                    } catch (e: Exception) {
                        logcat(LogPriority.WARN, e) { "Could not read the pairing answer of ${device.deviceName}" }
                        null
                    }
                    if (pair == null) return@withContext ConnectResult.Failure("HTTP ${response.code}")

                    when (pair.status) {
                        PAIR_PAIRED -> {
                            if (pair.publicKey != device.publicKey) {
                                logcat(LogPriority.ERROR) { "${device.deviceName} changed identity during pairing" }
                                return@withContext ConnectResult.Failure("identity mismatch")
                            }
                            rememberPaired(device)
                            ConnectResult.Connected(device)
                        }
                        PAIR_PASSWORD -> ConnectResult.PasswordRequired(
                            address = device.address(),
                            deviceName = device.deviceName,
                            wrong = false,
                        )
                        PAIR_BAD_PASSWORD -> ConnectResult.PasswordRequired(
                            address = device.address(),
                            deviceName = device.deviceName,
                            wrong = true,
                        )
                        PAIR_WAIT -> {
                            val session = pair.session
                            if (session.isNullOrBlank()) {
                                ConnectResult.Failure("missing session")
                            } else {
                                ConnectResult.Waiting(
                                    address = device.address(),
                                    session = session,
                                    deviceName = device.deviceName,
                                )
                            }
                        }
                        else -> {
                            logcat(LogPriority.WARN) { "${device.deviceName} refused pairing: ${pair.status}" }
                            ConnectResult.Failure(pair.status)
                        }
                    }
                }
            } catch (e: Exception) {
                logcat(LogPriority.WARN, e) { "Pairing with ${device.deviceName} failed" }
                ConnectResult.Failure("unreachable")
            }
        }

    suspend fun awaitValidation(waiting: ConnectResult.Waiting): ConnectResult =
        withContext(Dispatchers.IO) {
            val (host, port) = parseAddress(waiting.address) ?: return@withContext ConnectResult.Failure("invalid address")
            val device = DiscoveredDevice(
                publicKey = "",
                deviceName = waiting.deviceName,
                ipAddress = host,
                port = port,
                deviceType = DeviceType.SERVER,
            )
            val deadline = System.currentTimeMillis() + VALIDATION_TIMEOUT_MS
            while (System.currentTimeMillis() < deadline) {
                delay(VALIDATION_POLL_MS)
                val answer = try {
                    val request = Request.Builder()
                        .url(endpoint(host, port, "/api/v1/pair/status?session=${waiting.session}"))
                        .get()
                        .build()
                    httpClient().newCall(request).execute().use { response ->
                        if (!response.isSuccessful) null else json.decodeFromString<PairServer>(response.body.string())
                    }
                } catch (e: Exception) {
                    logcat(LogPriority.DEBUG) { "Validation poll failed: ${e.message}" }
                    null
                } ?: continue

                when (answer.status) {
                    PAIR_APPROVED -> {
                        val key = answer.publicKey ?: return@withContext ConnectResult.Failure("no public key")
                        val approved = device.copy(publicKey = key)
                        cacheDiscovered(approved)
                        rememberPaired(approved)
                        return@withContext ConnectResult.Connected(approved)
                    }
                    PAIR_DENIED, PAIR_EXPIRED -> return@withContext ConnectResult.Failure(answer.status)
                }
            }
            ConnectResult.Failure("validation timeout")
        }

    private fun rememberPaired(device: DiscoveredDevice) {        
        syncPreferences.addPairedDevice(
            PairedDevice(
                publicKey = device.publicKey,
                deviceName = device.deviceName,
                deviceType = device.deviceType,
                lastSynced = 0,
                address = device.address(),
            ),
        )
        bumpPairedDevices()
        logcat(LogPriority.INFO) { "Paired with ${device.deviceName}" }
        requestSync()
        openServerSockets()
    }

    private suspend fun fetchInfo(target: Address): DeviceInfoResponse? = withContext(Dispatchers.IO) {
        try {
            val request = Request.Builder()
                .url(endpoint(target, "/api/v1/info"))
                .get()
                .build()
            httpClient().newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    logcat(LogPriority.WARN) { "${target.label()} answered HTTP ${response.code} on /api/v1/info" }
                    return@withContext null
                }
                val body = response.body.string()
                try {
                    json.decodeFromString<DeviceInfoResponse>(body)
                } catch (e: Exception) {
                    logcat(LogPriority.WARN, e) { "Could not read the info of ${target.label()} (${body.take(200)})" }
                    null
                }
            }
        } catch (e: Exception) {
            logcat(LogPriority.WARN, e) { "Could not reach ${target.label()}" }
            null
        }
    }

    private suspend fun fetchDeviceInfo(host: String, port: Int): DiscoveredDevice? {
        val target = Address(host, port, secure = false)
        val info = fetchInfo(target) ?: return null
        if (info.publicKey.isBlank()) {
            logcat(LogPriority.WARN) { "$host:$port did not send a public key" }
            return null
        }
        val device = DiscoveredDevice(
            publicKey = info.publicKey,
            deviceName = info.deviceName.ifBlank { host },
            ipAddress = host,
            port = port,
            deviceType = DeviceType.normalize(info.deviceType),
        )
        if (device.fingerprint == syncPreferences.fingerprint()) {
            logcat(LogPriority.WARN) { "$host:$port is this device" }
            return null
        }
        cacheDiscovered(device)
        logcat(LogPriority.INFO) { "Resolved ${device.deviceName} at $host:${device.port}" }
        if (syncPreferences.getPairedDevices().any { it.deviceId == device.deviceId }) {
            requestSync()
        }
        return device
    }

    private fun Request.Builder.deviceHeaders(timestamp: String, signature: String): Request.Builder = apply {
        header("X-Public-Key", syncPreferences.publicKey())
        header("X-Timestamp", timestamp)
        header("X-Signature", signature)
        header("X-Device-Name", syncPreferences.deviceName())
        header("X-Device-Type", localDeviceType())
    }

    private fun cacheDiscovered(device: DiscoveredDevice) {
        discoveredCache[device.fingerprint] = device
        offlineFingerprints.remove(device.fingerprint)
        publishDiscovered()
    }

    private fun resolve(device: PairedDevice): DiscoveredDevice? {
        discoveredCache[device.fingerprint]?.let { return it }
        val raw = device.address ?: return null
        val target = parseAddress(raw) ?: return null
        val found = DiscoveredDevice(
            publicKey = device.publicKey,
            deviceName = device.deviceName,
            ipAddress = target.host,
            port = target.port,
            deviceType = device.deviceType,
            secure = target.secure,
        )
        cacheDiscovered(found)
        return found
    }

    private data class Address(
        val host: String,
        val port: Int,
        val secure: Boolean,
    ) {
        fun label(): String = "${if (secure) "https" else "http"}://$host:$port"
    }

    private fun parseAddress(address: String): Address? {
        val trimmed = address.trim()
        if (trimmed.isEmpty()) return null
        val secure = trimmed.startsWith("https://", ignoreCase = true)
        val explicit = secure || trimmed.startsWith("http://", ignoreCase = true)
        val body = (if (explicit) trimmed.substringAfter("://") else trimmed).trimEnd('/')
        if (body.isEmpty()) return null
        val defaultPort = when {
            secure -> 443
            explicit -> 80
            else -> syncPreferences.localPort()
        }
        if (body.startsWith("[")) {
            val host = body.substringAfter('[').substringBefore(']')
            val port = body.substringAfter("]:", "").toIntOrNull() ?: defaultPort
            return if (host.isBlank()) null else Address(host, port, secure)
        }
        val parts = body.split(':')
        return when (parts.size) {
            1 -> if (parts[0].isBlank()) null else Address(parts[0], defaultPort, secure)
            2 -> {
                val port = parts[1].toIntOrNull() ?: return null
                if (parts[0].isBlank()) null else Address(parts[0], port, secure)
            }
            else -> Address(body, defaultPort, secure)
        }
    }

    private fun fetchPairingStatus(
        client: OkHttpClient,
        device: DiscoveredDevice,
        sessionId: String,
        wait: Boolean = false,
    ): PairStatusResponse? {
        return try {
            val query = if (wait) "?session=$sessionId&wait=1" else "?session=$sessionId"
            val request = Request.Builder()
                .url(endpoint(device, "/api/v1/pair/status$query"))
                .get()
                .build()
            client.newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    null
                } else {
                    json.decodeFromString<PairStatusResponse>(response.body.string())
                }
            }
        } catch (e: Exception) {
            logcat(LogPriority.DEBUG) { "Pairing status check failed: ${e.message}" }
            null
        }
    }

    private suspend fun applyRemotePayload(payload: SyncRequest) {
        if (payload.isEmpty) return
        applyingRemote = true
        LocalSyncTrigger.muted = true
        try {
            applyItems(payload)
        } finally {
            applyingRemote = false
            scope.launch {
                delay(REMOTE_ECHO_GUARD_MS)
                LocalSyncTrigger.muted = false
            }
        }
    }

    private suspend fun applyItems(payload: SyncRequest) {
        payload.data.groupBy { it.repo }.forEach { (repo, items) ->
            val source = sources.firstOrNull { it.repo == repo } ?: return@forEach
            val states = items.mapNotNull { it.state }
            if (states.isNotEmpty()) {
                source.apply(states)
                val entryIds = states.mapNotNull { source.entryIdOfRef(it.entry) }.toSet()
                if (entryIds.isNotEmpty()) {
                    val local = SyncRoot.payloadFor(repo, source, entryIds).data
                    if (appliedHashes.size > MAX_APPLIED_HASHES) appliedHashes.clear()
                    local.forEach { item -> item.state?.let { appliedHashes[it.url] = it.hash } }
                }
            }
            val categories = items.mapNotNull { it.category }
            if (categories.isNotEmpty()) {
                source.applyCategories(categories)
            }
        }
    }

    private fun httpClient(): OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS)
        .readTimeout(10, TimeUnit.SECONDS)
        .build()

    private fun pairingPollClient(): OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS)
        .readTimeout(45, TimeUnit.SECONDS)
        .build()

    private val socketClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(10, TimeUnit.SECONDS)
        .readTimeout(0, TimeUnit.SECONDS)
        .pingInterval(20, TimeUnit.SECONDS)
        .build()

    override suspend fun sync(): SyncResult {
        return withContext(Dispatchers.IO) {
            val devices = syncPreferences.getPairedDevices()
            if (devices.isEmpty()) {
                return@withContext SyncResult.Error("No paired devices")
            }
            var lastResult: SyncResult = SyncResult.Success
            for (device in devices) {
                val result = syncWith(device)
                if (result is SyncResult.Error) lastResult = result
            }
            lastResult
        }
    }

    override suspend fun syncWith(device: PairedDevice): SyncResult {
        return withContext(Dispatchers.IO) {
            val address = resolve(device)
                ?: return@withContext SyncResult.Error("Device ${device.deviceName} not found on network")

            val local = SyncRoot.load(sources)
            val remote = fetchManifest(device, address)
                ?: return@withContext SyncResult.Error("Could not read the manifest of ${device.deviceName}")

            if (local.manifest.root == remote.root) {
                syncPreferences.updateLastSynced(device.publicKey)
                return@withContext SyncResult.Success
            }

            val payload = local.deltaFor(remote)
            logcat(LogPriority.INFO) {
                "${payload.data.size} changed entries to exchange with ${device.deviceName}"
            }
            exchangeProgress(device, address, payload)
        }
    }

    private suspend fun pushDelta(payload: SyncRequest) {
        for (device in syncPreferences.getPairedDevices()) {
            val address = resolve(device)
            if (address == null) {
                logcat(LogPriority.INFO) { "No address known for ${device.deviceName}, skipping delta push" }
                continue
            }
            logcat(LogPriority.INFO) {
                "Pushing ${payload.data.size} entry change(s) to ${device.deviceName}"
            }
            exchangeProgress(device, address, payload)
        }
    }

    private suspend fun exchangeProgress(
        device: PairedDevice,
        address: DiscoveredDevice,
        payload: SyncRequest,
    ): SyncResult {
        return try {
            val client = OkHttpClient.Builder()
                .connectTimeout(5, TimeUnit.SECONDS)
                .readTimeout(30, TimeUnit.SECONDS)
                .build()

            val body = Json.encodeToString(payload)
            val timestamp = System.currentTimeMillis().toString()
            val signature = SyncCrypto.sign(
                "progress\n$timestamp\n$body".toByteArray(Charsets.UTF_8),
                SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
            )

            val request = Request.Builder()
                .url(endpoint(address, "/api/v1/progress"))
                .deviceHeaders(timestamp, signature)
                .post(body.toRequestBody(JSON_MEDIA_TYPE))
                .build()

            client.newCall(request).execute().use { response ->
                when {
                    response.isSuccessful -> {
                        val remote = json.decodeFromString<SyncRequest>(response.body.string())
                        applyRemotePayload(remote)
                        syncPreferences.updateLastSynced(device.publicKey)
                        SyncResult.Success
                    }
                    response.code == 403 || response.code == 404 -> {
                        logcat(LogPriority.INFO) { "${device.deviceName} no longer trusts this device" }
                        syncPreferences.removePairedDevice(device.publicKey)
                        bumpPairedDevices()
                        SyncResult.Error("Peer removed this device")
                    }
                    else -> {
                        val detail = runCatching { response.body.string().take(300) }.getOrDefault("")
                        logcat(LogPriority.WARN) {
                            "${device.deviceName} rejected the exchange: HTTP ${response.code} $detail"
                        }
                        SyncResult.Error("HTTP ${response.code}")
                    }
                }
            }
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Sync with ${device.deviceName} failed" }
            SyncResult.Error(e.message ?: "Unknown error")
        }
    }

    private suspend fun fetchManifest(
        device: PairedDevice,
        address: DiscoveredDevice,
    ): SyncManifest? {
        return try {
            val timestamp = System.currentTimeMillis().toString()
            val signature = SyncCrypto.sign(
                "manifest\n$timestamp".toByteArray(Charsets.UTF_8),
                SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
            )
            val request = Request.Builder()
                .url(endpoint(address, "/api/v1/manifest"))
                .deviceHeaders(timestamp, signature)
                .get()
                .build()

            httpClient().newCall(request).execute().use { response ->
                if (!response.isSuccessful) {
                    if (response.code == 403) {
                        syncPreferences.removePairedDevice(device.publicKey)
                        bumpPairedDevices()
                    }
                    null
                } else {
                    json.decodeFromString<SyncManifest>(response.body.string())
                }
            }
        } catch (e: Exception) {
            logcat(LogPriority.DEBUG) { "Could not fetch manifest from ${device.deviceName}: ${e.message}" }
            null
        }
    }

    private fun endpoint(target: Address, path: String): String =
        endpoint(target.host, target.port, path, target.secure)

    private fun endpoint(device: DiscoveredDevice, path: String): String =
        endpoint(device.ipAddress, device.port, path, device.secure)

    private fun endpoint(ip: String, port: Int, path: String, secure: Boolean = false): String {
        val host = if (ip.contains(':')) "[$ip]" else ip
        val scheme = if (secure) "https" else "http"
        val defaultPort = if (secure) 443 else 80
        return if (port == defaultPort) "$scheme://$host$path" else "$scheme://$host:$port$path"
    }

    private fun DiscoveredDevice.address(): String {
        val host = if (ipAddress.contains(':')) "[$ipAddress]" else ipAddress
        val scheme = if (secure) "https" else "http"
        val defaultPort = if (secure) 443 else 80
        return if (port == defaultPort) "$scheme://$host" else "$scheme://$host:$port"
    }

    fun startDiscovery() {
        if (isDiscovering) return
        val manager = nsdManager ?: return
        val listener = object : NsdManager.DiscoveryListener {
            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {
                isDiscovering = false
                logcat(LogPriority.ERROR) { "Discovery failed: $errorCode" }
            }

            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {
                logcat(LogPriority.ERROR) { "Stop discovery failed: $errorCode" }
            }

            override fun onDiscoveryStarted(serviceType: String) {
                logcat(LogPriority.INFO) { "Discovery started" }
            }

            override fun onDiscoveryStopped(serviceType: String) {
                isDiscovering = false
                logcat(LogPriority.INFO) { "Discovery stopped" }
            }

            override fun onServiceFound(info: NsdServiceInfo) {
                logcat(LogPriority.INFO) { "Service found: ${info.serviceName}" }
                try {
                    manager.resolveService(
                        info,
                        object : NsdManager.ResolveListener {
                            override fun onResolveFailed(info: NsdServiceInfo, errorCode: Int) {
                                logcat(LogPriority.ERROR) { "Resolve failed: $errorCode" }
                            }

                            override fun onServiceResolved(info: NsdServiceInfo) {
                                val ip = info.host?.hostAddress?.substringBefore('%') ?: return
                                scope.launch {
                                    val device = fetchDeviceInfo(ip, info.port) ?: return@launch
                                    discoveredCache[device.fingerprint] = device
                                    offlineFingerprints.remove(device.fingerprint)
                                    publishDiscovered()
                                }
                            }
                        },
                    )
                } catch (e: Exception) {
                    logcat(LogPriority.ERROR, e) { "Resolve error" }
                }
            }

            override fun onServiceLost(info: NsdServiceInfo) {
                val ip = info.host?.hostAddress?.substringBefore('%') ?: return
                val lost = discoveredCache.filterValues { it.ipAddress == ip }.keys
                if (lost.isEmpty()) return
                offlineFingerprints.addAll(lost)
                publishDiscovered()
            }
        }
        nsdDiscovery = listener
        isDiscovering = true
        try {
            manager.discoverServices(SERVICE_TYPE, NsdManager.PROTOCOL_DNS_SD, listener)
        } catch (e: Exception) {
            isDiscovering = false
            nsdDiscovery = null
            logcat(LogPriority.ERROR, e) { "Discovery error" }
        }
    }

    fun stopDiscovery() {
        val listener = nsdDiscovery ?: return
        nsdDiscovery = null
        isDiscovering = false
        try {
            nsdManager?.stopServiceDiscovery(listener)
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Error stopping discovery" }
        }
    }

    fun registerService() {
        if (nsdRegistration != null) return
        val suffix = syncPreferences.fingerprint().take(8).ifBlank { "device" }
        val info = NsdServiceInfo().apply {
            serviceName = "$SERVICE_NAME_PREFIX-$suffix"
            serviceType = SERVICE_TYPE
            port = actualPort()
            setAttribute("deviceName", syncPreferences.deviceName())
            setAttribute("deviceType", localDeviceType())
        }

        nsdRegistration = object : NsdManager.RegistrationListener {
            override fun onServiceRegistered(info: NsdServiceInfo) {
                logcat(LogPriority.INFO) { "Service registered: ${info.serviceName}" }
            }

            override fun onRegistrationFailed(info: NsdServiceInfo, errorCode: Int) {
                logcat(LogPriority.ERROR) { "Registration failed: $errorCode" }
            }

            override fun onServiceUnregistered(info: NsdServiceInfo) {
                logcat(LogPriority.INFO) { "Service unregistered" }
            }

            override fun onUnregistrationFailed(info: NsdServiceInfo, errorCode: Int) {
                logcat(LogPriority.ERROR) { "Unregistration failed: $errorCode" }
            }
        }

        nsdManager?.registerService(info, NsdManager.PROTOCOL_DNS_SD, nsdRegistration)
    }

    fun unregisterService() {
        val listener = nsdRegistration ?: return
        nsdRegistration = null
        try {
            nsdManager?.unregisterService(listener)
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Error unregistering service" }
        }
    }

    @Synchronized
    private fun startLocalServer() {
        if (serverSocket?.isClosed == false) return
        serverJob = scope.launch {
            try {
                val preferredPort = syncPreferences.localPort()
                serverSocket = try {
                    ServerSocket(preferredPort)
                } catch (e: IOException) {
                    logcat(LogPriority.WARN) { "Port $preferredPort unavailable, falling back to a random port" }
                    ServerSocket(0)
                }
                logcat(LogPriority.INFO) { "Local sync server started on port ${actualPort()}" }

                while (!serverSocket!!.isClosed) {
                    val client = serverSocket!!.accept()
                    handleClient(client)
                }
            } catch (e: IOException) {
                if (serverSocket?.isClosed != true) {
                    logcat(LogPriority.ERROR, e) { "Local server error" }
                }
            }
        }
    }

    private fun handleClient(socket: Socket) {
        scope.launch {
            try {
                val input = socket.inputStream.bufferedReader()
                val output = socket.outputStream.bufferedWriter()

                val requestLine = input.readLine() ?: return@launch
                val headers = mutableMapOf<String, String>()
                while (true) {
                    val line = input.readLine() ?: break
                    if (line.isEmpty()) break
                    val parts = line.split(":", limit = 2)
                    if (parts.size == 2) headers[parts[0].trim().lowercase()] = parts[1].trim()
                }

                val path = requestLine.split(" ").getOrNull(1) ?: "/"
                val clientIp = socket.inetAddress?.hostAddress ?: ""
                val contentLength = (headers["content-length"]?.toIntOrNull() ?: 0).coerceIn(0, MAX_BODY_SIZE)

                when {
                    path == "/api/v1/info" && requestLine.startsWith("GET") -> {
                        handleInfo(output)
                    }
                    path == "/api/v1/challenge" && requestLine.startsWith("GET") -> {
                        handleChallenge(output)
                    }
                    path == "/api/v1/verify" && requestLine.startsWith("POST") -> {
                        handleVerify(input, output, contentLength)
                    }
                    path == "/api/v1/pair" && requestLine.startsWith("POST") -> {
                        handleSignedPair(input, output, contentLength, headers, clientIp)
                    }
                    path == "/api/v1/pair/request" && requestLine.startsWith("POST") -> {
                        handlePairRequest(input, output, contentLength, clientIp)
                    }
                    path.startsWith("/api/v1/pair/status") && requestLine.startsWith("GET") -> {
                        handlePairStatus(output, path)
                    }
                    path == "/api/v1/pair/cancel" && requestLine.startsWith("POST") -> {
                        handlePairCancel(input, output, contentLength)
                    }
                    path == "/api/v1/unpair" && requestLine.startsWith("POST") -> {
                        handleUnpairRequest(input, output, contentLength, headers)
                    }
                    path == "/api/v1/manifest" && requestLine.startsWith("GET") -> {
                        handleManifest(output, headers)
                    }
                    path == "/api/v1/progress" && requestLine.startsWith("POST") -> {
                        handleProgress(input, output, contentLength, headers)
                    }
                    else -> sendResponse(output, 404, "Not found")
                }
            } catch (e: IOException) {
                logcat(LogPriority.ERROR, e) { "Client handler error" }
            } finally {
                try {
                    socket.close()
                } catch (_: Exception) {}
            }
        }
    }

    private fun handleInfo(output: BufferedWriter) {
        val info = DeviceInfoResponse(
            publicKey = syncPreferences.publicKey(),
            deviceName = syncPreferences.deviceName(),
            port = actualPort(),
            deviceType = localDeviceType(),
        )
        sendResponse(output, 200, Json.encodeToString(info))
    }

    private fun handleChallenge(output: BufferedWriter) {
        val nonce = SyncCrypto.generateNonce()
        val response = ChallengeResponse(nonce = nonce)
        sendResponse(output, 200, Json.encodeToString(response))
    }

    private suspend fun handleVerify(input: BufferedReader, output: BufferedWriter, contentLength: Int) {
        val body = readBody(input, contentLength)
        val verifyReq = try {
            json.decodeFromString<VerifyRequest>(body)
        } catch (_: Exception) {
            sendResponse(output, 400, "Invalid request")
            return
        }

        val pubKey = try {
            SyncCrypto.decodePublicKey(verifyReq.publicKey)
        } catch (_: Exception) {
            sendResponse(output, 400, "Invalid public key")
            return
        }

        val isValid = SyncCrypto.verify(
            verifyReq.challenge.toByteArray(Charsets.UTF_8),
            verifyReq.signature,
            pubKey,
        )

        if (isValid && syncPreferences.getPairedDevices().any { it.publicKey == verifyReq.publicKey }) {
            sendResponse(output, 200, "{\"success\":true}")
        } else {
            sendResponse(output, 403, "Verification failed")
        }
    }

    private suspend fun handlePairRequest(
        input: BufferedReader,
        output: BufferedWriter,
        contentLength: Int,
        clientIp: String,
    ) {
        val body = readBody(input, contentLength)
        val request = try {
            json.decodeFromString<PairRequest>(body)
        } catch (_: Exception) {
            sendResponse(output, 400, "Invalid request")
            return
        }

        val isSignatureValid = try {
            SyncCrypto.verify(
                request.challenge.toByteArray(Charsets.UTF_8),
                request.signature,
                SyncCrypto.decodePublicKey(request.publicKey),
            )
        } catch (_: Exception) {
            false
        }
        if (!isSignatureValid) {
            sendResponse(output, 403, "Challenge signature verification failed")
            return
        }

        if (syncPreferences.getPairedDevices().any { it.publicKey == request.publicKey }) {
            sendResponse(output, 409, "Already paired")
            return
        }

        val sessionId = java.util.UUID.randomUUID().toString()
        val deviceType = DeviceType.normalize(request.deviceType)
        pendingSession = PendingSession(
            id = sessionId,
            publicKey = request.publicKey,
            deviceName = request.deviceName,
            deviceType = deviceType,
            challenge = request.challenge,
            code = request.code,
            status = "pending",
            serverSignature = null,
            ipAddress = clientIp,
        )
        _incomingPairing.value = IncomingPairing(
            sessionId = sessionId,
            deviceName = request.deviceName,
            deviceType = deviceType,
            code = request.code,
            publicKey = request.publicKey,
            challenge = request.challenge,
            ipAddress = clientIp,
        )
        publishSessionStatus(sessionId, "pending")
        logcat(LogPriority.INFO) { "Pairing request from ${request.deviceName} (session $sessionId)" }
        sendResponse(output, 200, Json.encodeToString(PairResponse(session = sessionId)))
    }

    private suspend fun handleSignedPair(
        input: BufferedReader,
        output: BufferedWriter,
        contentLength: Int,
        headers: Map<String, String>,
        clientIp: String,
    ) {
        val body = readBody(input, contentLength)
        val publicKey = headers["x-public-key"]
        val timestamp = headers["x-timestamp"]?.toLongOrNull()
        val signature = headers["x-signature"]
        if (publicKey.isNullOrBlank() || timestamp == null || signature.isNullOrBlank()) {
            sendResponse(output, 401, "Unauthorized")
            return
        }
        if (kotlin.math.abs(System.currentTimeMillis() - timestamp) > SYNC_REQUEST_WINDOW_MS) {
            sendResponse(output, 401, "Expired request")
            return
        }
        val isValid = try {
            SyncCrypto.verify(
                "pair\n$timestamp\n$body".toByteArray(Charsets.UTF_8),
                signature,
                SyncCrypto.decodePublicKey(publicKey),
            )
        } catch (_: Exception) {
            false
        }
        if (!isValid) {
            sendResponse(output, 403, "Invalid signature")
            return
        }

        if (syncPreferences.getPairedDevices().any { it.publicKey == publicKey }) {
            sendResponse(
                output,
                200,
                Json.encodeToString(
                    PairServer(
                        status = PAIR_PAIRED,
                        publicKey = syncPreferences.publicKey(),
                        deviceName = syncPreferences.deviceName(),
                    ),
                ),
            )
            return
        }

        val deviceName = headers["x-device-name"].orEmpty().ifBlank { "device" }
        val deviceType = DeviceType.normalize(headers["x-device-type"])
        val sessionId = java.util.UUID.randomUUID().toString()
        pendingSession = PendingSession(
            id = sessionId,
            publicKey = publicKey,
            deviceName = deviceName,
            deviceType = deviceType,
            challenge = "",
            code = "",
            status = "pending",
            serverSignature = null,
            ipAddress = clientIp,
        )
        _incomingPairing.value = IncomingPairing(
            sessionId = sessionId,
            deviceName = deviceName,
            deviceType = deviceType,
            code = "",
            publicKey = publicKey,
            challenge = "",
            ipAddress = clientIp,
        )
        publishSessionStatus(sessionId, "pending")
        logcat(LogPriority.INFO) { "Pairing request from $deviceName (session $sessionId)" }
        sendResponse(output, 202, Json.encodeToString(PairServer(status = PAIR_WAIT, session = sessionId)))
    }

    private suspend fun handlePairStatus(output: BufferedWriter, requestTarget: String) {
        val sessionId = requestTarget.substringAfter("session=", "").substringBefore('&')
        val wait = requestTarget.contains("wait=1")

        if (wait && sessionId.isNotEmpty()) {
            withTimeoutOrNull(PAIR_STATUS_WAIT_MS) {
                sessionState.first { it?.id == sessionId && it.status != "pending" }
            }
        }

        val session = pendingSession
        val status = when {
            session == null || sessionId.isEmpty() || session.id != sessionId -> "expired"
            System.currentTimeMillis() - session.createdAt > PAIRING_TIMEOUT_MS -> {
                pendingSession = session.copy(status = "expired")
                publishSessionStatus(session.id, "expired")
                if (_incomingPairing.value?.sessionId == session.id) {
                    _incomingPairing.value = null
                }
                "expired"
            }
            else -> session.status
        }

        val body = Json.encodeToString(
            PairStatusResponse(
                status = status,
                publicKey = if (status == "approved") syncPreferences.publicKey() else null,
                serverPublicKey = if (status == "approved") syncPreferences.publicKey() else null,
                serverSignature = if (status == "approved") session?.serverSignature else null,
            ),
        )
        sendResponse(output, 200, body)
    }

    private fun handlePairCancel(input: BufferedReader, output: BufferedWriter, contentLength: Int) {
        val body = readBody(input, contentLength)
        val cancel = try {
            json.decodeFromString<PairCancel>(body)
        } catch (_: Exception) {
            null
        }
        val session = pendingSession
        if (cancel != null && session != null && session.id == cancel.session) {
            logcat(LogPriority.INFO) { "Pairing cancelled by peer" }
            pendingSession = session.copy(status = "cancelled")
            publishSessionStatus(session.id, "cancelled")
            if (_incomingPairing.value?.sessionId == session.id) {
                _incomingPairing.value = null
            }
        }
        sendResponse(output, 200, "{\"status\":\"ok\"}")
    }

    private suspend fun handleUnpairRequest(
        input: BufferedReader,
        output: BufferedWriter,
        contentLength: Int,
        headers: Map<String, String>,
    ) {
        readBody(input, contentLength)
        val publicKey = headers["x-public-key"]
        val timestamp = headers["x-timestamp"]?.toLongOrNull()
        val signature = headers["x-signature"]
        if (publicKey.isNullOrBlank() || timestamp == null || signature.isNullOrBlank()) {
            sendResponse(output, 401, "Unauthorized")
            return
        }
        if (kotlin.math.abs(System.currentTimeMillis() - timestamp) > SYNC_REQUEST_WINDOW_MS) {
            sendResponse(output, 401, "Expired request")
            return
        }
        if (syncPreferences.getPairedDevices().none { it.publicKey == publicKey }) {
            sendResponse(output, 403, "Forbidden")
            return
        }

        val isValid = try {
            SyncCrypto.verify(
                "unpair\n$timestamp".toByteArray(Charsets.UTF_8),
                signature,
                SyncCrypto.decodePublicKey(publicKey),
            )
        } catch (e: Exception) {
            false
        }
        if (!isValid) {
            sendResponse(output, 403, "Invalid signature")
            return
        }

        syncPreferences.removePairedDevice(publicKey)
        bumpPairedDevices()
        logcat(LogPriority.INFO) { "Peer removed the pairing" }
        sendResponse(output, 200, "{\"status\":\"ok\"}")
    }

    private suspend fun handleProgress(
        input: BufferedReader,
        output: BufferedWriter,
        contentLength: Int,
        headers: Map<String, String>,
    ) {
        val body = readBody(input, contentLength)
        val publicKey = headers["x-public-key"]
        val timestamp = headers["x-timestamp"]?.toLongOrNull()
        val signature = headers["x-signature"]
        if (publicKey.isNullOrBlank() || timestamp == null || signature.isNullOrBlank()) {
            sendResponse(output, 401, "Unauthorized")
            return
        }

        if (syncPreferences.getPairedDevices().none { it.publicKey == publicKey }) {
            sendResponse(output, 403, "Forbidden")
            return
        }

        val now = System.currentTimeMillis()
        if (kotlin.math.abs(now - timestamp) > SYNC_REQUEST_WINDOW_MS) {
            sendResponse(output, 401, "Expired request")
            return
        }

        val isValid = try {
            SyncCrypto.verify(
                "progress\n$timestamp\n$body".toByteArray(Charsets.UTF_8),
                signature,
                SyncCrypto.decodePublicKey(publicKey),
            )
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Progress signature verification failed" }
            false
        }
        if (!isValid) {
            sendResponse(output, 403, "Invalid signature")
            return
        }

        val remote = try {
            json.decodeFromString<SyncRequest>(body)
        } catch (e: Exception) {
            logcat(LogPriority.WARN, e) { "Could not decode the sync payload (${body.length} chars)" }
            null
        }
        if (remote == null) {
            sendResponse(output, 400, "Invalid request")
            return
        }

        applyRemotePayload(remote)
        syncPreferences.updateLastSynced(publicKey, now)
        val response = SyncRoot.load(sources).subset(remote)
        logcat(LogPriority.INFO) {
            "Progress exchanged for ${response.data.size} entries"
        }
        sendResponse(output, 200, Json.encodeToString(response))
    }

    private suspend fun handleManifest(output: BufferedWriter, headers: Map<String, String>) {
        val publicKey = headers["x-public-key"]
        val timestamp = headers["x-timestamp"]?.toLongOrNull()
        val signature = headers["x-signature"]
        if (publicKey.isNullOrBlank() || timestamp == null || signature.isNullOrBlank()) {
            sendResponse(output, 401, "Unauthorized")
            return
        }
        if (syncPreferences.getPairedDevices().none { it.publicKey == publicKey }) {
            sendResponse(output, 403, "Forbidden")
            return
        }
        if (kotlin.math.abs(System.currentTimeMillis() - timestamp) > SYNC_REQUEST_WINDOW_MS) {
            sendResponse(output, 401, "Expired request")
            return
        }

        val isValid = try {
            SyncCrypto.verify(
                "manifest\n$timestamp".toByteArray(Charsets.UTF_8),
                signature,
                SyncCrypto.decodePublicKey(publicKey),
            )
        } catch (e: Exception) {
            false
        }
        if (!isValid) {
            sendResponse(output, 403, "Invalid signature")
            return
        }

        sendResponse(output, 200, Json.encodeToString(SyncRoot.load(sources).manifest))
    }

    private fun readBody(input: BufferedReader, contentLength: Int): String {
        if (contentLength <= 0) return ""
        val buffer = CharArray(contentLength)
        var read = 0
        while (read < contentLength) {
            val r = input.read(buffer, read, contentLength - read)
            if (r == -1) break
            read += r
        }
        return String(buffer, 0, read)
    }

    private fun sendResponse(output: BufferedWriter, statusCode: Int, body: String) {
        val payload = body.toByteArray(Charsets.UTF_8)
        output.write("HTTP/1.1 $statusCode ${reasonPhrase(statusCode)}\r\n")
        output.write("Content-Type: application/json\r\n")
        output.write("Content-Length: ${payload.size}\r\n")
        output.write("Connection: close\r\n")
        output.write("\r\n")
        output.write(String(payload, Charsets.UTF_8))
        output.flush()
    }

    private fun reasonPhrase(statusCode: Int): String = when (statusCode) {
        200 -> "OK"
        400 -> "Bad Request"
        401 -> "Unauthorized"
        403 -> "Forbidden"
        404 -> "Not Found"
        500 -> "Internal Server Error"
        else -> "Unknown"
    }

    @Serializable
    private data class DeviceInfoResponse(
        val publicKey: String,
        val deviceName: String,
        val port: Int,
        val deviceType: String? = null,
    )

    @Serializable
    private data class PairServer(
        val status: String,
        val session: String? = null,
        val publicKey: String? = null,
        val deviceName: String? = null,
    )

    @Serializable
    private data class SocketMessage(
        val type: String,
        val data: List<SyncItem>? = null,
        val root: Long? = null,
        val manifest: SyncManifest? = null,
    )

    @Serializable
    private data class PairBody(
        val password: String,
    )

    @Serializable
    private data class ChallengeResponse(
        val nonce: String,
    )

    @Serializable
    private data class VerifyRequest(
        val publicKey: String,
        val challenge: String,
        val signature: String,
    )

    data class IncomingPairing(
        val sessionId: String,
        val deviceName: String,
        val deviceType: String,
        val code: String,
        val publicKey: String,
        val challenge: String,
        val ipAddress: String,
    )

    data class OutgoingPairing(
        val sessionId: String,
        val deviceName: String,
        val code: String,
        val ipAddress: String,
        val port: Int,
    )

    private data class SessionState(
        val id: String,
        val status: String,
    )

    private data class PendingSession(
        val id: String,
        val publicKey: String,
        val deviceName: String,
        val deviceType: String,
        val challenge: String,
        val code: String,
        val status: String,
        val serverSignature: String?,
        val ipAddress: String,
        val createdAt: Long = System.currentTimeMillis(),
    )

    @Serializable
    private data class PairRequest(
        val publicKey: String,
        val deviceName: String,
        val deviceType: String = DeviceType.UNKNOWN,
        val code: String,
        val challenge: String,
        val signature: String,
    )

    @Serializable
    private data class PairResponse(
        val session: String,
    )

    @Serializable
    private data class PairStatusResponse(
        val status: String,
        val publicKey: String? = null,
        val serverPublicKey: String? = null,
        val serverSignature: String? = null,
    )

    @Serializable
    private data class PairCancel(
        val session: String,
    )

    companion object {
        private const val SERVICE_TYPE = "_aniyomi-sync._tcp."
        private const val SERVICE_NAME_PREFIX = "AniyomiSync"
        private const val MAX_BODY_SIZE = 2 * 1024 * 1024
        private const val DELTA_COALESCE_MS = 300L
        private const val SOFT_SYNC_INTERVAL_MS = 60_000L
        private const val SOFT_SYNC_SETTLE_MS = 500L
        private const val VALIDATION_POLL_MS = 2_000L
        private const val VALIDATION_TIMEOUT_MS = 120_000L
        private const val SOCKET_RETRY_BASE_MS = 3_000L
        private const val SOCKET_RETRY_MAX_MS = 60_000L
        private const val REMOTE_ECHO_GUARD_MS = 2_000L
        private const val MAX_APPLIED_HASHES = 20_000
        private const val PAIR_PAIRED = "paired"
        private const val PAIR_PASSWORD = "password_required"
        private const val PAIR_BAD_PASSWORD = "invalid_password"
        private const val PAIR_WAIT = "wait_validation"
        private const val PAIR_APPROVED = "approved"
        private const val PAIR_DENIED = "denied"
        private const val PAIR_EXPIRED = "expired"
        private const val PAIRING_TIMEOUT_MS = 120_000L
        private const val PAIR_STATUS_WAIT_MS = 25_000L
        private const val SOFT_POLL_INTERVAL_MS = 5_000L
        private const val SYNC_REQUEST_WINDOW_MS = 5 * 60 * 1000L
        private val json = Json { ignoreUnknownKeys = true }
        private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()
    }
}

sealed interface ConnectResult {
    data class Discovered(val device: DiscoveredDevice) : ConnectResult
    data class Connected(val device: DiscoveredDevice) : ConnectResult
    data class PasswordRequired(
        val address: String,
        val deviceName: String,
        val wrong: Boolean,
    ) : ConnectResult

    data class Waiting(
        val address: String,
        val session: String,
        val deviceName: String,
    ) : ConnectResult

    data class Failure(val reason: String) : ConnectResult
}

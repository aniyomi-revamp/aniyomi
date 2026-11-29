package eu.kanade.tachiyomi.data.sync

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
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
import eu.kanade.tachiyomi.data.sync.models.EntryManifest
import eu.kanade.tachiyomi.data.sync.models.RepoManifest
import eu.kanade.tachiyomi.data.sync.models.SyncDeletePayload
import eu.kanade.tachiyomi.data.sync.models.SyncFields
import eu.kanade.tachiyomi.data.sync.models.SyncItem
import eu.kanade.tachiyomi.data.sync.models.SyncItemCategory
import eu.kanade.tachiyomi.data.sync.models.SyncItemCategoryDelete
import eu.kanade.tachiyomi.data.sync.models.SyncItemDelete
import eu.kanade.tachiyomi.data.sync.models.SyncItemUpdate
import eu.kanade.tachiyomi.data.sync.models.SyncManifest
import eu.kanade.tachiyomi.data.sync.models.SyncRequest
import eu.kanade.tachiyomi.data.sync.models.SyncRoot
import eu.kanade.tachiyomi.data.sync.models.SyncSource
import tachiyomi.core.common.sync.LocalSyncTrigger
import tachiyomi.core.common.sync.SyncChange
import tachiyomi.core.common.util.system.logcat
import java.io.BufferedReader
import java.io.BufferedWriter
import java.io.IOException
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.net.NetworkInterface
import java.net.URLDecoder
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

    private val pendingItems = mutableMapOf<String, MutableSet<Long>>()
    private val pendingEntries = mutableMapOf<String, MutableSet<Long>>()
    private val pendingCategories = mutableSetOf<String>()
    private val pendingCategoryDeletes = mutableMapOf<String, MutableSet<String>>()
    private val pendingLock = Any()
    private var deltaJob: Job? = null
    private var softSyncJob: Job? = null
    private var flushing = false
    private var rootCache: SyncRoot? = null
    private var rootCacheTime = 0L
    private val syncMutex = Mutex()
    private val applyMutex = Mutex()
    private val pulledEntryHashes = ConcurrentHashMap<String, Long>()

    @Volatile
    private var lastSyncRequestAt = 0L

    private val serverSockets = ConcurrentHashMap<String, WebSocket>()
    private val socketJobs = ConcurrentHashMap<String, Job>()

    suspend fun start() {
        if (isStarted) return
        isStarted = true
        syncPreferences.ensureKeyPair()
        startLocalServer()
        registerService()
        startDiscovery()
        scope.launch {
            LocalSyncTrigger.changes.collect { change ->
                if (!isStarted) return@collect
                val source = sourceFor(change.repo) ?: return@collect
                when (change) {
                    is SyncChange.Items -> {
                        change.ids.forEach { id ->
                            syncPreferences.markFields(source.itemFieldTimesKey(id), change.fields)
                        }
                        queuePush(change.repo, change.ids, entryLevel = false)
                    }
                    is SyncChange.Entry -> {
                        syncPreferences.markFields(source.entryFieldTimesKey(change.id), change.fields)
                        queuePush(change.repo, setOf(change.id), entryLevel = true)
                    }
                    is SyncChange.Categories -> queuePushCategories(change.repo, change.deleted)
                }
                logcat(LogPriority.INFO) {
                    "Local change detected for ${change.repo} (${change::class.simpleName})"
                }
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
            .filter { it.deviceType == DeviceType.SERVER }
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
                    applyRemotePayload(SyncRequest(root = message.root ?: 0L, data = data, ended = true))
                    syncPreferences.updateLastSynced(device.publicKey)
                }
            }
            "manifest" -> {
                val remote = message.manifest ?: return
                scope.launch {
                    val local = SyncRoot.load(sources, syncPreferences)
                    if (local.root != remote.hash) requestSync()
                }
            }
        }
    }

    private fun encode(value: String): String = URLEncoder.encode(value, "UTF-8")

    fun requestSync() {
        if (!isStarted) return
        if (softSyncJob?.isActive == true) return
        val now = System.currentTimeMillis()
        if (now - lastSyncRequestAt < SYNC_REQUEST_MIN_INTERVAL_MS) return
        lastSyncRequestAt = now
        softSyncJob = scope.launch {
            delay(SOFT_SYNC_SETTLE_MS)
            if (applyingRemote) return@launch
            runCatching { sync() }
        }
    }

    private fun queuePush(repo: String, ids: Set<Long>, entryLevel: Boolean) {
        if (ids.isEmpty()) return
        synchronized(pendingLock) {
            val target = if (entryLevel) pendingEntries else pendingItems
            target.getOrPut(repo) { mutableSetOf() }.addAll(ids)
        }
        schedulePush()
    }

    private fun queuePushCategories(repo: String, deleted: Set<String>) {
        synchronized(pendingLock) {
            pendingCategories += repo
            if (deleted.isNotEmpty()) {
                pendingCategoryDeletes.getOrPut(repo) { mutableSetOf() }.addAll(deleted)
            }
        }
        schedulePush()
    }

    private fun schedulePush() {
        invalidateRoot()
        synchronized(pendingLock) {
            if (flushing) return
            flushing = true
        }
        deltaJob = scope.launch { flushPending() }
    }

    private suspend fun flushPending() {
        try {
            while (true) {
                yield()
                val batch = synchronized(pendingLock) {
                    if (pendingItems.isEmpty() && pendingEntries.isEmpty() && pendingCategories.isEmpty()) {
                        flushing = false
                        return
                    }
                    PendingBatch(
                        items = pendingItems.mapValues { it.value.toSet() },
                        entries = pendingEntries.mapValues { it.value.toSet() },
                        categories = pendingCategories.toSet(),
                        categoryDeletes = pendingCategoryDeletes.mapValues { it.value.toSet() },
                    ).also { takePending() }
                }
                val fresh = deltaPayloadFor(batch)
                if (fresh.isEmpty()) continue
                runCatching { pushDelta(SyncRequest(data = fresh, ended = true)) }
            }
        } finally {
            synchronized(pendingLock) { flushing = false }
            schedulePushIfPending()
        }
    }

    private fun schedulePushIfPending() {
        val pending = synchronized(pendingLock) {
            pendingItems.isNotEmpty() || pendingEntries.isNotEmpty() || pendingCategories.isNotEmpty()
        }
        if (pending) schedulePush()
    }

    private fun takePending() {
        pendingItems.clear()
        pendingEntries.clear()
        pendingCategories.clear()
        pendingCategoryDeletes.clear()
    }

    private suspend fun deltaPayloadFor(batch: PendingBatch): List<SyncItem> {
        val data = mutableListOf<SyncItem>()
        batch.items.forEach { (repo, ids) ->
            val source = sourceFor(repo) ?: return@forEach
            data += source.readItems(ids)
        }
        batch.entries.forEach { (repo, ids) ->
            val source = sourceFor(repo) ?: return@forEach
            ids.forEach ids@{ id ->
                val entry = source.readEntries(setOf(id)).firstOrNull() ?: return@ids
                if (entry.flag(SyncFields.FAVORITE)) {
                    syncPreferences.removeDelete(repo, entry.ref.entry.key.toString())
                    data += entry
                    return@ids
                }
                val delete = SyncItemDelete.of(
                    repo,
                    SyncSource.ITEM_KIND,
                    System.currentTimeMillis(),
                    SyncDeletePayload(entry.ref.entry),
                )
                syncPreferences.addDelete(repo, delete)
                data += delete
            }
        }
        batch.categories.forEach { repo ->
            val source = sourceFor(repo) ?: return@forEach
            val now = System.currentTimeMillis()
            data += source.readCategories().map { SyncItemCategory.of(repo, now, it) }
            batch.categoryDeletes[repo].orEmpty().forEach { name ->
                val delete = SyncItemCategoryDelete.of(repo, now, name)
                syncPreferences.addCategoryDelete(repo, delete)
                data += delete
            }
        }
        return data
    }

    private data class PendingBatch(
        val items: Map<String, Set<Long>>,
        val entries: Map<String, Set<Long>>,
        val categories: Set<String>,
        val categoryDeletes: Map<String, Set<String>>,
    )

    @Synchronized
    fun stop() {
        if (!isStarted) return
        isStarted = false
        stopDiscovery()
        unregisterService()
        closeServerSockets()
        deltaJob?.cancel()
        deltaJob = null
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
                        port = syncPreferences.localPort(),
                        code = code,
                        challenge = challenge,
                        signature = SyncCrypto.sign(
                            challenge.toByteArray(Charsets.UTF_8),
                            SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
                        ),
                    ),
                )

                val client = httpClient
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
                                    address = device.address(),
                                ),
                            )
                            bumpPairedDevices()
                            requestSync()
                            openServerSockets()
                            return@withContext true
                        }
                        "denied", "cancelled", "expired" -> return@withContext false
                        else -> delay(SOFT_POLL_INTERVAL_MS)
                    }
                }
                false
            } catch (e: Exception) {
                if (e is CancellationException) throw e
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
                httpClient.newCall(request).execute().close()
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
                    address = pairing.address(),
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
                httpClient.newCall(request).execute().close()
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

                httpClient.newCall(request).execute().use { response ->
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
                                    deviceType = device.deviceType,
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
                deviceType = DeviceType.normalize(waiting.deviceType),
            )
            val deadline = System.currentTimeMillis() + VALIDATION_TIMEOUT_MS
            while (System.currentTimeMillis() < deadline) {
                delay(VALIDATION_POLL_MS)
                val answer = try {
                    val request = Request.Builder()
                        .url(endpoint(host, port, "/api/v1/pair/status?session=${waiting.session}"))
                        .get()
                        .build()
                    httpClient.newCall(request).execute().use { response ->
                        if (!response.isSuccessful) null else json.decodeFromString<PairServer>(response.body.string())
                    }
                } catch (e: Exception) {
                    logcat(LogPriority.DEBUG) { "Validation poll failed: ${e.message}" }
                    null
                } ?: continue

                when (answer.status) {
                    PAIR_APPROVED -> {
                        val key = answer.publicKey ?: return@withContext ConnectResult.Failure("no public key")
                        val approved = fetchDeviceInfo(host, port)
                            ?.copy(port = port)
                            ?: device.copy(publicKey = key)
                        cacheDiscovered(approved)
                        rememberPaired(approved.copy(publicKey = key))
                        return@withContext ConnectResult.Connected(approved.copy(publicKey = key))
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
            httpClient.newCall(request).execute().use { response ->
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
            syncPreferences.refreshPairedDevice(
                publicKey = device.publicKey,
                deviceName = device.deviceName,
                deviceType = device.deviceType,
                address = device.address(),
            )
            bumpPairedDevices()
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
        header("X-Device-Port", actualPort().toString())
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
        applyMutex.withLock {
            applyingRemote = true
            LocalSyncTrigger.muted = true
            try {
                applyItems(payload)
            } finally {
                applyingRemote = false
                LocalSyncTrigger.muted = false
                invalidateRoot()
            }
        }
    }

    private suspend fun applyItems(payload: SyncRequest) {
        payload.data.groupBy { it.repo }.forEach { (repo, items) ->
            val source = sources.firstOrNull { it.repo == repo } ?: return@forEach
            val updates = items.filterIsInstance<SyncItemUpdate>()
            updates.forEach { update -> resurrect(repo, update) }
            val deletedKeys = syncPreferences.deletes(repo).keys
            val kept = updates.filterNot { it.ref.entryKey.toString() in deletedKeys }
            if (kept.isNotEmpty()) {
                source.applyItems(kept)
            }
            val categories = items.filterIsInstance<SyncItemCategory>().map { it.payload }
            if (categories.isNotEmpty()) {
                source.applyCategories(categories)
            }
            val categoryDeletes = items.filterIsInstance<SyncItemCategoryDelete>()
            if (categoryDeletes.isNotEmpty()) {
                source.applyCategoryDeletes(categoryDeletes)
                categoryDeletes.forEach { syncPreferences.addCategoryDelete(repo, it) }
            }
            val deletes = items.filterIsInstance<SyncItemDelete>()
            if (deletes.isNotEmpty()) {
                source.applyDeletes(deletes)
                deletes.forEach { syncPreferences.addDelete(repo, it) }
            }
        }
    }

    private fun resurrect(repo: String, update: SyncItemUpdate) {
        if (update.kind != SyncSource.ENTRY_KIND || !update.flag(SyncFields.FAVORITE)) return
        val key = update.ref.entryKey.toString()
        val tombstone = syncPreferences.deletes(repo)[key] ?: return
        if (update.time <= tombstone.time) return
        syncPreferences.removeDelete(repo, key)
        logcat(LogPriority.INFO) { "$repo/$key is back in the library" }
    }

    private val httpClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(5, TimeUnit.SECONDS)
        .readTimeout(10, TimeUnit.SECONDS)
        .build()

    private val pushClient: OkHttpClient = OkHttpClient.Builder()
        .connectTimeout(3, TimeUnit.SECONDS)
        .readTimeout(5, TimeUnit.SECONDS)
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
            syncMutex.withLock {
                var lastResult: SyncResult = SyncResult.Success
                for (device in devices) {
                    val result = syncWith(device)
                    if (result is SyncResult.Error) lastResult = result
                }
                lastResult
            }
        }
    }

    override suspend fun syncWith(device: PairedDevice): SyncResult {
        return withContext(Dispatchers.IO) {
            val address = resolve(device)
                ?: return@withContext SyncResult.Error("Device ${device.deviceName} not found on network")

            val local = rootSnapshot()
            val remoteRoot = fetchRoot(device, address, local)
                ?: return@withContext SyncResult.Error("Could not read the manifest of ${device.deviceName}")

            if (local.root == remoteRoot) {
                syncPreferences.updateLastSynced(device.publicKey)
                return@withContext SyncResult.Success
            }
            logcat(LogPriority.DEBUG) {
                "${device.deviceName}: root local=${local.root} remote=$remoteRoot"
            }

            var applied = 0
            var pushed = 0
            sources.forEach { source ->
                val remoteRepo = fetchRepoManifest(device, address, source.repo, local) ?: return@forEach
                val before = rootSnapshot()
                applied += pullRepo(
                    device,
                    address,
                    source.repo,
                    before,
                    before.repoManifest(source.repo),
                    remoteRepo,
                )
                val after = rootSnapshot()
                pushed += pushMissing(
                    device,
                    address,
                    source.repo,
                    after,
                    after.repoManifest(source.repo),
                    remoteRepo,
                )
            }
            if (applied > 0 || pushed > 0) {
                logcat(LogPriority.INFO) {
                    "$applied item(s) pulled, $pushed item(s) pushed to ${device.deviceName}"
                }
            }
            syncPreferences.updateLastSynced(device.publicKey)
            SyncResult.Success
        }
    }

    private suspend fun pushMissing(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        local: SyncRoot,
        localRepo: RepoManifest?,
        remoteRepo: RepoManifest,
    ): Int {
        if (localRepo == null) return 0
        val keys = buildSet {
            addAll(localRepo.entries.active.keys)
            addAll(localRepo.entries.deleted.keys)
        }.filter { key ->
            val remoteHash = remoteRepo.entryHash(key)
            if (remoteHash == null) {
                remoteRepo.entries.deleted[key] == null
            } else {
                remoteHash != localRepo.entryHash(key)
            }
        }
        var pushed = 0
        for (key in keys) {
            var cursor = 0L
            var guard = 0
            while (guard++ < MAX_PULL_PAGES) {
                val page = local.dataFor(repo, key, cursor, SyncRoot.MAX_PAGE_ITEMS)
                if (page.data.isEmpty()) break
                val sent = pushWithRetry(
                    device,
                    address,
                    SyncRequest(root = local.root, data = page.data, cursor = page.cursor, ended = page.ended),
                )
                if (!sent) return pushed
                pushed += page.data.size
                cursor = page.cursor
                if (page.ended) break
            }
        }
        val missingCategories = localRepo.categories.active.keys.filter { remoteRepo.categories.active[it] == null }
        val missingCategoryDeletes = localRepo.categories.deleted.keys
            .filter { remoteRepo.categories.deleted[it] == null }
        if (missingCategories.isNotEmpty() || missingCategoryDeletes.isNotEmpty()) {
            logcat(LogPriority.DEBUG) {
                "${device.deviceName}: $repo pushes ${missingCategories.size} category(ies), " +
                    "${missingCategoryDeletes.size} category delete(s)"
            }
            var cursor = 0L
            var guard = 0
            while (guard++ < MAX_PULL_PAGES) {
                val page = local.categoryData(repo, cursor, SyncRoot.MAX_PAGE_ITEMS)
                if (page.data.isEmpty()) break
                val sent = pushWithRetry(
                    device,
                    address,
                    SyncRequest(root = local.root, data = page.data, cursor = page.cursor, ended = page.ended),
                )
                if (!sent) break
                pushed += page.data.size
                cursor = page.cursor
                if (page.ended) break
            }
        }
        if (pushed > 0) {
            logcat(LogPriority.INFO) { "${device.deviceName}: $pushed item(s) uploaded for $repo" }
        }
        return pushed
    }

    private suspend fun pullRepo(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        local: SyncRoot,
        localRepo: RepoManifest?,
        remoteRepo: RepoManifest,
    ): Int {
        var applied = 0
        val keys = buildSet {
            addAll(remoteRepo.entries.active.keys)
            addAll(remoteRepo.entries.deleted.keys)
        }
        keys.forEach { key ->
            val remoteHash = remoteRepo.entryHash(key)
            val remoteDelete = remoteRepo.entries.deleted[key]
            val sameDelete = localRepo?.entries?.deleted?.get(key) == remoteDelete
            val memoKey = "${device.deviceId}:$repo:$key"
            if (remoteHash != null && sameDelete && pulledEntryHashes[memoKey] == remoteHash) {
                return@forEach
            }
            if (remoteHash != null && sameDelete && localRepo?.entryHash(key) == remoteHash) {
                rememberEntry(memoKey, remoteHash)
                return@forEach
            }
            if (remoteHash == null && remoteDelete != null) {
                if (sameDelete) return@forEach
                applied += pullDeletedEntry(device, address, repo, key)
                return@forEach
            }
            val pulled = syncEntry(device, address, repo, key, local, remoteHash, sameDelete)
            if (pulled < 0) return@forEach
            applied += pulled
            if (remoteHash != null) rememberEntry(memoKey, remoteHash)
        }
        if (localRepo?.categories != remoteRepo.categories) {
            applied += pullCategories(device, address, repo)
        }
        logcat(LogPriority.DEBUG) {
            "${device.deviceName} $repo: ${keys.size} entry(ies), $applied applied"
        }
        return applied
    }

    private fun rememberEntry(memoKey: String, remoteHash: Long) {
        if (pulledEntryHashes.size > MAX_APPLIED_HASHES) pulledEntryHashes.clear()
        pulledEntryHashes[memoKey] = remoteHash
    }

    private suspend fun pullDeletedEntry(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        key: String,
    ): Int {
        var applied = 0
        var cursor = 0L
        var guard = 0
        while (guard++ < MAX_PULL_PAGES) {
            val page = fetchData(device, address, repo, "entry=${encode(key)}", cursor) ?: return applied
            if (page.data.isEmpty()) break
            applyRemotePayload(page)
            applied += page.data.size
            cursor = page.cursor
            if (page.ended) break
        }
        if (applied > 0) {
            logcat(LogPriority.INFO) { "${device.deviceName}: $repo/$key removed from the library" }
        }
        return applied
    }

    private suspend fun syncEntry(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        key: String,
        local: SyncRoot,
        remoteHash: Long?,
        sameDelete: Boolean,
    ): Int {
        val remoteEntry = fetchEntryManifest(device, address, repo, key, local) ?: return -1
        val localItems = local.entryManifest(repo, key)?.items.orEmpty()
        val sharedDiffers = remoteEntry.items.any { (urlHash, hash) ->
            localItems[urlHash]?.let { it != hash } ?: false
        }
        val remoteOnly = remoteEntry.items.keys.count { it !in localItems }
        if (!sharedDiffers && remoteOnly == 0 && sameDelete) {
            logcat(LogPriority.DEBUG) {
                "${device.deviceName}: $repo/$key up to date " +
                    "(${remoteEntry.items.size} remote item(s), ${localItems.size} local item(s))"
            }
            return 0
        }
        var applied = 0
        var cursor = 0L
        var guard = 0
        while (guard++ < MAX_PULL_PAGES) {
            val page = fetchData(device, address, repo, "entry=${encode(key)}", cursor) ?: return -1
            if (page.data.isEmpty()) return applied
            applyRemotePayload(page)
            applied += page.data.size
            cursor = page.cursor
            if (page.ended) break
        }
        logcat(LogPriority.DEBUG) {
            "${device.deviceName}: $applied item(s) pulled for $repo/$key (remote hash $remoteHash)"
        }
        return applied
    }

    private suspend fun pullCategories(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
    ): Int {
        var applied = 0
        var cursor = 0L
        var guard = 0
        while (guard++ < MAX_PULL_PAGES) {
            val page = fetchData(device, address, repo, "kind=category", cursor) ?: return applied
            if (page.data.isEmpty()) return applied
            applyRemotePayload(page)
            applied += page.data.size
            cursor = page.cursor
            if (page.ended) break
        }
        return applied
    }

    private suspend fun pushDelta(payload: SyncRequest): Boolean {
        if (payload.data.isEmpty()) return true
        val devices = syncPreferences.getPairedDevices()
        if (devices.isEmpty()) return true
        return coroutineScope {
            devices
                .map { device -> async { pushToDevice(device, payload) } }
                .awaitAll()
                .all { it }
        }
    }

    private suspend fun pushToDevice(device: PairedDevice, payload: SyncRequest): Boolean {
        val address = resolveWithWait(device)
        if (address == null) {
            logcat(LogPriority.INFO) { "No address known for ${device.deviceName}, keeping delta push pending" }
            return false
        }
        logcat(LogPriority.INFO) {
            "Pushing ${payload.data.size} item(s) to ${device.deviceName}"
        }
        val chunks = payload.data.chunked(PUSH_PAGE_ITEMS)
        var deviceDelivered = true
        chunks.forEachIndexed { index, chunk ->
            val page = SyncRequest(
                root = 0,
                data = chunk,
                cursor = index + 1L,
                ended = index == chunks.lastIndex,
            )
            if (!pushWithRetry(device, address, page)) deviceDelivered = false
        }
        if (!deviceDelivered) discoveredCache.remove(device.fingerprint)
        return deviceDelivered
    }

    private suspend fun pushWithRetry(
        device: PairedDevice,
        address: DiscoveredDevice,
        page: SyncRequest,
    ): Boolean {
        val started = System.currentTimeMillis()
        val sent = postPush(device, address, page)
        val elapsed = System.currentTimeMillis() - started
        if (sent) {
            logcat(LogPriority.INFO) {
                "Pushed ${page.data.size} item(s) to ${device.deviceName} in ${elapsed} ms"
            }
            return true
        }
        logcat(LogPriority.WARN) {
            "Push of ${page.data.size} item(s) to ${device.deviceName} failed after ${elapsed} ms"
        }
        return false
    }

    private suspend fun resolveWithWait(device: PairedDevice): DiscoveredDevice? {
        resolve(device)?.let { return it }
        resolveNow(device)?.let { return it }
        if (!isDiscovering) startDiscovery()
        val deadline = System.currentTimeMillis() + RESOLVE_WAIT_MS
        while (System.currentTimeMillis() < deadline) {
            delay(RESOLVE_POLL_MS)
            resolve(device)?.let { return it }
        }
        return null
    }

    private suspend fun resolveNow(device: PairedDevice): DiscoveredDevice? {
        val manager = nsdManager ?: return null
        val info = NsdServiceInfo().apply {
            serviceName = "$SERVICE_NAME_PREFIX-${device.fingerprint.take(8)}"
            serviceType = SERVICE_TYPE
        }
        val result = CompletableDeferred<DiscoveredDevice?>()
        val listener = object : NsdManager.ResolveListener {
            override fun onResolveFailed(info: NsdServiceInfo, errorCode: Int) {
                result.complete(null)
            }

            override fun onServiceResolved(info: NsdServiceInfo) {
                val ip = info.host?.hostAddress?.substringBefore('%')
                if (ip == null) {
                    result.complete(null)
                    return
                }
                scope.launch {
                    val discovered = fetchDeviceInfo(ip, info.port)
                    if (discovered != null) cacheDiscovered(discovered)
                    result.complete(discovered)
                }
            }
        }
        return try {
            manager.resolveService(info, listener)
            withTimeoutOrNull(RESOLVE_WAIT_MS) { result.await() }
        } catch (e: Exception) {
            logcat(LogPriority.DEBUG) { "On-demand resolve of ${device.deviceName} failed: ${e.message}" }
            null
        }
    }

    private suspend fun postPush(
        device: PairedDevice,
        address: DiscoveredDevice,
        page: SyncRequest,
    ): Boolean {
        return try {
            val body = Json.encodeToString(page)
            val timestamp = System.currentTimeMillis().toString()
            val signature = SyncCrypto.sign(
                "push\n$timestamp\n$body".toByteArray(Charsets.UTF_8),
                SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
            )
            val request = Request.Builder()
                .url(endpoint(address, "/api/v1/push"))
                .deviceHeaders(timestamp, signature)
                .post(body.toRequestBody(JSON_MEDIA_TYPE))
                .build()
            pushClient.newCall(request).execute().use { response ->
                when {
                    response.isSuccessful -> {
                        syncPreferences.updateLastSynced(device.publicKey)
                        true
                    }
                    response.code == 403 || response.code == 404 -> {
                        logcat(LogPriority.INFO) { "${device.deviceName} no longer trusts this device" }
                        syncPreferences.removePairedDevice(device.publicKey)
                        bumpPairedDevices()
                        false
                    }
                    else -> {
                        val detail = runCatching { response.body.string().take(300) }.getOrDefault("")
                        logcat(LogPriority.WARN) {
                            "${device.deviceName} rejected the push: HTTP ${response.code} $detail"
                        }
                        false
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Push to ${device.deviceName} failed" }
            false
        }
    }

    private suspend fun fetchRoot(
        device: PairedDevice,
        address: DiscoveredDevice,
        local: SyncRoot,
    ): Long? {
        return signedGet(device, address, "/api/v1/manifest?hash=${local.root}", "manifest", "")
            .body()
            ?.let { body ->
                runCatching { json.decodeFromString<SyncManifest>(body).hash }.getOrNull()
            }
    }

    private suspend fun fetchRepoManifest(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        local: SyncRoot,
    ): RepoManifest? {
        val localHash = local.repoManifest(repo)?.hash ?: 0L
        val query = "repo=${encode(repo)}&hash=$localHash"
        return when (val result = signedGet(device, address, "/api/v1/manifest?$query", "manifest", "")) {
            is FetchResult.Body -> runCatching { json.decodeFromString<RepoManifest>(result.value) }.getOrNull()
            FetchResult.NotFound -> RepoManifest()
            FetchResult.Failed -> null
        }
    }

    private suspend fun fetchEntryManifest(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        key: String,
        local: SyncRoot,
    ): EntryManifest? {
        val localHash = local.entryManifest(repo, key)?.hash ?: 0L
        val query = "repo=${encode(repo)}&entry=${encode(key)}&hash=$localHash"
        return signedGet(device, address, "/api/v1/manifest?$query", "manifest", "").body()?.let { body ->
            runCatching { json.decodeFromString<EntryManifest>(body) }.getOrNull()
        }
    }

    private suspend fun fetchData(
        device: PairedDevice,
        address: DiscoveredDevice,
        repo: String,
        selector: String,
        cursor: Long,
    ): SyncRequest? {
        val query = "repo=${encode(repo)}&$selector&cursor=$cursor&limit=${SyncRoot.MAX_PAGE_ITEMS}"
        return signedGet(device, address, "/api/v1/data?$query", "data", query).body()?.let { body ->
            runCatching { json.decodeFromString<SyncRequest>(body) }.getOrNull()
        }
    }

    private fun FetchResult.body(): String? = (this as? FetchResult.Body)?.value

    private suspend fun signedGet(
        device: PairedDevice,
        address: DiscoveredDevice,
        path: String,
        prefix: String,
        query: String,
    ): FetchResult {
        return try {
            val timestamp = System.currentTimeMillis().toString()
            val signed = if (query.isEmpty()) "$prefix\n$timestamp" else "$prefix\n$timestamp\n$query"
            val signature = SyncCrypto.sign(
                signed.toByteArray(Charsets.UTF_8),
                SyncCrypto.decodePrivateKey(syncPreferences.privateKey()),
            )
            val request = Request.Builder()
                .url(endpoint(address, path))
                .deviceHeaders(timestamp, signature)
                .get()
                .build()

            httpClient.newCall(request).execute().use { response ->
                when {
                    response.isSuccessful -> FetchResult.Body(response.body.string())
                    response.code == 403 -> {
                        syncPreferences.removePairedDevice(device.publicKey)
                        bumpPairedDevices()
                        FetchResult.Failed
                    }
                    response.code == 404 -> FetchResult.NotFound
                    else -> {
                        logcat(LogPriority.DEBUG) {
                            "${device.deviceName} answered HTTP ${response.code} on $path"
                        }
                        FetchResult.Failed
                    }
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            logcat(LogPriority.DEBUG) { "Could not read $path from ${device.deviceName}: ${e.message}" }
            FetchResult.Failed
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

    private fun IncomingPairing.address(): String? {
        if (ipAddress.isBlank() || port == 0) return null
        val host = if (ipAddress.contains(':')) "[$ipAddress]" else ipAddress
        return "http://$host:$port"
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
                socket.soTimeout = CLIENT_IDLE_TIMEOUT_MS
                val input = socket.inputStream.bufferedReader(Charsets.ISO_8859_1)
                val output = socket.outputStream.bufferedWriter()

                while (true) {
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
                    val contentLength = (headers["content-length"]?.toIntOrNull() ?: 0)
                        .coerceIn(0, MAX_BODY_SIZE)
                    route(requestLine, path, headers, contentLength, clientIp, input, output)
                }
            } catch (e: SocketTimeoutException) {
                logcat(LogPriority.DEBUG) { "Idle connection closed" }
            } catch (e: IOException) {
                logcat(LogPriority.DEBUG, e) { "Client handler error" }
            } finally {
                try {
                    socket.close()
                } catch (_: Exception) {}
            }
        }
    }

    private suspend fun route(
        requestLine: String,
        path: String,
        headers: Map<String, String>,
        contentLength: Int,
        clientIp: String,
        input: BufferedReader,
        output: BufferedWriter,
    ) {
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
                handleManifest(output, headers, null, clientIp)
            }
            path.startsWith("/api/v1/manifest?") && requestLine.startsWith("GET") -> {
                handleManifest(output, headers, path.substringAfter('?'), clientIp)
            }
            path.startsWith("/api/v1/data") && requestLine.startsWith("GET") -> {
                handleData(output, headers, path.substringAfter('?', ""), clientIp)
            }
            path == "/api/v1/push" && requestLine.startsWith("POST") -> {
                handlePush(input, output, contentLength, headers, clientIp)
            }
            else -> sendResponse(output, 404, "Not found")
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
            port = request.port,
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
        val devicePort = headers["x-device-port"]?.toIntOrNull() ?: 0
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
            port = devicePort,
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

    private suspend fun handlePush(
        input: BufferedReader,
        output: BufferedWriter,
        contentLength: Int,
        headers: Map<String, String>,
        clientIp: String,
    ) {
        val body = readBody(input, contentLength)
        val publicKey = authorize(output, headers, "push", body, clientIp) ?: return

        val started = System.currentTimeMillis()
        val remote = try {
            json.decodeFromString<SyncRequest>(body)
        } catch (e: Exception) {
            logcat(LogPriority.WARN, e) { "Could not decode the pushed payload (${body.length} chars)" }
            null
        }
        if (remote == null) {
            sendResponse(output, 400, "Invalid request")
            return
        }

        applyRemotePayload(remote)
        syncPreferences.updateLastSynced(publicKey)
        logcat(LogPriority.INFO) {
            "Received ${remote.data.size} pushed item(s) (ended=${remote.ended}) in ${System.currentTimeMillis() - started} ms"
        }
        sendResponse(output, 200, "{\"status\":\"ok\"}")
    }

    private suspend fun handleManifest(
        output: BufferedWriter,
        headers: Map<String, String>,
        query: String?,
        clientIp: String,
    ) {
        authorize(output, headers, "manifest", "", clientIp) ?: return

        val params = parseQuery(query)
        val root = rootSnapshot()
        val repo = params["repo"]
        val entry = params["entry"]

        when {
            repo == null -> sendResponse(output, 200, Json.encodeToString(SyncManifest(hash = root.root)))
            entry == null -> {
                val manifest = root.repoManifest(repo)
                    ?: return sendResponse(output, 404, "Unknown repo")
                sendResponse(output, 200, Json.encodeToString(manifest))
            }
            else -> {
                val manifest = root.entryManifest(repo, entry)
                    ?: return sendResponse(output, 404, "Unknown entry")
                sendResponse(output, 200, Json.encodeToString(manifest))
            }
        }
    }

    private suspend fun handleData(
        output: BufferedWriter,
        headers: Map<String, String>,
        query: String,
        clientIp: String,
    ) {
        authorize(output, headers, "data", query, clientIp) ?: return

        val params = parseQuery(query)
        val repo = params["repo"] ?: return sendResponse(output, 400, "Missing repo")
        val cursor = params["cursor"]?.toLongOrNull() ?: 0L
        val limit = params["limit"]?.toIntOrNull() ?: SyncRoot.MAX_PAGE_ITEMS
        val root = rootSnapshot()

        val page = if (params["kind"] == SyncItemCategory.KIND) {
            root.categoryData(repo, cursor, limit)
        } else {
            val entry = params["entry"] ?: return sendResponse(output, 400, "Missing entry")
            root.dataFor(repo, entry, cursor, limit)
        }

        sendResponse(output, 200, Json.encodeToString(page))
    }

    private suspend fun rootSnapshot(): SyncRoot {
        rootCache?.let { cached ->
            if (System.currentTimeMillis() - rootCacheTime < ROOT_CACHE_TTL_MS) return cached
        }
        val loaded = SyncRoot.load(sources, syncPreferences)
        rootCache = loaded
        rootCacheTime = System.currentTimeMillis()
        return loaded
    }

    private fun invalidateRoot() {
        rootCache = null
        rootCacheTime = 0L
    }

    private suspend fun authorize(
        output: BufferedWriter,
        headers: Map<String, String>,
        prefix: String,
        payload: String,
        clientIp: String,
    ): String? {
        val publicKey = headers["x-public-key"]
        val timestamp = headers["x-timestamp"]?.toLongOrNull()
        val signature = headers["x-signature"]
        if (publicKey.isNullOrBlank() || timestamp == null || signature.isNullOrBlank()) {
            sendResponse(output, 401, "Unauthorized")
            return null
        }
        if (syncPreferences.getPairedDevices().none { it.publicKey == publicKey }) {
            sendResponse(output, 403, "Forbidden")
            return null
        }
        if (kotlin.math.abs(System.currentTimeMillis() - timestamp) > SYNC_REQUEST_WINDOW_MS) {
            sendResponse(output, 401, "Expired request")
            return null
        }

        val signed = if (payload.isEmpty()) "$prefix\n$timestamp" else "$prefix\n$timestamp\n$payload"
        val isValid = try {
            SyncCrypto.verify(
                signed.toByteArray(Charsets.UTF_8),
                signature,
                SyncCrypto.decodePublicKey(publicKey),
            )
        } catch (e: Exception) {
            logcat(LogPriority.ERROR, e) { "Signature verification failed for $prefix" }
            false
        }
        if (!isValid) {
            sendResponse(output, 403, "Invalid signature")
            return null
        }
        rememberPeerAddress(publicKey, clientIp, headers["x-device-port"])
        return publicKey
    }

    private fun rememberPeerAddress(publicKey: String, ip: String, portHeader: String?) {
        if (ip.isBlank()) return
        val device = syncPreferences.getPairedDevices().firstOrNull { it.publicKey == publicKey } ?: return
        val port = portHeader?.toIntOrNull()?.takeIf { it in 1..65535 } ?: syncPreferences.localPort()
        val address = if (port == 80) "http://$ip" else "http://$ip:$port"
        if (device.address != address) {
            syncPreferences.refreshPairedDevice(
                publicKey = device.publicKey,
                deviceName = device.deviceName,
                deviceType = device.deviceType,
                address = address,
            )
            bumpPairedDevices()
        }
        val cached = discoveredCache[device.fingerprint]
        if (cached?.ipAddress != ip || cached.port != port) {
            cacheDiscovered(
                DiscoveredDevice(
                    publicKey = device.publicKey,
                    deviceName = device.deviceName,
                    ipAddress = ip,
                    port = port,
                    deviceType = DeviceType.normalize(device.deviceType),
                ),
            )
        }
    }

    private fun parseQuery(query: String?): Map<String, String> {
        if (query.isNullOrBlank()) return emptyMap()
        return query.split('&').mapNotNull { part ->
            val index = part.indexOf('=')
            if (index <= 0) {
                null
            } else {
                URLDecoder.decode(part.substring(0, index), "UTF-8") to
                    URLDecoder.decode(part.substring(index + 1), "UTF-8")
            }
        }.toMap()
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
        return String(buffer, 0, read).toByteArray(Charsets.ISO_8859_1).toString(Charsets.UTF_8)
    }

    private fun sendResponse(output: BufferedWriter, statusCode: Int, body: String) {
        val payload = body.toByteArray(Charsets.UTF_8)
        output.write("HTTP/1.1 $statusCode ${reasonPhrase(statusCode)}\r\n")
        output.write("Content-Type: application/json\r\n")
        output.write("Content-Length: ${payload.size}\r\n")
        output.write("Connection: keep-alive\r\n")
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
        val port: Int = 0,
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
        val port: Int = 0,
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
        private const val CLIENT_IDLE_TIMEOUT_MS = 360_000
        private const val PUSH_PAGE_ITEMS = SyncRoot.MAX_PAGE_ITEMS
        private const val MAX_PULL_PAGES = 512
        private const val SOFT_SYNC_INTERVAL_MS = 60_000L
        private const val SOFT_SYNC_SETTLE_MS = 500L
        private const val VALIDATION_POLL_MS = 2_000L
        private const val VALIDATION_TIMEOUT_MS = 120_000L
        private const val SOCKET_RETRY_BASE_MS = 3_000L
        private const val SOCKET_RETRY_MAX_MS = 60_000L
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
        private const val RESOLVE_WAIT_MS = 3_000L
        private const val RESOLVE_POLL_MS = 250L
        private const val ROOT_CACHE_TTL_MS = 15_000L
        private const val SYNC_REQUEST_MIN_INTERVAL_MS = 5_000L
        private const val SYNC_REQUEST_WINDOW_MS = 5 * 60 * 1000L
        private val json = Json { ignoreUnknownKeys = true }
        private val JSON_MEDIA_TYPE = "application/json; charset=utf-8".toMediaType()
    }
}

sealed interface FetchResult {
    data class Body(val value: String) : FetchResult

    data object NotFound : FetchResult

    data object Failed : FetchResult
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
        val deviceType: String = DeviceType.UNKNOWN,
    ) : ConnectResult

    data class Failure(val reason: String) : ConnectResult
}

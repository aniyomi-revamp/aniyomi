package eu.kanade.tachiyomi.data.sync

import eu.kanade.tachiyomi.data.sync.models.FieldTimesStore
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import tachiyomi.core.common.preference.Preference
import tachiyomi.core.common.preference.PreferenceStore

class SyncPreferences(private val preferenceStore: PreferenceStore) : FieldTimesStore {

    fun deviceId(): String {
        return fingerprint()
    }

    fun hasKeyPair(): Boolean {
        return preferenceStore.getString(KEY_PUBLIC_KEY, "").get().isNotBlank()
    }

    fun publicKey(): String {
        return preferenceStore.getString(KEY_PUBLIC_KEY, "").get()
    }

    fun privateKey(): String {
        return preferenceStore.getString(KEY_PRIVATE_KEY, "").get()
    }

    fun fingerprint(): String {
        val pub = publicKey()
        return SyncCrypto.calculateFingerprint(pub)
    }

    suspend fun ensureKeyPair(): Unit = withContext(Dispatchers.Default) {
        val pubPref = preferenceStore.getString(KEY_PUBLIC_KEY, "")
        val privPref = preferenceStore.getString(KEY_PRIVATE_KEY, "")
        if (pubPref.get().isBlank() || privPref.get().isBlank()) {
            val keyPair = SyncCrypto.generateKeyPair()
            pubPref.set(SyncCrypto.encodePublicKey(keyPair.public))
            privPref.set(SyncCrypto.encodePrivateKey(keyPair.private))
        }
    }

    fun deviceName(): String {
        return preferenceStore.getString(KEY_DEVICE_NAME, android.os.Build.MODEL ?: "Android").get()
    }

    fun setDeviceName(name: String) {
        preferenceStore.getString(KEY_DEVICE_NAME, android.os.Build.MODEL ?: "Android").set(name)
    }

    fun isSyncEnabled(): Boolean {
        return preferenceStore.getBoolean(KEY_SYNC_ENABLED, false).get()
    }
    fun setSyncEnabled(enabled: Boolean) {
        preferenceStore.getBoolean(KEY_SYNC_ENABLED, false).set(enabled)
    }

    fun localPort(): Int {
        return preferenceStore.getInt(KEY_LOCAL_PORT, 8443).get()
    }

    fun setLocalPort(port: Int) {
        preferenceStore.getInt(KEY_LOCAL_PORT, 8443).set(port)
    }

    fun getPairedDevices(): List<PairedDevice> {
        val json = preferenceStore.getString(KEY_PAIRED_DEVICES, "").get()
        if (json.isBlank()) return emptyList()
        return try {
            Json.decodeFromString<List<PairedDevice>>(json)
        } catch (_: Exception) {
            emptyList()
        }
    }

    fun savePairedDevices(devices: List<PairedDevice>) {
        val json = Json.encodeToString(devices)
        preferenceStore.getString(KEY_PAIRED_DEVICES, "").set(json)
    }

    fun addPairedDevice(device: PairedDevice) {
        val devices = getPairedDevices().filter {
            it.publicKey != device.publicKey && it.deviceId != device.deviceId
        } + device
        savePairedDevices(devices)
    }

    override fun fieldTimes(key: String): FieldTimes {
        return fieldTimesMap()[key] ?: FieldTimes()
    }

    fun markFields(
        key: String,
        fields: Map<String, Boolean> = emptyMap(),
        at: Long = System.currentTimeMillis(),
    ) {
        val marked = fields.filterValues { it }.keys
        if (marked.isEmpty()) return
        update(key) { it.marked(marked, at) }
    }

    override fun mergeFieldTimes(key: String, times: Map<String, Long>) {
        mergeFieldTimes(mapOf(key to times))
    }

    override fun mergeFieldTimes(entries: Map<String, Map<String, Long>>) {
        if (entries.isEmpty()) return
        val map = fieldTimesMap().toMutableMap()
        var changed = false
        entries.forEach { (key, times) ->
            if (times.isEmpty()) return@forEach
            val current = map[key] ?: FieldTimes()
            val merged = current.merged(times)
            if (merged == current) return@forEach
            map[key] = merged
            changed = true
        }
        if (changed) saveFieldTimes(map)
    }

    private fun update(key: String, transform: (FieldTimes) -> FieldTimes) {
        val map = fieldTimesMap().toMutableMap()
        val current = map[key] ?: FieldTimes()
        val updated = transform(current)
        if (updated == current) return
        map[key] = updated
        if (map.size > MAX_FIELD_TIMES) {
            val trimmed = map.entries.sortedByDescending { it.value.newest }.take(MAX_FIELD_TIMES)
            saveFieldTimes(trimmed.associate { it.key to it.value })
        } else {
            saveFieldTimes(map)
        }
    }

    @Volatile
    private var cachedFieldTimes: Map<String, FieldTimes>? = null

    private fun fieldTimesMap(): Map<String, FieldTimes> {
        cachedFieldTimes?.let { return it }
        val json = preferenceStore.getString(KEY_FIELD_TIMES, "").get()
        val map = if (json.isBlank()) {
            emptyMap()
        } else {
            try {
                Json.decodeFromString<Map<String, FieldTimes>>(json)
            } catch (_: Exception) {
                emptyMap()
            }
        }
        cachedFieldTimes = map
        return map
    }

    private fun saveFieldTimes(map: Map<String, FieldTimes>) {
        cachedFieldTimes = map
        preferenceStore.getString(KEY_FIELD_TIMES, "").set(Json.encodeToString(map))
    }

    fun updateLastSynced(publicKey: String, timestamp: Long = System.currentTimeMillis()) {
        val devices = getPairedDevices()
        val index = devices.indexOfFirst { it.publicKey == publicKey }
        if (index >= 0) {
            val updated = devices.toMutableList()
            updated[index] = updated[index].copy(lastSynced = timestamp)
            savePairedDevices(updated)
        }
    }

    fun removePairedDevice(idOrPublicKey: String) {
        savePairedDevices(getPairedDevices().filter {
            it.publicKey != idOrPublicKey && it.deviceId != idOrPublicKey
        })
    }

    companion object {
        private const val KEY_PUBLIC_KEY = "sync_public_key"
        private const val KEY_PRIVATE_KEY = "sync_private_key"
        private const val KEY_DEVICE_ID = "sync_device_id"
        private const val KEY_DEVICE_NAME = "sync_device_name"
        private const val KEY_PAIRED_DEVICES = "sync_paired_devices"
        private const val KEY_SYNC_ENABLED = "sync_enabled"
        private const val KEY_LOCAL_PORT = "sync_local_port"
        private const val KEY_FIELD_TIMES = "sync_field_times"
        private const val MAX_FIELD_TIMES = 4000
    }
}

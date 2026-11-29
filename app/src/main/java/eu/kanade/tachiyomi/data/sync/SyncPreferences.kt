package eu.kanade.tachiyomi.data.sync

import eu.kanade.tachiyomi.data.sync.models.FieldTimesStore
import eu.kanade.tachiyomi.data.sync.models.SyncEntryRef
import eu.kanade.tachiyomi.data.sync.models.SyncHash
import eu.kanade.tachiyomi.data.sync.models.SyncItemCategoryDelete
import eu.kanade.tachiyomi.data.sync.models.SyncItemDelete
import eu.kanade.tachiyomi.data.sync.models.SyncStateStore
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import tachiyomi.core.common.preference.Preference
import tachiyomi.core.common.preference.PreferenceStore

class SyncPreferences(private val preferenceStore: PreferenceStore) : FieldTimesStore, SyncStateStore {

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
        fields: Set<String>,
        at: Long = System.currentTimeMillis(),
    ) {
        if (fields.isEmpty()) return
        update(key) { it.marked(fields, at) }
    }

    override fun mergeFieldTimes(key: String, times: Map<String, Long>) {
        mergeFieldTimes(mapOf(key to times))
    }

    @Synchronized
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

    @Synchronized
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

    override fun knownEntries(repo: String): Map<String, SyncEntryRef> = knownEntriesMap()[repo].orEmpty()

    override fun saveKnownEntries(repo: String, entries: Map<String, SyncEntryRef>) {
        val map = knownEntriesMap()
        if (map[repo] == entries) return
        saveKnownEntriesMap(map + (repo to entries))
    }

    override fun deletes(repo: String): Map<String, SyncItemDelete> = deletesMap()[repo].orEmpty()

    override fun saveDeletes(repo: String, deletes: Map<String, SyncItemDelete>) {
        val map = deletesMap()
        if (map[repo] == deletes) return
        saveDeletesMap(map + (repo to deletes))
    }

    override fun addDelete(repo: String, delete: SyncItemDelete) {
        val map = deletesMap()
        val forRepo = map[repo].orEmpty().toMutableMap()
        val key = delete.ref.key.toString()
        val existing = forRepo[key]
        if (existing != null && existing.time >= delete.time) return
        forRepo[key] = delete
        saveDeletesMap(map + (repo to forRepo))
    }

    override fun removeDelete(repo: String, key: String) {
        val map = deletesMap()
        val forRepo = map[repo] ?: return
        if (key !in forRepo) return
        val updated = forRepo - key
        saveDeletesMap(
            if (updated.isEmpty()) map - repo else map + (repo to updated),
        )
    }

    override fun knownCategories(repo: String): Map<String, String> = knownCategoriesMap()[repo].orEmpty()

    override fun saveKnownCategories(repo: String, categories: Map<String, String>) {
        val map = knownCategoriesMap()
        if (map[repo] == categories) return
        saveKnownCategoriesMap(map + (repo to categories))
    }

    override fun categoryDeletes(repo: String): Map<String, SyncItemCategoryDelete> {
        return categoryDeletesMap()[repo].orEmpty()
    }

    override fun saveCategoryDeletes(repo: String, deletes: Map<String, SyncItemCategoryDelete>) {
        val map = categoryDeletesMap()
        if (map[repo] == deletes) return
        saveCategoryDeletesMap(map + (repo to deletes))
    }

    override fun addCategoryDelete(repo: String, delete: SyncItemCategoryDelete) {
        val map = categoryDeletesMap()
        val forRepo = map[repo].orEmpty().toMutableMap()
        val key = SyncHash.text(delete.name).toString()
        val existing = forRepo[key]
        if (existing != null && existing.time >= delete.time) return
        forRepo[key] = delete
        saveCategoryDeletesMap(map + (repo to forRepo))
    }

    override fun pruneDeletes(now: Long, ttlMs: Long) {
        val cutoff = now - ttlMs
        val map = deletesMap()
        if (map.values.any { repo -> repo.values.any { it.time < cutoff } }) {
            saveDeletesMap(map.mapValues { (_, repo) -> repo.filterValues { it.time >= cutoff } })
        }
        val categoryMap = categoryDeletesMap()
        if (categoryMap.values.any { repo -> repo.values.any { it.time < cutoff } }) {
            saveCategoryDeletesMap(
                categoryMap.mapValues { (_, repo) -> repo.filterValues { it.time >= cutoff } },
            )
        }
    }

    @Volatile
    private var cachedKnownEntries: Map<String, Map<String, SyncEntryRef>>? = null

    private fun knownEntriesMap(): Map<String, Map<String, SyncEntryRef>> {
        cachedKnownEntries?.let { return it }
        val map = decodeJsonMap<Map<String, SyncEntryRef>>(KEY_KNOWN_ENTRIES)
        cachedKnownEntries = map
        return map
    }

    private fun saveKnownEntriesMap(map: Map<String, Map<String, SyncEntryRef>>) {
        cachedKnownEntries = map
        preferenceStore.getString(KEY_KNOWN_ENTRIES, "").set(Json.encodeToString(map))
    }

    @Volatile
    private var cachedDeletes: Map<String, Map<String, SyncItemDelete>>? = null

    private fun deletesMap(): Map<String, Map<String, SyncItemDelete>> {
        cachedDeletes?.let { return it }
        val map = decodeJsonMap<Map<String, SyncItemDelete>>(KEY_DELETES)
        cachedDeletes = map
        return map
    }

    private fun saveDeletesMap(map: Map<String, Map<String, SyncItemDelete>>) {
        cachedDeletes = map
        preferenceStore.getString(KEY_DELETES, "").set(Json.encodeToString(map))
    }

    @Volatile
    private var cachedKnownCategories: Map<String, Map<String, String>>? = null

    private fun knownCategoriesMap(): Map<String, Map<String, String>> {
        cachedKnownCategories?.let { return it }
        val map = decodeJsonMap<Map<String, String>>(KEY_KNOWN_CATEGORIES)
        cachedKnownCategories = map
        return map
    }

    private fun saveKnownCategoriesMap(map: Map<String, Map<String, String>>) {
        cachedKnownCategories = map
        preferenceStore.getString(KEY_KNOWN_CATEGORIES, "").set(Json.encodeToString(map))
    }

    @Volatile
    private var cachedCategoryDeletes: Map<String, Map<String, SyncItemCategoryDelete>>? = null

    private fun categoryDeletesMap(): Map<String, Map<String, SyncItemCategoryDelete>> {
        cachedCategoryDeletes?.let { return it }
        val map = decodeJsonMap<Map<String, SyncItemCategoryDelete>>(KEY_CATEGORY_DELETES)
        cachedCategoryDeletes = map
        return map
    }

    private fun saveCategoryDeletesMap(map: Map<String, Map<String, SyncItemCategoryDelete>>) {
        cachedCategoryDeletes = map
        preferenceStore.getString(KEY_CATEGORY_DELETES, "").set(Json.encodeToString(map))
    }

    private inline fun <reified T> decodeJsonMap(key: String): Map<String, T> {
        val json = preferenceStore.getString(key, "").get()
        if (json.isBlank()) return emptyMap()
        return try {
            Json.decodeFromString<Map<String, T>>(json)
        } catch (_: Exception) {
            emptyMap()
        }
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

    fun refreshPairedDevice(
        publicKey: String,
        deviceName: String? = null,
        deviceType: String? = null,
        address: String? = null,
    ) {
        val devices = getPairedDevices()
        val index = devices.indexOfFirst { it.publicKey == publicKey }
        if (index < 0) return
        val current = devices[index]
        val type = DeviceType.normalize(deviceType).takeIf { it != DeviceType.UNKNOWN } ?: current.deviceType
        val updated = current.copy(
            deviceName = deviceName?.takeIf { it.isNotBlank() } ?: current.deviceName,
            deviceType = type,
            address = address?.takeIf { it.isNotBlank() } ?: current.address,
        )
        if (updated == current) return
        val list = devices.toMutableList()
        list[index] = updated
        savePairedDevices(list)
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
        private const val KEY_KNOWN_ENTRIES = "sync_known_entries"
        private const val KEY_KNOWN_CATEGORIES = "sync_known_categories"
        private const val KEY_DELETES = "sync_deletes"
        private const val KEY_CATEGORY_DELETES = "sync_category_deletes"
        private const val MAX_FIELD_TIMES = 4000
    }
}

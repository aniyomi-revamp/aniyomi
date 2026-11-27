package eu.kanade.tachiyomi.data.sync

interface SyncProvider {
    val id: String
    val name: String
    val isEnabled: Boolean
    suspend fun sync(): SyncResult
    suspend fun syncWith(device: PairedDevice): SyncResult = sync()
}

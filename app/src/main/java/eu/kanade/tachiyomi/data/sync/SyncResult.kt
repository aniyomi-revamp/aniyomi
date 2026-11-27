package eu.kanade.tachiyomi.data.sync

sealed class SyncResult {
    object Success : SyncResult()
    data class Error(val message: String) : SyncResult()
    data class InProgress(val progress: Float) : SyncResult()
}

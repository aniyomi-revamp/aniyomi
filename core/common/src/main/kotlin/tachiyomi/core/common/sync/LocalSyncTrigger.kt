package tachiyomi.core.common.sync

import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow

data class SyncChange(
    val repo: String,
    val id: Long,
    val seen: Boolean = false,
    val bookmark: Boolean = false,
    val position: Boolean = false,
)

object LocalSyncTrigger {
    private val _changes = MutableSharedFlow<SyncChange>(extraBufferCapacity = 64)
    val changes: SharedFlow<SyncChange> = _changes.asSharedFlow()

    @Volatile
    var muted: Boolean = false

    fun notifyChange(change: SyncChange) {
        if (muted || change.id <= 0) return
        _changes.tryEmit(change)
    }
}

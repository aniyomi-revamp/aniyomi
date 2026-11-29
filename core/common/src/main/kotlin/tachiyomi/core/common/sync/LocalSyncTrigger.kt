package tachiyomi.core.common.sync

import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.asSharedFlow

object LocalSyncTrigger {
    private val _changes = MutableSharedFlow<SyncChange>(extraBufferCapacity = 64)
    val changes: SharedFlow<SyncChange> = _changes.asSharedFlow()

    @Volatile
    var muted: Boolean = false

    fun notifyChange(change: SyncChange) {
        if (muted) return
        val valid = when (change) {
            is SyncChange.Items -> change.ids.isNotEmpty() && change.fields.isNotEmpty()
            is SyncChange.Entry -> change.id > 0 && change.fields.isNotEmpty()
            is SyncChange.Categories -> true
        }
        if (!valid) return
        _changes.tryEmit(change)
    }
}

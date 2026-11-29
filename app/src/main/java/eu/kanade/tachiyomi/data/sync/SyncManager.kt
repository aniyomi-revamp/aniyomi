package eu.kanade.tachiyomi.data.sync

import android.content.Context
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableSharedFlow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.SharedFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asSharedFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import tachiyomi.core.common.util.system.logcat
import logcat.LogPriority

class SyncManager(
    private val context: Context,
    val syncPreferences: SyncPreferences,
    private val providers: List<SyncProvider>,
) {

    private val _syncState = MutableStateFlow<SyncState>(SyncState.Idle)
    val syncState: StateFlow<SyncState> = _syncState.asStateFlow()

    private val _pairedDevices = MutableStateFlow(emptyList<PairedDevice>())
    val pairedDevices: StateFlow<List<PairedDevice>> = _pairedDevices.asStateFlow()

    private val _syncEvents = MutableSharedFlow<SyncResult>(extraBufferCapacity = 8)
    val syncEvents: SharedFlow<SyncResult> = _syncEvents.asSharedFlow()

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var syncJob: Job? = null

    fun refreshPairedDevices() {
        _pairedDevices.value = syncPreferences.getPairedDevices()
    }

    fun startSyncWithDevice(device: PairedDevice) {
        if (syncJob?.isActive == true) return
        syncJob = scope.launch {
            _syncState.value = SyncState.Syncing(device.deviceName)
            val result = try {
                runSync(device)
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                logcat(LogPriority.ERROR, e) { "Sync failed with ${device.deviceName}" }
                SyncResult.Error(e.message ?: "Unknown error")
            }
            _syncState.value = if (result is SyncResult.Error) {
                SyncState.Error(result.message)
            } else {
                SyncState.Idle
            }
            _syncEvents.emit(result)
        }
    }

    private suspend fun runSync(device: PairedDevice): SyncResult = withContext(Dispatchers.IO) {
        val enabledProviders = providers.filter { it.isEnabled }
        if (enabledProviders.isEmpty()) {
            return@withContext SyncResult.Error("No sync provider enabled")
        }
        enabledProviders.first().syncWith(device)
    }

    fun startSync() {
        syncJob?.cancel()
        syncJob = scope.launch {
            try {
                _syncState.value = SyncState.Syncing("All devices")
                val enabledProviders = providers.filter { it.isEnabled }
                if (enabledProviders.isEmpty()) {
                    _syncState.value = SyncState.Idle
                    return@launch
                }
                for (provider in enabledProviders) {
                    provider.sync()
                }
                _syncState.value = SyncState.Idle
            } catch (e: Exception) {
                logcat(LogPriority.ERROR, e) { "Bulk sync failed" }
                _syncState.value = SyncState.Idle
            }
        }
    }

    fun cancelSync() {
        syncJob?.cancel()
        _syncState.value = SyncState.Idle
    }

    sealed class SyncState {
        object Idle : SyncState()
        data class Syncing(val deviceName: String) : SyncState()
        data class Error(val message: String) : SyncState()
    }
}

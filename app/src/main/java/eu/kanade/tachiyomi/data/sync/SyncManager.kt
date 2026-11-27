package eu.kanade.tachiyomi.data.sync

import android.content.Context
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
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

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private var syncJob: Job? = null

    fun refreshPairedDevices() {
        _pairedDevices.value = syncPreferences.getPairedDevices()
    }

    suspend fun syncWithDevice(device: PairedDevice): SyncResult {
        return withContext(Dispatchers.IO) {
            _syncState.value = SyncState.Syncing(device.deviceName)
            try {
                val enabledProviders = providers.filter { it.isEnabled }
                if (enabledProviders.isEmpty()) {
                    _syncState.value = SyncState.Idle
                    return@withContext SyncResult.Error("No sync provider enabled")
                }
                val result = enabledProviders.first().syncWith(device)
                _syncState.value = SyncState.Idle
                result
            } catch (e: Exception) {
                logcat(LogPriority.ERROR, e) { "Sync failed with ${device.deviceName}" }
                _syncState.value = SyncState.Error(e.message ?: "Unknown error")
                SyncResult.Error(e.message ?: "Unknown error")
            }
        }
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

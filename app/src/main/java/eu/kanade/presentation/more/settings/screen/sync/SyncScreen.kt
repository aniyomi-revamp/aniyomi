package eu.kanade.presentation.more.settings.screen.sync

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.items
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.filled.Delete
import androidx.compose.material.icons.filled.MoreVert
import androidx.compose.material.icons.filled.Sync
import androidx.compose.material.icons.outlined.Computer
import androidx.compose.material.icons.outlined.DeviceUnknown
import androidx.compose.material.icons.outlined.Dns
import androidx.compose.material.icons.outlined.Smartphone
import androidx.compose.material.icons.outlined.Tablet
import androidx.compose.material.icons.outlined.Wifi
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.DropdownMenu
import androidx.compose.material3.DropdownMenuItem
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.LaunchedEffect
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.platform.LocalContext
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.unit.dp
import cafe.adriel.voyager.navigator.LocalNavigator
import cafe.adriel.voyager.navigator.currentOrThrow
import eu.kanade.presentation.components.AppBar
import eu.kanade.presentation.util.Screen
import eu.kanade.tachiyomi.data.sync.ConnectResult
import eu.kanade.tachiyomi.data.sync.DeviceType
import eu.kanade.tachiyomi.data.sync.DiscoveredDevice
import eu.kanade.tachiyomi.data.sync.LocalNetworkSyncProvider
import eu.kanade.tachiyomi.data.sync.PairedDevice
import eu.kanade.tachiyomi.data.sync.SyncManager
import eu.kanade.tachiyomi.data.sync.SyncResult
import eu.kanade.tachiyomi.util.system.toast
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import tachiyomi.i18n.MR
import tachiyomi.presentation.core.components.material.Scaffold
import tachiyomi.presentation.core.i18n.stringResource
import uy.kohesive.injekt.Injekt
import uy.kohesive.injekt.api.get

class SyncScreen : Screen() {

    @Composable
    override fun Content() {
        val context = LocalContext.current
        val navigator = LocalNavigator.currentOrThrow
        val scope = rememberCoroutineScope()
        val syncManager = remember { Injekt.get<SyncManager>() }
        val localProvider = remember { Injekt.get<LocalNetworkSyncProvider>() }

        val syncState by syncManager.syncState.collectAsState()
        val pairedDevices by syncManager.pairedDevices.collectAsState()
        val discoveredDevices by localProvider.discoveredDevices.collectAsState()
        val pairingRevision by localProvider.pairingRevision.collectAsState()

        val incomingPairing by localProvider.incomingPairing.collectAsState()
        val outgoingPairing by localProvider.outgoingPairing.collectAsState()

        var localAddresses by remember { mutableStateOf(emptyList<String>()) }
        var pairingJob by remember { mutableStateOf<Job?>(null) }
        var menuExpanded by remember { mutableStateOf(false) }
        var addressDialogVisible by remember { mutableStateOf(false) }
        var addressInput by remember { mutableStateOf("") }
        var passwordPrompt by remember { mutableStateOf<ConnectResult.PasswordRequired?>(null) }
        var passwordInput by remember { mutableStateOf("") }
        var waitingPrompt by remember { mutableStateOf<ConnectResult.Waiting?>(null) }
        var addingDevice by remember { mutableStateOf(false) }
        val deviceAddedFormat = stringResource(MR.strings.sync_device_added)
        val invalidAddress = stringResource(MR.strings.sync_invalid_address)
        val serverConnected = stringResource(MR.strings.sync_server_connected)

        LaunchedEffect(Unit) {
            syncManager.refreshPairedDevices()
            localProvider.requestSync()
            localAddresses = withContext(Dispatchers.IO) { localProvider.localAddresses() }
        }

        LaunchedEffect(pairingRevision) {
            syncManager.refreshPairedDevices()
        }

        LaunchedEffect(waitingPrompt) {
            val waiting = waitingPrompt ?: return@LaunchedEffect
            val result = localProvider.awaitValidation(waiting)
            if (waitingPrompt?.session != waiting.session) return@LaunchedEffect
            waitingPrompt = null
            when (result) {
                is ConnectResult.Connected -> {
                    context.toast(serverConnected)
                    syncManager.refreshPairedDevices()
                }
                else -> context.toast(MR.strings.sync_pairing_failed)
            }
        }

        Scaffold(
            topBar = {
                AppBar(
                    title = stringResource(MR.strings.label_sync),
                    navigateUp = navigator::pop,
                    actions = {
                        IconButton(onClick = { menuExpanded = true }) {
                            Icon(
                                imageVector = Icons.Default.MoreVert,
                                contentDescription = stringResource(MR.strings.sync_more),
                            )
                        }
                        DropdownMenu(
                            expanded = menuExpanded,
                            onDismissRequest = { menuExpanded = false },
                        ) {
                            DropdownMenuItem(
                                text = { Text(stringResource(MR.strings.sync_connect_manual)) },
                                onClick = {
                                    menuExpanded = false
                                    addressInput = ""
                                    addressDialogVisible = true
                                },
                            )
                        }
                    },
                )
            },
        ) { contentPadding ->
            Column(
                modifier = Modifier
                    .padding(contentPadding)
                    .fillMaxSize(),
            ) {
                Card(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(16.dp),
                    colors = CardDefaults.cardColors(
                        containerColor = MaterialTheme.colorScheme.surfaceVariant,
                    ),
                ) {
                    Column(modifier = Modifier.padding(16.dp)) {
                        Text(
                            text = syncManager.syncPreferences.deviceName(),
                            style = MaterialTheme.typography.titleMedium,
                            fontWeight = FontWeight.Bold,
                        )
                        Spacer(modifier = Modifier.height(4.dp))
                        Text(
                            text = stringResource(MR.strings.sync_port, localProvider.actualPort()),
                            style = MaterialTheme.typography.bodyMedium,
                        )
                        localAddresses.forEach { address ->
                            Text(
                                text = address,
                                style = MaterialTheme.typography.bodySmall,
                            )
                        }
                        Text(
                            text = "Fingerprint: ${syncManager.syncPreferences.fingerprint()}",
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurfaceVariant.copy(alpha = 0.7f),
                        )
                    }
                }

                HorizontalDivider()

                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .padding(horizontal = 16.dp, vertical = 8.dp),
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Text(
                            text = stringResource(MR.strings.sync_paired_devices),
                            style = MaterialTheme.typography.titleMedium,
                            fontWeight = FontWeight.Bold,
                        )
                        TextButton(
                            onClick = {
                                syncManager.refreshPairedDevices()
                            },
                        ) {
                            Icon(imageVector = Icons.Default.Sync, contentDescription = null)
                            Text(
                                text = stringResource(MR.strings.action_refresh),
                                modifier = Modifier.padding(start = 4.dp),
                            )
                        }
                    }

                    if (pairedDevices.isEmpty()) {
                        Text(
                            text = stringResource(MR.strings.sync_no_paired_devices),
                            style = MaterialTheme.typography.bodyMedium,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            modifier = Modifier.padding(vertical = 8.dp),
                        )
                    } else {
                        pairedDevices.forEach { device ->
                            PairedDeviceItem(
                                device = device,
                                onSync = {
                                    scope.launch {
                                        when (syncManager.syncWithDevice(device)) {
                                            is SyncResult.Success -> {
                                                context.toast(MR.strings.sync_success)
                                                syncManager.refreshPairedDevices()
                                            }
                                            is SyncResult.Error -> {
                                                context.toast(MR.strings.sync_error)
                                            }
                                            else -> {}
                                        }
                                    }
                                },
                                onUnpair = {
                                    localProvider.unpairDevice(device.publicKey)
                                },
                            )
                        }
                    }
                }

                HorizontalDivider()

                Column(
                    modifier = Modifier
                        .fillMaxWidth()
                        .weight(1f)
                        .padding(horizontal = 16.dp, vertical = 8.dp),
                ) {
                    Row(
                        modifier = Modifier.fillMaxWidth(),
                        horizontalArrangement = Arrangement.SpaceBetween,
                        verticalAlignment = Alignment.CenterVertically,
                    ) {
                        Text(
                            text = stringResource(MR.strings.sync_discovered_devices),
                            style = MaterialTheme.typography.titleMedium,
                            fontWeight = FontWeight.Bold,
                        )
                        TextButton(
                            onClick = {
                                localProvider.startDiscovery()
                            },
                        ) {
                            Icon(imageVector = Icons.Outlined.Wifi, contentDescription = null)
                            Text(
                                text = stringResource(MR.strings.sync_discover_devices),
                                modifier = Modifier.padding(start = 4.dp),
                            )
                        }
                    }

                    val unPairedDiscovered = discoveredDevices.filter { discovered ->
                        pairedDevices.none { it.deviceId == discovered.deviceId }
                    }

                    if (unPairedDiscovered.isEmpty()) {
                        Text(
                            text = stringResource(MR.strings.sync_no_devices_found),
                            style = MaterialTheme.typography.bodyMedium,
                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                            modifier = Modifier.padding(vertical = 8.dp),
                        )
                    } else {
                        LazyColumn(modifier = Modifier.fillMaxWidth()) {
                            items(unPairedDiscovered, key = { it.deviceId }) { device ->
                                DiscoveredDeviceItem(
                                    device = device,
                                    onPair = {
                                        pairingJob?.cancel()
                                        pairingJob = scope.launch {
                                            val result = localProvider.connect("${device.ipAddress}:${device.port}")
                                            when (result) {
                                                is ConnectResult.PasswordRequired -> {
                                                    passwordInput = ""
                                                    passwordPrompt = result
                                                }
                                                is ConnectResult.Connected -> {
                                                    context.toast(serverConnected)
                                                    syncManager.refreshPairedDevices()
                                                }
                                                is ConnectResult.Waiting -> waitingPrompt = result
                                                is ConnectResult.Discovered -> {
                                                    context.toast(String.format(deviceAddedFormat, result.device.deviceName))
                                                }
                                                is ConnectResult.Failure -> context.toast(MR.strings.sync_pairing_failed)
                                            }
                                        }
                                    },
                                )
                            }
                        }
                    }
                }
            }
        }

        incomingPairing?.let { pairing ->
            AlertDialog(
                onDismissRequest = { localProvider.denyIncomingPairing() },
                title = {
                    Text(text = stringResource(MR.strings.sync_pair_with, pairing.deviceName))
                },
                text = {
                    Column {
                        if (pairing.code.isNotBlank()) {
                            Text(
                                text = pairing.code,
                                style = MaterialTheme.typography.headlineMedium,
                                fontWeight = FontWeight.Bold,
                                color = MaterialTheme.colorScheme.primary,
                            )
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                text = stringResource(MR.strings.sync_pair_compare),
                                style = MaterialTheme.typography.bodyMedium,
                            )
                        } else {
                            Text(
                                text = stringResource(MR.strings.sync_pair_compare),
                                style = MaterialTheme.typography.bodyMedium,
                            )
                        }
                    }
                },
                confirmButton = {
                    Button(
                        onClick = {
                            scope.launch {
                                localProvider.approveIncomingPairing()
                                syncManager.refreshPairedDevices()
                            }
                        },
                    ) {
                        Text(text = stringResource(MR.strings.action_approve))
                    }
                },
                dismissButton = {
                    TextButton(onClick = { localProvider.denyIncomingPairing() }) {
                        Text(text = stringResource(MR.strings.action_decline))
                    }
                },
            )
        }

        outgoingPairing?.let { pairing ->
            AlertDialog(
                onDismissRequest = {},
                title = {
                    Text(text = stringResource(MR.strings.sync_pair_with, pairing.deviceName))
                },
                text = {
                    Column {
                        Text(
                            text = pairing.code,
                            style = MaterialTheme.typography.headlineMedium,
                            fontWeight = FontWeight.Bold,
                            color = MaterialTheme.colorScheme.primary,
                        )
                        Spacer(modifier = Modifier.height(8.dp))
                        Text(
                            text = stringResource(MR.strings.sync_pair_waiting),
                            style = MaterialTheme.typography.bodyMedium,
                        )
                    }
                },
                confirmButton = {},
                dismissButton = {
                    TextButton(
                        onClick = {
                            localProvider.cancelOutgoingPairing()
                            pairingJob?.cancel()
                            pairingJob = null
                        },
                    ) {
                        Text(text = stringResource(MR.strings.action_cancel))
                    }
                },
            )
        }

        if (addressDialogVisible) {
            AlertDialog(
                onDismissRequest = { if (!addingDevice) addressDialogVisible = false },
                title = { Text(text = stringResource(MR.strings.sync_connect_manual)) },
                text = {
                    OutlinedTextField(
                        value = addressInput,
                        onValueChange = { addressInput = it },
                        singleLine = true,
                        label = { Text(text = stringResource(MR.strings.sync_address)) },
                        placeholder = { Text(text = "https://sync.example.com") },
                    )
                },
                confirmButton = {
                    TextButton(
                        enabled = addressInput.isNotBlank() && !addingDevice,
                        onClick = {
                            addingDevice = true
                            scope.launch {
                                val result = localProvider.connect(addressInput)
                                addingDevice = false
                                addressDialogVisible = false
                                when (result) {
                                    is ConnectResult.Discovered -> {
                                        context.toast(String.format(deviceAddedFormat, result.device.deviceName))
                                    }
                                    is ConnectResult.Connected -> {
                                        context.toast(serverConnected)
                                        syncManager.refreshPairedDevices()
                                    }
                                    is ConnectResult.PasswordRequired -> {
                                        passwordInput = ""
                                        passwordPrompt = result
                                    }
                                    is ConnectResult.Waiting -> waitingPrompt = result
                                    is ConnectResult.Failure -> context.toast(invalidAddress)
                                }
                            }
                        },
                    ) {
                        Text(text = stringResource(MR.strings.action_ok))
                    }
                },
                dismissButton = {
                    TextButton(onClick = { addressDialogVisible = false }) {
                        Text(text = stringResource(MR.strings.action_cancel))
                    }
                },
            )
        }

        passwordPrompt?.let { prompt ->
            AlertDialog(
                onDismissRequest = { if (!addingDevice) passwordPrompt = null },
                title = { Text(text = stringResource(MR.strings.sync_server_password, prompt.deviceName)) },
                text = {
                    Column {
                        OutlinedTextField(
                            value = passwordInput,
                            onValueChange = { passwordInput = it },
                            singleLine = true,
                            isError = prompt.wrong,
                            label = { Text(text = stringResource(MR.strings.sync_server_password_label)) },
                        )
                        if (prompt.wrong) {
                            Spacer(modifier = Modifier.height(8.dp))
                            Text(
                                text = stringResource(MR.strings.sync_wrong_password),
                                style = MaterialTheme.typography.bodySmall,
                                color = MaterialTheme.colorScheme.error,
                            )
                        }
                    }
                },
                confirmButton = {
                    TextButton(
                        enabled = passwordInput.isNotBlank() && !addingDevice,
                        onClick = {
                            addingDevice = true
                            scope.launch {
                                when (val result = localProvider.connect(prompt.address, passwordInput)) {
                                    is ConnectResult.Connected -> {
                                        addingDevice = false
                                        passwordPrompt = null
                                        context.toast(serverConnected)
                                        syncManager.refreshPairedDevices()
                                    }
                                    is ConnectResult.PasswordRequired -> {
                                        addingDevice = false
                                        passwordPrompt = result
                                    }
                                    is ConnectResult.Waiting -> {
                                        addingDevice = false
                                        passwordPrompt = null
                                        waitingPrompt = result
                                    }
                                    else -> {
                                        addingDevice = false
                                        passwordPrompt = null
                                        context.toast(invalidAddress)
                                    }
                                }
                            }
                        },
                    ) {
                        Text(text = stringResource(MR.strings.action_ok))
                    }
                },
                dismissButton = {
                    TextButton(onClick = { passwordPrompt = null }) {
                        Text(text = stringResource(MR.strings.action_cancel))
                    }
                },
            )
        }

        waitingPrompt?.let { waiting ->
            AlertDialog(
                onDismissRequest = { waitingPrompt = null },
                title = { Text(text = stringResource(MR.strings.sync_server_validation, waiting.deviceName)) },
                text = { Text(text = stringResource(MR.strings.sync_server_validation_wait)) },
                confirmButton = {},
                dismissButton = {
                    TextButton(onClick = { waitingPrompt = null }) {
                        Text(text = stringResource(MR.strings.action_cancel))
                    }
                },
            )
        }
    }
}

@Composable
private fun DeviceTypeIcon(type: String, tint: androidx.compose.ui.graphics.Color) {
    Icon(
        imageVector = deviceTypeIcon(type),
        contentDescription = null,
        tint = tint,
    )
}

private fun deviceTypeIcon(type: String): androidx.compose.ui.graphics.vector.ImageVector {
    return when (DeviceType.normalize(type)) {
        DeviceType.DESKTOP -> Icons.Outlined.Computer
        DeviceType.SERVER -> Icons.Outlined.Dns
        DeviceType.TABLET -> Icons.Outlined.Tablet
        DeviceType.PHONE -> Icons.Outlined.Smartphone
        else -> Icons.Outlined.DeviceUnknown
    }
}

@Composable
private fun PairedDeviceItem(
    device: PairedDevice,
    onSync: () -> Unit,
    onUnpair: () -> Unit,
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .padding(vertical = 6.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        DeviceTypeIcon(
            type = device.deviceType,
            tint = MaterialTheme.colorScheme.primary,
        )

        Column(
            modifier = Modifier
                .weight(1f)
                .padding(start = 12.dp),
        ) {
            Text(
                text = device.deviceName,
                style = MaterialTheme.typography.bodyLarge,
                fontWeight = FontWeight.Medium,
            )
            Text(
                text = if (device.lastSynced > 0) {
                    stringResource(
                        MR.strings.sync_last_synced,
                        java.text.DateFormat.getDateTimeInstance().format(java.util.Date(device.lastSynced)),
                    )
                } else {
                    stringResource(MR.strings.sync_never_synced)
                },
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }

        Row(verticalAlignment = Alignment.CenterVertically) {
            IconButton(onClick = onSync) {
                Icon(imageVector = Icons.Default.Sync, contentDescription = null)
            }
            IconButton(onClick = onUnpair) {
                Icon(imageVector = Icons.Default.Delete, contentDescription = null)
            }
        }
    }
}

@Composable
private fun DiscoveredDeviceItem(
    device: DiscoveredDevice,
    onPair: () -> Unit,
) {
    Row(
        modifier = Modifier
            .fillMaxWidth()
            .padding(vertical = 6.dp),
        verticalAlignment = Alignment.CenterVertically,
    ) {
        DeviceTypeIcon(
            type = device.deviceType,
            tint = MaterialTheme.colorScheme.secondary,
        )

        Column(
            modifier = Modifier
                .weight(1f)
                .padding(start = 12.dp),
        ) {
            Text(
                text = device.deviceName,
                style = MaterialTheme.typography.bodyLarge,
                fontWeight = FontWeight.Medium,
            )
            Text(
                text = "Key: ${device.fingerprint} • ${device.ipAddress}:${device.port}",
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
            )
        }

        Button(onClick = onPair) {
            Text(text = stringResource(MR.strings.action_pair))
        }
    }
}
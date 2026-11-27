package eu.kanade.tachiyomi.data.sync

sealed interface NetworkDevice {
    val publicKey: String
    val deviceName: String
    val ipAddress: String
    val port: Int

    val fingerprint: String
        get() = SyncCrypto.calculateFingerprint(publicKey)

    val deviceId: String
        get() = fingerprint
}

data class DiscoveredDevice(
    override val publicKey: String,
    override val deviceName: String,
    override val ipAddress: String,
    override val port: Int,
    val deviceType: String = DeviceType.UNKNOWN,
    val secure: Boolean = false,
) : NetworkDevice

data class ConnectedDevice(
    override val publicKey: String,
    override val deviceName: String,
    override val ipAddress: String,
    override val port: Int,
    val syncToken: String,
    val lastSynced: Long = 0,
) : NetworkDevice

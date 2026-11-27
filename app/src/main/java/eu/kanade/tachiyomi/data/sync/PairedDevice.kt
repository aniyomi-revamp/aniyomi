package eu.kanade.tachiyomi.data.sync

import kotlinx.serialization.Serializable

@Serializable
data class PairedDevice(
    val publicKey: String,
    val deviceName: String,
    val deviceType: String = DeviceType.UNKNOWN,
    val lastSynced: Long = 0,
    val address: String? = null,
) {
    val fingerprint: String
        get() = SyncCrypto.calculateFingerprint(publicKey)

    val deviceId: String
        get() = fingerprint
}

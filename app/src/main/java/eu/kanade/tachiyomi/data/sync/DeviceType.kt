package eu.kanade.tachiyomi.data.sync

object DeviceType {
    const val DESKTOP = "desktop"
    const val SERVER = "server"
    const val TABLET = "tablet"
    const val PHONE = "phone"
    const val UNKNOWN = "unknown"

    fun normalize(raw: String?): String {
        val value = raw?.trim()?.lowercase() ?: return UNKNOWN
        return when (value) {
            DESKTOP, SERVER, TABLET, PHONE -> value
            else -> UNKNOWN
        }
    }
}

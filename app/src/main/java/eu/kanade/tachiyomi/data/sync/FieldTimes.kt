package eu.kanade.tachiyomi.data.sync

import kotlinx.serialization.Serializable

@Serializable
data class FieldTimes(
    val times: Map<String, Long> = emptyMap(),
) {
    operator fun get(field: String): Long = times[field] ?: 0

    val newest: Long
        get() = times.values.maxOrNull() ?: 0

    fun marked(fields: Collection<String>, at: Long): FieldTimes {
        if (fields.isEmpty()) return this
        return FieldTimes(times + fields.associateWith { at })
    }

    fun merged(latest: Map<String, Long>): FieldTimes {
        val changed = latest.filter { (field, at) -> at > get(field) }
        if (changed.isEmpty()) return this
        return FieldTimes(times + changed)
    }
}

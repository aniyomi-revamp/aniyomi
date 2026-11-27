package eu.kanade.tachiyomi.data.sync.models

import eu.kanade.tachiyomi.data.sync.FieldTimes

interface FieldTimesStore {
    fun fieldTimes(key: String): FieldTimes

    fun mergeFieldTimes(key: String, times: Map<String, Long>)

    fun mergeFieldTimes(entries: Map<String, Map<String, Long>>)
}

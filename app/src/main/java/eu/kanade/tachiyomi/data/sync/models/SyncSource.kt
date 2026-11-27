package eu.kanade.tachiyomi.data.sync.models

interface SyncSource {
    val repo: String

    val kind: String

    fun timesKey(itemId: Long): String = "$kind:$itemId"

    suspend fun load(): List<SyncItemState>

    suspend fun loadByIds(entryIds: Set<Long>): List<SyncItemState>

    suspend fun apply(items: List<SyncItemState>)

    suspend fun categories(): List<SyncCategory>

    suspend fun applyCategories(categories: List<SyncCategory>)

    suspend fun entryIdOf(itemId: Long): Long?

    suspend fun entryIdOfRef(ref: SyncEntryRef): Long?
}

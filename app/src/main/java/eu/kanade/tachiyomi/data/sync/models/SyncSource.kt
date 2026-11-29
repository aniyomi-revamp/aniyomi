package eu.kanade.tachiyomi.data.sync.models

interface SyncSource {
    val repo: String

    val kind: String
    fun entryFieldTimesKey(entryId: Long): String = "entry:$entryId"

    suspend fun readEntries(): List<SyncItemUpdate>

    suspend fun readEntries(entryIds: Set<Long>): List<SyncItemUpdate>

    fun itemFieldTimesKey(itemId: Long): String = "$kind:$itemId"

    suspend fun readItems(itemIds: Set<Long>): List<SyncItemUpdate>

    suspend fun applyItems(items: List<SyncItemUpdate>)

    suspend fun applyDeletes(deletes: List<SyncItemDelete>)

    suspend fun readCategories(): List<SyncCategory>

    suspend fun applyCategories(categories: List<SyncCategory>)

    suspend fun applyCategoryDeletes(deletes: List<SyncItemCategoryDelete>)

    companion object {
        const val ITEM_KIND = "item"
        const val ENTRY_KIND = "entry"
    }
}

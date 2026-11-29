package eu.kanade.tachiyomi.data.sync.models

abstract class EntrySyncSource(
    protected val timesStore: FieldTimesStore,
) : SyncSource {
    protected abstract suspend fun queryFavorites(): List<Long>

    protected abstract suspend fun queryEntry(entryId: Long): SyncItemUpdate?

    protected abstract suspend fun queryEntryItems(entryId: Long): List<SyncItemUpdate>

    protected abstract suspend fun deleteFavorite(entryId: Long)

    protected abstract suspend fun resolveEntryId(ref: SyncEntryRef): Long?

    override suspend fun readEntries(): List<SyncItemUpdate> {
        return queryFavorites().flatMap { entryId -> queryEntryItems(entryId) }
    }

    override suspend fun readEntries(entryIds: Set<Long>): List<SyncItemUpdate> {
        return entryIds.mapNotNull { entryId -> queryEntry(entryId) }
    }

    protected abstract suspend fun queryItem(itemId: Long): SyncItemUpdate?

    protected abstract suspend fun writeEntryItems(entryId: Long, items: List<SyncItemUpdate>): Map<String, Map<String, Long>>

    override suspend fun readItems(itemIds: Set<Long>): List<SyncItemUpdate> {
        return itemIds.mapNotNull { itemId -> queryItem(itemId) }
    }

    override suspend fun applyItems(items: List<SyncItemUpdate>) {
        val times = LinkedHashMap<String, Map<String, Long>>()
        items.groupBy { it.ref.entryKey }.values.forEach { group ->
            val entryId = resolveEntryId(group.first().ref.entry) ?: return@forEach
            val local = queryEntryItems(entryId).associateBy { it.itemKey }
            val merged = group.map { remote ->
                val current = local[remote.itemKey]
                if (current == null) remote else remote.merged(current)
            }
            times += writeEntryItems(entryId, merged)
        }
        timesStore.mergeFieldTimes(times)
    }

    override suspend fun applyDeletes(deletes: List<SyncItemDelete>) {
        deletes.forEach { delete ->
            val entryId = resolveEntryId(delete.ref) ?: return@forEach
            deleteFavorite(entryId)
        }
    }

    protected abstract suspend fun queryCategories(): List<SyncCategory>

    protected abstract suspend fun insertCategory(category: SyncCategory)

    protected abstract suspend fun deleteCategory(name: String)

    override suspend fun readCategories(): List<SyncCategory> = queryCategories()

    override suspend fun applyCategories(categories: List<SyncCategory>) {
        val existing = queryCategories().map { it.name }.toHashSet()
        categories.filterNot { it.name in existing }.forEach { insertCategory(it) }
    }

    override suspend fun applyCategoryDeletes(deletes: List<SyncItemCategoryDelete>) {
        deletes.forEach { delete -> deleteCategory(delete.name) }
    }
}

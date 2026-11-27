package eu.kanade.tachiyomi.data.sync.models

abstract class EntrySyncSource(
    protected val timesStore: FieldTimesStore,
) : SyncSource {

    protected abstract suspend fun favoriteIds(): List<Long>

    protected abstract suspend fun entryState(entryId: Long): Pair<SyncEntryRef, List<SyncItemState>>?

    abstract override suspend fun entryIdOfRef(ref: SyncEntryRef): Long?

    protected abstract suspend fun write(entryId: Long, items: List<SyncItemState>): Map<String, Map<String, Long>>

    protected abstract suspend fun readCategories(): List<SyncCategory>

    protected abstract suspend fun insertCategory(category: SyncCategory)

    override suspend fun load(): List<SyncItemState> {
        return favoriteIds().flatMap { entryId ->
            entryState(entryId)?.second.orEmpty()
        }
    }

    override suspend fun loadByIds(entryIds: Set<Long>): List<SyncItemState> {
        return entryIds.flatMap { entryId ->
            entryState(entryId)?.second.orEmpty()
        }
    }

    override suspend fun apply(items: List<SyncItemState>) {
        val times = LinkedHashMap<String, Map<String, Long>>()
        items.groupBy { it.entry.key }.values.forEach { group ->
            val ref = group.first().entry
            val entryId = entryIdOfRef(ref) ?: return@forEach
            val local = entryState(entryId)?.second.orEmpty().associateBy { it.url }
            val merged = group.map { remote ->
                val current = local[remote.url]
                if (current == null) remote else remote.merged(current)
            }
            times += write(entryId, merged)
        }
        timesStore.mergeFieldTimes(times)
    }

    override suspend fun categories(): List<SyncCategory> = readCategories()

    override suspend fun applyCategories(categories: List<SyncCategory>) {
        val existing = readCategories().map { it.name }.toHashSet()
        categories.filterNot { it.name in existing }.forEach { insertCategory(it) }
    }
}

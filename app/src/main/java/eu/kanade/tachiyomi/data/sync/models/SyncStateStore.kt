package eu.kanade.tachiyomi.data.sync.models

interface SyncStateStore {
    fun knownEntries(repo: String): Map<String, SyncEntryRef>

    fun saveKnownEntries(repo: String, entries: Map<String, SyncEntryRef>)

    fun knownCategories(repo: String): Map<String, String>

    fun saveKnownCategories(repo: String, categories: Map<String, String>)

    fun deletes(repo: String): Map<String, SyncItemDelete>

    fun saveDeletes(repo: String, deletes: Map<String, SyncItemDelete>)

    fun addDelete(repo: String, delete: SyncItemDelete)

    fun removeDelete(repo: String, key: String)

    fun categoryDeletes(repo: String): Map<String, SyncItemCategoryDelete>

    fun saveCategoryDeletes(repo: String, deletes: Map<String, SyncItemCategoryDelete>)

    fun addCategoryDelete(repo: String, delete: SyncItemCategoryDelete)

    fun pruneDeletes(now: Long, ttlMs: Long)
}

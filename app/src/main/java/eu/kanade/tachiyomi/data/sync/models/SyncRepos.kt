package eu.kanade.tachiyomi.data.sync.models

data class EntryState(
    val ref: SyncEntryRef,
    val items: Map<String, SyncItemUpdate>,
    val hash: Long,
    val time: Long,
) {
    companion object {
        fun hashOf(items: Collection<SyncItemUpdate>): Long {
            return SyncHash.fold(items.sortedBy { it.itemKey }.map { it.hash })
        }
    }
}

class RepoState(
    val name: String,
    val kind: String,
) {
    val entries = LinkedHashMap<String, EntryState>()
    val categories = LinkedHashMap<String, SyncCategory>()
    val deletes = LinkedHashMap<String, SyncItemDelete>()
    val categoryDeletes = LinkedHashMap<String, SyncItemCategoryDelete>()

    fun entry(key: String): EntryState? = entries[key]

    fun applyItems(items: List<SyncItemUpdate>): Map<String, List<SyncItemUpdate>> {
        val touched = LinkedHashMap<String, MutableList<SyncItemUpdate>>()
        val now = System.currentTimeMillis()
        for (remote in items) {
            val key = remote.ref.entryKey.toString()
            if (key in deletes) continue
            val current = entries[key]
            val mergedItems = current?.items.orEmpty().toMutableMap()
            val local = mergedItems[remote.itemKey]
            val merged = if (local == null) remote else remote.merged(local)
            mergedItems[merged.itemKey] = merged
            entries[key] = EntryState(
                ref = current?.ref ?: remote.ref.entry,
                items = mergedItems,
                hash = EntryState.hashOf(mergedItems.values),
                time = now,
            )
            touched.getOrPut(key) { mutableListOf() }.add(merged)
        }
        return touched
    }

    fun applyCategories(categories: List<SyncCategory>): List<SyncCategory> {
        val added = mutableListOf<SyncCategory>()
        for (category in categories) {
            if (SyncHash.text(category.name).toString() in categoryDeletes) continue
            if (!this.categories.containsKey(category.name)) {
                this.categories[category.name] = category
                added.add(category)
            }
        }
        return added
    }

    fun addDelete(delete: SyncItemDelete) {
        val key = delete.ref.key.toString()
        val existing = deletes[key]
        if (existing == null || delete.time > existing.time) {
            deletes[key] = delete
        }
        entries.remove(key)
    }

    fun addCategoryDelete(delete: SyncItemCategoryDelete) {
        val key = SyncHash.text(delete.name).toString()
        val existing = categoryDeletes[key]
        if (existing == null || delete.time > existing.time) {
            categoryDeletes[key] = delete
        }
        categories.remove(delete.name)
    }

    fun manifest(): RepoManifest {
        val entryHashes = entries.entries
            .sortedBy { it.key }
            .associate { it.key to EntryManifest(hash = it.value.hash) }
        val categoryHashes = categories
            .keys
            .map { SyncHash.text(it).toString() to SyncHash.text(it) }
            .sortedBy { it.first }
            .toMap(LinkedHashMap())
        val sortedDeletes = deletes.entries
            .sortedBy { it.key }
            .associate { it.key to it.value.time }
        val sortedCategoryDeletes = categoryDeletes.entries
            .sortedBy { it.key }
            .associate { it.key to it.value.time }
        return RepoManifest(
            hash = SyncHash.of(
                SyncHash.fold(entryHashes.values.map { it.hash }),
                SyncHash.fold(categoryHashes.values),
                SyncHash.fold(sortedDeletes.map { SyncHash.of(it.key, it.value) }),
                SyncHash.fold(sortedCategoryDeletes.map { SyncHash.of(it.key, it.value) }),
            ),
            entries = ManifestGroup(active = entryHashes, deleted = sortedDeletes),
            categories = ManifestGroup(active = categoryHashes, deleted = sortedCategoryDeletes),
        )
    }

    fun entryManifest(key: String): EntryManifest? {
        val entry = entries[key] ?: return null
        return EntryManifest(
            hash = entry.hash,
            items = entry.items.entries
                .sortedBy { it.key }
                .associate { it.key to it.value.hash },
        )
    }

    fun entryItems(key: String): List<SyncItemUpdate> {
        return entries[key]?.items?.entries?.sortedBy { it.key }?.map { it.value }.orEmpty()
    }

    fun allCategories(): List<SyncCategory> = categories.values.sortedBy { it.name }

    fun deletesFor(keys: Set<String>? = null): List<SyncItemDelete> {
        return deletes.entries
            .filter { keys == null || it.key in keys }
            .map { it.value }
            .sortedBy { it.ref.key }
    }

    fun categoryDeletesFor(keys: Set<String>? = null): List<SyncItemCategoryDelete> {
        return categoryDeletes.entries
            .filter { keys == null || it.key in keys }
            .map { it.value }
            .sortedBy { SyncHash.text(it.name) }
    }
}

class SyncRoot(
    private val repos: Map<String, RepoState> = emptyMap(),
) {

    val root: Long = rootOf(repoManifests(repos))

    fun repoManifest(name: String): RepoManifest? = repos[name]?.manifest()

    fun entryManifest(name: String, key: String): EntryManifest? = repos[name]?.entryManifest(key)

    fun dataFor(name: String, entryKey: String, cursor: Long, limit: Int): SyncRequest {
        val repo = repos[name]
        val now = System.currentTimeMillis()
        if (repo == null) {
            return SyncRequest(root = root, data = emptyList(), cursor = 0, ended = true)
        }
        val items = mutableListOf<SyncItem>()
        repo.deletes[entryKey]?.let { items += SyncItemDelete.of(name, repo.kind, it.time, it.payload) }
        repo.entryItems(entryKey).forEach { items += SyncItemUpdate.of(name, it.kind, now, it.payload) }
        return page(items, cursor, limit)
    }

    fun categoryData(name: String, cursor: Long, limit: Int): SyncRequest {
        val repo = repos[name] ?: return SyncRequest(root = root, data = emptyList(), cursor = 0, ended = true)
        val now = System.currentTimeMillis()
        val items = mutableListOf<SyncItem>()
        repo.allCategories().forEach { items += SyncItemCategory.of(name, now, it) }
        repo.categoryDeletesFor().forEach { items += SyncItemCategoryDelete.of(name, it.time, it.name) }
        return page(items, cursor, limit)
    }

    private fun page(items: List<SyncItem>, cursor: Long, limit: Int): SyncRequest {
        val size = limit.coerceIn(1, MAX_PAGE_ITEMS)
        val from = cursor.coerceIn(0L, items.size.toLong()).toInt()
        val to = minOf(from + size, items.size)
        return SyncRequest(
            root = root,
            data = items.subList(from, to),
            cursor = to.toLong(),
            ended = to >= items.size,
        )
    }

    companion object {
        suspend fun load(sources: List<SyncSource>, state: SyncStateStore? = null): SyncRoot {
            val repos = LinkedHashMap<String, RepoState>()
            state?.pruneDeletes(System.currentTimeMillis(), DELETE_TTL_MS)
            sources.forEach { source ->
                val repo = RepoState(source.repo, source.kind)
                source.readEntries().forEach { repo.applyItems(listOf(it)) }
                source.readCategories().forEach { repo.applyCategories(listOf(it)) }
                if (state != null) {
                    state.deletes(source.repo).values.forEach { repo.addDelete(it) }
                    state.categoryDeletes(source.repo).values.forEach { repo.addCategoryDelete(it) }
                    val now = System.currentTimeMillis()
                    val current = repo.entries.mapValues { it.value.ref }
                    val known = state.knownEntries(source.repo)
                    (known.keys - current.keys).forEach { key ->
                        known[key]?.let { ref ->
                            repo.addDelete(
                                SyncItemDelete.of(source.repo, source.kind, now, SyncDeletePayload(ref)),
                            )
                        }
                    }
                    val currentCategories = repo.categories.keys
                        .associate { SyncHash.text(it).toString() to it }
                    val knownCategories = state.knownCategories(source.repo)
                    (knownCategories.keys - currentCategories.keys).forEach { key ->
                        knownCategories[key]?.let { name ->
                            repo.addCategoryDelete(SyncItemCategoryDelete.of(source.repo, now, name))
                        }
                    }
                    state.saveKnownEntries(source.repo, current)
                    state.saveDeletes(source.repo, repo.deletes)
                    state.saveKnownCategories(source.repo, currentCategories)
                    state.saveCategoryDeletes(source.repo, repo.categoryDeletes)
                }
                repos[source.repo] = repo
            }
            return SyncRoot(repos)
        }

        private fun repoManifests(repos: Map<String, RepoState>): Map<String, RepoManifest> {
            val manifests = LinkedHashMap<String, RepoManifest>()
            repos.forEach { (name, repo) ->
                val repoManifest = repo.manifest()
                if (!repoManifest.isEmpty) manifests[name] = repoManifest
            }
            return manifests
        }

        private fun rootOf(manifests: Map<String, RepoManifest>): Long {
            val parts = manifests.keys.sorted().map { SyncHash.of(it, manifests.getValue(it).hash) }
            return SyncHash.fold(parts)
        }

        const val MAX_PAGE_ITEMS = 200
        const val DELETE_TTL_MS = 30L * 24 * 60 * 60 * 1000
    }
}

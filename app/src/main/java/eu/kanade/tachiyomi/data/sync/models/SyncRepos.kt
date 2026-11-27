package eu.kanade.tachiyomi.data.sync.models

data class EntryState(
    val ref: SyncEntryRef,
    val items: Map<String, SyncItemState>,
    val hash: Long,
    val time: Long,
) {
    companion object {
        fun hashOf(items: Collection<SyncItemState>): Long {
            return SyncHash.fold(items.sortedBy { it.number }.map { it.hash })
        }
    }
}

class RepoState(
    val name: String,
    val kind: String,
) {
    val entries = LinkedHashMap<String, EntryState>()
    val categories = LinkedHashMap<String, SyncCategory>()
    val tombstones = mutableListOf<Long>()

    fun entry(key: String): EntryState? = entries[key]

    fun applyItems(items: List<SyncItemState>): Map<String, List<SyncItemState>> {
        val touched = LinkedHashMap<String, MutableList<SyncItemState>>()
        val now = System.currentTimeMillis()
        for (remote in items) {
            val key = remote.entry.key.toString()
            val current = entries[key]
            val mergedItems = current?.items.orEmpty().toMutableMap()
            val local = mergedItems[remote.url]
            val merged = if (local == null) remote else remote.merged(local)
            mergedItems[merged.url] = merged
            entries[key] = EntryState(
                ref = current?.ref ?: remote.entry,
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
            if (!this.categories.containsKey(category.name)) {
                this.categories[category.name] = category
                added.add(category)
            }
        }
        return added
    }

    fun manifest(): RepoManifest {
        val entryHashes = entries
            .entries
            .sortedBy { it.key }
            .associate { it.key to it.value.hash }
        val categoryHashes = categories
            .keys
            .sorted()
            .associate { SyncHash.text(it).toString() to SyncHash.text(it) }
        return RepoManifest(
            hash = SyncHash.of(
                SyncHash.fold(entryHashes.values),
                SyncHash.fold(categoryHashes.values),
                SyncHash.fold(tombstones.sorted()),
            ),
            entries = entryHashes,
            categories = categoryHashes,
            tombstones = tombstones,
        )
    }

    fun entriesFor(keys: Iterable<String>): List<EntryState> = keys.mapNotNull { entries[it] }

    fun allCategories(): List<SyncCategory> = categories.values.toList()
}

class SyncRoot(
    val repos: Map<String, RepoState> = emptyMap(),
) {

    val manifest: SyncManifest = buildManifest(repos)

    fun deltaFor(remote: SyncManifest): SyncRequest {
        val data = mutableListOf<SyncItem>()
        repos.forEach { (name, repo) ->
            val remoteRepo = remote.repos[name]
            val keys = repo.entries.keys + (remoteRepo?.entries?.keys ?: emptyKeys())
            val differing = keys.filterTo(mutableSetOf()) {
                repo.entry(it)?.hash != remoteRepo?.entries?.get(it)
            }
            data += entriesToItems(name, repo, differing)
        }
        return SyncRequest(root = manifest.root, data = data)
    }

    fun subset(request: SyncRequest): SyncRequest {
        val keys = mutableMapOf<String, MutableSet<String>>()
        request.data.forEach { item ->
            val state = item.state ?: return@forEach
            keys.getOrPut(item.repo) { mutableSetOf() }.add(state.entry.key.toString())
        }
        val data = mutableListOf<SyncItem>()
        repos.forEach { (name, repo) ->
            data += entriesToItems(name, repo, keys[name].orEmpty())
        }
        data += categoryItems()
        return SyncRequest(root = manifest.root, data = data)
    }

    fun fullRequest(): SyncRequest {
        val data = mutableListOf<SyncItem>()
        repos.forEach { (name, repo) ->
            data += entriesToItems(name, repo, repo.entries.keys)
        }
        data += categoryItems()
        return SyncRequest(root = manifest.root, data = data)
    }

    private fun entriesToItems(name: String, repo: RepoState, keys: Iterable<String>): List<SyncItem> {
        val now = System.currentTimeMillis()
        val data = mutableListOf<SyncItem>()
        repo.entriesFor(keys).forEach { entry ->
            entry.items.values.forEach { item ->
                data += SyncItem(name, repo.kind, now, item.hash, item)
            }
        }
        return data
    }

    private fun categoryItems(): List<SyncItem> {
        val now = System.currentTimeMillis()
        val data = mutableListOf<SyncItem>()
        repos.forEach { (name, repo) ->
            repo.allCategories().forEach { category ->
                data += SyncItem(name, "category", now, SyncHash.text(category.name), category)
            }
        }
        return data
    }

    companion object {
        suspend fun load(sources: List<SyncSource>): SyncRoot {
            val repos = LinkedHashMap<String, RepoState>()
            sources.forEach { source ->
                val repo = RepoState(source.repo, source.kind)
                source.load().forEach { repo.applyItems(listOf(it)) }
                source.categories().forEach { repo.applyCategories(listOf(it)) }
                repos[source.repo] = repo
            }
            return SyncRoot(repos)
        }

        suspend fun payloadFor(repoName: String, source: SyncSource, entryIds: Set<Long>): SyncRequest {
            val now = System.currentTimeMillis()
            val data = source.loadByIds(entryIds).map { state ->
                SyncItem(repoName, source.kind, now, state.hash, state)
            }
            return SyncRequest(root = 0, data = data)
        }

        private fun buildManifest(repos: Map<String, RepoState>): SyncManifest {
            val manifests = LinkedHashMap<String, RepoManifest>()
            repos.forEach { (name, repo) ->
                val repoManifest = repo.manifest()
                if (!repoManifest.isEmpty) manifests[name] = repoManifest
            }
            val parts = manifests.keys.sorted().map { SyncHash.of(it, manifests.getValue(it).hash) }
            return SyncManifest(root = SyncHash.fold(parts), repos = manifests)
        }

        private fun emptyKeys(): Set<String> = emptySet()
    }
}

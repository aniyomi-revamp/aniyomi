package eu.kanade.tachiyomi.data.sync.models


import logcat.LogPriority
import tachiyomi.core.common.util.system.logcat
import tachiyomi.domain.category.anime.repository.AnimeCategoryRepository
import tachiyomi.domain.category.model.Category
import tachiyomi.domain.entries.anime.model.Anime
import tachiyomi.domain.entries.anime.model.AnimeUpdate
import tachiyomi.domain.entries.anime.repository.AnimeRepository
import tachiyomi.domain.items.episode.model.Episode
import tachiyomi.domain.items.episode.model.EpisodeUpdate
import tachiyomi.domain.items.episode.repository.EpisodeRepository

class AnimeSyncSource(
    private val animeRepository: AnimeRepository,
    private val episodeRepository: EpisodeRepository,
    private val categoryRepository: AnimeCategoryRepository,
    timesStore: FieldTimesStore,
) : EntrySyncSource(timesStore) {

    companion object {
        const val RepoName = "anime"
        const val KindName = SyncSource.ITEM_KIND
        const val EntryKindName = SyncSource.ENTRY_KIND
    }

    override val repo: String = RepoName
    override val kind: String = KindName

    override suspend fun queryFavorites(): List<Long> {
        return animeRepository.getAnimeFavorites().map { it.id }
    }

    override suspend fun queryEntry(entryId: Long): SyncItemUpdate? {
        val anime = runCatching { animeRepository.getAnimeById(entryId) }.getOrNull() ?: return null
        val now = System.currentTimeMillis()
        val ref = SyncItemRef.entry(anime.source, anime.url)
        val entryTimes = timesStore.fieldTimes(entryFieldTimesKey(entryId))
        val categoryNames = runCatching { categoryRepository.getCategoriesByAnimeId(anime.id) }
            .getOrDefault(emptyList())
            .map { it.name }
            .filter { it.isNotEmpty() }
            .sorted()
        return SyncItemUpdate.of(
            repo = RepoName,
            kind = EntryKindName,
            time = now,
            payload = SyncItemPayload.of(
                ref = ref,
                fields = listOf(
                    SyncField.flag(SyncFields.FAVORITE, anime.favorite, entryTimes[SyncFields.FAVORITE]),
                    SyncField.text(SyncFields.TITLE, anime.title, entryTimes[SyncFields.TITLE]),
                    SyncField.text(SyncFields.IMAGE, anime.thumbnailUrl.orEmpty(), entryTimes[SyncFields.IMAGE]),
                    SyncField.text(SyncFields.ARTIST, anime.artist.orEmpty(), entryTimes[SyncFields.ARTIST]),
                    SyncField.text(SyncFields.AUTHOR, anime.author.orEmpty(), entryTimes[SyncFields.AUTHOR]),
                    SyncField.names(SyncFields.CATEGORIES, categoryNames, entryTimes[SyncFields.CATEGORIES]),
                ),
            ),
        )
    }

    override suspend fun queryEntryItems(entryId: Long): List<SyncItemUpdate> {
        val anime = runCatching { animeRepository.getAnimeById(entryId) }.getOrNull() ?: return emptyList()
        val items = episodeRepository.getEpisodeByAnimeId(anime.id).mapNotNull { episode ->
            episodeItem(anime, episode)
        }
        return listOfNotNull(queryEntry(entryId)) + items
    }

    override suspend fun queryItem(itemId: Long): SyncItemUpdate? {
        val episode = runCatching { episodeRepository.getEpisodeById(itemId) }.getOrNull() ?: return null
        val anime = runCatching { animeRepository.getAnimeById(episode.animeId) }.getOrNull() ?: return null
        return episodeItem(anime, episode)
    }

    private fun episodeItem(anime: Anime, episode: Episode): SyncItemUpdate? {
        val now = System.currentTimeMillis()
        val times = timesStore.fieldTimes(itemFieldTimesKey(episode.id))
        return SyncItemUpdate.of(
            repo = RepoName,
            kind = KindName,
            time = now,
            payload = SyncItemPayload.of(
                ref = SyncItemRef.item(anime.source, anime.url, episode.url),
                fields = listOf(
                    SyncField.flag(SyncFields.SEEN, episode.seen, times[SyncFields.SEEN]),
                    SyncField.flag(SyncFields.BOOKMARK, episode.bookmark, times[SyncFields.BOOKMARK]),
                    SyncField.flag(SyncFields.FILLER, episode.fillermark, times[SyncFields.FILLER]),
                    SyncField.count(SyncFields.TOTAL, episode.totalSeconds),
                    SyncField.text(SyncFields.NAME, episode.name, times[SyncFields.NAME]),
                    SyncField.text(SyncFields.NUMBER, episode.episodeNumber.toString()),
                    SyncField.count(SyncFields.ORDER, episode.sourceOrder),
                    SyncField.count(SyncFields.UPLOAD, episode.dateUpload),
                    SyncField.text(SyncFields.SCANLATOR, episode.scanlator.orEmpty()),
                ),
            ),
        ).takeIf { it.isTracked || times.newest > 0 }
    }

    protected override suspend fun resolveEntryId(ref: SyncEntryRef): Long? {
        return runCatching { animeRepository.getAnimeByUrlAndSourceId(ref.entryUrl, ref.source) }.getOrNull()?.id
    }

    override suspend fun deleteFavorite(entryId: Long) {
        animeRepository.updateAnime(AnimeUpdate(id = entryId, favorite = false))
    }

    override suspend fun writeEntryItems(entryId: Long, items: List<SyncItemUpdate>): Map<String, Map<String, Long>> {
        val episodes = episodeRepository.getEpisodeByAnimeId(entryId).associateBy { it.url }.toMutableMap()
        val times = LinkedHashMap<String, Map<String, Long>>()
        items.firstOrNull { it.kind == EntryKindName }?.let { entry ->
            entry.fieldTimes().takeIf { it.isNotEmpty() }?.let { times[entryFieldTimesKey(entryId)] = it }
            writeEntry(entryId, entry)
        }
        val remoteItems = items.filterNot { it.kind == EntryKindName }
        createMissingEpisodes(entryId, remoteItems, episodes)
        val updates = remoteItems.mapNotNull { state ->
            val episode = episodes[state.ref.itemUrl] ?: return@mapNotNull null
            state.fieldTimes().takeIf { it.isNotEmpty() }?.let { times[itemFieldTimesKey(episode.id)] = it }
            val seen = state.flag(SyncFields.SEEN)
            val bookmark = state.flag(SyncFields.BOOKMARK)
            val filler = state.flag(SyncFields.FILLER)
            val total = state.value(SyncFields.TOTAL)
            val name = state.text(SyncFields.NAME)
            val upload = state.value(SyncFields.UPLOAD).takeIf { it > 0 }
            val scanlator = state.text(SyncFields.SCANLATOR).takeIf { it.isNotEmpty() }
            if (
                seen == episode.seen &&
                bookmark == episode.bookmark &&
                filler == episode.fillermark &&
                total == episode.totalSeconds &&
                (name.isEmpty() || name == episode.name) &&
                (upload == null || upload == episode.dateUpload) &&
                (scanlator == null || scanlator == episode.scanlator)
            ) {
                return@mapNotNull null
            }
            EpisodeUpdate(
                id = episode.id,
                seen = seen,
                bookmark = bookmark,
                fillermark = filler,
                totalSeconds = total,
                name = name.takeIf { it.isNotEmpty() && it != episode.name },
                dateUpload = upload?.takeIf { it != episode.dateUpload },
                scanlator = scanlator?.takeIf { it != episode.scanlator },
            )
        }
        if (updates.isNotEmpty()) {
            episodeRepository.updateAllEpisodes(updates)
        }
        return times
    }

    private suspend fun createMissingEpisodes(
        entryId: Long,
        items: List<SyncItemUpdate>,
        episodes: MutableMap<String, Episode>,
    ) {
        val toCreate = items.filter { state ->
            state.ref.itemUrl !in episodes && state.text(SyncFields.NAME).isNotEmpty()
        }
        if (toCreate.isEmpty()) return
        val missing = toCreate.map { state ->
            Episode.create().copy(
                animeId = entryId,
                url = state.ref.itemUrl,
                name = state.text(SyncFields.NAME),
                episodeNumber = state.number() ?: -1.0,
                seen = state.flag(SyncFields.SEEN),
                bookmark = state.flag(SyncFields.BOOKMARK),
                fillermark = state.flag(SyncFields.FILLER),
                totalSeconds = state.value(SyncFields.TOTAL),
                dateUpload = state.value(SyncFields.UPLOAD).takeIf { it > 0 } ?: -1,
                scanlator = state.text(SyncFields.SCANLATOR).takeIf { it.isNotEmpty() },
                sourceOrder = state.order,
                dateFetch = System.currentTimeMillis(),
            )
        }
        episodeRepository.addAllEpisodes(missing).forEach { episodes[it.url] = it }
        logcat(LogPriority.INFO) { "Added ${missing.size} episode(s) to entry $entryId from sync" }
    }

    private fun SyncItemUpdate.number(): Double? {
        return text(SyncFields.NUMBER).toDoubleOrNull()?.takeIf { it > 0 }
    }

    private suspend fun writeEntry(entryId: Long, entry: SyncItemUpdate) {
        val anime = runCatching { animeRepository.getAnimeById(entryId) }.getOrNull() ?: return
        val update = AnimeUpdate(
            id = entryId,
            favorite = true.takeIf { entry.flag(SyncFields.FAVORITE) && !anime.favorite },
            title = entry.text(SyncFields.TITLE).takeIf { it.isNotEmpty() && it != anime.title },
            thumbnailUrl = entry.text(SyncFields.IMAGE).takeIf { it.isNotEmpty() && it != anime.thumbnailUrl },
            artist = entry.text(SyncFields.ARTIST).takeIf { it.isNotEmpty() && it != anime.artist },
            author = entry.text(SyncFields.AUTHOR).takeIf { it.isNotEmpty() && it != anime.author },
        )
        if (update != AnimeUpdate(id = entryId)) {
            animeRepository.updateAnime(update)
        }
        writeEntryCategories(entryId, entry.names(SyncFields.CATEGORIES), entry.time(SyncFields.CATEGORIES))
    }

    private suspend fun writeEntryCategories(entryId: Long, wanted: List<String>, time: Long) {
        if (time <= 0) return
        val current = runCatching { categoryRepository.getCategoriesByAnimeId(entryId) }
            .getOrDefault(emptyList())
            .map { it.name }
            .filter { it.isNotEmpty() }
            .sorted()
        val target = wanted.distinct().sorted()
        if (target == current) return
        val ids = runCatching { categoryRepository.getAllAnimeCategories() }
            .getOrDefault(emptyList())
            .filter { it.name in target }
            .map { it.id }
        animeRepository.setAnimeCategories(entryId, ids)
    }

    override suspend fun queryCategories(): List<SyncCategory> {
        return runCatching {
            categoryRepository.getAllAnimeCategories()
                .filterNot { it.isSystemCategory }
                .map { SyncCategory(name = it.name, order = it.order, flags = it.flags) }
        }.getOrDefault(emptyList())
    }

    override suspend fun insertCategory(category: SyncCategory) {
        runCatching {
            categoryRepository.insertAnimeCategory(
                Category(
                    id = 0,
                    name = category.name,
                    order = category.order,
                    flags = category.flags,
                    hidden = false,
                ),
            )
        }
    }

    override suspend fun deleteCategory(name: String) {
        val id = runCatching { categoryRepository.getAllAnimeCategories() }
            .getOrDefault(emptyList())
            .firstOrNull { it.name == name && !it.isSystemCategory }
            ?.id
            ?: return
        categoryRepository.deleteAnimeCategory(id)
    }
}

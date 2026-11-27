package eu.kanade.tachiyomi.data.sync.models


import logcat.LogPriority
import tachiyomi.core.common.util.system.logcat
import tachiyomi.domain.category.anime.repository.AnimeCategoryRepository
import tachiyomi.domain.category.model.Category
import tachiyomi.domain.entries.anime.repository.AnimeRepository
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
        const val KindName = "episode"
    }

    override val repo: String = RepoName
    override val kind: String = KindName

    override suspend fun favoriteIds(): List<Long> {
        return animeRepository.getAnimeFavorites().map { it.id }
    }

    override suspend fun entryState(entryId: Long): Pair<SyncEntryRef, List<SyncItemState>>? {
        val anime = runCatching { animeRepository.getAnimeById(entryId) }.getOrNull() ?: return null
        val ref = SyncEntryRef(source = anime.source, url = anime.url, title = anime.title)
        val items = episodeRepository.getEpisodeByAnimeId(anime.id).mapNotNull { episode ->
            val times = timesStore.fieldTimes(timesKey(episode.id))
            SyncItemState(
                entry = ref,
                url = episode.url,
                number = episode.episodeNumber,
                flags = mapOf(
                    SyncFields.SEEN to episode.seen,
                    SyncFields.BOOKMARK to episode.bookmark,
                ),
                values = mapOf(
                    SyncFields.POSITION to episode.lastSecondSeen,
                    SyncFields.TOTAL to episode.totalSeconds,
                ),
                times = mapOf(
                    SyncFields.SEEN to times[SyncFields.SEEN],
                    SyncFields.BOOKMARK to times[SyncFields.BOOKMARK],
                    SyncFields.POSITION to times[SyncFields.POSITION],
                ),
            ).takeIf { it.isTracked || times.newest > 0 }
        }
        return ref to items
    }

    override suspend fun entryIdOfRef(ref: SyncEntryRef): Long? {
        return runCatching { animeRepository.getAnimeByUrlAndSourceId(ref.url, ref.source) }.getOrNull()?.id
    }

    override suspend fun write(entryId: Long, items: List<SyncItemState>): Map<String, Map<String, Long>> {
        val episodes = episodeRepository.getEpisodeByAnimeId(entryId).associateBy { it.url }
        val times = LinkedHashMap<String, Map<String, Long>>()
        val updates = items.mapNotNull { state ->
            val episode = episodes[state.url] ?: return@mapNotNull null
            times[timesKey(episode.id)] = state.times
            val seen = state.flag(SyncFields.SEEN)
            val bookmark = state.flag(SyncFields.BOOKMARK)
            val position = state.value(SyncFields.POSITION)
            val total = state.value(SyncFields.TOTAL)
            if (
                seen == episode.seen &&
                bookmark == episode.bookmark &&
                position == episode.lastSecondSeen &&
                total == episode.totalSeconds
            ) {
                return@mapNotNull null
            }
            EpisodeUpdate(
                id = episode.id,
                seen = seen,
                bookmark = bookmark,
                lastSecondSeen = position,
                totalSeconds = total,
            )
        }
        if (updates.isNotEmpty()) {
            episodeRepository.updateAllEpisodes(updates)
        }
        return times
    }

    override suspend fun readCategories(): List<SyncCategory> {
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

    override suspend fun entryIdOf(itemId: Long): Long? {
        return runCatching { episodeRepository.getEpisodeById(itemId) }.getOrNull()?.animeId
    }
}

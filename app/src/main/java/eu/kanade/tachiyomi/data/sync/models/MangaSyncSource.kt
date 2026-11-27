package eu.kanade.tachiyomi.data.sync.models

import tachiyomi.domain.category.manga.repository.MangaCategoryRepository
import tachiyomi.domain.category.model.Category
import tachiyomi.domain.entries.manga.repository.MangaRepository
import tachiyomi.domain.items.chapter.model.ChapterUpdate
import tachiyomi.domain.items.chapter.repository.ChapterRepository

class MangaSyncSource(
    private val mangaRepository: MangaRepository,
    private val chapterRepository: ChapterRepository,
    private val categoryRepository: MangaCategoryRepository,
    timesStore: FieldTimesStore,
) : EntrySyncSource(timesStore) {

    companion object {
        const val RepoName = "manga"
        const val KindName = "chapter"
    }

    override val repo: String = RepoName
    override val kind: String = KindName

    override suspend fun favoriteIds(): List<Long> {
        return mangaRepository.getMangaFavorites().map { it.id }
    }

    override suspend fun entryState(entryId: Long): Pair<SyncEntryRef, List<SyncItemState>>? {
        val manga = runCatching { mangaRepository.getMangaById(entryId) }.getOrNull() ?: return null
        val ref = SyncEntryRef(source = manga.source, url = manga.url, title = manga.title)
        val items = chapterRepository.getChapterByMangaId(manga.id).mapNotNull { chapter ->
            val times = timesStore.fieldTimes(timesKey(chapter.id))
            SyncItemState(
                entry = ref,
                url = chapter.url,
                number = chapter.chapterNumber,
                flags = mapOf(
                    SyncFields.SEEN to chapter.read,
                    SyncFields.BOOKMARK to chapter.bookmark,
                ),
                values = mapOf(
                    SyncFields.POSITION to chapter.lastPageRead,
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
        return runCatching { mangaRepository.getMangaByUrlAndSourceId(ref.url, ref.source) }.getOrNull()?.id
    }

    override suspend fun write(entryId: Long, items: List<SyncItemState>): Map<String, Map<String, Long>> {
        val chapters = chapterRepository.getChapterByMangaId(entryId).associateBy { it.url }
        val times = LinkedHashMap<String, Map<String, Long>>()
        val updates = items.mapNotNull { state ->
            val chapter = chapters[state.url] ?: return@mapNotNull null
            times[timesKey(chapter.id)] = state.times
            val read = state.flag(SyncFields.SEEN)
            val bookmark = state.flag(SyncFields.BOOKMARK)
            val page = state.value(SyncFields.POSITION)
            if (read == chapter.read && bookmark == chapter.bookmark && page == chapter.lastPageRead) {
                return@mapNotNull null
            }
            ChapterUpdate(
                id = chapter.id,
                read = read,
                bookmark = bookmark,
                lastPageRead = page,
            )
        }
        if (updates.isNotEmpty()) {
            chapterRepository.updateAllChapters(updates)
        }
        return times
    }

    override suspend fun readCategories(): List<SyncCategory> {
        return runCatching {
            categoryRepository.getAllMangaCategories()
                .filterNot { it.isSystemCategory }
                .map { SyncCategory(name = it.name, order = it.order, flags = it.flags) }
        }.getOrDefault(emptyList())
    }

    override suspend fun insertCategory(category: SyncCategory) {
        runCatching {
            categoryRepository.insertMangaCategory(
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
        return runCatching { chapterRepository.getChapterById(itemId) }.getOrNull()?.mangaId
    }
}

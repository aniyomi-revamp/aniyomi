package eu.kanade.tachiyomi.data.sync.models

import logcat.LogPriority
import tachiyomi.core.common.util.system.logcat
import tachiyomi.domain.category.manga.repository.MangaCategoryRepository
import tachiyomi.domain.category.model.Category
import tachiyomi.domain.entries.manga.model.Manga
import tachiyomi.domain.entries.manga.model.MangaUpdate
import tachiyomi.domain.entries.manga.repository.MangaRepository
import tachiyomi.domain.items.chapter.model.Chapter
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
        const val KindName = SyncSource.ITEM_KIND
        const val EntryKindName = SyncSource.ENTRY_KIND
    }

    override val repo: String = RepoName
    override val kind: String = KindName

    override suspend fun queryFavorites(): List<Long> {
        return mangaRepository.getMangaFavorites().map { it.id }
    }

    override suspend fun queryEntry(entryId: Long): SyncItemUpdate? {
        val manga = runCatching { mangaRepository.getMangaById(entryId) }.getOrNull() ?: return null
        val now = System.currentTimeMillis()
        val ref = SyncItemRef.entry(manga.source, manga.url)
        val entryTimes = timesStore.fieldTimes(entryFieldTimesKey(entryId))
        val categoryNames = runCatching { categoryRepository.getCategoriesByMangaId(manga.id) }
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
                    SyncField.flag(SyncFields.FAVORITE, manga.favorite, entryTimes[SyncFields.FAVORITE]),
                    SyncField.text(SyncFields.TITLE, manga.title, entryTimes[SyncFields.TITLE]),
                    SyncField.text(SyncFields.IMAGE, manga.thumbnailUrl.orEmpty(), entryTimes[SyncFields.IMAGE]),
                    SyncField.text(SyncFields.ARTIST, manga.artist.orEmpty(), entryTimes[SyncFields.ARTIST]),
                    SyncField.text(SyncFields.AUTHOR, manga.author.orEmpty(), entryTimes[SyncFields.AUTHOR]),
                    SyncField.names(SyncFields.CATEGORIES, categoryNames, entryTimes[SyncFields.CATEGORIES]),
                ),
            ),
        )
    }

    override suspend fun queryEntryItems(entryId: Long): List<SyncItemUpdate> {
        val manga = runCatching { mangaRepository.getMangaById(entryId) }.getOrNull() ?: return emptyList()
        val items = chapterRepository.getChapterByMangaId(manga.id).mapNotNull { chapter ->
            chapterItem(manga, chapter)
        }
        return listOfNotNull(queryEntry(entryId)) + items
    }

    override suspend fun queryItem(itemId: Long): SyncItemUpdate? {
        val chapter = runCatching { chapterRepository.getChapterById(itemId) }.getOrNull() ?: return null
        val manga = runCatching { mangaRepository.getMangaById(chapter.mangaId) }.getOrNull() ?: return null
        return chapterItem(manga, chapter)
    }

    private fun chapterItem(manga: Manga, chapter: Chapter): SyncItemUpdate? {
        val now = System.currentTimeMillis()
        val times = timesStore.fieldTimes(itemFieldTimesKey(chapter.id))
        return SyncItemUpdate.of(
            repo = RepoName,
            kind = KindName,
            time = now,
            payload = SyncItemPayload.of(
                ref = SyncItemRef.item(manga.source, manga.url, chapter.url),
                fields = listOf(
                    SyncField.flag(SyncFields.SEEN, chapter.read, times[SyncFields.SEEN]),
                    SyncField.flag(SyncFields.BOOKMARK, chapter.bookmark, times[SyncFields.BOOKMARK]),
                    SyncField.text(SyncFields.NAME, chapter.name, times[SyncFields.NAME]),
                    SyncField.text(SyncFields.NUMBER, chapter.chapterNumber.toString()),
                    SyncField.count(SyncFields.ORDER, chapter.sourceOrder),
                    SyncField.count(SyncFields.UPLOAD, chapter.dateUpload),
                    SyncField.text(SyncFields.SCANLATOR, chapter.scanlator.orEmpty()),
                ),
            ),
        ).takeIf { it.isTracked || times.newest > 0 }
    }

    protected override suspend fun resolveEntryId(ref: SyncEntryRef): Long? {
        return runCatching { mangaRepository.getMangaByUrlAndSourceId(ref.entryUrl, ref.source) }.getOrNull()?.id
    }

    override suspend fun deleteFavorite(entryId: Long) {
        mangaRepository.updateManga(MangaUpdate(id = entryId, favorite = false))
    }

    override suspend fun writeEntryItems(entryId: Long, items: List<SyncItemUpdate>): Map<String, Map<String, Long>> {
        val chapters = chapterRepository.getChapterByMangaId(entryId).associateBy { it.url }.toMutableMap()
        val times = LinkedHashMap<String, Map<String, Long>>()
        items.firstOrNull { it.kind == EntryKindName }?.let { entry ->
            entry.fieldTimes().takeIf { it.isNotEmpty() }?.let { times[entryFieldTimesKey(entryId)] = it }
            writeEntry(entryId, entry)
        }
        val remoteItems = items.filterNot { it.kind == EntryKindName }
        createMissingChapters(entryId, remoteItems, chapters)
        val updates = remoteItems.mapNotNull { state ->
            val chapter = chapters[state.ref.itemUrl] ?: return@mapNotNull null
            state.fieldTimes().takeIf { it.isNotEmpty() }?.let { times[itemFieldTimesKey(chapter.id)] = it }
            val read = state.flag(SyncFields.SEEN)
            val bookmark = state.flag(SyncFields.BOOKMARK)
            val name = state.text(SyncFields.NAME)
            val upload = state.value(SyncFields.UPLOAD).takeIf { it > 0 }
            val scanlator = state.text(SyncFields.SCANLATOR).takeIf { it.isNotEmpty() }
            if (
                read == chapter.read &&
                bookmark == chapter.bookmark &&
                (name.isEmpty() || name == chapter.name) &&
                (upload == null || upload == chapter.dateUpload) &&
                (scanlator == null || scanlator == chapter.scanlator)
            ) {
                return@mapNotNull null
            }
            ChapterUpdate(
                id = chapter.id,
                read = read,
                bookmark = bookmark,
                name = name.takeIf { it.isNotEmpty() && it != chapter.name },
                dateUpload = upload?.takeIf { it != chapter.dateUpload },
                scanlator = scanlator?.takeIf { it != chapter.scanlator },
            )
        }
        if (updates.isNotEmpty()) {
            chapterRepository.updateAllChapters(updates)
        }
        return times
    }

    private suspend fun createMissingChapters(
        entryId: Long,
        items: List<SyncItemUpdate>,
        chapters: MutableMap<String, Chapter>,
    ) {
        val toCreate = items.filter { state ->
            state.ref.itemUrl !in chapters && state.text(SyncFields.NAME).isNotEmpty()
        }
        if (toCreate.isEmpty()) return
        val missing = toCreate.map { state ->
            Chapter.create().copy(
                mangaId = entryId,
                url = state.ref.itemUrl,
                name = state.text(SyncFields.NAME),
                chapterNumber = state.number() ?: -1.0,
                read = state.flag(SyncFields.SEEN),
                bookmark = state.flag(SyncFields.BOOKMARK),
                dateUpload = state.value(SyncFields.UPLOAD).takeIf { it > 0 } ?: -1,
                scanlator = state.text(SyncFields.SCANLATOR).takeIf { it.isNotEmpty() },
                sourceOrder = state.order,
                dateFetch = System.currentTimeMillis(),
            )
        }
        chapterRepository.addAllChapters(missing).forEach { chapters[it.url] = it }
        logcat(LogPriority.INFO) { "Added ${missing.size} chapter(s) to entry $entryId from sync" }
    }

    private fun SyncItemUpdate.number(): Double? {
        return text(SyncFields.NUMBER).toDoubleOrNull()?.takeIf { it > 0 }
    }

    private suspend fun writeEntry(entryId: Long, entry: SyncItemUpdate) {
        val manga = runCatching { mangaRepository.getMangaById(entryId) }.getOrNull() ?: return
        val update = MangaUpdate(
            id = entryId,
            favorite = true.takeIf { entry.flag(SyncFields.FAVORITE) && !manga.favorite },
            title = entry.text(SyncFields.TITLE).takeIf { it.isNotEmpty() && it != manga.title },
            thumbnailUrl = entry.text(SyncFields.IMAGE).takeIf { it.isNotEmpty() && it != manga.thumbnailUrl },
            artist = entry.text(SyncFields.ARTIST).takeIf { it.isNotEmpty() && it != manga.artist },
            author = entry.text(SyncFields.AUTHOR).takeIf { it.isNotEmpty() && it != manga.author },
        )
        if (update != MangaUpdate(id = entryId)) {
            mangaRepository.updateManga(update)
        }
        writeEntryCategories(entryId, entry.names(SyncFields.CATEGORIES), entry.time(SyncFields.CATEGORIES))
    }

    private suspend fun writeEntryCategories(entryId: Long, wanted: List<String>, time: Long) {
        if (time <= 0) return
        val current = runCatching { categoryRepository.getCategoriesByMangaId(entryId) }
            .getOrDefault(emptyList())
            .map { it.name }
            .filter { it.isNotEmpty() }
            .sorted()
        val target = wanted.distinct().sorted()
        if (target == current) return
        val ids = runCatching { categoryRepository.getAllMangaCategories() }
            .getOrDefault(emptyList())
            .filter { it.name in target }
            .map { it.id }
        mangaRepository.setMangaCategories(entryId, ids)
    }

    override suspend fun queryCategories(): List<SyncCategory> {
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

    override suspend fun deleteCategory(name: String) {
        val id = runCatching { categoryRepository.getAllMangaCategories() }
            .getOrDefault(emptyList())
            .firstOrNull { it.name == name && !it.isSystemCategory }
            ?.id
            ?: return
        categoryRepository.deleteMangaCategory(id)
    }
}

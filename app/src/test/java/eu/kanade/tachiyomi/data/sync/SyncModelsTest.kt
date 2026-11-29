package eu.kanade.tachiyomi.data.sync

import eu.kanade.tachiyomi.data.sync.models.RepoState
import eu.kanade.tachiyomi.data.sync.models.SyncCategory
import eu.kanade.tachiyomi.data.sync.models.SyncDeletePayload
import eu.kanade.tachiyomi.data.sync.models.SyncEntryRef
import eu.kanade.tachiyomi.data.sync.models.SyncField
import eu.kanade.tachiyomi.data.sync.models.SyncFields
import eu.kanade.tachiyomi.data.sync.models.SyncHash
import eu.kanade.tachiyomi.data.sync.models.SyncItemCategory
import eu.kanade.tachiyomi.data.sync.models.SyncItemCategoryDelete
import eu.kanade.tachiyomi.data.sync.models.SyncItemDelete
import eu.kanade.tachiyomi.data.sync.models.SyncItemPayload
import eu.kanade.tachiyomi.data.sync.models.SyncItemRef
import eu.kanade.tachiyomi.data.sync.models.SyncItemUpdate
import eu.kanade.tachiyomi.data.sync.models.SyncRoot
import eu.kanade.tachiyomi.data.sync.models.SyncValue
import eu.kanade.tachiyomi.data.sync.models.SyncRequest
import kotlinx.serialization.encodeToString
import kotlinx.serialization.json.Json
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test

class SyncModelsTest {

    private val json = Json { ignoreUnknownKeys = true }

    private val ref = SyncItemRef(source = 42L, entryUrl = "/anime/one-piece", itemUrl = "/anime/one-piece/1")

    private val fields = listOf(
        SyncField.flag(SyncFields.SEEN, true, 1000L),
        SyncField.count(SyncFields.POSITION, 120L, 1000L),
    )

    private fun update(fields: List<SyncField> = this.fields) =
        SyncItemUpdate.of("anime", "episode", 1L, SyncItemPayload.of(ref, fields))

    private fun delete(entry: SyncEntryRef = SyncEntryRef(42L, "/anime/naruto")) = SyncItemDelete.of(
        "anime",
        "episode",
        5L,
        SyncDeletePayload(entry),
    )

    private fun category(name: String = "En cours") = SyncItemCategory.of("anime", 1L, SyncCategory(name))

    private fun categoryDelete(name: String = "En cours") = SyncItemCategoryDelete.of("anime", 5L, name)

    @Test
    fun `every item starts with its type discriminator`() {
        val request = SyncRequest(
            root = 7L,
            ended = true,
            data = listOf(
                update(),
                category(),
                delete(),
                categoryDelete(),
            ),
        )

        val encoded = json.encodeToString(request)

        assertEquals(4, countOccurrences(encoded, "\"type\":"))
        assertEquals(2, countOccurrences(encoded, "\"type\":\"update\""))
        assertEquals(2, countOccurrences(encoded, "\"type\":\"delete\""))
        assertTrue(encoded.indexOf("\"type\":\"update\"") < encoded.indexOf("\"repo\""))
        assertFalse(encoded.contains("\"type\":\"category\""))

        val deleteIndex = encoded.indexOf("\"type\":\"delete\"")
        assertTrue(encoded.indexOf("\"payload\":", deleteIndex) > deleteIndex)
    }

    @Test
    fun `payload round trip keeps the four kinds apart`() {
        val request = SyncRequest(
            root = 7L,
            ended = true,
            data = listOf(
                update(),
                category(),
                delete(),
                categoryDelete(),
            ),
        )

        val decoded = json.decodeFromString<SyncRequest>(json.encodeToString(request)).data

        val decodedUpdate = decoded[0] as SyncItemUpdate
        assertEquals(true, decodedUpdate.flag(SyncFields.SEEN))
        assertEquals(120L, decodedUpdate.value(SyncFields.POSITION))
        assertEquals("En cours", (decoded[1] as SyncItemCategory).name)
        assertEquals("/anime/naruto", (decoded[2] as SyncItemDelete).ref.entryUrl)
        assertEquals("En cours", (decoded[3] as SyncItemCategoryDelete).name)
    }

    @Test
    fun `item hash ignores field order`() {
        assertEquals(
            update().hash,
            update(fields.reversed()).hash,
        )
    }

    @Test
    fun `newer field wins and equal timestamps keep the greatest value`() {
        val local = update(
            listOf(
                SyncField.flag(SyncFields.SEEN, false, 10L),
                SyncField.count(SyncFields.POSITION, 80L, 10L),
            ),
        )

        val newer = update(
            listOf(
                SyncField.flag(SyncFields.SEEN, true, 20L),
                SyncField.count(SyncFields.POSITION, 40L, 20L),
            ),
        ).merged(local)
        assertTrue(newer.flag(SyncFields.SEEN))
        assertEquals(40L, newer.value(SyncFields.POSITION))

        val stale = update(
            listOf(
                SyncField.flag(SyncFields.SEEN, true, 5L),
                SyncField.count(SyncFields.POSITION, 30L, 5L),
            ),
        ).merged(local)
        assertFalse(stale.flag(SyncFields.SEEN))
        assertEquals(80L, stale.value(SyncFields.POSITION))

        val tie = update(
            listOf(
                SyncField.flag(SyncFields.SEEN, true, 10L),
                SyncField.count(SyncFields.POSITION, 40L, 10L),
            ),
        ).merged(local)
        assertTrue(tie.flag(SyncFields.SEEN))
        assertEquals(80L, tie.value(SyncFields.POSITION))
    }

    @Test
    fun `delete removes the entry and blocks it from coming back`() {
        val repo = RepoState("anime", "episode")
        repo.applyItems(listOf(update()))
        assertEquals(1, repo.entries.size)

        repo.addDelete(delete(ref.entry))

        assertEquals(0, repo.entries.size)
        assertEquals(1, repo.deletes.size)

        repo.applyItems(listOf(update()))
        assertEquals(0, repo.entries.size)
    }

    @Test
    fun `category delete removes the category and blocks it from coming back`() {
        val repo = RepoState("anime", "episode")
        repo.applyCategories(listOf(SyncCategory("En cours")))
        assertEquals(1, repo.categories.size)

        repo.addCategoryDelete(categoryDelete())

        assertEquals(0, repo.categories.size)
        assertEquals(1, repo.categoryDeletes.size)

        repo.applyCategories(listOf(SyncCategory("En cours")))
        assertEquals(0, repo.categories.size)
    }

    @Test
    fun `category delete travels as an update-free delete item`() {
        val encoded = json.encodeToString(SyncRequest(root = 1L, ended = true, data = listOf(categoryDelete("Terminé"))))

        assertTrue(encoded.contains("\"type\":\"delete\""))
        assertTrue(encoded.contains("\"kind\":\"category\""))
        assertTrue(encoded.contains("\"name\":\"Terminé\""))
        assertFalse(encoded.contains("\"ref\""))

        val decoded = json.decodeFromString<SyncRequest>(encoded).data.single() as SyncItemCategoryDelete
        assertEquals("Terminé", decoded.name)
        assertEquals(SyncHash.text("Terminé"), decoded.hash)
    }

    @Test
    fun `level 2 manifest exposes item hashes but level 1 does not`() {
        val repo = RepoState("anime", "episode")
        repo.applyItems(listOf(update()))
        val key = ref.entryKey.toString()

        val level1 = repo.manifest()
        val level2 = repo.entryManifest(key)!!

        assertEquals(level1.entries.active.getValue(key).hash, level2.hash)
        assertFalse(level1.isEmpty)
        assertTrue(level2.items.isNotEmpty())

        val items = level2.items
        assertFalse(items.containsKey(ref.itemUrl))
        assertEquals(ref.key, items.keys.first())
        assertEquals(update().hash, items.values.first())
    }

    @Test
    fun `data pages carry a cursor and signal the last page with ended`() {
        val repo = RepoState("anime", "episode")
        val extra = ref.copy(itemUrl = "/anime/one-piece/2")
        repo.applyItems(listOf(update(), updateSecond(extra)))
        val key = ref.entryKey.toString()
        val root = SyncRoot(mapOf("anime" to repo))

        val first = root.dataFor("anime", key, cursor = 0, limit = 1)
        assertEquals(1, first.data.size)
        assertEquals(1L, first.cursor)
        assertFalse(first.ended)

        val second = root.dataFor("anime", key, cursor = first.cursor, limit = 1)
        assertEquals(1, second.data.size)
        assertEquals(2L, second.cursor)
        assertTrue(second.ended)
    }

    @Test
    fun `data pages start with the delete tombstone when the entry is deleted`() {
        val repo = RepoState("anime", "episode")
        repo.applyItems(listOf(update()))
        repo.addDelete(delete(ref.entry))
        val root = SyncRoot(mapOf("anime" to repo))

        val page = root.dataFor("anime", ref.entryKey.toString(), cursor = 0, limit = 10)

        assertEquals(1, page.data.size)
        assertTrue(page.data.single() is SyncItemDelete)
        assertTrue(page.ended)
    }

    @Test
    fun `text field keeps its type even when it looks numeric`() {
        val entry = SyncItemUpdate.of(
            "anime",
            "entry",
            1L,
            SyncItemPayload.of(
                ref.copy(itemUrl = ""),
                listOf(
                    SyncField.text(SyncFields.TITLE, "1999"),
                    SyncField.flag(SyncFields.FAVORITE, true),
                ),
            ),
        )

        val decoded = json.decodeFromString<SyncRequest>(
            json.encodeToString(SyncRequest(root = 0L, ended = true, data = listOf(entry))),
        ).data.single() as SyncItemUpdate

        val titleField = decoded.payload.fields.first { it.key == SyncFields.TITLE }
        assertTrue(titleField.value is SyncValue.Text)
        assertEquals("1999", decoded.text(SyncFields.TITLE))
        assertTrue(decoded.flag(SyncFields.FAVORITE))
        assertEquals(entry.hash, decoded.hash)
    }

    @Test
    fun `entry item travels with an empty url and comes first in the page`() {
        val repo = RepoState("anime", "episode")
        val entryUpdate = SyncItemUpdate.of(
            "anime",
            "entry",
            1L,
            SyncItemPayload.of(ref.copy(itemUrl = ""), listOf(SyncField.text(SyncFields.TITLE, "Naruto"))),
        )
        repo.applyItems(listOf(entryUpdate, update()))
        val root = SyncRoot(mapOf("anime" to repo))

        val page = root.dataFor("anime", ref.entryKey.toString(), cursor = 0, limit = 10)

        assertEquals(2, page.data.size)
        val first = page.data.first() as SyncItemUpdate
        assertEquals("", first.ref.itemUrl)
        assertEquals("entry", first.kind)
        assertEquals("Naruto", first.text(SyncFields.TITLE))
        assertEquals(ref.itemUrl, (page.data[1] as SyncItemUpdate).ref.itemUrl)
    }

    @Test
    fun `ref is a positional array and keeps an empty url for an entry item`() {
        val entry = SyncItemUpdate.of(
            "anime",
            "entry",
            1L,
            SyncItemPayload.of(ref.copy(itemUrl = ""), listOf(SyncField.text(SyncFields.TITLE, "Naruto"))),
        )
        val episode = update()

        val encoded = json.encodeToString(SyncRequest(root = 0L, ended = true, data = listOf(entry, episode)))

        assertTrue(encoded.contains("\"ref\":[42,\"/anime/one-piece\",\"\"]"))
        assertTrue(encoded.contains("\"ref\":[42,\"/anime/one-piece\",\"/anime/one-piece/1\"]"))
        assertFalse(encoded.contains("\"entryUrl\":"))

        val decoded = json.decodeFromString<SyncRequest>(encoded).data
        assertEquals("", (decoded[0] as SyncItemUpdate).ref.itemUrl)
        assertEquals(ref.itemUrl, (decoded[1] as SyncItemUpdate).ref.itemUrl)
        assertEquals(ref.entryKey, (decoded[1] as SyncItemUpdate).ref.entryKey)
    }

    @Test
    fun `episode item carries its filler mark and its name`() {
        val item = SyncItemUpdate.of(
            "anime",
            "episode",
            1L,
            SyncItemPayload.of(
                ref,
                listOf(
                    SyncField.flag(SyncFields.FILLER, true),
                    SyncField.text(SyncFields.NAME, "1085 - La fin"),
                ),
            ),
        )

        val encoded = json.encodeToString(SyncRequest(root = 0L, ended = true, data = listOf(item)))
        val decoded = json.decodeFromString<SyncRequest>(encoded).data.single() as SyncItemUpdate

        assertTrue(encoded.contains("\"key\":\"fillermark\",\"value\":true"))
        assertTrue(encoded.contains("\"key\":\"name\",\"value\":\"1085 - La fin\""))
        assertTrue(decoded.flag(SyncFields.FILLER))
        assertEquals("1085 - La fin", decoded.text(SyncFields.NAME))
        assertEquals(item.hash, decoded.hash)
    }

    private fun updateSecond(itemRef: SyncItemRef) =
        SyncItemUpdate.of("anime", "episode", 1L, SyncItemPayload.of(itemRef, fields))

    private fun countOccurrences(haystack: String, needle: String): Int {
        var count = 0
        var index = haystack.indexOf(needle)
        while (index >= 0) {
            count++
            index = haystack.indexOf(needle, index + needle.length)
        }
        return count
    }
}

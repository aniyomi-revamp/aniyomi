package eu.kanade.tachiyomi.data.sync.models

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.descriptors.buildClassSerialDescriptor
import kotlinx.serialization.descriptors.element
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonDecoder
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonEncoder
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.contentOrNull
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.longOrNull

@Serializable(with = SyncEntryRefSerializer::class)
data class SyncEntryRef(
    val source: Long,
    val entryUrl: String,
) {
    val key: Long
        get() = SyncHash.of(source, entryUrl)
}

@Serializable(with = SyncItemRefSerializer::class)
data class SyncItemRef(
    val source: Long,
    val entryUrl: String,
    val itemUrl: String,
) {
    val entryKey: Long
        get() = SyncHash.of(source, entryUrl)

    val key: String
        get() = SyncHash.of(source, entryUrl, itemUrl).toString()

    val entry: SyncEntryRef
        get() = SyncEntryRef(source, entryUrl)

    companion object {
        fun entry(source: Long, entryUrl: String): SyncItemRef {
            return SyncItemRef(source, entryUrl, entryUrl)
        }

        fun item(source: Long, entryUrl: String, url: String): SyncItemRef {
            return SyncItemRef(source, entryUrl, url)
        }
    }
}

object SyncEntryRefSerializer : KSerializer<SyncEntryRef> {
    override val descriptor: SerialDescriptor = buildListDescriptor()

    override fun serialize(encoder: Encoder, value: SyncEntryRef) {
        (encoder as JsonEncoder).encodeJsonElement(
            JsonArray(listOf(JsonPrimitive(value.source), JsonPrimitive(value.entryUrl))),
        )
    }

    override fun deserialize(decoder: Decoder): SyncEntryRef {
        val array = (decoder as JsonDecoder).decodeJsonElement().jsonArray
        return SyncEntryRef(
            source = array.getOrNull(0)?.jsonPrimitive?.longOrNull ?: 0L,
            entryUrl = array.getOrNull(1)?.jsonPrimitive?.contentOrNull.orEmpty(),
        )
    }
}

object SyncItemRefSerializer : KSerializer<SyncItemRef> {
    override val descriptor: SerialDescriptor = buildListDescriptor()

    override fun serialize(encoder: Encoder, value: SyncItemRef) {
        (encoder as JsonEncoder).encodeJsonElement(
            JsonArray(
                listOf(
                    JsonPrimitive(value.source),
                    JsonPrimitive(value.entryUrl),
                    JsonPrimitive(value.itemUrl),
                ),
            ),
        )
    }

    override fun deserialize(decoder: Decoder): SyncItemRef {
        val array = (decoder as JsonDecoder).decodeJsonElement().jsonArray
        return SyncItemRef(
            source = array.getOrNull(0)?.jsonPrimitive?.longOrNull ?: 0L,
            entryUrl = array.getOrNull(1)?.jsonPrimitive?.contentOrNull.orEmpty(),
            itemUrl = array.getOrNull(2)?.jsonPrimitive?.contentOrNull.orEmpty(),
        )
    }
}

private fun buildListDescriptor(): SerialDescriptor =
    ListSerializer(JsonElement.serializer()).descriptor

sealed interface SyncValue {
    @JvmInline
    value class Flag(val value: Boolean) : SyncValue

    @JvmInline
    value class Count(val value: Long) : SyncValue

    @JvmInline
    value class Text(val value: String) : SyncValue

    @JvmInline
    value class Names(val value: List<String>) : SyncValue
}

@Serializable(with = SyncFieldSerializer::class)
data class SyncField(
    val key: String,
    val value: SyncValue,
    val hash: Long = 0,
    val time: Long = 0,
) {
    val isSet: Boolean
        get() = when (val current = value) {
            is SyncValue.Flag -> current.value
            is SyncValue.Count -> current.value > 0
            is SyncValue.Text -> current.value.isNotEmpty()
            is SyncValue.Names -> current.value.isNotEmpty()
        }

    private val magnitude: Long
        get() = when (val current = value) {
            is SyncValue.Flag -> if (current.value) 1 else 0
            is SyncValue.Count -> current.value
            is SyncValue.Text -> 0
            is SyncValue.Names -> current.value.size.toLong()
        }

    fun merged(local: SyncField): SyncField = when {
        time > local.time -> this
        time < local.time -> local
        value is SyncValue.Flag && local.value is SyncValue.Flag -> {
            val merged = SyncValue.Flag(value.value || local.value.value)
            copy(value = merged, hash = SyncHash.field(key, merged))
        }
        value is SyncValue.Names && local.value is SyncValue.Names -> {
            val merged = SyncValue.Names((value.value + local.value.value).distinct().sorted())
            copy(value = merged, hash = SyncHash.field(key, merged))
        }
        value is SyncValue.Text && local.value is SyncValue.Text -> when {
            value.value.isEmpty() -> local
            local.value.value.isEmpty() -> this
            else -> local
        }
        magnitude != local.magnitude -> if (magnitude > local.magnitude) this else local
        hash <= local.hash -> this
        else -> local
    }

    companion object {
        fun of(key: String, value: SyncValue, time: Long = 0): SyncField =
            SyncField(key = key, value = value, hash = SyncHash.field(key, value), time = time)

        fun flag(key: String, value: Boolean, time: Long = 0): SyncField =
            of(key, SyncValue.Flag(value), time)

        fun count(key: String, value: Long, time: Long = 0): SyncField =
            of(key, SyncValue.Count(value), time)

        fun text(key: String, value: String, time: Long = 0): SyncField =
            of(key, SyncValue.Text(value), time)

        fun names(key: String, value: List<String>, time: Long = 0): SyncField =
            of(key, SyncValue.Names(value.sorted()), time)
    }
}

object SyncFieldSerializer : KSerializer<SyncField> {
    override val descriptor: SerialDescriptor = buildClassSerialDescriptor(SERIAL_NAME) {
        element<String>("key")
        element<String>("value")
        element<Long>("hash")
        element<Long>("time")
    }

    override fun serialize(encoder: Encoder, value: SyncField) {
        val element = JsonObject(
            mapOf(
                "key" to JsonPrimitive(value.key),
                "value" to when (val current = value.value) {
                    is SyncValue.Flag -> JsonPrimitive(current.value)
                    is SyncValue.Count -> JsonPrimitive(current.value)
                    is SyncValue.Text -> JsonPrimitive(current.value)
                    is SyncValue.Names -> JsonArray(current.value.map { JsonPrimitive(it) })
                },
                "hash" to JsonPrimitive(value.hash),
                "time" to JsonPrimitive(value.time),
            ),
        )
        (encoder as JsonEncoder).encodeJsonElement(element)
    }

    override fun deserialize(decoder: Decoder): SyncField {
        val element = (decoder as JsonDecoder).decodeJsonElement().jsonObject
        val key = element.getValue("key").jsonPrimitive.content
        val rawElement = element.getValue("value")
        val value = when (SyncFields.kindOf(key)) {
            SyncFieldKind.FLAG -> SyncValue.Flag(rawElement.jsonPrimitive.booleanOrNull ?: false)
            SyncFieldKind.COUNT -> SyncValue.Count(rawElement.jsonPrimitive.longOrNull ?: 0)
            SyncFieldKind.TEXT -> SyncValue.Text(rawElement.jsonPrimitive.contentOrNull.orEmpty())
            SyncFieldKind.NAMES -> SyncValue.Names(
                (rawElement as? JsonArray)
                    ?.mapNotNull { it.jsonPrimitive.contentOrNull }
                    ?.filter { it.isNotEmpty() }
                    .orEmpty(),
            )
        }
        return SyncField(
            key = key,
            value = value,
            hash = element["hash"]?.jsonPrimitive?.longOrNull ?: 0,
            time = element["time"]?.jsonPrimitive?.longOrNull ?: 0,
        )
    }

    private const val SERIAL_NAME = "eu.kanade.tachiyomi.data.sync.models.SyncField"
}

object SyncItemType {
    const val UPDATE = "update"
    const val DELETE = "delete"
}

@Serializable(with = SyncItemSerializer::class)
sealed interface SyncItem {
    val type: String
    val repo: String
    val kind: String
    val time: Long
    val hash: Long
}

@Serializable
data class SyncItemPayload(
    val ref: SyncItemRef,
    val fields: List<SyncField> = emptyList(),
) {
    val hash: Long
        get() = SyncHash.item(fields)

    val order: Long
        get() = (field(SyncFields.ORDER)?.value as? SyncValue.Count)?.value ?: 0

    val itemKey: String
        get() = ref.key

    val isTracked: Boolean
        get() = fields.any { it.isSet }

    fun field(key: String): SyncField? = fields.firstOrNull { it.key == key }

    fun flag(key: String): Boolean = (field(key)?.value as? SyncValue.Flag)?.value == true

    fun value(key: String): Long = field(key)?.let {
        when (val current = it.value) {
            is SyncValue.Flag -> if (current.value) 1 else 0
            is SyncValue.Count -> current.value
            is SyncValue.Text -> 0
            is SyncValue.Names -> 0
        }
    } ?: 0

    fun text(key: String): String = (field(key)?.value as? SyncValue.Text)?.value ?: ""

    fun names(key: String): List<String> = (field(key)?.value as? SyncValue.Names)?.value.orEmpty()

    fun time(key: String): Long = field(key)?.time ?: 0

    fun fieldTimes(): Map<String, Long> = fields.filter { it.time > 0 }.associate { it.key to it.time }

    fun merged(local: SyncItemPayload): SyncItemPayload {
        val localFields = local.fields.associateBy { it.key }
        val remoteKeys = fields.mapTo(mutableSetOf()) { it.key }
        val merged = fields.map { remote -> localFields[remote.key]?.let { remote.merged(it) } ?: remote }
        val kept = local.fields.filterNot { it.key in remoteKeys }
        return copy(fields = (merged + kept).sortedBy { it.key })
    }

    companion object {
        fun of(ref: SyncItemRef, fields: List<SyncField>): SyncItemPayload {
            return SyncItemPayload(ref, fields.sortedBy { it.key })
        }
    }
}

@Serializable
data class SyncItemUpdate(
    override val type: String,
    override val repo: String,
    override val kind: String,
    override val time: Long,
    override val hash: Long,
    val payload: SyncItemPayload,
) : SyncItem {

    val ref: SyncItemRef
        get() = payload.ref

    val isTracked: Boolean
        get() = payload.isTracked

    fun field(key: String): SyncField? = payload.field(key)

    fun flag(key: String): Boolean = payload.flag(key)

    fun value(key: String): Long = payload.value(key)

    fun text(key: String): String = payload.text(key)

    fun names(key: String): List<String> = payload.names(key)

    fun time(key: String): Long = payload.time(key)

    fun fieldTimes(): Map<String, Long> = payload.fieldTimes()

    val order: Long
        get() = payload.order

    val itemKey: String
        get() = payload.itemKey

    fun merged(local: SyncItemUpdate): SyncItemUpdate {
        val merged = payload.merged(local.payload)
        return copy(hash = merged.hash, payload = merged)
    }

    companion object {
        fun of(repo: String, kind: String, time: Long, payload: SyncItemPayload): SyncItemUpdate {
            val sorted = payload.copy(fields = payload.fields.sortedBy { it.key })
            return SyncItemUpdate(SyncItemType.UPDATE, repo, kind, time, sorted.hash, sorted)
        }
    }
}

@Serializable
data class SyncItemCategory(
    override val type: String,
    override val repo: String,
    override val kind: String,
    override val time: Long,
    override val hash: Long,
    val payload: SyncCategory,
) : SyncItem {

    val name: String
        get() = payload.name

    companion object {
        const val KIND = "category"

        fun of(repo: String, time: Long, category: SyncCategory): SyncItemCategory {
            return SyncItemCategory(
                SyncItemType.UPDATE,
                repo,
                KIND,
                time,
                SyncHash.text(category.name),
                category,
            )
        }
    }
}

@Serializable
data class SyncDeletePayload(
    val ref: SyncEntryRef,
)

@Serializable
data class SyncCategoryDeletePayload(
    val name: String,
)

@Serializable
data class SyncItemDelete(
    override val type: String,
    override val repo: String,
    override val kind: String,
    override val time: Long,
    override val hash: Long,
    val payload: SyncDeletePayload,
) : SyncItem {

    val ref: SyncEntryRef
        get() = payload.ref

    companion object {
        fun of(repo: String, kind: String, deletedAt: Long, payload: SyncDeletePayload): SyncItemDelete {
            return SyncItemDelete(SyncItemType.DELETE, repo, kind, deletedAt, payload.ref.key, payload)
        }
    }
}

@Serializable
data class SyncItemCategoryDelete(
    override val type: String,
    override val repo: String,
    override val kind: String,
    override val time: Long,
    override val hash: Long,
    val payload: SyncCategoryDeletePayload,
) : SyncItem {

    val name: String
        get() = payload.name

    companion object {
        fun of(repo: String, deletedAt: Long, name: String): SyncItemCategoryDelete {
            return SyncItemCategoryDelete(
                SyncItemType.DELETE,
                repo,
                SyncItemCategory.KIND,
                deletedAt,
                SyncHash.text(name),
                SyncCategoryDeletePayload(name),
            )
        }
    }
}

object SyncItemSerializer : KSerializer<SyncItem> {
    override val descriptor: SerialDescriptor = SyncItemUpdate.serializer().descriptor

    override fun serialize(encoder: Encoder, value: SyncItem) {
        val json = encoder as JsonEncoder
        val element = when (value) {
            is SyncItemUpdate -> json.json.encodeToJsonElement(SyncItemUpdate.serializer(), value)
            is SyncItemCategory -> json.json.encodeToJsonElement(SyncItemCategory.serializer(), value)
            is SyncItemDelete -> json.json.encodeToJsonElement(SyncItemDelete.serializer(), value)
            is SyncItemCategoryDelete -> json.json.encodeToJsonElement(SyncItemCategoryDelete.serializer(), value)
        }
        json.encodeJsonElement(element)
    }

    override fun deserialize(decoder: Decoder): SyncItem {
        val json = decoder as JsonDecoder
        val element = json.decodeJsonElement().jsonObject
        val type = element["type"]?.jsonPrimitive?.content
        val isCategory = element["kind"]?.jsonPrimitive?.content == SyncItemCategory.KIND
        return when {
            type == SyncItemType.DELETE && isCategory ->
                json.json.decodeFromJsonElement(SyncItemCategoryDelete.serializer(), element)
            type == SyncItemType.DELETE ->
                json.json.decodeFromJsonElement(SyncItemDelete.serializer(), element)
            isCategory ->
                json.json.decodeFromJsonElement(SyncItemCategory.serializer(), element)
            else ->
                json.json.decodeFromJsonElement(SyncItemUpdate.serializer(), element)
        }
    }
}

@Serializable
data class SyncCategory(
    val name: String,
    val order: Long = 0,
    val flags: Long = 0,
)

@Serializable
data class EntryManifest(
    val hash: Long = 0,
    val items: Map<String, Long> = emptyMap(),
)

@Serializable
data class ManifestGroup<T>(
    val active: Map<String, T> = emptyMap(),
    val deleted: Map<String, Long> = emptyMap(),
) {
    val isEmpty: Boolean
        get() = active.isEmpty() && deleted.isEmpty()
}

@Serializable
data class RepoManifest(
    val hash: Long = 0,
    val entries: ManifestGroup<EntryManifest> = ManifestGroup(),
    val categories: ManifestGroup<Long> = ManifestGroup(),
) {
    val isEmpty: Boolean
        get() = entries.isEmpty && categories.isEmpty

    fun entryHash(key: String): Long? = entries.active[key]?.hash

    fun entryItems(key: String): Map<String, Long>? = entries.active[key]?.items?.takeIf { it.isNotEmpty() }
}

@Serializable
data class SyncManifest(
    val hash: Long = 0,
    val repos: Map<String, RepoManifest> = emptyMap(),
)

@Serializable
data class SyncRequest(
    val root: Long = 0,
    val data: List<SyncItem> = emptyList(),
    val cursor: Long = 0,
    val ended: Boolean,
) {
    val isEmpty: Boolean
        get() = data.isEmpty()
}

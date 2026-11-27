package eu.kanade.tachiyomi.data.sync.models

import kotlinx.serialization.KSerializer
import kotlinx.serialization.Serializable
import kotlinx.serialization.descriptors.SerialDescriptor
import kotlinx.serialization.encoding.Decoder
import kotlinx.serialization.encoding.Encoder
import kotlinx.serialization.json.JsonDecoder
import kotlinx.serialization.json.JsonEncoder
import kotlinx.serialization.json.decodeFromJsonElement
import kotlinx.serialization.json.encodeToJsonElement
import kotlinx.serialization.json.jsonObject

@Serializable
data class SyncEntryRef(
    val source: Long,
    val url: String,
    val title: String = "",
) {
    val key: Long
        get() = SyncHash.of(source, url)
}

@Serializable(with = SyncPayloadSerializer::class)
sealed interface SyncPayload

@Serializable
data class SyncItemState(
    val entry: SyncEntryRef,
    val url: String,
    val number: Double = -1.0,
    val flags: Map<String, Boolean> = emptyMap(),
    val values: Map<String, Long> = emptyMap(),
    val times: Map<String, Long> = emptyMap(),
) : SyncPayload {

    val hash: Long
        get() = SyncHash.itemHash(number, flags, values)

    val isTracked: Boolean
        get() = flags.values.any { it } || values.values.any { it > 0 }

    fun flag(name: String): Boolean = flags[name] == true

    fun value(name: String): Long = values[name] ?: 0

    fun time(name: String): Long = times[name] ?: 0

    fun merged(local: SyncItemState): SyncItemState {
        val mergedFlags = local.flags.toMutableMap()
        flags.forEach { (name, value) ->
            val remoteTime = time(name)
            val localTime = local.time(name)
            mergedFlags[name] = when {
                remoteTime > localTime -> value
                remoteTime == localTime -> (local.flags[name] == true) || value
                else -> local.flags[name] == true
            }
        }

        val mergedValues = local.values.toMutableMap()
        values.forEach { (name, value) ->
            val remoteTime = time(name)
            val localTime = local.time(name)
            mergedValues[name] = if (remoteTime > localTime) {
                value
            } else {
                maxOf(local.value(name), value)
            }
        }

        val mergedTimes = local.times.toMutableMap()
        times.forEach { (name, value) ->
            mergedTimes[name] = maxOf(local.time(name), value)
        }

        return SyncItemState(
            entry = local.entry,
            url = local.url,
            number = if (number >= 0) number else local.number,
            flags = mergedFlags,
            values = mergedValues,
            times = mergedTimes,
        )
    }
}

@Serializable
data class SyncCategory(
    val name: String,
    val order: Long = 0,
    val flags: Long = 0,
) : SyncPayload

object SyncPayloadSerializer : KSerializer<SyncPayload> {
    override val descriptor: SerialDescriptor = SyncItemState.serializer().descriptor

    override fun serialize(encoder: Encoder, value: SyncPayload) {
        val json = encoder as JsonEncoder
        val element = when (value) {
            is SyncItemState -> json.json.encodeToJsonElement(SyncItemState.serializer(), value)
            is SyncCategory -> json.json.encodeToJsonElement(SyncCategory.serializer(), value)
        }
        json.encodeJsonElement(element)
    }

    override fun deserialize(decoder: Decoder): SyncPayload {
        val json = decoder as JsonDecoder
        val element = json.decodeJsonElement().jsonObject
        return if (element.containsKey("name")) {
            json.json.decodeFromJsonElement(SyncCategory.serializer(), element)
        } else {
            json.json.decodeFromJsonElement(SyncItemState.serializer(), element)
        }
    }
}

@Serializable
data class SyncItem(
    val repo: String,
    val kind: String,
    val time: Long,
    val hash: Long,
    val payload: SyncPayload,
)

val SyncItem.state: SyncItemState?
    get() = payload as? SyncItemState

val SyncItem.category: SyncCategory?
    get() = payload as? SyncCategory

@Serializable
data class RepoManifest(
    val hash: Long = 0,
    val entries: Map<String, Long> = emptyMap(),
    val categories: Map<String, Long> = emptyMap(),
    val tombstones: List<Long> = emptyList(),
) {
    val isEmpty: Boolean
        get() = entries.isEmpty() && categories.isEmpty() && tombstones.isEmpty()
}

@Serializable
data class SyncManifest(
    val root: Long = 0,
    val repos: Map<String, RepoManifest> = emptyMap(),
)

@Serializable
data class SyncRequest(
    val root: Long = 0,
    val data: List<SyncItem> = emptyList(),
) {
    val isEmpty: Boolean
        get() = data.isEmpty()
}

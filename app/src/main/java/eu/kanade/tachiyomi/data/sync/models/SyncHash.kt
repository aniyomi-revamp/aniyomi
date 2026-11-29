package eu.kanade.tachiyomi.data.sync.models

object SyncHash {

    private const val PRIME = 0x100000001b3L
    private val SEED = 0xcbf29ce484222325UL.toLong()

    fun of(vararg parts: Any?): Long {
        var hash = SEED
        for (part in parts) {
            hash = (hash xor valueOf(part)) * PRIME
        }
        return hash
    }

    fun text(value: String?): Long {
        if (value == null) return 0L
        var hash = SEED
        for (char in value) {
            hash = (hash xor char.code.toLong()) * PRIME
        }
        return hash
    }

    fun fold(values: Iterable<Long>): Long {
        var hash = SEED
        for (value in values) {
            hash = (hash xor value) * PRIME
        }
        return hash
    }

    fun item(fields: Iterable<SyncField>): Long {
        return fold(fields.sortedBy { it.key }.map { it.hash })
    }

    fun field(key: String, value: SyncValue): Long = of(key, value)

    fun debug(hash: Long): String = hash.toULong().toString(16).padStart(16, '0')

    private fun valueOf(part: Any?): Long = when (part) {
        null -> 0L
        is Long -> part
        is Int -> part.toLong()
        is Double -> part.toRawBits()
        is Boolean -> if (part) 1L else 0L
        is SyncValue.Flag -> if (part.value) 1L else 0L
        is SyncValue.Count -> part.value
        is SyncValue.Text -> text(part.value)
        is SyncValue.Names -> fold(part.value.sorted().map { text(it) })
        is Number -> part.toLong()
        else -> text(part.toString())
    }
}

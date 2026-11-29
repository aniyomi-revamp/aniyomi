package tachiyomi.core.common.sync

object SyncFieldKeys {
    const val SEEN = "seen"
    const val BOOKMARK = "bookmark"
    const val FILLER = "fillermark"
    const val POSITION = "position"
    const val TOTAL = "total"
    const val NAME = "name"
    const val NUMBER = "number"
    const val ORDER = "order"
    const val UPLOAD = "upload"
    const val SCANLATOR = "scanlator"

    const val FAVORITE = "favorite"
    const val TITLE = "title"
    const val IMAGE = "image"
    const val ARTIST = "artist"
    const val AUTHOR = "author"
    const val CATEGORIES = "categories"
}

sealed interface SyncChange {
    val repo: String

    data class Items(
        override val repo: String,
        val ids: Set<Long>,
        val fields: Set<String>,
    ) : SyncChange

    data class Entry(
        override val repo: String,
        val id: Long,
        val fields: Set<String>,
    ) : SyncChange

    data class Categories(
        override val repo: String,
        val deleted: Set<String> = emptySet(),
    ) : SyncChange
}

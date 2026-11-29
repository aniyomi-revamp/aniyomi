package eu.kanade.tachiyomi.data.sync.models

import tachiyomi.core.common.sync.SyncFieldKeys

object SyncFields {
    const val SEEN = SyncFieldKeys.SEEN
    const val BOOKMARK = SyncFieldKeys.BOOKMARK
    const val FILLER = SyncFieldKeys.FILLER
    const val POSITION = SyncFieldKeys.POSITION
    const val TOTAL = SyncFieldKeys.TOTAL
    const val NAME = SyncFieldKeys.NAME
    const val NUMBER = SyncFieldKeys.NUMBER
    const val ORDER = SyncFieldKeys.ORDER
    const val UPLOAD = SyncFieldKeys.UPLOAD
    const val SCANLATOR = SyncFieldKeys.SCANLATOR

    const val FAVORITE = SyncFieldKeys.FAVORITE
    const val TITLE = SyncFieldKeys.TITLE
    const val IMAGE = SyncFieldKeys.IMAGE
    const val ARTIST = SyncFieldKeys.ARTIST
    const val AUTHOR = SyncFieldKeys.AUTHOR
    const val CATEGORIES = SyncFieldKeys.CATEGORIES

    fun kindOf(key: String): SyncFieldKind = when (key) {
        SEEN, BOOKMARK, FILLER, FAVORITE -> SyncFieldKind.FLAG
        POSITION, TOTAL, UPLOAD, ORDER -> SyncFieldKind.COUNT
        CATEGORIES -> SyncFieldKind.NAMES
        else -> SyncFieldKind.TEXT
    }
}

enum class SyncFieldKind {
    FLAG,
    COUNT,
    TEXT,
    NAMES,
}

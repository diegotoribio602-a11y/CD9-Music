package com.metrolist.shared.constants

import com.metrolist.shared.model.AlbumItem
import com.metrolist.shared.model.ArtistItem
import com.metrolist.shared.model.BrowseItem
import com.metrolist.shared.model.EpisodeItem
import com.metrolist.shared.model.PlaylistItem
import com.metrolist.shared.model.PodcastItem
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.YTItem

/**
 * CD9 Music: todo el contenido de la app es de CD9. Estas constantes y
 * filtros son el corazon de esa regla: la busqueda, la radio y la pantalla
 * principal solo muestran a CD9, nunca contenido generico de YouTube.
 */
object CD9 {
    const val BROWSE_ID = "UC7iBWBiZfN3fHLBtcq4ldxA"
    const val NAME = "CD9"

    const val SPOTIFY_ARTIST_ID = "3mOd9j63D2DAPnOzQBJhQJ"
    const val DEEZER_ARTIST_ID = "4089883"
    const val SPOTIFY_URL = "https://open.spotify.com/artist/3mOd9j63D2DAPnOzQBJhQJ"
    const val SPOTIFY_DEEP_LINK = "spotify:artist:3mOd9j63D2DAPnOzQBJhQJ"
    const val DEEZER_URL = "https://www.deezer.com/artist/4089883"
    const val DEEZER_DEEP_LINK = "deezer://artist/4089883"

    /**
     * True cuando el artista es CD9, por su id de canal o por su nombre
     * exacto. El id manda; el nombre es el respaldo para los casos en los que
     * la respuesta de YouTube no trae el id del artista.
     */
    fun isCD9Artist(browseId: String?, name: String?): Boolean {
        if (browseId != null && browseId == BROWSE_ID) return true
        return name != null && name.trim().equals(NAME, ignoreCase = true)
    }

    /**
     * True cuando el elemento es de CD9. Cualquier otra cosa (otro artista,
     * otra lista, otro podcast) se descarta: ante la duda, fuera.
     */
    fun isCD9Item(item: YTItem): Boolean =
        when (item) {
            is SongItem -> item.artists.any { isCD9Artist(it.id, it.name) }
            is AlbumItem -> item.artists.any { isCD9Artist(it.id, it.name) }
            is PlaylistItem -> isCD9Artist(item.authorId, item.author)
            is ArtistItem -> isCD9Artist(item.id, item.title)
            is PodcastItem -> isCD9Artist(item.channelId, item.author)
            is EpisodeItem -> item.author?.let { isCD9Artist(it.id, it.name) } == true
            // BrowseItem es solo un enlace ("Ver todos"): no es contenido
            // reproducible, asi que no se muestra.
            is BrowseItem -> false
        }
}

/** Devuelve solo los elementos de CD9 de una lista. */
fun <T : YTItem> List<T>.filterCD9(): List<T> = filter { CD9.isCD9Item(it) }

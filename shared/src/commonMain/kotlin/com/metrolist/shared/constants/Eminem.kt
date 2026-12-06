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
 * Eminem Music: todo el contenido de la app es de Eminem. Estas constantes y
 * filtros son el corazon de esa regla: la busqueda, la radio y la pantalla
 * principal solo muestran a Eminem, nunca contenido generico de YouTube.
 */
object Eminem {
    const val BROWSE_ID = "UCedvOgsKFzcK3hA5taf3KoQ"
    const val NAME = "Eminem"

    const val SPOTIFY_ARTIST_ID = "7dGJo4pcD2V6oG8kP0tJRR"
    const val DEEZER_ARTIST_ID = "13"
    const val SPOTIFY_URL = "https://open.spotify.com/artist/7dGJo4pcD2V6oG8kP0tJRR"
    const val SPOTIFY_DEEP_LINK = "spotify:artist:7dGJo4pcD2V6oG8kP0tJRR"
    const val DEEZER_URL = "https://www.deezer.com/artist/13"
    const val DEEZER_DEEP_LINK = "deezer://artist/13"

    /**
     * True cuando el artista es Eminem, por su id de canal o por su nombre
     * exacto. El id manda; el nombre es el respaldo para los casos en los que
     * la respuesta de YouTube no trae el id del artista.
     */
    fun isEminemArtist(browseId: String?, name: String?): Boolean {
        if (browseId != null && browseId == BROWSE_ID) return true
        return name != null && name.trim().equals(NAME, ignoreCase = true)
    }

    /**
     * True cuando el elemento es de Eminem. Cualquier otra cosa (otro artista,
     * otra lista, otro podcast) se descarta: ante la duda, fuera.
     */
    fun isEminemItem(item: YTItem): Boolean =
        when (item) {
            is SongItem -> item.artists.any { isEminemArtist(it.id, it.name) }
            is AlbumItem -> item.artists.any { isEminemArtist(it.id, it.name) }
            is PlaylistItem -> isEminemArtist(item.authorId, item.author)
            is ArtistItem -> isEminemArtist(item.id, item.title)
            is PodcastItem -> isEminemArtist(item.channelId, item.author)
            is EpisodeItem -> item.author?.let { isEminemArtist(it.id, it.name) } == true
            // BrowseItem es solo un enlace ("Ver todos"): no es contenido
            // reproducible, asi que no se muestra.
            is BrowseItem -> false
        }
}

/** Devuelve solo los elementos de Eminem de una lista. */
fun <T : YTItem> List<T>.filterEminem(): List<T> = filter { Eminem.isEminemItem(it) }

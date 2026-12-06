package com.metrolist.shared.playback

import com.metrolist.shared.api.YouTubeRepository
import com.metrolist.shared.constants.Eminem
import com.metrolist.shared.constants.filterEminem
import com.metrolist.shared.model.AlbumItem
import com.metrolist.shared.model.RepeatMode
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.ui.playback.PlaybackController
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope

/**
 * Radio solo de Eminem para Eminem Music.
 *
 * Carga la pagina del artista, junta sus canciones principales y todas las
 * canciones de sus albumes (y sencillos), filtra por Eminem por si YouTube
 * cuela algo de otro artista, mezcla la lista y la reproduce en bucle
 * infinito (repetir todo). No es la radio generica de YouTube: nunca suena
 * otro artista.
 */
class EminemRadio(
    private val repository: YouTubeRepository,
) {
    companion object {
        /** Maximo de canciones en la cola de la radio. */
        private const val MAX_QUEUE_SONGS = 600

        /** Maximo de albumes que se expanden para sacar sus canciones. */
        private const val MAX_ALBUMS = 30
    }

    /**
     * Junta el repertorio de Eminem: canciones principales + canciones de
     * cada album/sencillo, filtrado por Eminem y mezclado. Devuelve una lista
     * vacia si no se pudo cargar nada (el llamador muestra el error).
     */
    suspend fun loadPool(): List<SongItem> {
        val page = repository.getArtist(Eminem.BROWSE_ID)
        val songs = mutableListOf<SongItem>()

        // Canciones principales del artista.
        songs += repository.getArtistSongs(Eminem.BROWSE_ID, page)

        // Canciones que ya vienen en las secciones de la pagina.
        songs += page.sections.values.flatten().filterIsInstance<SongItem>()

        // Albumes: los que vienen en las secciones + los de las estanterias
        // de albumes/sencillos (la primera pagina trae solo unos cuantos).
        val albums = mutableListOf<AlbumItem>()
        albums += page.sections.values.flatten().filterIsInstance<AlbumItem>()
        for ((title, browseIds) in page.sectionBrowseIds) {
            val lower = title.lowercase()
            if (!lower.contains("lbum") && !lower.contains("sencillo") && !lower.contains("single")) continue
            val browseId = browseIds.first ?: continue
            val params = browseIds.second
            val items = runCatching { repository.getBrowseItems(browseId, params) }.getOrDefault(emptyList())
            albums += items.filterIsInstance<AlbumItem>()
        }
        val albumIds = albums.distinctBy { it.id }.take(MAX_ALBUMS).map { it.id }

        // Canciones de cada album, en paralelo.
        if (albumIds.isNotEmpty()) {
            coroutineScope {
                val deferred = albumIds.map { albumId ->
                    async {
                        runCatching { repository.getAlbum(albumId)?.songs.orEmpty() }
                            .getOrDefault(emptyList())
                    }
                }
                songs += deferred.awaitAll().flatten()
            }
        }

        return songs
            .filterEminem()
            .distinctBy { it.id }
            .shuffled()
            .take(MAX_QUEUE_SONGS)
    }

    /**
     * Carga la radio y la reproduce en bucle infinito. Lanza
     * [IllegalStateException] si no se pudo cargar ninguna cancion de Eminem.
     */
    suspend fun start(controller: PlaybackController) {
        val pool = loadPool()
        require(pool.isNotEmpty()) { "No se pudo cargar la radio de Eminem." }
        controller.playQueue(pool, queueTitle = "Radio de Eminem")
        controller.setRepeatMode(RepeatMode.ALL)
    }
}

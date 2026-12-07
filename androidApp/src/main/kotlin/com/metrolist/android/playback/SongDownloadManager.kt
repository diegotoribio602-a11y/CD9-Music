/*
 * Metrolist Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.metrolist.android.playback

import android.Manifest
import android.app.Notification
import android.app.PendingIntent
import android.content.Context
import android.content.Intent
import android.content.pm.PackageManager
import android.os.Build
import android.system.ErrnoException
import android.system.OsConstants
import android.view.accessibility.AccessibilityEvent
import android.view.accessibility.AccessibilityManager
import android.widget.Toast
import androidx.core.app.NotificationCompat
import androidx.core.app.NotificationManagerCompat
import androidx.core.content.ContextCompat
import com.metrolist.android.MainActivity
import com.metrolist.android.R
import com.metrolist.innertubex.extraction.AudioQuality
import com.metrolist.innertubex.extraction.ContentHints
import com.metrolist.innertubex.extraction.StreamResolveException
import com.metrolist.innertubex.sabr.SabrProtocolException
import com.metrolist.shared.api.musicvideo.MusicVideoResolver
import com.metrolist.shared.db.MusicDatabase
import com.metrolist.shared.generated.resources.Res
import com.metrolist.shared.generated.resources.download_error_generic
import com.metrolist.shared.generated.resources.download_error_incomplete
import com.metrolist.shared.generated.resources.download_error_network
import com.metrolist.shared.generated.resources.download_error_storage_access
import com.metrolist.shared.generated.resources.download_error_storage_full
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.playback.IncompleteAudioDownloadException
import com.metrolist.shared.settings.Settings
import com.metrolist.shared.state.GlobalYouTubeRepository
import com.metrolist.shared.storage.DownloadedPlaylists
import com.metrolist.shared.storage.trackedDownloadPlaylistId
import com.metrolist.shared.youtube.extraction.models.toContentHints
import com.metrolist.shared.youtube.playback.PlaybackResource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.withContext
import kotlinx.serialization.Serializable
import kotlinx.serialization.json.Json
import org.jetbrains.compose.resources.getString
import timber.log.Timber
import java.net.SocketException
import java.net.SocketTimeoutException
import java.net.UnknownHostException
import java.util.concurrent.ConcurrentHashMap

class SongDownloadManager(
    private val context: Context,
    private val audioCacheManager: AudioCacheManager,
    private val database: MusicDatabase,
    private val musicVideoResolver: MusicVideoResolver = MusicVideoResolver(),
) {
    private val activeDownloads = ConcurrentHashMap<String, DownloadTask>()
    private val recentDownloadActivityAt = ConcurrentHashMap<String, Long>()
    private val queueLock = Any()
    private var cancellationRevision = 0L
    private val json = Json { ignoreUnknownKeys = true }

    private val requestState = MutableStateFlow<List<DownloadRequest>>(emptyList())
    internal val requests = requestState.asStateFlow()

    /** True while this song is queued or actively downloading. */
    internal fun isDownloadPending(songId: String): Boolean =
        readQueue().any { it.song.id == songId && it.state.isRunnable }

    /**
     * Playback isolation must outlive the download itself. Diego can leave
     * the current song paused, tap download, and only after the download
     * fails does the disturbed playback path report an error. At that point
     * the queue is already FAILED, so checking only QUEUED/RUNNING lets the
     * app announce "no se pudo reproducir" and skip the paused song. Keep a
     * short guard after completion/failure as well.
     */
    internal fun isDownloadGuardActive(songId: String): Boolean =
        downloadGuardActive(readQueue(), songId, System.currentTimeMillis(), recentDownloadActivityAt[songId])

    private fun markDownloadActivity(songId: String) {
        recentDownloadActivityAt[songId] = System.currentTimeMillis()
    }

    private val workerScope = CoroutineScope(SupervisorJob() + Dispatchers.IO.limitedParallelism(1))
    private val persistence =
        DownloadQueuePersistence(workerScope) { requests ->
            Settings.shared.downloadQueueJson = if (requests.isEmpty()) "" else json.encodeToString(requests)
        }

    private val queueRestored = workerScope.async { requestState.value = restoreQueue() }

    internal suspend fun flushQueue() {
        queueRestored.await()
        persistence.flush()
    }

    /**
     * Persisting the queue must never crash a download tap. The in-memory
     * queue is already updated before this is called; if the durable write
     * fails, log it and let the download service continue with that queue.
     * The persistence writer also retries pending writes on its own.
     */
    private suspend fun flushQueueSafely() {
        try {
            persistence.flush()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "failed to persist download queue")
        }
    }

    private fun readQueue(): List<DownloadRequest> = requestState.value

    fun hasNotificationPermission(): Boolean =
        Build.VERSION.SDK_INT < Build.VERSION_CODES.TIRAMISU ||
            ContextCompat.checkSelfPermission(context, Manifest.permission.POST_NOTIFICATIONS) == PackageManager.PERMISSION_GRANTED

    fun pauseAll() = pause(null)

    fun pause(songId: String?) =
        workerScope.launch {
            queueRestored.await()
            synchronized(queueLock) {
                writeQueue(changeDownloadQueueState(readQueue(), songId, DownloadQueueState.PAUSED))
                activeDownloads.values.filter { songId == null || it.songId == songId }.forEach { it.control.cancel() }
            }
            showAggregateNotification(force = true)
        }

    internal fun onServiceUnavailable() {
        synchronized(queueLock) {
            writeQueue(changeDownloadQueueState(readQueue(), null, DownloadQueueState.PAUSED))
            activeDownloads.values.forEach { it.control.cancel() }
        }
    }

    fun resumeAll() = resume(null)

    fun resume(songId: String?) =
        workerScope.launch {
            queueRestored.await()
            synchronized(queueLock) {
                writeQueue(changeDownloadQueueState(readQueue(), songId, DownloadQueueState.QUEUED))
            }
            showAggregateNotification(force = true)
            flushQueueSafely()
            DownloadService.start(context)
        }

    fun cancel(song: SongItem) =
        workerScope.launch {
            queueRestored.await()
            synchronized(queueLock) {
                cancellationRevision++
                writeQueue(cancelDownloadQueue(readQueue(), song))
                activeDownloads[song.id]?.control?.cancel()
            }
            showAggregateNotification(force = true)
        }

    suspend fun removeDownload(song: SongItem): Boolean {
        cancel(song).join()
        flushQueueSafely()
        return audioCacheManager.removeDownload(song.id)
    }

    suspend fun clearDownloads(): Boolean {
        synchronized(queueLock) {
            readTrackedPlaylistIds().forEach(DownloadedPlaylists::stop)
        }
        cancelAll().join()
        flushQueueSafely()
        return audioCacheManager.clearDownloads()
    }

    suspend fun download(song: SongItem): Boolean =
        withContext(Dispatchers.IO) {
            if (song.id.isBlank() || audioCacheManager.isDownloaded(song.id)) return@withContext false
            markDownloadActivity(song.id)
            val added = enqueue(listOf(song))
            flushQueueSafely()
            // A second tap for a song that is already queued/running adds
            // nothing new, but it must still make sure the service is running.
            // Otherwise a queued request can sit forever if the service died
            // or could not start the first time.
            val queued =
                added > 0 ||
                    readQueue().any { it.song.id == song.id && it.state.isRunnable }
            if (!queued) return@withContext false
            !hasRunnableDownloads() || DownloadService.start(context)
        }

    suspend fun downloadAll(songs: List<SongItem>): Int =
        withContext(Dispatchers.IO) {
            val downloadedIds = audioCacheManager.downloadedIds(songs.map { it.id })
            val validSongs =
                songs
                    .filter { it.id.isNotBlank() }
                    .distinctBy { it.id }
                    .filterNot { it.id in downloadedIds }
            val added = enqueue(validSongs)
            flushQueueSafely()
            // Even when every requested song was already queued/running
            // (added == 0), start the service again so the existing queue
            // cannot remain stranded without a worker.
            if (hasRunnableDownloads() && !DownloadService.start(context)) return@withContext 0
            added
        }

    suspend fun downloadMissing(
        songs: List<SongItem>,
        playlistId: String,
    ): Int = enqueueMissingTracked(songs, playlistId, synchronized(queueLock) { cancellationRevision })

    fun observeTrackedPlaylists(scope: CoroutineScope) {
        DownloadedPlaylists.observe(scope, database) { id, songs -> downloadMissing(songs, id) }
    }

    fun trackPlaylist(playlistId: String) = synchronized(queueLock) { DownloadedPlaylists.track(playlistId) }

    fun stopTrackingPlaylist(playlistId: String) = synchronized(queueLock) { DownloadedPlaylists.stop(playlistId) }

    suspend fun syncTrackedPlaylists(): Boolean =
        withContext(Dispatchers.IO) {
            val revision = synchronized(queueLock) { cancellationRevision }
            DownloadedPlaylists.sync(database) { id, songs -> enqueueMissingTracked(songs, id, revision) }
        }

    private suspend fun enqueueMissingTracked(
        songs: List<SongItem>,
        playlistId: String,
        revision: Long,
    ): Int =
        withContext(Dispatchers.IO) {
            val downloadedIds = audioCacheManager.downloadedIds(songs.map { it.id })
            val missing = pendingPlaylistDownloads(songs, downloadedIds)
            val added =
                enqueue(missing, trackedPlaylistId = trackedDownloadPlaylistId(playlistId) ?: return@withContext 0, syncRevision = revision)
            if (added > 0) flushQueueSafely()
            if (hasRunnableDownloads() && !DownloadService.start(context)) return@withContext 0
            added
        }

    internal fun trackedPlaylistIds(): Set<String> = synchronized(queueLock) { readTrackedPlaylistIds() }

    fun isTrackingPlaylist(playlistId: String): Boolean = DownloadedPlaylists.contains(playlistId)

    private fun readTrackedPlaylistIds(): Set<String> = DownloadedPlaylists.ids()

    internal suspend fun resetInterruptedDownloads() {
        queueRestored.await()
        synchronized(queueLock) {
            writeQueue(
                readQueue().map {
                    if (it.state == DownloadQueueState.RUNNING) {
                        it.copy(state = DownloadQueueState.QUEUED, updatedAt = System.currentTimeMillis())
                    } else {
                        it
                    }
                },
            )
        }
    }

    internal suspend fun hasRunnableDownloads(): Boolean {
        queueRestored.await()
        return synchronized(queueLock) { readQueue().any { it.state.isRunnable } }
    }

    internal fun queuedRequests(): List<DownloadRequest> = synchronized(queueLock) { readQueue() }

    internal suspend fun processNext(
        resolve: suspend (SongItem, DownloadResourceAttempt) -> PlaybackResource? = ::resolvePlaybackResource,
    ): Boolean =
        withContext(Dispatchers.IO) {
            queueRestored.await()
            val (request, task, previousTask) =
                synchronized(queueLock) {
                    val next =
                        readQueue().filter { it.state == DownloadQueueState.QUEUED }.minByOrNull { it.enqueuedAt }
                            ?: return@withContext false
                    val task = DownloadTask(next.song.id, AudioDownloadControl())
                    val previousTask = activeDownloads.putIfAbsent(next.song.id, task)
                    if (previousTask != null) return@synchronized Triple(next, task, previousTask)
                    try {
                        updateRequestLocked(next.song.id) {
                            it.copy(state = DownloadQueueState.RUNNING, updatedAt = System.currentTimeMillis(), lastError = null)
                        }
                    } catch (e: Throwable) {
                        activeDownloads.remove(next.song.id, task)
                        task.completion.complete(Unit)
                        throw e
                    }
                    Triple(next, task, null)
                }
            if (previousTask != null) {
                previousTask.completion.await()
                return@withContext true
            }
            val song = request.song
            markDownloadActivity(song.id)
            var transferStarted = false
            try {
                val currentState = queuedRequests().firstOrNull { it.song.id == song.id }?.state
                if (currentState == null || currentState == DownloadQueueState.CANCELLED || currentState == DownloadQueueState.PAUSED) {
                    return@withContext true
                }
                if (audioCacheManager.isDownloaded(song.id)) {
                    updateRequest(song.id) { it.copy(state = DownloadQueueState.COMPLETED, updatedAt = System.currentTimeMillis()) }
                    return@withContext true
                }
                showAggregateNotification(force = true)
                transferStarted = true
                val announcedPercents = mutableSetOf<Int>()
                val watchdog =
                    workerScope.launch {
                        // A token can take a while to prepare. Say so plainly
                        // instead of leaving only "Descargando" with no sign
                        // of life, which feels frozen with a screen reader.
                        var waits = 0
                        while (true) {
                            delay(25_000L)
                            if (task.control.isCancelled || task.downloadedBytes > 0L) break
                            waits++
                            if (waits > 12) break
                            announceDownloadMessage(
                                song,
                                "Sigue descargando. Preparando el audio, espera un momento.",
                                toast = false,
                            )
                        }
                    }
                try {
                val finished =
                    withTimeoutOrNull(DOWNLOAD_TOTAL_TIMEOUT_MS) {
                downloadWithAlternateCopies(
                    original = song,
                    alternates = {
                        // Same strict matcher as playback: same title/artist,
                        // explicitness respected, clean copy only as rescue.
                        musicVideoResolver.resolveAlternateTracks(song)
                            .filter { it.id != song.id }
                            .take(MAX_ALTERNATE_DOWNLOAD_ATTEMPTS)
                    },
                    isCancelled = { task.control.isCancelled },
                    shouldTryAlternates = ::downloadFailureMayBeCopySpecific,
                ) { candidate ->
                downloadWithResourceRefresh(
                    resolve = { attempt -> resolve(candidate, attempt) },
                    isCancelled = { task.control.isCancelled },
                    profileId = { it.profileId },
                    // A download must never invalidate the attestation/profile
                    // that the currently playing song may be using: reporting
                    // the failure to the shared resolver could kill the live
                    // stream and auto-skip to another song. The download
                    // strategies already exclude the failed profile locally.
                    onTransferFailure = { _, _, _ -> },
                ) { resource ->
                    audioCacheManager.downloadSong(
                        song = song,
                        resource = resource,
                        control = task.control,
                        renewDirectResource = { failed ->
                            // A direct link cut mid-file resumes from the
                            // byte where it stopped with a fresh link
                            // (tokenless allowed), instead of starting over
                            // and being cut at the same place forever.
                            resolve(
                                candidate,
                                DownloadResourceAttempt(
                                    refresh = true,
                                    preferSabr = false,
                                    allowSabr = false,
                                    excludedProfiles = setOf(failed.profileId),
                                    requireTokenizedStream = false,
                                    quality =
                                        if (failed.mimeType?.startsWith("audio/mp4", ignoreCase = true) == true) {
                                            AudioQuality.MP4
                                        } else {
                                            null
                                        },
                                ),
                            )
                        },
                    ) { downloadedBytes, totalBytes ->
                        task.downloadedBytes = downloadedBytes
                        task.totalBytes = totalBytes
                        publishProgress(task)
                        showAggregateNotification()
                        val percent =
                            totalBytes?.takeIf { it > 0L }?.let {
                                ((downloadedBytes * 100L) / it).toInt().coerceIn(0, 100)
                            }
                        val milestone = percent?.let { (it / 25) * 25 }
                        if (milestone != null && milestone in 25..75 && announcedPercents.add(milestone)) {
                            workerScope.launch {
                                announceDownloadMessage(
                                    song,
                                    "Descargando, $milestone por ciento.",
                                    toast = false,
                                )
                            }
                        }
                    }
                }
                }
                    }
                if (finished == null && !task.control.isCancelled) {
                    throw DownloadTransferException(
                        IncompleteAudioDownloadException("Download did not finish in time"),
                    )
                }
                } finally {
                    watchdog.cancel()
                }
                synchronized(queueLock) {
                    if (!task.control.isCancelled) {
                        updateRequestLocked(song.id) {
                            it.copy(
                                state = DownloadQueueState.COMPLETED,
                                downloadedBytes = task.downloadedBytes,
                                totalBytes = task.totalBytes,
                                updatedAt = System.currentTimeMillis(),
                            )
                        }
                    }
                    showAggregateNotification(force = true)
                }
                if (!task.control.isCancelled) {
                    announceDownloadMessage(song, "Descarga completa.", toast = true)
                }
            } catch (e: Exception) {
                if (e is CancellationException) throw e
                val failureCode = downloadFailureCode(e)
                val shouldAnnounceFailure = !task.control.isCancelled
                synchronized(queueLock) {
                    if (shouldAnnounceFailure) {
                        updateRequestLocked(song.id) {
                            it.copy(
                                state = DownloadQueueState.FAILED,
                                updatedAt = System.currentTimeMillis(),
                                attemptCount = it.attemptCount + 1,
                                lastError = failureCode.name,
                            )
                        }
                    }
                    showAggregateNotification(force = true)
                    Timber.tag(TAG).w(e, "download failed songId=%s", song.id)
                }
                if (shouldAnnounceFailure) announceDownloadFailure(song, failureCode)
            } finally {
                markDownloadActivity(song.id)
                val removeCancelledDownload =
                    synchronized(queueLock) {
                        if (transferStarted && task.control.isCancelled) {
                            true
                        } else {
                            activeDownloads.remove(song.id, task)
                            task.completion.complete(Unit)
                            false
                        }
                    }
                if (removeCancelledDownload) {
                    try {
                        withContext(NonCancellable) { audioCacheManager.removeDownload(song.id) }
                    } finally {
                        synchronized(queueLock) {
                            activeDownloads.remove(song.id, task)
                            task.completion.complete(Unit)
                        }
                    }
                }
            }
            true
        }

    fun retryFailed() = retryFailed(null)

    fun retryFailed(songId: String?) =
        workerScope.launch {
            queueRestored.await()
            synchronized(queueLock) {
                writeQueue(retryDownloadQueue(readQueue(), songId))
            }
            flushQueueSafely()
            DownloadService.start(context)
        }

    fun dismissFailed() =
        workerScope.launch {
            queueRestored.await()
            synchronized(queueLock) { writeQueue(readQueue().filterNot { it.state == DownloadQueueState.FAILED }) }
        }

    fun cancelAll() =
        workerScope.launch {
            queueRestored.await()
            synchronized(queueLock) {
                cancellationRevision++
                // shortcut: Cancelled IDs stay durable; prune them if queue storage grows too large.
                writeQueue(cancelDownloadQueue(readQueue()))
                activeDownloads.values.forEach { it.control.cancel() }
            }
        }

    private suspend fun enqueue(
        songs: List<SongItem>,
        trackedPlaylistId: String? = null,
        syncRevision: Long? = null,
    ): Int {
        queueRestored.await()
        if (songs.isEmpty()) return 0
        val added =
            synchronized(queueLock) {
                if (trackedPlaylistId != null && (trackedPlaylistId !in readTrackedPlaylistIds() || syncRevision != cancellationRevision)) {
                    return 0
                }
                val queue = readQueue()
                val starts = queue.filterNot { it.state == DownloadQueueState.CANCELLED }.map { it.state }.isTerminalBatch()
                val retained = if (starts) queue.filter { it.state == DownloadQueueState.CANCELLED } else queue
                val merged =
                    if (trackedPlaylistId == null) {
                        mergeDownloadQueue(retained, songs, System.currentTimeMillis())
                    } else {
                        mergeTrackedPlaylistDownloads(retained, songs, System.currentTimeMillis())
                    }
                if (merged == retained) return 0
                writeQueue(merged)
                val previous = retained.associateBy { it.song.id }
                merged.count { it != previous[it.song.id] }
            }
        return added
    }

    private fun publishProgress(task: DownloadTask) {
        val now = System.currentTimeMillis()
        if (now - task.lastProgressAt < PROGRESS_UPDATE_THROTTLE_MS) return
        task.lastProgressAt = now
        synchronized(queueLock) {
            if (!task.control.isCancelled) {
                requestState.value =
                    updateDownloadQueue(readQueue(), task.songId) {
                        it.copy(downloadedBytes = task.downloadedBytes, totalBytes = task.totalBytes, updatedAt = now)
                    }
            }
        }
    }

    private fun updateRequest(
        songId: String,
        transform: (DownloadRequest) -> DownloadRequest,
    ) {
        synchronized(queueLock) { updateRequestLocked(songId, transform) }
    }

    private fun updateRequestLocked(
        songId: String,
        transform: (DownloadRequest) -> DownloadRequest,
    ) {
        val queue = readQueue()
        val updated = updateDownloadQueue(queue, songId, transform)
        if (updated !== queue) writeQueue(updated)
    }

    private fun restoreQueue(): List<DownloadRequest> =
        try {
            Settings.shared.downloadQueueJson
                .takeIf { it.isNotBlank() }
                ?.let { json.decodeFromString<List<DownloadRequest>>(it) }
                .orEmpty()
        } catch (e: Exception) {
            Timber.tag(TAG).w(e, "failed to read durable download queue")
            emptyList()
        }

    private fun writeQueue(requests: List<DownloadRequest>) {
        requestState.value = requests
        persistence.submit(requests)
        // Notifications are only a side effect of a queue change. A failure
        // while building/posting one must not abort queueing or crash the UI.
        try {
            updateCompletionNotification(requests)
            if (requests.any { it.state == DownloadQueueState.PAUSED } && requests.none { it.state.isRunnable }) {
                notify(PAUSED_NOTIFICATION_ID, aggregateNotification())
            } else {
                NotificationManagerCompat.from(context).cancel(PAUSED_NOTIFICATION_ID)
            }
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "failed to update download notifications")
        }
    }

    private suspend fun resolvePlaybackResource(
        song: SongItem,
        attempt: DownloadResourceAttempt,
    ): PlaybackResource? {
        val resolver = GlobalYouTubeRepository.streamResolver ?: return null
        val hints =
            song.toContentHints().forAudioDownload(
                preferSabr = attempt.preferSabr,
                allowSabr = attempt.allowSabr,
            )
        val quality = attempt.quality ?: playbackAudioQuality()
        return resolver.resolveRemote(
            song.id,
            hints,
            quality,
            sourceSong = song,
            refresh = attempt.refresh,
            excludedProfiles = attempt.excludedProfiles,
            // Prefer a tokenized (poToken) link, as iMusic/YMusic does:
            // tokenless (__nopo) links can be cut mid-file. But if no
            // tokenized link can be prepared, the later strategies allow
            // tokenless links WITH renewal chaining (SABR renewal and
            // direct-range resume), which still delivers the complete
            // file. Token-only with no fallback left downloads stuck on
            // "Descargando" and then failing.
            requireTokenizedStream = attempt.requireTokenizedStream,
            download = true,
        )
    }

    /**
     * The queue already records FAILED and the completion notification shows
     * counts, but neither tells a screen-reader user in the player that this
     * song did not save. Announce the failure plainly, with the song title,
     * whichever entry point started the download.
     */
    internal suspend fun announceDownloadMessage(
        song: SongItem,
        message: String,
        toast: Boolean,
    ) {
        try {
            val title = song.title.trim()
            val full =
                when {
                    title.isBlank() -> message
                    message.startsWith("Descarga completa") -> "Descarga completa: «$title»."
                    message.startsWith("Sigue descargando") -> "Sigue descargando «$title». Preparando el audio, espera un momento."
                    message.startsWith("Descargando,") -> "Descargando «$title», " + message.removePrefix("Descargando, ")
                    else -> message
                }
            withContext(Dispatchers.Main) {
                if (toast) Toast.makeText(context, full, Toast.LENGTH_LONG).show()
                val accessibilityManager =
                    context.getSystemService(Context.ACCESSIBILITY_SERVICE) as? AccessibilityManager
                if (accessibilityManager?.isEnabled == true) {
                    val event = AccessibilityEvent.obtain(AccessibilityEvent.TYPE_ANNOUNCEMENT)
                    event.className = SongDownloadManager::class.java.name
                    event.packageName = context.packageName
                    event.text.add(full)
                    accessibilityManager.sendAccessibilityEvent(event)
                }
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "could not announce download message songId=%s", song.id)
        }
    }

    private suspend fun announceDownloadFailure(
        song: SongItem,
        failureCode: DownloadFailureCode,
    ) {
        try {
            val reason =
                getString(
                    when (failureCode) {
                        DownloadFailureCode.STORAGE_FULL -> Res.string.download_error_storage_full
                        DownloadFailureCode.STORAGE_ACCESS -> Res.string.download_error_storage_access
                        DownloadFailureCode.NETWORK -> Res.string.download_error_network
                        DownloadFailureCode.INCOMPLETE -> Res.string.download_error_incomplete
                        DownloadFailureCode.OTHER -> Res.string.download_error_generic
                    },
                )
            val title = song.title.trim()
            val message =
                if (title.isBlank()) {
                    "No se pudo descargar la canción. $reason"
                } else {
                    "No se pudo descargar «$title». $reason"
                }
            withContext(Dispatchers.Main) {
                Toast.makeText(context, message, Toast.LENGTH_LONG).show()
                val accessibilityManager =
                    context.getSystemService(Context.ACCESSIBILITY_SERVICE) as? AccessibilityManager
                if (accessibilityManager?.isEnabled == true) {
                    val event = AccessibilityEvent.obtain(AccessibilityEvent.TYPE_ANNOUNCEMENT)
                    event.className = SongDownloadManager::class.java.name
                    event.packageName = context.packageName
                    event.text.add(message)
                    accessibilityManager.sendAccessibilityEvent(event)
                }
            }
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "could not announce download failure songId=%s", song.id)
        }
    }

    internal fun aggregateNotification(): Notification {
        val requests = queuedRequests().filterNot { it.state == DownloadQueueState.CANCELLED }
        val completedCount = requests.count { it.state == DownloadQueueState.COMPLETED }
        val failedCount = requests.count { it.state == DownloadQueueState.FAILED }
        val running = requests.firstOrNull { it.state == DownloadQueueState.RUNNING }
        val activeTask = running?.let { activeDownloads[it.song.id] }
        val paused = requests.any { it.state == DownloadQueueState.PAUSED } && running == null
        val currentPercent =
            activeTask?.totalBytes?.takeIf { it > 0L }?.let {
                ((activeTask.downloadedBytes * 100) / it).coerceIn(0L, 100L).toInt()
            } ?: 0
        val processedProgress = (completedCount + failedCount) * 100 + currentPercent
        val maxProgress = (requests.size * 100).coerceAtLeast(100)
        val indeterminate = running != null && activeTask?.totalBytes == null
        val downloadingTitle = running?.song?.title?.takeIf { it.isNotBlank() }
        val action = if (paused) ACTION_RESUME_ALL else ACTION_PAUSE_ALL
        val actionText = if (paused) R.string.download_resume_all else R.string.download_pause_all
        val actionIcon = if (paused) R.drawable.ic_notification_play else R.drawable.ic_notification_pause

        return NotificationCompat
            .Builder(context, CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_notification)
            .setContentTitle(
                downloadingTitle
                    ?: context.getString(
                        if (paused) R.string.download_notification_paused else R.string.download_notification_title,
                    ),
            ).setContentText(
                context.resources.getQuantityString(
                    R.plurals.download_notification_progress,
                    requests.size,
                    completedCount,
                    requests.size,
                    failedCount,
                ),
            ).setSubText(downloadingTitle?.let { context.getString(R.string.download_notification_title) })
            .setContentIntent(openAppPendingIntent())
            .setCategory(NotificationCompat.CATEGORY_PROGRESS)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setPriority(NotificationCompat.PRIORITY_LOW)
            .setProgress(
                maxProgress,
                processedProgress,
                indeterminate,
            ).addAction(actionIcon, context.getString(actionText), actionPendingIntent(action))
            .addAction(
                R.drawable.ic_notification_close,
                context.getString(R.string.download_cancel_all),
                actionPendingIntent(ACTION_CANCEL_ALL),
            ).build()
    }

    private fun showAggregateNotification(force: Boolean = false) {
        val now = System.currentTimeMillis()
        if (!force && now - lastNotificationAt < NOTIFICATION_THROTTLE_MS) return
        lastNotificationAt = now
        try {
            if (queuedRequests().any { it.state.isRunnable }) notify(NOTIFICATION_ID, aggregateNotification())
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "failed to show download notification")
        }
    }

    private fun updateCompletionNotification(requests: List<DownloadRequest>) {
        val summary = downloadCompletionSummary(requests)
        if (summary == null) {
            NotificationManagerCompat.from(context).cancel(COMPLETION_NOTIFICATION_ID)
            return
        }
        val (completedCount, failedCount) = summary
        notify(
            COMPLETION_NOTIFICATION_ID,
            NotificationCompat
                .Builder(context, COMPLETION_CHANNEL_ID)
                .setSmallIcon(R.drawable.ic_notification)
                .setContentTitle(
                    context.getString(
                        if (failedCount == 0) R.string.downloads_completed else R.string.downloads_finished,
                    ),
                ).setContentText(context.getString(R.string.download_completion_summary, completedCount, failedCount))
                .setContentIntent(openAppPendingIntent(completed = failedCount == 0))
                .setAutoCancel(true)
                .build(),
        )
    }

    private fun notify(
        notificationId: Int,
        notification: Notification,
    ) {
        if (!hasNotificationPermission()) return
        try {
            NotificationManagerCompat.from(context).notify(notificationId, notification)
        } catch (e: Exception) {
            Timber.tag(TAG).w(e, "download notification could not be posted")
        }
    }

    private fun openAppPendingIntent(completed: Boolean = false): PendingIntent =
        PendingIntent.getActivity(
            context,
            0,
            Intent(context, MainActivity::class.java).apply {
                if (completed) {
                    action = MainActivity.ACTION_OPEN_WIDGET_TARGET
                    putExtra(MainActivity.EXTRA_WIDGET_TARGET_TYPE, "AUTO_PLAYLIST")
                    putExtra(MainActivity.EXTRA_WIDGET_TARGET_ID, "downloaded")
                } else {
                    action = MainActivity.ACTION_DOWNLOADS
                }
            },
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )

    private fun actionPendingIntent(action: String): PendingIntent =
        PendingIntent.getBroadcast(
            context,
            action.hashCode(),
            Intent(context, DownloadNotificationReceiver::class.java)
                .setAction(action),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT,
        )

    private data class DownloadTask(
        val songId: String,
        val control: AudioDownloadControl,
        var downloadedBytes: Long = 0L,
        var totalBytes: Long? = null,
        var lastProgressAt: Long = 0L,
    ) {
        val completion = CompletableDeferred<Unit>()
    }

    companion object {
        const val CHANNEL_ID = "downloads"
        const val COMPLETION_CHANNEL_ID = "downloads_completed"
        const val ACTION_PAUSE_ALL = "com.metrolist.android.action.DOWNLOAD_PAUSE_ALL"
        const val ACTION_RESUME_ALL = "com.metrolist.android.action.DOWNLOAD_RESUME_ALL"
        const val ACTION_CANCEL_ALL = "com.metrolist.android.action.DOWNLOAD_CANCEL_ALL"
        const val NOTIFICATION_ID = 19_999
        private const val COMPLETION_NOTIFICATION_ID = 20_000
        internal const val PAUSED_NOTIFICATION_ID = 20_001
        private const val TAG = "SongDownloadManager"
        private const val NOTIFICATION_THROTTLE_MS = 5_000L
        private const val PROGRESS_UPDATE_THROTTLE_MS = 5_000L
        private const val DOWNLOAD_TOTAL_TIMEOUT_MS = 10L * 60L * 1000L
        private var lastNotificationAt = 0L
    }
}

internal fun ContentHints.forAudioDownload(
    preferSabr: Boolean = false,
    allowSabr: Boolean = true,
): ContentHints =
    copy(wantVideo = false, playbackClientOverrideId = null, sabrFirst = preferSabr)
        .withStreamCapabilities(allowHls = false, allowSabr = allowSabr, allowBoundedRange = true)

/**
 * One genuinely different way to resolve a downloadable stream.
 *
 * Extraction succeeding does not prove the media URL works: a direct URL can
 * be rejected by the CDN (missing/rejected poToken) and a SABR stream can be
 * rejected for attestation. The old two-attempt loop only tried
 * "automatic, then SABR-first" and never told the resolver which profile had
 * just failed, so the second attempt could resolve the same dead profile and
 * the download gave up after a few seconds. These strategies cover both
 * transports and exclude every profile whose transfer already failed:
 *
 * 1. Automatic (direct preferred, SABR allowed), possibly cached.
 * 2. Fresh SABR-first, excluding the failed profile.
 * 3. Fresh direct-only (SABR disallowed), excluding failed profiles. This is
 *    the missing fallback when SABR itself is what fails.
 * 4. Fresh SABR-first again, excluding all failed profiles, so another SABR
 *    client/profile gets its chance.
 */
internal data class DownloadResourceAttempt(
    val refresh: Boolean,
    val preferSabr: Boolean,
    val allowSabr: Boolean,
    val excludedProfiles: Set<String> = emptySet(),
    val requireTokenizedStream: Boolean = true,
    val quality: AudioQuality? = null,
)

internal val DOWNLOAD_RESOURCE_STRATEGIES =
    listOf(
        DownloadResourceAttempt(refresh = false, preferSabr = false, allowSabr = true),
        DownloadResourceAttempt(refresh = true, preferSabr = true, allowSabr = true),
        DownloadResourceAttempt(refresh = true, preferSabr = false, allowSabr = false),
        // YMusic-style complete-file fallback: a direct MP4/M4A audio file
        // instead of another SABR/WebM representation. This is only a
        // rescue after the configured quality has failed; it does not add
        // a format picker or change offline playback.
        DownloadResourceAttempt(
            refresh = true,
            preferSabr = false,
            allowSabr = false,
            quality = AudioQuality.MP4,
        ),
        // Tokenless fallback WITH renewal chaining (SABR renewal / direct
        // resume), so the complete file still arrives when no tokenized
        // link can be prepared on this phone.
        DownloadResourceAttempt(refresh = true, preferSabr = true, allowSabr = true, requireTokenizedStream = false),
        DownloadResourceAttempt(refresh = true, preferSabr = false, allowSabr = false, requireTokenizedStream = false),
        DownloadResourceAttempt(
            refresh = true,
            preferSabr = false,
            allowSabr = false,
            requireTokenizedStream = false,
            quality = AudioQuality.MP4,
        ),
    )

internal suspend fun <T : Any> downloadWithResourceRefresh(
    resolve: suspend (DownloadResourceAttempt) -> T?,
    isCancelled: () -> Boolean = { false },
    profileId: (T) -> String? = { null },
    onTransferFailure: suspend (T, Exception, DownloadResourceAttempt) -> Unit = { _, _, _ -> },
    download: suspend (T) -> Unit,
) {
    var lastFailure: Exception? = null
    val failedProfiles = mutableSetOf<String>()
    var tokenizedResolveTimedOut = false
    var tokenlessResolveTimedOut = false
    for (strategy in DOWNLOAD_RESOURCE_STRATEGIES) {
        // Only a resolve timeout justifies skipping the remaining waits in
        // the same token mode: repeating a long token wait leaves
        // "Descargando" stuck. A quick NO_PLAYABLE_STREAM verdict is
        // transport/format-specific, so SABR, direct and direct M4A must
        // still get their own chance instead of all being skipped after
        // the first resolve failure.
        if (strategy.requireTokenizedStream && tokenizedResolveTimedOut) continue
        if (!strategy.requireTokenizedStream && tokenlessResolveTimedOut) continue
        val attempt = strategy.copy(excludedProfiles = failedProfiles.toSet())
        val resource =
            try {
                requireNotNull(resolve(attempt)) { "No playback resource available" }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                if (isCancelled()) throw e
                lastFailure = e
                val resolveTimedOut =
                    e is StreamResolveException && e.reason == StreamResolveException.Reason.NETWORK
                if (resolveTimedOut && strategy.requireTokenizedStream) {
                    tokenizedResolveTimedOut = true
                } else if (resolveTimedOut) {
                    tokenlessResolveTimedOut = true
                }
                continue
            }
        try {
            download(resource)
            return
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            if (isCancelled() || e !is DownloadTransferException) throw e
            lastFailure = e
            profileId(resource)
                ?.takeIf { it.isNotBlank() && it != "unknown" && it != "cached-audio" }
                ?.let(failedProfiles::add)
            onTransferFailure(resource, e, attempt)
        }
    }
    throw checkNotNull(lastFailure)
}


/**
 * A resolved copy can still fail to deliver the complete file (the
 * "YouTube no ha facilitado el archivo de audio completo" announcement):
 * every SABR/direct/range strategy for that videoId is exhausted, yet the
 * same song on another album may download fine. Playback already rescues
 * resolution failures with alternate copies; downloads need the same rescue
 * for transfer failures. The stored song identity stays the selected song;
 * only the source copy changes, and complete-length verification in
 * AudioCacheManager still applies to whichever copy succeeds.
 */
internal suspend fun <T : Any> downloadWithAlternateCopies(
    original: T,
    alternates: suspend () -> List<T>,
    isCancelled: () -> Boolean = { false },
    shouldTryAlternates: (Exception) -> Boolean = { true },
    downloadCandidate: suspend (T) -> Unit,
) {
    try {
        downloadCandidate(original)
        return
    } catch (e: CancellationException) {
        throw e
    } catch (e: Exception) {
        if (isCancelled() || !shouldTryAlternates(e)) throw e
        var lastFailure: Exception = e
        val copies =
            try {
                alternates()
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (lookupFailure: Exception) {
                Timber.tag("SongDownloadManager").w(lookupFailure, "alternate download lookup failed")
                emptyList()
            }
        for (copy in copies) {
            if (isCancelled()) throw lastFailure
            try {
                downloadCandidate(copy)
                return
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (copyFailure: Exception) {
                if (isCancelled() || !shouldTryAlternates(copyFailure)) throw copyFailure
                lastFailure = copyFailure
            }
        }
        throw lastFailure
    }
}

internal fun downloadFailureMayBeCopySpecific(error: Throwable): Boolean {
    if (downloadFailureCode(error) == DownloadFailureCode.INCOMPLETE) return true
    val causes = generateSequence(error) { it.cause }.take(16).toList()
    return causes.any {
        it is DownloadTransferException ||
            (it is StreamResolveException && it.reason in setOf(
                StreamResolveException.Reason.UNAVAILABLE,
                StreamResolveException.Reason.AGE_RESTRICTED,
                StreamResolveException.Reason.EXPLICIT_UNSUPPORTED,
                StreamResolveException.Reason.NO_PLAYABLE_STREAM,
                StreamResolveException.Reason.UNKNOWN,
                StreamResolveException.Reason.NETWORK,
            ))
    }
}

internal const val MAX_ALTERNATE_DOWNLOAD_ATTEMPTS = 4

internal fun trackablePlaylistId(playlistId: String): String? = trackedDownloadPlaylistId(playlistId)

internal fun pendingPlaylistDownloads(
    songs: List<SongItem>,
    downloadedIds: Set<String>,
): List<SongItem> =
    songs
        .filter {
            !it.isUnavailable && !it.isLocal && it.id.isNotBlank() && it.id !in downloadedIds
        }.distinctBy(SongItem::id)

internal fun cancelDownloadQueue(
    queue: List<DownloadRequest>,
    song: SongItem? = null,
): List<DownloadRequest> {
    val updated =
        queue.map {
            if ((song == null && it.state != DownloadQueueState.COMPLETED) ||
                it.song.id == song?.id
            ) {
                it.copy(state = DownloadQueueState.CANCELLED)
            } else {
                it
            }
        }
    return if (song != null && queue.none { it.song.id == song.id }) {
        updated + DownloadRequest(song, state = DownloadQueueState.CANCELLED, enqueuedAt = System.currentTimeMillis())
    } else {
        updated
    }
}

internal fun updateDownloadQueue(
    queue: List<DownloadRequest>,
    songId: String,
    transform: (DownloadRequest) -> DownloadRequest,
): List<DownloadRequest> {
    val index = queue.indexOfFirst { it.song.id == songId }
    if (index < 0 || queue[index].state == DownloadQueueState.CANCELLED || queue[index].state == DownloadQueueState.PAUSED) return queue
    return queue.toMutableList().also { it[index] = transform(it[index]) }
}

internal fun changeDownloadQueueState(
    queue: List<DownloadRequest>,
    songId: String?,
    target: DownloadQueueState,
): List<DownloadRequest> =
    queue.map { request ->
        val eligible = if (target == DownloadQueueState.PAUSED) request.state.isRunnable else request.state == DownloadQueueState.PAUSED
        if ((songId == null || request.song.id == songId) && eligible) {
            request.copy(
                state = target,
                updatedAt = System.currentTimeMillis(),
                downloadedBytes = if (target == DownloadQueueState.QUEUED) 0L else request.downloadedBytes,
                totalBytes = if (target == DownloadQueueState.QUEUED) null else request.totalBytes,
            )
        } else {
            request
        }
    }

internal fun retryDownloadQueue(
    queue: List<DownloadRequest>,
    songId: String?,
): List<DownloadRequest> =
    queue.map { request ->
        if (request.state == DownloadQueueState.FAILED && (songId == null || request.song.id == songId)) {
            request.copy(
                state = DownloadQueueState.QUEUED,
                updatedAt = System.currentTimeMillis(),
                downloadedBytes = 0L,
                totalBytes = null,
                lastError = null,
            )
        } else {
            request
        }
    }

internal fun mergeTrackedPlaylistDownloads(
    queue: List<DownloadRequest>,
    songs: List<SongItem>,
    enqueuedAt: Long,
): List<DownloadRequest> {
    val blockedIds =
        queue
            .filter { it.state == DownloadQueueState.PAUSED || it.state == DownloadQueueState.CANCELLED }
            .mapTo(mutableSetOf()) { it.song.id }
    val eligible = songs.filterNot { it.id in blockedIds }
    val merged = mergeDownloadQueue(queue, eligible, enqueuedAt)
    if (queue.none { it.state == DownloadQueueState.PAUSED }) return merged
    val newIds = eligible.mapTo(mutableSetOf()) { it.id }
    return merged.map {
        if (it.song.id in newIds &&
            it.state == DownloadQueueState.QUEUED
        ) {
            it.copy(state = DownloadQueueState.PAUSED)
        } else {
            it
        }
    }
}

internal fun mergeDownloadQueue(
    queue: List<DownloadRequest>,
    songs: List<SongItem>,
    enqueuedAt: Long,
): List<DownloadRequest> {
    val requests = queue.toMutableList()
    val indexes = mutableMapOf<String, Int>()
    requests.forEachIndexed { index, request -> indexes.putIfAbsent(request.song.id, index) }
    songs.filterNot { it.isUnavailable }.forEach { song ->
        val index = indexes[song.id]
        val request = DownloadRequest(song = song, enqueuedAt = enqueuedAt)
        if (index == null) {
            indexes[song.id] = requests.size
            requests += request
        } else if (!requests[index].state.isRunnable) {
            requests[index] = request
        }
    }
    return requests
}

@Serializable
internal data class DownloadRequest(
    val song: SongItem,
    val state: DownloadQueueState = DownloadQueueState.QUEUED,
    val enqueuedAt: Long,
    val updatedAt: Long = enqueuedAt,
    val downloadedBytes: Long = 0L,
    val totalBytes: Long? = null,
    val attemptCount: Int = 0,
    val lastError: String? = null,
)

@Serializable
internal enum class DownloadQueueState {
    QUEUED,
    RUNNING,
    PAUSED,
    FAILED,
    COMPLETED,
    CANCELLED,
}

internal val DownloadQueueState.isRunnable: Boolean
    get() = this == DownloadQueueState.QUEUED || this == DownloadQueueState.RUNNING

internal val DownloadQueueState.isTerminal: Boolean
    get() = this == DownloadQueueState.FAILED || this == DownloadQueueState.COMPLETED

internal const val DOWNLOAD_PLAYBACK_GUARD_MS = 3L * 60L * 1000L

internal fun downloadGuardActive(
    queue: List<DownloadRequest>,
    songId: String,
    nowMs: Long,
    lastActivityAtMs: Long? = null,
): Boolean {
    if (lastActivityAtMs != null && nowMs - lastActivityAtMs in 0..DOWNLOAD_PLAYBACK_GUARD_MS) return true
    return queue.any { request ->
        request.song.id == songId &&
            (
                request.state.isRunnable ||
                    request.state == DownloadQueueState.PAUSED ||
                    (
                        request.state.isTerminal &&
                            nowMs - request.updatedAt in 0..DOWNLOAD_PLAYBACK_GUARD_MS
                    )
            )
    }
}

internal fun Iterable<DownloadQueueState>.isTerminalBatch(): Boolean = any() && all { it.isTerminal }

internal fun downloadCompletionSummary(queue: List<DownloadRequest>): Pair<Int, Int>? {
    val requests = queue.filterNot { it.state == DownloadQueueState.CANCELLED }
    if (!requests.map { it.state }.isTerminalBatch()) return null
    val completed = requests.count { it.state == DownloadQueueState.COMPLETED }
    return completed to (requests.size - completed)
}

internal enum class DownloadFailureCode { STORAGE_FULL, STORAGE_ACCESS, NETWORK, INCOMPLETE, OTHER }

internal fun downloadFailureCode(error: Throwable): DownloadFailureCode {
    val causes = generateSequence(error) { it.cause }.take(16).toList()
    return when {
        causes.any {
            it is InsufficientAudioStorageException || (it is ErrnoException && it.errno == OsConstants.ENOSPC)
        } -> DownloadFailureCode.STORAGE_FULL

        causes.any { it is SecurityException } -> DownloadFailureCode.STORAGE_ACCESS

        causes.any { it is SocketException || it is SocketTimeoutException || it is UnknownHostException } -> DownloadFailureCode.NETWORK

        // NO_PLAYABLE_STREAM means resolution failed before a complete
        // file was even offered; calling that "YouTube did not provide the
        // complete audio" misstates the failure. Reserve INCOMPLETE for a
        // transfer that really ended short.
        causes.any {
            it is IncompleteAudioDownloadException || it is SabrProtocolException
        } -> DownloadFailureCode.INCOMPLETE

        else -> DownloadFailureCode.OTHER
    }
}

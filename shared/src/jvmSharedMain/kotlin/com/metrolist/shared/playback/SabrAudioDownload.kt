package com.metrolist.shared.playback

import com.metrolist.innertubex.extraction.AudioQuality
import com.metrolist.innertubex.extraction.ContentHints
import com.metrolist.innertubex.sabr.ExperimentalSabrApi
import com.metrolist.innertubex.sabr.SabrChunk
import com.metrolist.shared.settings.Settings
import com.metrolist.shared.state.GlobalYouTube
import com.metrolist.shared.state.GlobalYouTubeRepository
import com.metrolist.shared.youtube.logging.MetrolistInnerTubeLogger
import com.metrolist.shared.youtube.playback.PlaybackResource
import com.metrolist.shared.youtube.playback.sabrAudioPlaybackChunks
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.withContext
import java.io.File
import java.io.IOException
import java.util.concurrent.atomic.AtomicLong

@OptIn(ExperimentalSabrApi::class)
suspend fun downloadSabrAudio(
    resource: PlaybackResource,
    destination: File,
    awaitReady: suspend () -> Unit = {},
    onProgress: (Long, Long?) -> Unit = { _, _ -> },
    maxBytes: Long = 512L * 1024 * 1024,
) {
    val bootstrap = requireNotNull(resource.sabrBootstrap)
    val quality = runCatching { AudioQuality.valueOf(Settings.shared.audioQuality) }.getOrDefault(AudioQuality.AUTO)
    val chunks =
        renewingSabrDownload(
            resource,
            openStream = { current, positionMs ->
                // Use the same SABR stream wrapper as playback. The raw
                // download stream omitted playback's no-progress allowance
                // (the first SABR response can ask for a backoff before it
                // supplies audio), its advancing player position, and its
                // attestation-pending handling, so a stream that plays
                // could still fail as a download after a few seconds.
                val playbackPositionMs = AtomicLong(positionMs)
                sabrAudioPlaybackChunks(
                    httpClient = GlobalYouTube.client,
                    bootstrap = checkNotNull(current.sabrBootstrap),
                    playbackPositionMs = { playbackPositionMs.get() },
                    initialPlayerTimeMs = positionMs,
                    tokenSupplier = current.sabrTokenSupplier,
                    onAttestationPending = current.onSabrAttestationPending,
                    logger = MetrolistInnerTubeLogger,
                ).onEach { chunk ->
                    val startMs = chunk.startMs
                    val durationMs = chunk.durationMs
                    if (startMs != null && durationMs != null && startMs >= 0L && durationMs >= 0L) {
                        playbackPositionMs.updateAndGet { currentPosition ->
                            maxOf(currentPosition, startMs + durationMs)
                        }
                    }
                }
            },
            renew = { current ->
                val resolver =
                    GlobalYouTubeRepository.streamResolver
                        ?: throw IncompleteAudioDownloadException("SABR download renewal is unavailable")
                resolver.resolveRemote(
                    current.videoId,
                    ContentHints(
                        wantVideo = false,
                        sabrFirst = true,
                        playbackClientOverrideId = current.profileId.removeSuffix("__nopo").removeSuffix("__po"),
                    ).withStreamCapabilities(allowHls = false, allowSabr = true, allowBoundedRange = true),
                    quality,
                    refresh = true,
                    // Renewal chaining is how a tokenless SABR stream
                    // delivers the complete file: each fresh link continues
                    // where the cut one stopped. Requiring a token here
                    // made the renewal fail and the download never finish.
                    requireTokenizedStream = false,
                    download = true,
                )
            },
        )
    writeSabrAudio(
        chunks,
        destination,
        bootstrap.contentLengthBytes ?: resource.contentLengthBytes,
        awaitReady,
        onProgress,
        maxBytes,
        expectedDurationMs = bootstrap.durationMs,
    )
}

internal suspend fun writeSabrAudio(
    chunks: Flow<SabrChunk>,
    destination: File,
    contentLength: Long?,
    awaitReady: suspend () -> Unit = {},
    onProgress: (Long, Long?) -> Unit = { _, _ -> },
    maxBytes: Long = 512L * 1024 * 1024,
    expectedDurationMs: Long? = null,
) {
    try {
        withContext(Dispatchers.IO) {
            destination.outputStream().buffered().use { output ->
                collectSabrAudio(
                    chunks,
                    contentLength,
                    maxBytes,
                    expectedDurationMs = expectedDurationMs,
                    awaitReady = awaitReady,
                    onProgress = onProgress,
                ) { _, bytes, length ->
                    if (destination.absoluteFile.parentFile!!.usableSpace <= length + 16L * 1024 * 1024) {
                        throw IOException("Insufficient space for audio download")
                    }
                    output.write(bytes, 0, length)
                }
            }
        }
    } catch (error: Throwable) {
        destination.delete()
        throw error
    }
}

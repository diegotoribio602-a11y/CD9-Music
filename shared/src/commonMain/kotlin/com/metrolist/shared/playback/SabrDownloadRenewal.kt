package com.metrolist.shared.playback

import com.metrolist.innertubex.sabr.SabrChunk
import com.metrolist.shared.youtube.playback.PlaybackResource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.flow.transformWhile
import kotlinx.io.IOException

internal fun renewingSabrDownload(
    resource: PlaybackResource,
    openStream: (PlaybackResource, Long) -> Flow<SabrChunk>,
    renew: suspend (PlaybackResource) -> PlaybackResource,
): Flow<SabrChunk> =
    flow {
        var current = resource
        var written = 0L
        var positionMs = 0L
        var renewed = false
        var renewals = 0
        while (true) {
            val sessionStartMs = positionMs
            val sessionStartBytes = written
            var needsRenewal = false
            var streamFailure: Exception? = null
            try {
                openStream(current, sessionStartMs)
                    .transformWhile { chunk ->
                        if (chunk.startRange > written || (!renewed && chunk.startRange != written)) {
                            throw IncompleteAudioDownloadException("SABR download has a gap or overlapping bytes")
                        }
                        if (chunk.endRangeExclusive > written) {
                            // Renewed sessions repeat initialization and may repeat the boundary segment.
                            val overlap = (written - chunk.startRange).toInt()
                            val remaining =
                                if (overlap == 0) {
                                    chunk
                                } else {
                                    chunk.copy(
                                        data = chunk.data.copyOfRange(overlap, chunk.data.size),
                                        startRange = written,
                                    )
                                }
                            emit(remaining)
                            written = chunk.endRangeExclusive
                            val start = chunk.startMs
                            val duration = chunk.durationMs
                            if (start != null && duration != null && start >= 0L && duration >= 0L && start <= Long.MAX_VALUE - duration) {
                                positionMs = maxOf(positionMs, start + duration)
                            }
                        }
                        val bootstrap = checkNotNull(current.sabrBootstrap)
                        needsRenewal = TokenlessStreamRenewal.needsRenewal(current) &&
                            positionMs - sessionStartMs >= TokenlessStreamRenewal.RENEW_AFTER_MEDIA_MS &&
                            positionMs < bootstrap.durationMs &&
                            written != (bootstrap.contentLengthBytes ?: current.contentLengthBytes)
                        !needsRenewal
                    }.collect { emit(it) }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: Exception) {
                streamFailure = error
            }

            val bootstrap = checkNotNull(current.sabrBootstrap)
            val expectedBytes = bootstrap.contentLengthBytes ?: current.contentLengthBytes
            val incomplete =
                written < (expectedBytes ?: Long.MAX_VALUE) &&
                    (expectedBytes != null || positionMs < bootstrap.durationMs)
            val madeProgress = written > sessionStartBytes || positionMs > sessionStartMs
            // A cut can arrive before the proactive 45-second renewal
            // point, or as a stream exception instead of a clean end. The
            // old code only renewed at that threshold, so an early cut was
            // reported as "complete audio not provided" even though a
            // fresh session could resume from the exact byte/position.
            // Require progress in this session so a dead stream cannot
            // renew forever without delivering anything.
            val shouldRenew =
                renewals < MAX_SABR_DOWNLOAD_RENEWALS &&
                    madeProgress &&
                    (needsRenewal || incomplete)
            if (!shouldRenew) {
                streamFailure?.let { throw it }
                break
            }
            val fresh = renew(current)
            if (!current.hasSameSabrAudioForDownload(fresh, written)) {
                throw IncompleteAudioDownloadException("Renewed SABR download changed audio representation")
            }
            current = fresh
            renewed = true
            renewals++
        }
    }

private const val MAX_SABR_DOWNLOAD_RENEWALS = 12

/**
 * Download renewal identity. The strict playback identity also requires
 * identical content-length metadata; a fresh session for the same format,
 * track and duration can legitimately report a different byte total, and
 * rejecting it made the whole download fail. Duration is verified again
 * when the collected file is complete. A different format/track/duration
 * is still rejected once bytes have been written, because appending a
 * different representation would corrupt the file.
 */
internal fun PlaybackResource.hasSameSabrAudioForDownload(
    other: PlaybackResource,
    writtenBytes: Long,
): Boolean {
    val first = sabrBootstrap ?: return false
    val second = other.sabrBootstrap ?: return false
    if (writtenBytes == 0L) return first.videoId == second.videoId
    return first.videoId == second.videoId &&
        first.audioFormat.itag == second.audioFormat.itag &&
        first.audioFormat.xtags == second.audioFormat.xtags &&
        first.audioTrackId == second.audioTrackId &&
        first.isDrc == second.isDrc &&
        first.mimeType == second.mimeType &&
        first.durationMs == second.durationMs
}

class IncompleteAudioDownloadException(
    message: String,
) : IOException(message)

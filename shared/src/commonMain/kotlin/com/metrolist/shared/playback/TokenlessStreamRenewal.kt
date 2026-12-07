package com.metrolist.shared.playback

import com.metrolist.innertubex.extraction.strategy.PlaybackClientCatalog
import com.metrolist.shared.youtube.playback.PlaybackEventKind
import com.metrolist.shared.youtube.playback.PlaybackEventLog
import com.metrolist.shared.youtube.playback.PlaybackResource
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.withTimeoutOrNull

object TokenlessStreamRenewal {
    const val RENEW_AFTER_MEDIA_MS = 45_000L
    internal const val BACKGROUND_RENEW_AFTER_MEDIA_MS = 40_000L

    // A healthy buffer means the current link is still delivering: swapping the
    // source then only risks an audible chop. Renew only once the buffer ahead
    // has drained to this level (or is critically low), so songs whose link
    // keeps working never swap mid-song at all.
    internal const val RENEW_BUFFER_AHEAD_MS = 30_000L
    internal const val CRITICAL_BUFFER_AHEAD_MS = 10_000L

    // A fresh chained link whose buffer is still critically low must not
    // re-renew at once: re-resolving cannot fix a slow network and only
    // competes with playback. Wait for this much progress on the new link.
    internal const val CHAINED_CRITICAL_MIN_PROGRESS_MS = 20_000L
    internal const val RESOLVE_TIMEOUT_MS = 10_000L
    internal const val RETRY_DELAY_MS = 5_000L
    internal const val MAX_ATTEMPTS = 6

    // Every tokenless stream can be cut after roughly a minute, VISIONOS 0.1
    // included (confirmed on device), so all of them need renewal.
    fun needsRenewal(resource: PlaybackResource): Boolean =
        resource.profileId.endsWith("__nopo") &&
            resource.clientName != "local" && !resource.isLive

    private val tokenlessProfiles = PlaybackClientCatalog.manifests.map { "${it.id}__nopo" }.toSet()

    private fun renewalExclusions(current: PlaybackResource): Set<String> =
        tokenlessProfiles + current.profileId

    fun recoveryExclusions(
        resource: PlaybackResource?,
        positionMs: Long,
    ): Set<String> =
        if (resource != null && needsRenewal(resource) && positionMs >= RENEW_AFTER_MEDIA_MS) {
            renewalExclusions(resource)
        } else {
            emptySet()
        }

    suspend fun observe(
        resources: StateFlow<PlaybackResource?>,
        positions: StateFlow<Long>,
        isActive: () -> Boolean,
        bufferedAheadMs: () -> Long = { RENEW_BUFFER_AHEAD_MS },
        renew: suspend (PlaybackResource) -> Boolean,
    ) {
        // After a successful renewal the fresh tokenless link is emitted as a
        // new resource for the SAME song, already past the progress threshold
        // with the same drained buffer that triggered the renewal. Without
        // remembering that, the absolute-position condition fires again
        // immediately and the app re-resolves the link over and over for the
        // rest of the song, competing with playback (choppy audio). A chained
        // renewal must wait for another full window of media progress on the
        // fresh link; only a genuinely new/restored resource may renew from
        // its absolute position.
        var lastRenewedVideoId: String? = null
        resources.collectLatest { resource ->
            if (resource == null || !needsRenewal(resource)) return@collectLatest
            val chainedRenewal = resource.videoId == lastRenewedVideoId
            var previousPosition = positions.value
            var mediaProgress = 0L
            repeat(MAX_ATTEMPTS) { attempt ->
                positions.first { position ->
                    mediaProgress += (position - previousPosition).coerceAtLeast(0L)
                    previousPosition = position
                    val nearEnd = resource.durationSeconds?.takeIf { it > 0L }?.let { it * 1_000L - position <= 15_000L } == true
                    val bufferedAhead = bufferedAheadMs().coerceAtLeast(0L)
                    val fullyBuffered =
                        resource.durationSeconds?.takeIf { it > 0L }?.let { position + bufferedAhead >= it * 1_000L - 2_000L } == true
                    val dueByProgress =
                        (mediaProgress >= BACKGROUND_RENEW_AFTER_MEDIA_MS ||
                            (!chainedRenewal && position >= BACKGROUND_RENEW_AFTER_MEDIA_MS)) &&
                            bufferedAhead <= RENEW_BUFFER_AHEAD_MS
                    val criticallyDrained =
                        bufferedAhead <= CRITICAL_BUFFER_AHEAD_MS &&
                            if (chainedRenewal) mediaProgress >= CHAINED_CRITICAL_MIN_PROGRESS_MS else position >= 15_000L
                    isActive() && !nearEnd && !fullyBuffered && (dueByProgress || criticallyDrained)
                }
                if (renew(resource)) {
                    lastRenewedVideoId = resource.videoId
                    return@collectLatest
                }
                if (attempt < MAX_ATTEMPTS - 1) delay(RETRY_DELAY_MS)
            }
        }
    }

    suspend fun renew(
        current: PlaybackResource,
        positionMs: () -> Long,
        isCurrent: () -> Boolean,
        resolve: suspend (Set<String>) -> PlaybackResource,
        replace: suspend (PlaybackResource) -> Boolean,
    ): Boolean {
        val excluded = renewalExclusions(current)
        if (!needsRenewal(current) || !isCurrent()) return false
        PlaybackEventLog.info(
            PlaybackEventKind.RECOVERY,
            "Proactive tokenless stream re-resolution started.",
            videoId = current.videoId,
            clientName = current.clientName,
            profileId = current.profileId,
            details = mapOf("positionMs" to positionMs().toString(), "selection" to "automatic"),
        )
        try {
            val fresh =
                supervisorScope {
                    val pending =
                        async {
                            val tokenResource =
                                try {
                                    withTimeoutOrNull(RESOLVE_TIMEOUT_MS) { resolve(excluded) }
                                } catch (cancelled: CancellationException) {
                                    throw cancelled
                                } catch (_: Exception) {
                                    null
                                }
                            val tokenized =
                                tokenResource?.takeIf { it.videoId == current.videoId && !needsRenewal(it) }
                            if (tokenized != null) {
                                tokenized
                            } else {
                                // No tokenized replacement: renew into a FRESH tokenless
                                // stream instead of letting the current one be cut.
                                // The new resource re-arms this renewal, chaining
                                // renewals through the whole song.
                                try {
                                    withTimeoutOrNull(RESOLVE_TIMEOUT_MS) { resolve(emptySet()) }
                                } catch (cancelled: CancellationException) {
                                    throw cancelled
                                } catch (_: Exception) {
                                    null
                                }?.takeIf {
                                    it.videoId == current.videoId &&
                                        (it.profileId != current.profileId || it.url != current.url)
                                }
                            }
                        }
                    val cancellation =
                        launch {
                            while (isCurrent()) delay(100L)
                            pending.cancel()
                        }
                    try {
                        pending.await()
                    } catch (cancelled: CancellationException) {
                        currentCoroutineContext().ensureActive()
                        if (isCurrent()) throw cancelled
                        null
                    } finally {
                        cancellation.cancel()
                    }
                }
            if (!isCurrent()) return false
            if (fresh != null) {
                PlaybackEventLog.info(
                    PlaybackEventKind.RECOVERY,
                    "Proactive stream renewal resolved a replacement.",
                    videoId = fresh.videoId,
                    clientName = fresh.clientName,
                    profileId = fresh.profileId,
                    details = mapOf("positionMs" to positionMs().toString(), "previousProfile" to current.profileId),
                )
            }
            if (fresh != null && replace(fresh)) {
                PlaybackEventLog.info(
                    PlaybackEventKind.RECOVERY,
                    "Proactive stream renewal committed at the current position.",
                    videoId = fresh.videoId,
                    clientName = fresh.clientName,
                    profileId = fresh.profileId,
                    details = mapOf("positionMs" to positionMs().toString(), "previousProfile" to current.profileId),
                )
                return true
            }
            PlaybackEventLog.warn(
                PlaybackEventKind.RECOVERY,
                "Proactive stream renewal did not prepare a replacement; retaining current playback.",
                videoId = current.videoId,
                clientName = fresh?.clientName ?: current.clientName,
                profileId = fresh?.profileId ?: current.profileId,
            )
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Exception) {
            PlaybackEventLog.warn(
                PlaybackEventKind.RECOVERY,
                "Proactive stream renewal failed; retaining current playback.",
                videoId = current.videoId,
                clientName = current.clientName,
                profileId = current.profileId,
                error = error,
            )
        }
        return false
    }
}

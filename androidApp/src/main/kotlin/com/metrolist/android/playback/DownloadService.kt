package com.metrolist.android.playback

import android.app.Notification
import android.app.Service
import android.content.Context
import android.content.Intent
import android.content.pm.ServiceInfo
import android.os.Build
import android.os.IBinder
import androidx.core.app.NotificationCompat
import androidx.core.app.ServiceCompat
import androidx.core.content.ContextCompat
import com.metrolist.android.App
import com.metrolist.android.R
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.koin.core.context.GlobalContext
import timber.log.Timber

class DownloadService : Service() {
    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val manager: SongDownloadManager by lazy { GlobalContext.get().get() }
    private val drainLock = Any()
    private var drainJob: Job? = null
    private var drainRequested = false
    private var latestStartId = 0
    private var foregroundStarted = false

    override fun onStartCommand(
        intent: Intent?,
        flags: Int,
        startId: Int,
    ): Int {
        synchronized(drainLock) { latestStartId = startId }

        // A service started with startForegroundService() must call
        // startForeground() promptly, even if app infrastructure is not
        // ready yet. Returning or stopping without doing so can make Android
        // kill the whole app with "the app stopped working". Enter the
        // foreground first; only then decide whether downloads can run.
        if (!(application as App).infrastructureReady) {
            enterForeground()
            pauseQueueSafely()
            stopForegroundAndSelf(startId)
            return START_NOT_STICKY
        }

        // Every startForegroundService() call needs its own startForeground(),
        // even while already in the foreground.
        if (enterForeground()) {
            drainQueue(startId)
        } else {
            pauseQueueSafely()
            stopForegroundAndSelf(startId)
        }
        return START_NOT_STICKY
    }

    /**
     * Returns true only when the queue may be drained. If the detailed
     * aggregate notification cannot be built, a plain fallback notification
     * is still posted so the foreground-service contract is satisfied; the
     * queue is then paused for a later retry instead of crashing the app.
     */
    private fun enterForeground(): Boolean {
        val foregroundType =
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
                ServiceInfo.FOREGROUND_SERVICE_TYPE_DATA_SYNC
            } else {
                0
            }
        try {
            ServiceCompat.startForeground(
                this,
                SongDownloadManager.NOTIFICATION_ID,
                manager.aggregateNotification(),
                foregroundType,
            )
            foregroundStarted = true
            return true
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "could not enter foreground with download notification")
        }

        if (foregroundStarted) return true

        return try {
            ServiceCompat.startForeground(
                this,
                SongDownloadManager.NOTIFICATION_ID,
                fallbackNotification(),
                foregroundType,
            )
            foregroundStarted = true
            // Foreground contract satisfied, but the manager/notification
            // path failed, so do not drain the queue in this start.
            false
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "foreground download quota is unavailable")
            false
        }
    }

    private fun fallbackNotification(): Notification =
        NotificationCompat
            .Builder(this, SongDownloadManager.CHANNEL_ID)
            .setSmallIcon(R.drawable.ic_notification)
            .setContentTitle(getString(R.string.download_notification_title))
            .setCategory(NotificationCompat.CATEGORY_PROGRESS)
            .setOngoing(true)
            .setOnlyAlertOnce(true)
            .setPriority(NotificationCompat.PRIORITY_LOW)
            .build()

    private fun managerOrNull(): SongDownloadManager? =
        try {
            manager
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "download manager is unavailable")
            null
        }

    private fun pauseQueueSafely() {
        try {
            managerOrNull()?.onServiceUnavailable()
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "could not pause download queue")
        }
    }

    private fun stopForegroundAndSelf(startId: Int) {
        try {
            ServiceCompat.stopForeground(this, ServiceCompat.STOP_FOREGROUND_REMOVE)
        } catch (error: Exception) {
            Timber.tag(TAG).w(error, "could not leave foreground")
        }
        foregroundStarted = false
        stopSelfResult(startId)
    }

    override fun onBind(intent: Intent?): IBinder? = null

    override fun onTimeout(
        startId: Int,
        fgsType: Int,
    ) {
        pauseQueueSafely()
        stopForegroundAndSelf(startId)
    }

    override fun onDestroy() {
        serviceScope.cancel()
        super.onDestroy()
    }

    private fun drainQueue(startId: Int) {
        synchronized(drainLock) {
            latestStartId = startId
            if (drainJob?.isActive == true) {
                drainRequested = true
                return
            }
            drainRequested = false
            drainJob =
                serviceScope.launch {
                    var completedStartId = startId
                    try {
                        (application as App).startup.await()
                        manager.resetInterruptedDownloads()
                        do {
                            while (isActive && manager.processNext()) {
                            }
                        } while (
                            synchronized(drainLock) {
                                if (drainRequested) {
                                    drainRequested = false
                                    true
                                } else {
                                    completedStartId = latestStartId
                                    false
                                }
                            }
                        )
                        try {
                            manager.flushQueue()
                        } catch (error: Exception) {
                            Timber.tag(TAG).w(error, "failed to persist download queue")
                        }
                        if (!manager.hasRunnableDownloads() && stopSelfResult(completedStartId)) {
                            ServiceCompat.stopForeground(
                                this@DownloadService,
                                ServiceCompat.STOP_FOREGROUND_REMOVE,
                            )
                            foregroundStarted = false
                        }
                    } catch (cancelled: CancellationException) {
                        throw cancelled
                    } catch (error: Exception) {
                        // A queue/storage/notification failure must pause the
                        // work for a later retry, never crash the whole app.
                        Timber.tag(TAG).w(error, "download queue stopped; pausing for retry")
                        pauseQueueSafely()
                        stopForegroundAndSelf(completedStartId)
                    } finally {
                        synchronized(drainLock) {
                            if (drainJob === coroutineContext[Job]) drainJob = null
                        }
                    }
                }
        }
    }

    companion object {
        private const val TAG = "DownloadService"

        fun start(context: Context): Boolean =
            try {
                ContextCompat.startForegroundService(context, Intent(context, DownloadService::class.java))
                true
            } catch (error: Exception) {
                Timber.tag(TAG).w(error, "foreground download service start deferred")
                try {
                    GlobalContext.get().get<SongDownloadManager>().onServiceUnavailable()
                } catch (managerError: Exception) {
                    Timber.tag(TAG).w(managerError, "download manager is unavailable")
                }
                false
            }

        fun stop(context: Context) {
            context.stopService(Intent(context, DownloadService::class.java))
        }
    }
}

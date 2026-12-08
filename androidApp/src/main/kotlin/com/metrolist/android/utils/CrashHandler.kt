/**
 * Metrolist Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.metrolist.android.utils

import android.content.Context
import android.content.Intent
import android.os.Build
import android.os.Handler
import android.os.Looper
import android.os.Process
import android.provider.MediaStore
import android.content.ContentValues
import android.os.Environment
import java.io.PrintWriter
import java.io.StringWriter
import java.util.Date
import com.metrolist.android.BuildConfig
import com.metrolist.android.ui.screens.CrashActivity
import com.metrolist.shared.crash.CrashReport
import com.metrolist.shared.crash.FatalCrashHandler
import com.metrolist.shared.crash.FileCrashStore
import com.metrolist.shared.settings.Settings
import java.io.File

object CrashHandler {
    const val EXTRA_CRASH_ID = "crash_id"
    const val ACTION_LOGS = "com.metrolist.music.action.CRASH_LOGS"
    const val EXTRA_FAILED_PROCESS = "failed_process"

    fun store(context: Context) = FileCrashStore(File(context.filesDir, "crashes"))

    fun record(
        context: Context,
        error: Throwable,
        thread: Thread = Thread.currentThread(),
    ): String {
        val report =
            CrashReport.create(
                "${BuildConfig.VERSION_NAME} (${BuildConfig.VERSION_CODE})",
                "Android ${Build.VERSION.RELEASE} (${Build.VERSION.SDK_INT}) / ${Build.MANUFACTURER} ${Build.MODEL} / ${thread.name}",
                error,
            )
        store(context).save(report)
        return report.id
    }

    fun launch(
        context: Context,
        id: String,
        terminateAfterHandoff: Boolean = false,
    ) {
        context.startActivity(
            Intent(context, CrashActivity::class.java).apply {
                putExtra(EXTRA_CRASH_ID, id)
                if (terminateAfterHandoff) putExtra(EXTRA_FAILED_PROCESS, Process.myPid())
                addFlags(Intent.FLAG_ACTIVITY_NEW_TASK or Intent.FLAG_ACTIVITY_CLEAR_TASK)
            },
        )
    }

    fun logsIntent(context: Context): Intent = Intent(context, CrashActivity::class.java).setAction(ACTION_LOGS)

    // Diagnostic 1.0.21: local evidence only, nothing sent automatically.
    fun appendDiagnostic(context: Context, title: String, body: String) {
        runCatching {
            val text = "\n=== $title ${Date()} ===\n$body\n"
            if (Build.VERSION.SDK_INT >= 29) {
                val resolver = context.contentResolver
                val uri = resolver.query(
                    MediaStore.Downloads.EXTERNAL_CONTENT_URI,
                    arrayOf(MediaStore.Downloads._ID),
                    "${MediaStore.Downloads.DISPLAY_NAME}=?",
                    arrayOf("CD9-diagnostico.txt"), null,
                )?.use { c -> if (c.moveToFirst()) android.net.Uri.withAppendedPath(MediaStore.Downloads.EXTERNAL_CONTENT_URI, c.getLong(0).toString()) else null }
                    ?: resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, ContentValues().apply {
                        put(MediaStore.Downloads.DISPLAY_NAME, "CD9-diagnostico.txt")
                        put(MediaStore.Downloads.MIME_TYPE, "text/plain")
                        put(MediaStore.Downloads.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS)
                    })
                uri?.let { resolver.openOutputStream(it, "wa")?.use { out -> out.write(text.toByteArray()) } }
            } else {
                File(context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS), "CD9-diagnostico.txt").appendText(text)
            }
        }
    }

    private fun stackOf(t: Throwable): String {
        val sw = StringWriter(); t.printStackTrace(PrintWriter(sw)); return sw.toString()
    }

    fun install(context: Context) {
        val appContext = context.applicationContext ?: context
        // ANR watchdog: if main thread stops answering >6s, save its stack once per block.
        Thread({
            var lastBeat = System.currentTimeMillis()
            var reported = false
            val handler = Handler(Looper.getMainLooper())
            while (true) {
                handler.post { lastBeat = System.currentTimeMillis(); reported = false }
                Thread.sleep(2000)
                if (System.currentTimeMillis() - lastBeat > 6000 && !reported) {
                    reported = true
                    val main = Looper.getMainLooper().thread
                    appendDiagnostic(appContext, "POSIBLE ANR hilo principal bloqueado",
                        main.stackTrace.joinToString("\n") { "  at $it" })
                }
            }
        }, "Cd9DiagnosticWatchdog").apply { isDaemon = true; start() }
        val fallback = Thread.getDefaultUncaughtExceptionHandler()
        Thread.setDefaultUncaughtExceptionHandler(
            FatalCrashHandler(fallback) { thread, throwable ->
                appendDiagnostic(appContext, "CRASH hilo ${thread.name}", stackOf(throwable))
                launch(context, record(context, throwable, thread))
                Thread({ runCatching { Settings.shared.flush() } }, "CrashSettingsFlush").apply {
                    isDaemon = true
                    start()
                    join(500)
                }
                fallback?.uncaughtException(thread, throwable)
            },
        )
    }
}

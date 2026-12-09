/**
 * Metrolist Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.metrolist.android.utils

import android.app.ActivityManager
import android.app.ApplicationExitInfo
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
import android.widget.Toast
import java.io.File
import java.util.concurrent.atomic.AtomicLong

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

    // Diagnostic 1.0.22: local evidence only, nothing sent automatically.
    // The file is created proactively on launch so Diego can confirm it
    // exists in Descargas before reproducing; on each launch the system
    // historical exit reasons (ANR/crash traces, Android 11+) are appended.
    private const val DIAG_NAME = "CD9-diagnostico.txt"
    private const val DIAG_PREFS = "cd9_diagnostic"

    private fun writeToDownloads(context: Context, text: String): Boolean {
        if (Build.VERSION.SDK_INT < 29) return false
        val resolver = context.contentResolver
        // Try appending to our existing file first.
        runCatching {
            resolver.query(
                MediaStore.Downloads.EXTERNAL_CONTENT_URI,
                arrayOf(MediaStore.Downloads._ID),
                "${MediaStore.Downloads.DISPLAY_NAME}=?",
                arrayOf(DIAG_NAME), null,
            )?.use { c ->
                while (c.moveToNext()) {
                    val uri = android.net.Uri.withAppendedPath(
                        MediaStore.Downloads.EXTERNAL_CONTENT_URI, c.getLong(0).toString())
                    val ok = runCatching {
                        resolver.openOutputStream(uri, "wa")?.use { it.write(text.toByteArray()) } != null
                    }.getOrDefault(false)
                    if (ok) return true
                }
            }
        }
        // Otherwise create it.
        return runCatching {
            val uri = resolver.insert(MediaStore.Downloads.EXTERNAL_CONTENT_URI, ContentValues().apply {
                put(MediaStore.Downloads.DISPLAY_NAME, DIAG_NAME)
                put(MediaStore.Downloads.MIME_TYPE, "text/plain")
                put(MediaStore.Downloads.RELATIVE_PATH, Environment.DIRECTORY_DOWNLOADS)
            }) ?: return false
            resolver.openOutputStream(uri, "w")?.use { it.write(text.toByteArray()) } != null
        }.getOrDefault(false)
    }

    /** Returns true when the text landed in the public Descargas folder. */
    fun appendDiagnostic(context: Context, title: String, body: String): Boolean {
        val text = "\n=== $title ${Date()} ===\n$body\n"
        if (writeToDownloads(context, text)) return true
        // Fallbacks so evidence is never lost silently.
        runCatching {
            File(context.getExternalFilesDir(Environment.DIRECTORY_DOWNLOADS), DIAG_NAME).appendText(text)
        }
        runCatching { File(context.filesDir, DIAG_NAME).appendText(text) }
        return false
    }

    private fun reasonName(reason: Int): String = when (reason) {
        ApplicationExitInfo.REASON_ANR -> "ANR (no responde)"
        ApplicationExitInfo.REASON_CRASH -> "CRASH"
        ApplicationExitInfo.REASON_CRASH_NATIVE -> "CRASH NATIVO"
        ApplicationExitInfo.REASON_EXIT_SELF -> "salida propia"
        ApplicationExitInfo.REASON_SIGNALED -> "señal"
        ApplicationExitInfo.REASON_LOW_MEMORY -> "poca memoria"
        ApplicationExitInfo.REASON_EXCESSIVE_RESOURCE_USAGE -> "uso excesivo de recursos"
        ApplicationExitInfo.REASON_USER_REQUESTED -> "pedido por usuario"
        ApplicationExitInfo.REASON_USER_STOPPED -> "detenida por usuario"
        ApplicationExitInfo.REASON_DEPENDENCY_DIED -> "dependencia murió"
        ApplicationExitInfo.REASON_INITIALIZATION_FAILURE -> "fallo de inicialización"
        ApplicationExitInfo.REASON_PERMISSION_CHANGE -> "cambio de permiso"
        else -> "razón $reason"
    }

    private fun collectHistoricalExits(context: Context) {
        if (Build.VERSION.SDK_INT < 30) return
        runCatching {
            val am = context.getSystemService(ActivityManager::class.java) ?: return
            val exits = am.getHistoricalProcessExitReasons(context.packageName, 0, 10)
            val prefs = context.getSharedPreferences(DIAG_PREFS, Context.MODE_PRIVATE)
            val seen = (prefs.getStringSet("seen_exits", emptySet()) ?: emptySet()).toMutableSet()
            val fresh = exits.filter { info ->
                val key = "${info.timestamp}:${info.pid}:${info.reason}"
                key !in seen && info.reason in intArrayOf(
                    ApplicationExitInfo.REASON_ANR,
                    ApplicationExitInfo.REASON_CRASH,
                    ApplicationExitInfo.REASON_CRASH_NATIVE,
                    ApplicationExitInfo.REASON_SIGNALED,
                    ApplicationExitInfo.REASON_EXCESSIVE_RESOURCE_USAGE,
                )
            }
            for (info in fresh) {
                val trace = runCatching {
                    info.traceInputStream?.use { String(it.readBytes()).take(300_000) }
                }.getOrNull()
                appendDiagnostic(
                    context,
                    "SALIDA DEL SISTEMA ${reasonName(info.reason)}",
                    "fecha=${Date(info.timestamp)} proceso=${info.processName} pid=${info.pid} " +
                        "estado=${info.status} descripcion=${info.description}\n" +
                        (trace ?: "(sin traza del sistema)"),
                )
                seen += "${info.timestamp}:${info.pid}:${info.reason}"
            }
            prefs.edit().putStringSet("seen_exits", seen).apply()
        }
    }

    private fun stackOf(t: Throwable): String {
        val sw = StringWriter(); t.printStackTrace(PrintWriter(sw)); return sw.toString()
    }

    fun install(context: Context, mainProcess: Boolean = true) {
        val appContext = context.applicationContext ?: context
        if (mainProcess) {
            // Proactive file creation + historical exit collection + one
            // visible confirmation per version, shortly after launch.
            Handler(Looper.getMainLooper()).postDelayed({
                Thread({
                    val inDownloads = appendDiagnostic(
                        appContext, "DIAGNOSTICO ACTIVO ${BuildConfig.VERSION_NAME}",
                        "Archivo creado por CD9 Music al abrir. Reproduce la falla y comparte este archivo.",
                    )
                    collectHistoricalExits(appContext)
                    val prefs = appContext.getSharedPreferences(DIAG_PREFS, Context.MODE_PRIVATE)
                    if (prefs.getString("toast_version", null) != BuildConfig.VERSION_NAME) {
                        prefs.edit().putString("toast_version", BuildConfig.VERSION_NAME).apply()
                        Handler(Looper.getMainLooper()).post {
                            Toast.makeText(
                                appContext,
                                if (inDownloads) "Diagnóstico CD9 activo: archivo en Descargas"
                                else "Diagnóstico CD9 activo: no se pudo crear en Descargas",
                                Toast.LENGTH_LONG,
                            ).show()
                        }
                    }
                }, "Cd9DiagnosticLaunch").apply { isDaemon = true; start() }
            }, 1500)
            // ANR watchdog: main thread unresponsive >5s -> all thread stacks.
            Thread({
                val lastBeat = AtomicLong(System.currentTimeMillis())
                var reported = false
                val handler = Handler(Looper.getMainLooper())
                while (true) {
                    handler.post { lastBeat.set(System.currentTimeMillis()) }
                    Thread.sleep(1000)
                    val blockedMs = System.currentTimeMillis() - lastBeat.get()
                    if (blockedMs > 5000 && !reported) {
                        reported = true
                        val dump = Thread.getAllStackTraces().entries.joinToString("\n\n") { (t, frames) ->
                            "Hilo ${t.name} (${t.state}):\n" + frames.joinToString("\n") { "  at $it" }
                        }.take(300_000)
                        appendDiagnostic(appContext, "POSIBLE ANR hilo principal bloqueado ${blockedMs}ms", dump)
                    }
                    if (blockedMs <= 5000) reported = false
                }
            }, "Cd9DiagnosticWatchdog").apply { isDaemon = true; start() }
        }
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

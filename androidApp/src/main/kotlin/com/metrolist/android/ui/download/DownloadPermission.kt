/**
 * Metrolist Project (C) 2026
 * Licensed under GPL-3.0 | See git history for contributors
 */

package com.metrolist.android.ui.download

import androidx.compose.runtime.Composable
import androidx.compose.runtime.remember

/**
 * Downloads must never interrupt the song that is playing. Asking for the
 * notification permission here popped a system alert over the player on the
 * first download (which a screen reader did not announce clearly) and the
 * current song was lost. The download itself does not need that permission:
 * without it Android simply does not show the progress notification, while
 * the button state and accessibility announcements still report progress.
 * So this gate is now a pass-through and no alert is shown.
 */
@Composable
fun rememberDownloadPermissionGate(): (() -> Unit) -> Unit =
    remember {
        { action -> action() }
    }

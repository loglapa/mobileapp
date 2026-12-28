package coredevices.pebble.ui

import androidx.compose.foundation.Image
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.ImageBitmap
import androidx.compose.ui.unit.dp
import androidx.lifecycle.compose.LifecycleResumeEffect
import coreapp.pebble.generated.resources.Res
import coreapp.pebble.generated.resources.contact_dev_capture
import coreapp.pebble.generated.resources.contact_dev_capture_failed
import coreapp.pebble.generated.resources.contact_dev_capture_hint
import coreapp.pebble.generated.resources.contact_dev_attach_capture
import coreapp.pebble.generated.resources.contact_dev_connect_watch
import coreapp.pebble.generated.resources.watches_screenshot
import coreapp.util.generated.resources.cancel
import coredevices.pebble.rememberLibPebble
import coredevices.pebble.services.ContactAttachment
import io.rebble.libpebblecommon.connection.ConnectedPebbleDevice
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.jetbrains.compose.resources.stringResource
import coreapp.util.generated.resources.Res as UtilRes

internal suspend fun <T : Any> captureContactScreenshot(
    capture: suspend () -> T?,
    encode: suspend (T) -> ByteArray,
): Pair<T, ContactAttachment>? {
    return try {
        currentCoroutineContext().ensureActive()
        val image = capture() ?: return null
        currentCoroutineContext().ensureActive()
        val bytes = encode(image)
        currentCoroutineContext().ensureActive()
        if (bytes.isEmpty() || bytes.size > MAX_ATTACHMENT_BYTES) return null
        image to ContactAttachment("watch-screenshot.png", "image/png", bytes)
    } catch (_: Exception) {
        // A disconnected watch can cancel its own scope while the form is still active.
        currentCoroutineContext().ensureActive()
        null
    }
}

// A cancelled connection request can outlive the dialog. Reuse its lock on reopen.
internal class ContactScreenshotLocks {
    private val locks = mutableMapOf<String, Mutex>()

    fun forWatch(id: String) = locks.getOrPut(id) { Mutex() }
}

internal class ContactScreenshotState<T : Any>(private val captureMutex: Mutex = Mutex()) {
    private var job by mutableStateOf<Job?>(null)
    val capturing get() = job != null
    var preview by mutableStateOf<Pair<T, ContactAttachment>?>(null)
        private set
    var failed by mutableStateOf(false)
        private set

    fun capture(scope: CoroutineScope, capture: suspend () -> T?, encode: suspend (T) -> ByteArray) {
        if (capturing || preview != null) return
        failed = false
        val request = scope.launch(start = CoroutineStart.LAZY) {
            val result = captureContactScreenshot({ captureMutex.withLock { capture() } }, encode)
            currentCoroutineContext().ensureActive()
            preview = result
            failed = result == null
            job = null
        }
        job = request
        request.start()
    }

    fun dismiss() {
        job?.cancel()
        job = null
        preview = null
        failed = false
    }

    fun confirm(onAttach: (ContactAttachment) -> Unit) {
        val attachment = preview?.second ?: return
        dismiss()
        onAttach(attachment)
    }
}

@Composable
internal fun ContactScreenshotDialog(
    captures: ContactScreenshotLocks,
    onDismiss: () -> Unit,
    onAttach: (ContactAttachment) -> Unit,
) {
    val watches by rememberLibPebble().watches.collectAsState(emptyList())
    val connected = watches.filterIsInstance<ConnectedPebbleDevice>()
    var selected by remember { mutableStateOf<String?>(null) }
    val watch = connected.find { it.identifier.asString == selected }
    val scope = rememberCoroutineScope()
    val state = remember(watch?.identifier) {
        watch?.let { ContactScreenshotState<ImageBitmap>(captures.forWatch(it.identifier.asString)) }
    }

    LifecycleResumeEffect(state) {
        onPauseOrDispose { state?.dismiss() }
    }

    fun cancelCapture() {
        state?.dismiss()
        onDismiss()
    }

    val result = state?.preview
    val title = stringResource(Res.string.watches_screenshot)
    AlertDialog(
        onDismissRequest = ::cancelCapture,
        title = { Text(title) },
        text = {
            Column(Modifier.verticalScroll(rememberScrollState())) {
                when {
                    connected.isEmpty() -> Text(stringResource(Res.string.contact_dev_connect_watch))
                    watch == null || state == null -> connected.forEach { device ->
                        TextButton(onClick = { selected = device.identifier.asString }) {
                            Text(device.name)
                        }
                    }
                    else -> {
                        Text(watch.name)
                        when {
                            state.capturing -> CircularProgressIndicator()
                            result != null -> Image(result.first, title, Modifier.height(180.dp))
                            state.failed -> Text(stringResource(Res.string.contact_dev_capture_failed))
                            else -> Text(stringResource(Res.string.contact_dev_capture_hint))
                        }
                    }
                }
            }
        },
        confirmButton = {
            if (watch != null && state != null && !state.capturing) {
                if (result != null) {
                    TextButton(onClick = { state.confirm(onAttach) }) {
                        Text(stringResource(Res.string.contact_dev_attach_capture))
                    }
                } else {
                    TextButton(onClick = {
                        state.capture(
                            scope,
                            capture = {
                                withContext(Dispatchers.Default) {
                                    watch.takeScreenshot()?.toImageBitmap()
                                }
                            },
                            encode = { withContext(Dispatchers.Default) { it.toPngBytes() } },
                        )
                    }) {
                        Text(stringResource(Res.string.contact_dev_capture))
                    }
                }
            }
        },
        dismissButton = {
            TextButton(onClick = ::cancelCapture) { Text(stringResource(UtilRes.string.cancel)) }
        },
    )
}

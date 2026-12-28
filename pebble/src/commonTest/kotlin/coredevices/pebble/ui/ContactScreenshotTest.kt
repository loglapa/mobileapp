package coredevices.pebble.ui

import coredevices.pebble.services.ContactAttachment
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class ContactScreenshotTest {
    @Test
    fun onlyConfirmationAttachesThePreviewOnce() = runTest {
        val state = ContactScreenshotState<String>()
        val file = ContactAttachment("notes.txt", "text/plain", byteArrayOf(1))
        var draft = listOf(file)
        val attach: (ContactAttachment) -> Unit = { draft += it }
        val png = ByteArray(MAX_ATTACHMENT_BYTES.toInt())
        state.capture(this, { "watch" }, { png })
        assertTrue(state.capturing)
        state.confirm(attach)
        testScheduler.runCurrent()
        assertFalse(state.capturing)
        assertEquals("watch", state.preview?.first)
        assertEquals(listOf(file), draft)

        state.confirm(attach)
        assertNull(state.preview)
        state.confirm(attach)
        val screenshot = draft.single { it !== file }
        assertEquals("watch-screenshot.png", screenshot.fileName)
        assertEquals("image/png", screenshot.mimeType)
        assertContentEquals(png, screenshot.bytes)
    }

    @Test
    fun pickerKeepsScreenshotAndRejectsExcessSelectionBeforeReading() {
        val screenshot = ContactAttachment("watch-screenshot.png", "image/png", byteArrayOf(1))
        val file = ContactAttachment("notes.txt", "text/plain", byteArrayOf(2))
        val draft = listOf(screenshot, file)
        assertNull(draft.appendPicked(listOf(file, file)) { error("Read excess selection") })
        assertEquals(listOf(screenshot, file), draft)
        assertEquals(listOf(screenshot, file, file), draft.appendPicked(listOf(file)) { it })
    }

    @Test
    fun dismissingPreviewDiscardsItAndPreventsConfirmation() = runTest {
        val state = ContactScreenshotState<String>()
        state.capture(this, { "private" }, { byteArrayOf(1) })
        testScheduler.runCurrent()
        assertNotNull(state.preview)
        state.dismiss()
        assertNull(state.preview)
        state.confirm { error("Dismissed screenshot attached") }
    }

    @Test
    fun onlyTheSameWatchWaitsForACancelledCapture() = runTest {
        val finished = CompletableDeferred<Unit>()
        val captures = ContactScreenshotLocks()
        val first = ContactScreenshotState<String>(captures.forWatch("A"))
        var calls = 0
        var encoded = 0
        suspend fun capture(): String {
            calls++
            if (calls == 1) {
                withContext(NonCancellable) { finished.await() }
                return "stale"
            }
            return "fresh"
        }
        first.capture(this, ::capture) { encoded++; byteArrayOf(1) }
        testScheduler.runCurrent()
        assertEquals(1, calls)
        first.dismiss()
        assertFalse(first.capturing)

        val other = ContactScreenshotState<String>(captures.forWatch("B"))
        other.capture(this, { "other" }) { byteArrayOf(3) }
        val retry = ContactScreenshotState<String>(captures.forWatch("A"))
        retry.capture(this, ::capture) { byteArrayOf(2) }
        testScheduler.runCurrent()
        assertEquals("other", other.preview?.first)
        assertTrue(retry.capturing)
        assertEquals(1, calls)
        finished.complete(Unit)
        testScheduler.runCurrent()
        assertEquals(2, calls)
        assertEquals(0, encoded)
        assertNull(first.preview)
        assertFalse(first.failed)
        assertEquals("fresh", retry.preview?.first)
        var attached: ContactAttachment? = null
        retry.confirm { attached = it }
        assertContentEquals(byteArrayOf(2), assertNotNull(attached).bytes)
    }

    @Test
    fun missingFailedAndInvalidCapturesProduceNoAttachment() = runTest {
        assertNull(captureContactScreenshot<Unit>({ null }, { error("unexpected encoding") }))
        assertNull(captureContactScreenshot<Unit>({ throw CancellationException() }, { byteArrayOf(1) }))
        assertNull(captureContactScreenshot({ Unit }, { error("encoding failed") }))
        assertNull(captureContactScreenshot({ Unit }, { byteArrayOf() }))
        assertNull(captureContactScreenshot({ Unit }, { ByteArray(MAX_ATTACHMENT_BYTES.toInt() + 1) }))
    }

    @Test
    fun leavingDuringCapturePropagatesCancellation() = runTest {
        val started = CompletableDeferred<Unit>()
        var returned = false
        val job = launch {
            captureContactScreenshot<Unit>({
                started.complete(Unit)
                awaitCancellation()
            }, { byteArrayOf(1) })
            returned = true
        }
        started.await()
        job.cancelAndJoin()
        assertFalse(returned)
    }
}

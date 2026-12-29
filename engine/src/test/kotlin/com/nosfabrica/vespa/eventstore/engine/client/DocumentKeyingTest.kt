/*
 * Copyright (c) 2026 NosFabrica
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to use,
 * copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the
 * Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN
 * AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
 * WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */
package com.nosfabrica.vespa.eventstore.engine.client

import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.client.DocumentKeying.Stage
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/** The stage a process acts on, against the one the store's marker is at: what [AddressKeyMigration]'s notice relies on. */
class DocumentKeyingTest {
    private var now = 0L
    private var marker: Stage? = null
    private var reads = 0
    private var down = false
    private var empty = false

    private fun keying(initial: Stage = Stage.EVENT_ID) =
        DocumentKeying(initial, leaseMillis = 100, clock = { now }) { writing ->
            reads++
            if (writing && marker == null && empty) marker = Stage.ADDRESS
            if (down) throw IOException("down")
            marker
        }

    @Test
    fun `an answer is acted on for its lease and no longer`() =
        runBlocking<Unit> {
            val keying = keying()
            keying.refresh(strict = true)
            marker = Stage.PREPARING
            now = 99
            keying.refresh(strict = true)
            assertEquals(Stage.EVENT_ID, keying.stage)
            assertEquals(1, reads)
            now = 100
            keying.refresh(strict = true)
            assertEquals(Stage.PREPARING, keying.stage)
            assertTrue(keying.dual && !keying.writesAddresses)
        }

    @Test
    fun `a write fails when the marker cannot be read, and a search goes on`() =
        runBlocking<Unit> {
            val keying = keying()
            keying.refresh(strict = true)
            now = 100
            down = true
            keying.refresh(strict = false)
            assertFailsWith<IOException> { keying.refresh(strict = true) }
            down = false
            marker = Stage.MOVING
            keying.refresh(strict = true)
            assertTrue(keying.dual && keying.writesAddresses)
        }

    @Test
    fun `a search neither waits for another's read of the marker nor repeats one that just failed`() =
        runBlocking<Unit> {
            val answer = CompletableDeferred<Stage?>()
            val slow =
                DocumentKeying(Stage.EVENT_ID, leaseMillis = 100, clock = { now }) {
                    reads++
                    // Under a closed gate this read is refused, not parked with everyone behind it.
                    assertNotNull(currentCoroutineContext()[WriterLockHeld.Key])
                    answer.await()
                }
            val writer = launch(start = CoroutineStart.UNDISPATCHED) { slow.refresh(strict = true) }
            withTimeout(5_000) { slow.refresh(strict = false) }
            assertEquals(1, reads)
            answer.complete(Stage.PREPARING)
            writer.join()
            assertEquals(Stage.PREPARING, slow.stage)

            val keying = keying()
            down = true
            reads = 0
            repeat(5) { keying.refresh(strict = false) }
            assertEquals(1, reads)
            now += DocumentKeying.RETRY_MILLIS
            keying.refresh(strict = false)
            assertEquals(2, reads)
        }

    @Test
    fun `an empty store is marked by the first write, not by a read before it`() =
        runBlocking<Unit> {
            empty = true
            val keying = keying()
            keying.refresh(strict = true)
            assertEquals(Stage.EVENT_ID, keying.stage)
            keying.refresh(strict = true, writing = true)
            assertEquals(Stage.ADDRESS, keying.stage)
        }

    @Test
    fun `address keys are the end, and nothing asks again`() =
        runBlocking<Unit> {
            marker = Stage.ADDRESS
            val keying = keying()
            keying.refresh(strict = true)
            now = 1_000
            down = true
            keying.refresh(strict = true)
            assertEquals(1, reads)
            assertEquals(Stage.ADDRESS, keying.stage)
        }

    @Test
    fun `a stage once read is not gone back on, and a setting alone gives way to the marker`() =
        runBlocking<Unit> {
            val forced = keying(initial = Stage.ADDRESS)
            forced.refresh(strict = true)
            assertEquals(Stage.ADDRESS, forced.stage)
            // A store set to address keys with older documents under their event ids is moved like any other.
            marker = Stage.MOVING
            now = 100
            forced.refresh(strict = true)
            assertEquals(Stage.MOVING, forced.stage)
            marker = null
            now = 200
            forced.refresh(strict = true)
            assertEquals(Stage.MOVING, forced.stage)
        }

    @Test
    fun `an address too long to be a document id is hashed, and only that one`() {
        fun id(
            d: String,
            kind: Int = 30_023,
        ) = EventDoc(id = "1".repeat(64), pubkey = "a".repeat(64), createdAt = 1, kind = kind, tags = listOf(listOf("d", d)), content = "", sig = "").addressDocId()
        assertEquals("30023:${"a".repeat(64)}:slug", id("slug"))
        assertEquals("30023:${"a".repeat(64)}:${"é".repeat(2_000)}", id("é".repeat(2_000)))
        assertEquals(6 + 65 + 1 + 64, id("é".repeat(2_100))!!.length)
        assertTrue(id("x".repeat(70_000)) != id("x".repeat(70_001)))
        assertEquals(null, id("slug", kind = 1))
    }
}

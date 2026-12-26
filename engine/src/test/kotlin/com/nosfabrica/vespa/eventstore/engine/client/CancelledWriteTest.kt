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

import com.nosfabrica.vespa.eventstore.engine.MockVespaEngine
import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.util.concurrent.CountDownLatch
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse

/**
 * A write cancelled under the store's writer lock keeps the lock until the engine has answered
 * what it was sent. Released earlier, the next holder (a kind 5, reading its targets) cannot see
 * documents that then land behind it. The lone put's twin is in [DirectPutTest].
 */
class CancelledWriteTest {
    private val mock = MockVespaEngine()

    @AfterTest
    fun stop() {
        mock.holdWrites?.countDown()
        mock.stop()
    }

    private val docs =
        List(3) {
            EventDoc(id = "$it".repeat(64), pubkey = "a1".repeat(32), createdAt = 1_000L, kind = 1, tags = emptyList(), content = "x", sig = "e".repeat(128))
        }

    /** [held]: how many of the write's requests the mock holds once the write is in flight. */
    private fun nextHolderSeesTheWrite(
        index: VespaEventIndex,
        held: Int,
    ) = index.use {
        runBlocking {
            val writes = Mutex()
            val gate = CountDownLatch(1)
            mock.holdWrites = gate
            val write = launch(Dispatchers.Default) { writes.withLock { withContext(WriterLockHeld) { index.putAll(docs) } } }
            val deadline = System.nanoTime() + 10_000_000_000
            while (mock.heldWrites < held && System.nanoTime() < deadline) Thread.sleep(10)
            assertEquals(held, mock.heldWrites, "the write is in flight")

            write.cancel()
            mock.holdWrites = null
            var seen = emptyList<EventDoc>()
            val next = launch(Dispatchers.Default) { writes.withLock { seen = index.stubs(docs.map { it.id }) } }
            Thread.sleep(300)
            assertFalse(next.isCompleted, "the lock is held until the engine answers")
            gate.countDown()
            withTimeout(30_000) {
                write.join()
                next.join()
            }
            assertEquals(docs.map { it.id }.toSet(), seen.map { it.id }.toSet(), "so its next holder reads what landed")
        }
    }

    @Test
    fun `a cancelled batch request`() = nextHolderSeesTheWrite(VespaEventIndex(mock.url, feedBatch = 100), held = 1)

    @Test
    fun `cancelled feed client operations`() = nextHolderSeesTheWrite(VespaEventIndex(mock.url, feedBatch = 0), held = 3)
}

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

import com.nosfabrica.vespa.eventstore.engine.AbandonedReads
import com.nosfabrica.vespa.eventstore.engine.MockVespaEngine
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/** A caller under [AbandonedReads] that leaves returns at once, and hears when the engine has answered what it left behind. */
class VespaHttpAbandonedTest {
    private val mock = MockVespaEngine()

    @AfterTest
    fun tearDown() = mock.stop()

    /** Leaves a read the engine takes [ANSWER] over; how long the caller took to return, and the engine to be done. */
    private fun left(http: VespaHttp): Pair<Duration, Duration> =
        runBlocking(Dispatchers.Default) {
            mock.delayAnswersMs = ANSWER.inWholeMilliseconds
            val abandoned = AbandonedReads()
            val asked = TimeSource.Monotonic.markNow()
            val read = launch { withContext(abandoned) { http.get("${mock.url}/document/v1/event/event/docid/${"1".repeat(64)}") } }
            delay(300)
            read.cancelAndJoin()
            val returned = asked.elapsedNow()
            val settled = CompletableDeferred<Unit>()
            abandoned.whenSettled { settled.complete(Unit) }
            withTimeout(20_000) { settled.await() }
            returned to asked.elapsedNow()
        }

    @Test
    fun `the caller returns at once and its request is left to be answered`() {
        val (returned, settled) = left(VespaHttp())
        assertTrue(returned < ANSWER / 2, "returned after $returned")
        assertTrue(settled >= ANSWER - 100.milliseconds, "settled after $settled, before the engine answered")
    }

    @Test
    fun `an answer that does not come is waited for only so long`() {
        val (_, settled) = left(VespaHttp(abandonedWait = 100.milliseconds))
        assertTrue(settled < ANSWER / 2, "settled after $settled")
    }

    @Test
    fun `a read that was not left owes nothing`() {
        var settled = false
        AbandonedReads().whenSettled { settled = true }
        assertTrue(settled)
    }

    private companion object {
        val ANSWER = 3.seconds
    }
}

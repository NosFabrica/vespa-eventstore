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
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertTrue

/**
 * A document deleted or replaced between a search's match and its summary fetch: Vespa answers
 * the other hits and an error 13. The read is asked again and served, where it was refused.
 */
class RemovedHitTest {
    private val mock = MockVespaEngine()
    private val index = VespaEventIndex(mock.url)

    @AfterTest
    fun stop() {
        index.close()
        mock.stop()
    }

    private val doc = EventDoc(id = "1".repeat(64), pubkey = "a1".repeat(32), createdAt = 1_700_000_000L, kind = 1, tags = emptyList(), content = "x", sig = "b2".repeat(32))

    @Test
    fun `a read racing a removal is asked again and served`() =
        runBlocking {
            index.put(doc)
            mock.removedHitAnswers.set(2)
            assertEquals(listOf(doc.id), index.search(EventQuery(kinds = listOf(1))).map { it.id })
            assertEquals(0, mock.removedHitAnswers.get(), "both error answers were met")

            mock.removedHitAnswers.set(1)
            assertEquals(listOf(doc.id), index.rawSearch(EventQuery(kinds = listOf(1), limit = 10)).map { it.id })
        }

    /** A node busy removing answers so for hundreds of milliseconds, however often it is asked. */
    @Test
    fun `a read racing many removals is served once they are through`() =
        runBlocking {
            index.put(doc)
            mock.removedHitAnswers.set(8)
            val started = System.nanoTime()
            assertEquals(listOf(doc.id), index.search(EventQuery(kinds = listOf(1))).map { it.id })
            assertTrue(System.nanoTime() - started > 1_000_000_000L, "it waited for them, not only asked often")
        }

    @Test
    fun `an engine that never answers whole is refused, not served short`() =
        runBlocking<Unit> {
            index.put(doc)
            mock.removedHitAnswers.set(Int.MAX_VALUE)
            assertIs<PartialAnswer>(runCatching { index.search(EventQuery(kinds = listOf(1))) }.exceptionOrNull())
        }
}

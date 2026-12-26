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
package com.nosfabrica.vespa.eventstore.engine

import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/** A read under an [EngineDeadline] sends it to the engine as every request's `timeout`; a read without one sends none. */
class EngineDeadlineTest {
    private val mock = MockVespaEngine()
    private val index = VespaEventIndex(mock.url)

    @AfterTest
    fun tearDown() {
        index.close()
        mock.stop()
    }

    private val doc =
        EventDoc(
            id = "1".repeat(64),
            pubkey = "a1".repeat(32),
            createdAt = 1_700_000_000L,
            kind = 1,
            tags = emptyList(),
            content = "lora mesh",
            sig = "b2".repeat(32),
        )

    @Test
    fun `every engine request a read makes under a deadline carries it as its timeout`() {
        runBlocking { index.put(doc) }
        runBlocking {
            withContext(EngineDeadline(20.seconds)) {
                index.search(EventQuery(kinds = listOf(1), limit = 10))
                index.searchRanked(EventQuery(kinds = listOf(1), search = "lora", limit = 10))
                index.count(EventQuery(kinds = listOf(1)))
                index.group(EventQuery(kinds = listOf(1)), "all(group(kind) each(output(count())))")
            }
        }
        assertTrue(mock.searchRequests.map { it["timeout"] }.isNotEmpty())
        assertEquals(listOf("20000ms"), mock.searchRequests.map { it["timeout"] }.distinct(), "every request, the recall's, the count's and the grouping's")
    }

    @Test
    fun `without a deadline a read sends the query profile's own`() {
        runBlocking {
            index.put(doc)
            index.search(EventQuery(kinds = listOf(1), limit = 10))
            index.group(EventQuery(kinds = listOf(1)), "all(group(kind) each(output(count())))")
        }
        assertEquals(listOf<String?>(null), mock.searchRequests.map { it["timeout"] }.distinct())
    }

    @Test
    fun `a query past its deadline is not asked again`() {
        val asked = AtomicInteger()
        mock.answerWhere = { _, path, _ -> if (path == "/search/") 504.also { asked.incrementAndGet() } else null }
        assertFailsWith<IllegalArgumentException> {
            runBlocking { withContext(EngineDeadline(20.seconds)) { index.search(EventQuery(kinds = listOf(1), limit = 10)) } }
        }
        assertEquals(1, asked.get(), "each ask costs the engine the whole deadline again")
    }

    @Test
    fun `a deadline is positive and never rounds to nothing`() {
        assertEquals("1ms", EngineDeadline(1.milliseconds / 2).param)
        assertFailsWith<IllegalArgumentException> { EngineDeadline(Duration.ZERO) }
    }
}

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
package com.nosfabrica.vespa.eventstore

import com.nosfabrica.vespa.eventstore.engine.MockVespaEngine
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.seconds

/** Through the front door: a store read under a [ReadDeadline], and a grouping given one, send it to the engine. */
class ReadDeadlineTest {
    private val mock = MockVespaEngine()

    @AfterTest
    fun stop() = mock.stop()

    private val note =
        EventDoc(
            id = "1".repeat(64),
            pubkey = "a".repeat(64),
            createdAt = 1_700_000_000L,
            kind = 1,
            tags = emptyList(),
            content = "lora mesh",
            sig = "e".repeat(128),
            search = SearchFields(text = "lora mesh"),
        )

    private fun timeoutsSince(at: Int) = mock.searchRequests.drop(at).map { it["timeout"] }

    @Test
    fun `a read under a deadline sends it on every engine request and a read without one sends none`() =
        runBlocking<Unit> {
            mock.inner.put(note)
            VespaEventStore.open(url = mock.url, autoDeploy = false, readOnly = true).use { store ->
                val filters = listOf(Filter(kinds = listOf(1), search = "lora include:spam", limit = 10))
                var at = mock.searchRequests.size
                val found = withContext(ReadDeadline(55.seconds)) { store.query<Event>(filters) }
                assertEquals(1, found.size)
                assertTrue(timeoutsSince(at).isNotEmpty())
                assertEquals(listOf<String?>("55000ms"), timeoutsSince(at).distinct(), "the ranked recall and whatever else the page read")

                at = mock.searchRequests.size
                store.query<Event>(filters)
                assertEquals(listOf<String?>(null), timeoutsSince(at).distinct(), "no deadline: the query profile's own")
            }
        }

    @Test
    fun `a grouping given a timeout sends it and one given none sends none`() =
        runBlocking<Unit> {
            mock.inner.put(note)
            VespaEventStore.open(url = mock.url, autoDeploy = false, readOnly = true).use { store ->
                var at = mock.searchRequests.size
                store.engine.group("all(group(kind) each(output(count())))", EventQuery(kinds = listOf(1)), timeout = 20.seconds)
                assertEquals(listOf<String?>("20000ms"), timeoutsSince(at).distinct())
                at = mock.searchRequests.size
                store.engine.group("all(group(kind) each(output(count())))", EventQuery(kinds = listOf(1)))
                assertEquals(listOf<String?>(null), timeoutsSince(at).distinct())
            }
        }
}

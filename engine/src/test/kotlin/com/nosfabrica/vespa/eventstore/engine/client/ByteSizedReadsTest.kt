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
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * NO REQUEST ASKS THE QUERY CONTAINER FOR MORE THAN IT CAN HOLD: reads and writes are cut by bytes
 * ([DocumentBytes], [VespaBatchFeed]), and what they answer is what the uncut request answered.
 * What the sizes do to a real container's heap is `LargeAnswersIT`'s.
 */
class ByteSizedReadsTest {
    private val mock = MockVespaEngine()
    private val index = VespaEventIndex(mock.url, recencyMemory = false, dataBounds = false)
    private val unsized = VespaEventIndex(mock.url, recencyMemory = false, dataBounds = false, answerProbe = VespaEventIndex.HYDRATE_CHUNK)
    private var seq = 0

    @AfterTest
    fun tearDown() {
        index.close()
        unsized.close()
        mock.stop()
    }

    private fun doc(
        kind: Int = 1,
        author: String = "a1".repeat(32),
        tags: List<List<String>> = emptyList(),
        content: String = "",
    ) = EventDoc(
        id = (++seq).toString(16).padStart(64, '0'),
        pubkey = author,
        createdAt = 1_000L + seq,
        kind = kind,
        tags = tags,
        content = content,
        sig = "e".repeat(128),
        owner = author,
        search = SearchFields(text = content.takeIf { it.isNotEmpty() }),
    )

    /** A follow list of ~[bytes], each by its own author: replaceable, so no two share one. */
    private fun follows(bytes: Int) = doc(kind = 3, author = (1_000 + seq).toString(16).padStart(64, 'f'), tags = List(bytes / 72) { listOf("p", it.toString(16).padStart(64, '0')) })

    /** The documents each request since [before] could be answered with, for those that read documents. */
    private fun documentsAsked(before: Int): List<Int> =
        mock.searchRequests
            .drop(before)
            .filter { it["presentation.summary"] !in setOf("idtime", "idtimetag") }
            .map { it.getValue("hits").toInt() }

    /** Fails on the old code: one request for all 60, 60 MB. */
    @Test
    fun `a page of large documents is read in answers of sixteen megabytes`() =
        runBlocking {
            val lists = List(60) { follows(1_000_000) }
            unsized.putAll(lists)
            val expected = lists.map { it.id }.reversed()
            for (q in listOf(EventQuery(kinds = listOf(3), limit = 60), EventQuery(kinds = listOf(3)), EventQuery(kinds = listOf(3), complete = true, ranking = EventYql.RANK_UNRANKED))) {
                index.search(q.copy(limit = 60))
                val before = mock.searchRequests.size
                val page = index.search(q)
                assertEquals(expected.toSet(), page.map { it.id }.toSet(), "every document, once: $q")
                assertEquals(expected.size, page.size)
                assertTrue(page.all { it.tags.size == lists[0].tags.size }, "and whole")
                val asked = documentsAsked(before)
                assertTrue(asked.max() <= 17, "at most 16 MB of 1 MB documents to a request: $asked")
            }
        }

    /** A header read is sized by headers and a body read by bodies: one does not teach the other. */
    @Test
    fun `small documents are read at once when their size is known`() =
        runBlocking {
            unsized.putAll(List(400) { doc(content = "note $it") })
            val q = EventQuery(kinds = listOf(1), limit = 400, ranking = EventYql.RANK_UNRANKED)
            repeat(2) { index.search(q) }
            val before = mock.searchRequests.size
            assertEquals(400, index.search(q).size)
            assertEquals(listOf(400), documentsAsked(before), "one read of the documents, not chunks of them")
        }

    /** The documents come by id, in no order and with no score: both are the first query's. */
    @Test
    fun `a ranked page read in parts keeps its order and its relevance`() =
        runBlocking {
            unsized.putAll(List(60) { doc(content = "pizza $it") })
            mock.relevanceOf = { d -> (d.createdAt * 7 % 61).toDouble() }
            val q = EventQuery(search = "pizza", limit = 60)
            val before = mock.searchRequests.size
            val parts = index.searchRanked(q).map { it.hit.id to it.score }
            assertEquals(listOf(25, 35), documentsAsked(before), "read in parts")
            assertEquals(unsized.searchRanked(q).map { it.hit.id to it.score }, parts)
            assertEquals(60, parts.size)
        }

    /** Without it a node holding more than its even share of the hits is cut, and nothing in the answer says so ([VespaEventIndex]). */
    @Test
    fun `every read asks each node for the whole page`() =
        runBlocking {
            unsized.putAll(List(60) { doc(content = "pizza $it") })
            val before = mock.searchRequests.size
            index.search(EventQuery(kinds = listOf(1), limit = 60))
            index.searchIds(EventQuery(search = "pizza"))
            index.visitIds(EventQuery(kinds = listOf(1))) { true }
            val asked = mock.searchRequests.drop(before).filter { it["hits"] != "0" }
            assertTrue(asked.size >= 5, "${asked.size}")
            assertEquals(setOf<String?>("1.0"), asked.mapTo(HashSet()) { it["dispatch.topKProbability"] })
        }

    /** What a NIP-50 snapshot and an overlapping COUNT keep of a search: they read every document it matched. */
    @Test
    fun `the ids of a search are read without a document`() =
        runBlocking {
            unsized.putAll(List(60) { doc(content = "pizza $it") })
            val q = EventQuery(search = "pizza", limit = 40)
            val expected = unsized.search(q).map { it.id to it.createdAt }
            val before = mock.searchRequests.size
            assertEquals(expected.toSet(), index.searchIds(q).map { it.id to it.createdAt }.toSet())
            assertEquals(60, index.searchIds(q.copy(limit = Int.MAX_VALUE)).size)
            assertEquals(60, index.searchIds(q.copy(limit = null)).size)
            assertEquals(emptyList(), documentsAsked(before))
        }

    /** Fails on the old code: 32,000 groups held for 200 relays. */
    @Test
    fun `the relays of lists full of other tags are grouped alone`() =
        runBlocking {
            val lists = List(4) { n -> doc(kind = 10002, author = "a$n".repeat(32), tags = List(100) { listOf("r", "wss://r${it % 50 + n * 50}.test/\n") } + List(8_000) { listOf("x", "$n-$it") }) }
            unsized.putAll(lists)
            assertEquals(List(200) { "wss://r$it.test/\n" }.toSet(), index.distinctTagIndexValues(EventQuery(kinds = listOf(10002)), "r"))
            assertEquals(200, mock.tagGroupsServed)
        }

    /** A set that is short says nothing of what it lacks, so one at the cap is no answer: the caller walks. */
    @Test
    fun `too many values for one answer is no answer`() =
        runBlocking {
            unsized.putAll(List(3) { n -> doc(kind = 10002, author = "a$n".repeat(32), tags = List(VespaEventIndex.MAX_DISTINCT_VALUES / 2) { listOf("r", "$n-$it") }) })
            assertNull(index.distinctTagIndexValues(EventQuery(kinds = listOf(10002)), "r"))
            assertEquals(VespaEventIndex.MAX_DISTINCT_VALUES + 1, mock.tagGroupsServed)
        }

    /** Fails on the old code: one request of 12 MB of notes, which is indexed at ~27x. */
    @Test
    fun `a batch of large documents is written in several requests`() =
        runBlocking {
            val notes = List(12) { doc(content = "x".repeat(1_000_000)) }
            index.putAll(notes)
            assertEquals(6, mock.batchRequests, "two 1 MB notes to a request, each written twice over")
            assertEquals(12, index.count(EventQuery(kinds = listOf(1))))
            index.putAll(listOf(doc(content = "x".repeat(9_000_000)), doc()))
            assertEquals(8, mock.batchRequests, "one over the bound goes alone, and goes")
        }

    @Test
    fun `an unknown size is probed, and grows no faster than what was seen`() {
        val sizes = DocumentBytes(answerBytes = 1_000)
        assertEquals(25, sizes.fit(1, 2_000))
        assertEquals(10, sizes.fit(1, 10))
        sizes.learn(1, documents = 1, bytes = 1)
        assertEquals(25, sizes.fit(1, 2_000), "one tiny document says little")
        sizes.learn(1, documents = 20, bytes = 20)
        assertEquals(168, sizes.fit(1, 2_000))
        sizes.learn(1, documents = 1_000, bytes = 100_000)
        assertTrue(sizes.fit(1, 2_000) in 10..11, "${sizes.fit(1, 2_000)}: 1,000 bytes of ~100-byte documents")
        assertEquals(25, sizes.fit(2, 2_000), "another key learned nothing")
        sizes.learn(2, documents = 5, bytes = 1_000_000)
        assertEquals(1, sizes.fit(2, 2_000), "never none")
    }

    @Test
    fun `reads wait for each other's bytes, and a writer holding the lock for none`() =
        runBlocking {
            val sizes = DocumentBytes(inFlightBytes = 1_000)
            sizes.learn(1, documents = 100, bytes = 10_000)
            val running = AtomicInteger()
            val peak = AtomicInteger()
            withTimeout(20_000) {
                List(20) {
                    async(Dispatchers.Default) {
                        sizes.inFlight(1, documents = 5) {
                            peak.accumulateAndGet(running.incrementAndGet(), ::maxOf)
                            delay(20)
                            running.decrementAndGet()
                        }
                    }
                }.awaitAll()
                assertEquals(2, peak.get(), "500 bytes each under 1,000")
                sizes.inFlight(1, documents = 5_000) { withContext(WriterLockHeld) { sizes.inFlight(1, 5_000) {} } }
            }
        }

    /** A waiter given its bytes in the moment it is cancelled hands them back, or the budget shrinks for good. */
    @Test
    fun `a cancelled read returns its bytes`() =
        runBlocking {
            val budget = ByteBudget(10)
            val hold = CompletableDeferred<Unit>()
            val holder = launch { budget.with(10) { hold.await() } }
            delay(20)
            val waiters = List(50) { launch(Dispatchers.Default) { budget.with(7) { delay(1) } } }
            delay(20)
            hold.complete(Unit)
            waiters.forEach { it.cancelAndJoin() }
            holder.join()
            withTimeout(5_000) { budget.with(10) {} }
        }
}

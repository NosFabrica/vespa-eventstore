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
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import kotlinx.coroutines.runBlocking
import java.security.MessageDigest
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * [VespaEventIndex.rawStream] hands a termless recency read on in the order and with the rows the
 * list read gives, over the wire of [MockVespaEngine] and held to [InMemoryEventIndex].
 *
 * The corpus is built to reach every seam of the stream: seconds denser than a walk page (so the
 * walk resolves ties), a head of [VespaEventIndex.STREAM_HEAD] rows that ends INSIDE one of them
 * (so the tail restarts a second the head half sent), and limits on both sides of the head.
 */
class StreamedReadTest {
    private val mock = MockVespaEngine()
    private val reference = InMemoryEventIndex()
    private val opened = ArrayList<VespaEventIndex>()

    @AfterTest
    fun tearDown() {
        opened.forEach { it.close() }
        mock.stop()
    }

    /** A client whose walk pages hold [idPageSize] ids, so the corpus spans many pages and ties. */
    private fun client(
        idPageSize: Int = 50,
        tuning: ClientTuning = ClientTuning(),
    ) = VespaEventIndex(mock.url, dataBounds = false, tuning = tuning, idPageSize = idPageSize).also { opened += it }

    private var seq = 0

    private fun doc(
        kind: Int,
        pubkey: String,
        at: Long,
    ) = EventDoc(
        id = sha(++seq),
        pubkey = pubkey,
        createdAt = at,
        kind = kind,
        tags = emptyList(),
        content = "",
        sig = "e".repeat(128),
        owner = pubkey,
    )

    /** A spread-out id, as a real event's is: counting ids would sort a second by insertion order. */
    private fun sha(n: Int): String =
        MessageDigest
            .getInstance("SHA-256")
            .digest(n.toString().toByteArray())
            .joinToString("") { "%02x".format(it) }

    private fun seed(docs: List<EventDoc>) =
        runBlocking {
            client().putAll(docs)
            docs.forEach { reference.put(it) }
        }

    private val provider = "7d".repeat(32)
    private val spam = "5a".repeat(32)
    private val base = 1_700_000_000L

    /** 6,000 cards over 50 seconds, 120 to a second; every 7th second also holds 15 notes. */
    private fun seedCards(withSpam: Boolean = false) {
        val cards = List(6_000) { doc(kind = 30382, pubkey = provider, at = base + it / 120) }
        val notes = (0 until 50 step 7).flatMap { s -> List(15) { doc(kind = 1, pubkey = provider, at = base + s) } }
        val gated = if (withSpam) List(600) { doc(kind = 30382, pubkey = spam, at = base + it / 12) } else emptyList()
        seed(cards + notes + gated)
    }

    private fun VespaEventIndex.streamed(vararg queries: EventQuery): List<String>? =
        runBlocking {
            val got = ArrayList<String>()
            if (rawStream(queries.toList()) { got += it.id }) got else null
        }

    private fun expected(vararg queries: EventQuery): List<String> =
        runBlocking {
            queries
                .flatMap { reference.search(it) }
                .distinctBy { it.id }
                .sortedWith(compareByDescending<EventDoc> { it.createdAt }.thenBy { it.id })
                .map { it.id }
        }

    private fun cards(
        limit: Int,
        until: Long? = null,
    ) = EventQuery(kinds = listOf(30382), authors = listOf(provider), until = until, limit = limit)

    @Test
    fun `one filter streams the rows of the list read, in order, on both sides of the head`() {
        seedCards()
        val index = client()
        mock.scrambleTieOrder = true
        try {
            for (limit in listOf(1, 1_999, 2_000, 2_001, 2_100, 4_321, 5_999, 6_000, 10_000)) {
                val q = cards(limit)
                val got = index.streamed(q)
                assertEquals(expected(q), got, "limit $limit")
                assertEquals(runBlocking { index.rawSearch(q).map { it.id } }, got, "limit $limit: the list read")
            }
            // A cut inside a dense second, and a tail that runs out of corpus.
            for (q in listOf(cards(3_000, until = base + 30), cards(4_000, until = base + 33))) {
                assertEquals(expected(q), index.streamed(q), "$q")
            }
        } finally {
            mock.scrambleTieOrder = false
        }
    }

    @Test
    fun `several filters merge into one NIP-01 ordered stream, each event once`() {
        seedCards()
        val index = client()
        val overlapping = arrayOf(cards(5_000), cards(2_500, until = base + 40), EventQuery(kinds = listOf(1), limit = 50))
        val got = index.streamed(*overlapping)
        assertEquals(expected(*overlapping), got)
        assertEquals(got!!.size, got.toSet().size, "an event two filters serve leaves once")
        // Small reads stay in the head on every lane.
        val small = arrayOf(cards(100), EventQuery(kinds = listOf(1), limit = 10))
        assertEquals(expected(*small), index.streamed(*small))
    }

    @Test
    fun `a signed-in read keeps the gate through the head and the walked tail`() {
        seedCards(withSpam = true)
        mock.belowFloorAuthors = setOf(spam)
        try {
            val q =
                EventQuery(
                    kinds = listOf(30382),
                    authors = listOf(provider, spam),
                    limit = 4_500,
                    observer = "0b".repeat(32),
                    rankKey = "0c".repeat(32),
                    minRank = 10.0,
                    ranking = EventYql.RANK_RECENCY_GATED,
                )
            val got = client().streamed(q)
            assertEquals(expected(cards(4_500)), got, "the trusted author's newest 4,500 and nothing of the gated one")
        } finally {
            mock.belowFloorAuthors = emptySet()
        }
    }

    @Test
    fun `reads that cannot stream hand back nothing and say so`() {
        seedCards()
        val index = client()
        assertEquals(null, index.streamed(EventQuery(kinds = listOf(30382))), "no limit: the store reads it whole")
        assertEquals(null, index.streamed(EventQuery(kinds = listOf(1), search = "hello", limit = 10)), "a text search is ranked")
        assertEquals(null, index.streamed(cards(10), EventQuery(kinds = listOf(1), search = "hello", limit = 10)), "one unstreamable filter keeps the whole REQ on the list read")
        assertEquals(null, client(tuning = ClientTuning(streamReads = false)).streamed(cards(10)), "streaming turned off")
        assertTrue(index.streamed(cards(10))!!.isNotEmpty())
        assertFalse(runBlocking { reference.rawStream(listOf(cards(10))) { error("the port default streams nothing") } })
    }

    /**
     * A SHORT HEAD IS NOT THE END OF THE DATA. A card replaced between the head's id read and its
     * hydration drops out of the head; the stream took the 1,999 rows left for "fewer than the
     * head, so nothing below" and ended a 2,500-row read there.
     */
    @Test
    fun `a head one row short of full does not end the read`() {
        seedCards()
        val q = cards(2_500)
        val victim = expected(q)[10]
        val once = AtomicBoolean()
        mock.holdSearchWhere = { yql ->
            // The head's hydration: the id read has already named the victim.
            if (" where id in (" in yql && once.compareAndSet(false, true)) runBlocking { mock.inner.remove(victim) }
            false
        }
        try {
            val got = client().streamed(q)
            runBlocking { reference.remove(victim) }
            assertTrue(once.get(), "the hook must have run")
            assertEquals(expected(q), got)
        } finally {
            mock.holdSearchWhere = null
        }
    }

    /**
     * A schema without the gated profiles is found out by the first signed-in read's head; the
     * tail's walk was built before it, still gated, and its first page was refused, failing the
     * read after 2,000 rows.
     */
    @Test
    fun `a signed-in read on a schema without the gated profiles streams demoted`() {
        seedCards()
        mock.rejectGatedProfile = true
        try {
            val q = cards(4_500).copy(observer = "0b".repeat(32), rankKey = "0c".repeat(32), minRank = 10.0, ranking = EventYql.RANK_RECENCY_GATED)
            assertEquals(expected(cards(4_500)), client().streamed(q))
        } finally {
            mock.rejectGatedProfile = false
        }
    }

    /**
     * ONE LANE FAILING ENDS THE STREAM ON A PREFIX OF THE ANSWER: never the other lane's rows with
     * the failed lane's missing from among them.
     *
     * This pins the invariant; it does NOT reproduce the race the lane's `close(cause)` closes. With
     * the lane closed without its failure, the merge could read it as finished and keep handing out
     * another lane's buffered rows until it next suspended. That needs the merge to be running on
     * buffered rows at the moment the lane fails, and neither `runBlocking` nor three runs on
     * `Dispatchers.Default` scheduled it so: the test passes with the plain `close()` too.
     */
    @Test
    fun `a failing lane ends the stream on a prefix of the answer`() {
        seedCards()
        val reactor = "3e".repeat(32)
        seed(List(3_000) { doc(kind = 7, pubkey = reactor, at = base + it / 60) })
        val reactions = EventQuery(kinds = listOf(7), limit = 3_000)
        // A hydration chunk of the reactions' TAIL is cut, after their head has been sent.
        val tailId = expected(reactions)[2_050]
        mock.cutWhere = { yql -> " where id in (" in yql && tailId in yql }
        try {
            val queries = listOf(cards(6_000), reactions)
            val got = ArrayList<String>()
            assertFailsWith<Exception> { runBlocking { client().rawStream(queries) { got += it.id } } }
            val answer = expected(*queries.toTypedArray())
            assertTrue(got.size > 2_000, "the failure must come mid-stream, not before it: ${got.size} rows")
            assertEquals(answer.take(got.size), got, "the rows sent before the failure are the answer's first ${got.size}")
        } finally {
            mock.cutWhere = null
        }
    }
}

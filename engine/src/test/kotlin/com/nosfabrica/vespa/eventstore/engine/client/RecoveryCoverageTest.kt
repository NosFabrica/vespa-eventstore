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
import com.nosfabrica.vespa.eventstore.engine.ServedDegraded
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.metrics.DegradedReads
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * The two answers a multi-node cluster gives around a node's outage that the coverage check alone
 * reads wrong, both measured on a two-node Vespa 8.763.13 (`docs/scaling.md`):
 *
 * - **The instant a node dies**, for 70 ms to about 1 s, the container answers HTTP 200 with the
 *   live node's hits, coverage 50 with `non-ideal-state` over `nodes: 1`, AND a `Backend
 *   communication error` (code 10) naming the dead node. Refused on the error alone, a client read
 *   that would have been served partial a moment later was closed instead.
 * - **The moments after it rejoins**, when writes landed while it was out, every search calls
 *   itself complete (coverage 100 over `nodes: 2`, no degraded block) while the rejoined node's
 *   documents are `ready` but not yet `active`: 50,164 of ~87,700 counted for 27.5 s, with nothing
 *   in the response to say so. [RecoverySettle] opens a window when a node comes back (a whole
 *   answer over more nodes than the outage's) and holds strict reads off through it, serving
 *   client reads marked partial.
 *
 * The mock reports two content nodes here, so an outage is one node fewer answering.
 */
class RecoveryCoverageTest {
    private val mock = MockVespaEngine().also { it.contentNodes = 2 }

    /** The settle window's clock, moved by hand so a test crosses the window without sleeping through it. */
    @Volatile private var nanos = 0L

    private val index = VespaEventIndex(mock.url, recoverySettleMillis = SETTLE_MILLIS, recoveryClock = { nanos })

    @AfterTest
    fun tearDown() {
        index.close()
        mock.stop()
    }

    private fun doc(id: String) =
        EventDoc(
            id = id,
            pubkey = "a1".repeat(32),
            createdAt = 1_700_000_000L,
            kind = 1,
            tags = emptyList(),
            content = "hello",
            sig = "b2".repeat(32),
        )

    private fun seed() = runBlocking { repeat(3) { i -> index.put(doc(i.toString().repeat(64))) } }

    private fun refusal(read: suspend () -> Any?): PartialAnswer? = runCatching { runBlocking { read() } }.exceptionOrNull() as? PartialAnswer

    private fun marked(read: suspend () -> Unit): Boolean = runBlocking { ServedDegraded().also { t -> withContext(t) { read() } }.seen }

    private fun strictCount() = refusal { index.count(EventQuery(kinds = listOf(1))) }

    private fun clientCount() = runBlocking { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }

    /** One node gone: the hole it leaves, answered by the node that is left. */
    private fun outage() {
        mock.nonIdealStateCoverage = true
        mock.answeringNodes = 1
    }

    /** [outage], in the instant it starts: the dead node's error beside the hole. */
    private fun dying() {
        outage()
        mock.nodeDying = true
    }

    private fun back() {
        mock.nodeDying = false
        mock.nonIdealStateCoverage = false
        mock.answeringNodes = null
        mock.contentUnreachable = false
    }

    /** An outage this index saw, then the node back and its first answer seen: the window is open from that answer. */
    private fun rejoined() {
        outage()
        clientCount()
        back()
        clientCount()
    }

    private fun pastTheWindow() {
        nanos += (SETTLE_MILLIS + 1) * 1_000_000L
    }

    /** The `errors` rows [DegradedReads] booked as served, summed: a dying node's answer served past its error. */
    private fun errorsServed(): Long = DegradedReads.snapshot().filter { it.flags == PartialAnswer.ERRORS && !it.refused }.sumOf { it.count }

    // ---- a node dying under the query ----

    /** Verified to fail with the tolerance reverted: the page is refused on its error. */
    @Test
    fun `a client page from a dying node is served partial, not refused on the error`() {
        seed()
        dying()
        var page = 0
        assertTrue(marked { page = index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)).size }, "served marked partial")
        assertEquals(3, page, "the live node's hits")
        assertTrue(marked { index.search(EventQuery(kinds = listOf(1), acceptsPartial = true)) }, "an unlimited page")
        assertTrue(marked { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }, "a grouping")
    }

    @Test
    fun `a strict read from a dying node is still refused on the error`() {
        seed()
        dying()
        val refused = refusal { index.search(EventQuery(kinds = listOf(1), limit = 10)) }
        assertEquals(PartialAnswer.ERRORS, refused?.degradation, "a strict page: $refused")
        assertTrue("Backend communication error" in refused?.message.orEmpty(), "names Vespa's error: ${refused?.message}")
        assertEquals(PartialAnswer.ERRORS, strictCount()?.degradation, "a strict count")
    }

    /** No node answered at all: there is nothing partial to serve, whatever the read accepts. */
    @Test
    fun `no node answering is refused even to a client read`() {
        seed()
        mock.contentUnreachable = true
        assertEquals(PartialAnswer.ERRORS, refusal { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }?.degradation)
        assertEquals(PartialAnswer.ERRORS, refusal { clientCount() }?.degradation)
    }

    /**
     * A dying node beside a flag the read does not take (a timeout here) is refused on its ERRORS,
     * as before the tolerance, and booked refused: not "served" on the errors row while the
     * coverage check then throws it. Verified to fail with the coverage verdict left out of the
     * tolerance: the read is then refused as `timeout`, with `errors` booked served.
     */
    @Test
    fun `a dying node beside a flag the read does not take is refused on its errors`() {
        seed()
        dying()
        mock.degradeCoverage = "timeout"
        val served = errorsServed()
        assertEquals(PartialAnswer.ERRORS, refusal { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }?.degradation, "a page")
        assertEquals(PartialAnswer.ERRORS, refusal { clientCount() }?.degradation, "a grouping")
        assertEquals(served, errorsServed(), "nothing booked served")
    }

    /** Both funnels book a dying node's answer they serve. Verified to fail with the grouping funnel not booking it. */
    @Test
    fun `a grouping served past a dying node's error is booked`() {
        seed()
        dying()
        val served = errorsServed()
        clientCount()
        assertEquals(served + 1, errorsServed(), "the grouping")
        runBlocking { index.search(EventQuery(kinds = listOf(1), acceptsPartial = true)) }
        assertTrue(errorsServed() >= served + 2, "and the page")
    }

    @Test
    fun `only a backend communication error beside a named hole is tolerated`() {
        val hole =
            SearchCoverage(
                full = true,
                coverage = 50,
                nodes = 1,
                degraded = buildJsonObject { put("non-ideal-state", JsonPrimitive(true)) },
                documents = 40,
            )
        val dead = SearchError(code = 10, summary = "Backend communication error", source = "content")
        assertTrue(nodeDyingOnly(listOf(dead), hole, acceptsPartial = true))
        assertFalse(nodeDyingOnly(listOf(dead), hole, acceptsPartial = false), "a strict read")
        assertFalse(nodeDyingOnly(listOf(dead, SearchError(code = 12, summary = "Timed out")), hole, acceptsPartial = true), "another error beside it")
        assertFalse(nodeDyingOnly(listOf(dead), SearchCoverage(), acceptsPartial = true), "no hole named: the error is all that says a node is missing")
        assertFalse(nodeDyingOnly(listOf(dead), SearchCoverage(coverage = 50, degraded = hole.degraded, documents = 0), acceptsPartial = true), "nothing searched")
        assertFalse(nodeDyingOnly(emptyList(), hole, acceptsPartial = true), "no error at all is the coverage check's to judge")
    }

    // ---- the window after a node rejoins ----

    /** Verified to fail with the window reverted: the strict reads are served complete. */
    @Test
    fun `an answer just after a node rejoined is refused to strict reads`() {
        seed()
        rejoined()

        val page = refusal { index.search(EventQuery(kinds = listOf(1), limit = 10)) }
        assertEquals(PartialAnswer.SETTLING, page?.degradation, "a strict page inside the window: $page")
        assertTrue("VESPA_RECOVERY_SETTLE_SECS" in page?.message.orEmpty(), "names its setting: ${page?.message}")
        assertEquals(PartialAnswer.SETTLING, refusal { index.search(EventQuery(kinds = listOf(1))) }?.degradation, "a strict unlimited page")
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "a strict count (a grouping)")

        pastTheWindow()
        assertEquals(3, runBlocking { index.search(EventQuery(kinds = listOf(1), limit = 10)).size }, "past the window")
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
    }

    @Test
    fun `a client read inside the window is served, marked partial`() {
        seed()
        rejoined()

        var page = 0
        assertTrue(marked { page = index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)).size }, "inside the window")
        assertEquals(3, page)
        assertTrue(marked { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }, "a grouping inside the window")

        pastTheWindow()
        assertFalse(marked { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }, "past the window it is whole")
    }

    /**
     * A match-phase cut names no node missing, so it is as suspect inside the window as an
     * undegraded answer: here a full cut page off one node, which the recall would only rerun.
     * Verified to fail with the settle check on undegraded answers only: the client page goes
     * unmarked and the strict one is served.
     */
    @Test
    fun `a match-phase cut inside the window is settling too`() {
        repeat(100) { i -> runBlocking { index.put(doc(i.toString(16).padStart(64, '0')).copy(createdAt = 1_700_000_000L + i)) } }
        rejoined()
        // Every hit asked for, cut by match-phase off one node.
        mock.matchPhaseUnderdeliver = 1_000
        mock.matchPhaseNodes = 1
        mock.contentNodes = 1
        assertTrue(marked { index.search(EventQuery(kinds = listOf(1), limit = 6, acceptsPartial = true)) }, "a client page")
        assertEquals(PartialAnswer.SETTLING, refusal { index.search(EventQuery(kinds = listOf(1), limit = 6)) }?.degradation, "a strict page")
        pastTheWindow()
        assertEquals(6, runBlocking { index.search(EventQuery(kinds = listOf(1), limit = 6)).size }, "past the window, the page is served")
    }

    /**
     * A NODE NOT GONE OPENS NO WINDOW. A `non-ideal-state` answer over every node (a bucket moving),
     * a bare shortfall, a timeout that lost a node: each costs the answer it came on, never the next
     * two minutes of every strict read. Verified to fail with the window opened by any degraded
     * answer: the strict count after each is refused `settling`.
     */
    @Test
    fun `a degraded answer that lost no node opens no window`() {
        seed()
        mock.degradeNextSearches = 1
        clientCount()
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) }, "after a non-ideal-state blip over both nodes")

        mock.degradeCoverage = "timeout"
        mock.answeringNodes = 1
        refusal { clientCount() }
        back()
        mock.degradeCoverage = null
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) }, "after a timeout that lost a node")
    }

    /**
     * The window is timed from the node's return, not from the outage: an outage longer than the
     * window still guards the moments after it.
     */
    @Test
    fun `the window runs from the rejoin, however long the outage`() {
        seed()
        outage()
        clientCount()
        nanos += 10 * SETTLE_MILLIS * 1_000_000L
        clientCount()
        back()
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "the first answer back")
        nanos += SETTLE_MILLIS * 1_000_000L - 1
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "a nanosecond short of the window")
        nanos += 2
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
    }

    /**
     * A node's error alone opens the window, on either funnel: here no node answers at all (coverage
     * 100 over `nodes: 0`, no flag, one code-10 error), which only the error says is a hole.
     * Verified to fail with the error left out of what makes a hole.
     */
    @Test
    fun `a backend communication error alone opens the window, on either funnel`() {
        seed()
        mock.contentUnreachable = true
        refusal { index.search(EventQuery(kinds = listOf(1), limit = 10)) }
        back()
        assertEquals(PartialAnswer.SETTLING, refusal { index.search(EventQuery(kinds = listOf(1), limit = 10)) }?.degradation, "after a page saw it")

        pastTheWindow()
        mock.contentUnreachable = true
        strictCount()
        back()
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "after a count saw it")
    }

    @Test
    fun `a settle of zero turns the window off`() {
        VespaEventIndex(mock.url, recoverySettleMillis = 0, recoveryClock = { nanos }).use { off ->
            runBlocking { repeat(3) { i -> off.put(doc(i.toString().repeat(64))) } }
            outage()
            runBlocking { off.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }
            back()
            assertEquals(3, runBlocking { off.count(EventQuery(kinds = listOf(1))) })
        }
    }

    // ---- a node gone that Vespa has not reported ----

    /** A node shutting down: still counted, its documents already gone, and then no longer counted. */
    @Test
    fun `half the documents gone at once is a node going, though every node answered`() {
        val recovery = RecoverySettle(SETTLE_MILLIS * 1_000_000L) { nanos }

        fun lost(
            nodes: Int,
            documents: Long,
        ): Boolean {
            nanos += 100_000_000L
            val answer = SearchCoverage(nodes = nodes, documents = documents)
            recovery.observe(answer, emptyList())
            return recovery.lost(answer)
        }
        assertFalse(lost(2, 90_000))
        assertTrue(lost(2, 45_000), "still counted")
        assertTrue(lost(1, 45_100), "the short answer did not become the measure")
        assertTrue(lost(1, 89_990))
        assertFalse(lost(1, 90_000))
        // A big delete is spread over many answers or a long silence.
        assertFalse(lost(2, 90_000))
        nanos += 60_000_000_000L
        assertFalse(lost(2, 45_000), "a minute since the last answer")
    }

    @Test
    fun `a node that was always alone answers for itself`() {
        val recovery = RecoverySettle(SETTLE_MILLIS * 1_000_000L) { nanos }
        for (documents in listOf(90_000L, 10_000L)) {
            nanos += 100_000_000L
            val answer = SearchCoverage(nodes = 1, documents = documents)
            recovery.observe(answer, emptyList())
            assertFalse(recovery.lost(answer))
        }
    }

    /** As below, but Vespa went on reporting the node for longer than a big delete is told from a node going. */
    @Test
    fun `a loss reported for long is still measured against what was there before it`() {
        val recovery = RecoverySettle(30_000_000_000L) { nanos }

        fun lost(
            nodes: Int,
            documents: Long,
            errors: List<SearchError> = emptyList(),
        ): Boolean {
            nanos += 2_000_000_000L
            val answer = SearchCoverage(nodes = nodes, documents = documents)
            recovery.observe(answer, errors)
            return recovery.lost(answer)
        }
        assertFalse(lost(2, 33_778))
        repeat(5) { assertTrue(lost(1, 33_774, listOf(SearchError(SearchError.BACKEND_COMMUNICATION_ERROR, "Backend communication error")))) }
        repeat(4) { assertTrue(lost(1, 33_774)) }
        assertTrue(lost(1, 16_782), "the short wait ends as the other node comes back")
    }

    /** Ten nodes, made three: what one more would take of them is a quarter, not a tenth. */
    @Test
    fun `a delete on a cluster made smaller is no node going`() {
        val recovery = RecoverySettle(SETTLE_MILLIS * 1_000_000L) { nanos }

        fun lost(
            nodes: Int,
            documents: Long,
        ): Boolean {
            nanos += 1_000_000_000L
            val answer = SearchCoverage(nodes = nodes, documents = documents)
            recovery.observe(answer, emptyList())
            return recovery.lost(answer)
        }
        assertFalse(lost(10, 100_000))
        lost(3, 100_000)
        assertFalse(lost(3, 100_000))
        assertFalse(lost(3, 93_000), "a delete")
        assertTrue(lost(3, 70_000), "a node coming back")
    }

    /** Two nodes, two copies, one killed: as measured on 8.763.13, the first answer over half of it before the short wait was up, or just after. */
    @Test
    fun `the node left alone is not whole while the one that comes back takes its share`() {
        for (openedBetween in listOf(true, false)) {
            val recovery = RecoverySettle(30_000_000_000L) { nanos }

            fun lost(
                afterMillis: Long,
                nodes: Int,
                documents: Long,
                errors: List<SearchError> = emptyList(),
            ): Boolean {
                nanos += afterMillis * 1_000_000L
                val answer = SearchCoverage(nodes = nodes, documents = documents)
                recovery.observe(answer, errors)
                return recovery.lost(answer)
            }
            assertFalse(lost(100, 2, 33_778))
            assertTrue(lost(24, 1, 16_783, listOf(SearchError(SearchError.BACKEND_COMMUNICATION_ERROR, "Backend communication error"))))
            assertTrue(lost(9_000, 1, 33_774))
            if (openedBetween) assertFalse(lost(1_040, 1, 33_774), "the copies took over")
            assertTrue(lost(1_100, 1, 16_782), "it handed half of them over")
            assertTrue(lost(500, 1, 16_783))
            assertFalse(lost(120, 2, 33_769))
            assertTrue(recovery.settling(), "the other one is back")
        }
    }

    /** Cut pages alone, from a cluster made smaller: with no whole answer to say so, only time does. */
    @Test
    fun `match-phase cuts from fewer nodes are lost for the window and no longer`() {
        val recovery = RecoverySettle(SETTLE_MILLIS * 1_000_000L) { nanos }
        val cut = SearchCoverage(nodes = 1, coverage = 1, documents = 3, degraded = buildJsonObject { put("match-phase", JsonPrimitive(true)) })
        recovery.observe(SearchCoverage(nodes = 2, documents = 10), emptyList())
        recovery.observe(cut, emptyList())
        assertTrue(recovery.lost(cut))
        pastTheWindow()
        repeat(2) {
            recovery.observe(cut, emptyList())
            assertFalse(recovery.lost(cut))
        }
        // And the first page over a node that returned can be a cut one.
        recovery.observe(SearchCoverage(nodes = 2, coverage = 1, documents = 3, degraded = cut.degraded), emptyList())
        assertTrue(recovery.settling())
    }

    /** Fewer nodes, coverage 100, nothing degraded: what a two-node cluster answered for 5 to 20 s after a node died or hung. */
    @Test
    fun `a whole-looking answer over fewer nodes than before is refused to strict reads and marked for a client`() {
        seed()
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
        mock.answeringNodes = 1
        mock.hiddenDocuments = 2
        assertEquals(PartialAnswer.SETTLING, refusal { index.search(EventQuery(kinds = listOf(1), limit = 10)) }?.degradation, "a strict page")
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "a strict count")
        assertEquals(PartialAnswer.SETTLING, refusal { index.existingIds(listOf("0".repeat(64), "1".repeat(64))) }?.degradation, "a dedup probe")
        assertTrue(marked { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }, "a client page")

        // The replicas took over: as many documents as before, from the nodes that are left.
        mock.hiddenDocuments = 0
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
        // And the smaller cluster is the whole one from here on.
        assertEquals(3, runBlocking { index.search(EventQuery(kinds = listOf(1), limit = 10)).size })
    }

    @Test
    fun `a smaller cluster is taken for whole once its window has passed`() {
        seed()
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
        mock.answeringNodes = 1
        mock.hiddenDocuments = 2
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation)
        pastTheWindow()
        assertEquals(null, strictCount(), "a node Vespa never reported")

        back()
        mock.hiddenDocuments = 0
        strictCount()
        pastTheWindow()
        assertEquals(null, strictCount(), "back, and settled")
        outage()
        clientCount()
        mock.nonIdealStateCoverage = false
        mock.hiddenDocuments = 1
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "the first whole answers after a reported hole")
        nanos += 11_000_000_000L
        assertEquals(null, strictCount(), "a node it did report")
    }

    /** The survivor held everything, so it became the whole cluster; the node that returns still opens its buckets over seconds. */
    @Test
    fun `a node returning to a cluster that had recovered without it is settling`() {
        seed()
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
        mock.answeringNodes = 1
        mock.hiddenDocuments = 2
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation)
        nanos += 30_000_000_000L
        mock.hiddenDocuments = 0
        assertEquals(null, strictCount(), "the replicas took over")
        back()
        assertEquals(PartialAnswer.SETTLING, strictCount()?.degradation, "the returning node")
        pastTheWindow()
        assertEquals(null, strictCount())
    }

    /** Groups of unequal size answer in turn, each whole: nothing went and nothing came back. */
    @Test
    fun `groups answering with different node counts never settle`() {
        val recovery = RecoverySettle(SETTLE_MILLIS * 1_000_000L) { nanos }
        repeat(6) { i ->
            nanos += 1_000_000L
            val answer = SearchCoverage(nodes = if (i % 2 == 0) 3 else 2, documents = 10)
            recovery.observe(answer, emptyList())
            assertFalse(recovery.lost(answer))
        }
        assertFalse(recovery.settling())
    }

    /** An answer both nodes gave can arrive after the first one that lost a node; it is not that node's return. */
    @Test
    fun `an answer asked before the node went opens no window`() {
        val recovery = RecoverySettle(SETTLE_MILLIS * 1_000_000L) { nanos }
        val both = SearchCoverage(nodes = 2, documents = 10)
        recovery.observe(both, emptyList())
        nanos = 100
        recovery.observe(SearchCoverage(nodes = 1, documents = 5), listOf(SearchError(code = 10)), askedAt = 40)
        nanos = 110
        recovery.observe(both, emptyList(), askedAt = 50)
        assertFalse(recovery.settling(), "asked before the hole was seen")
        recovery.observe(both, emptyList(), askedAt = 105)
        assertTrue(recovery.settling(), "asked after it")
    }

    @Test
    fun `a cluster that never lost a node never settles`() {
        seed()
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
        assertFalse(marked { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) })
    }

    private companion object {
        const val SETTLE_MILLIS = 120_000L
    }
}

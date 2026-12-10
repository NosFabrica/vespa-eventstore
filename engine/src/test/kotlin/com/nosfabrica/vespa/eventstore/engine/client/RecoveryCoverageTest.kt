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
 *   live node's hits, coverage 50 with `non-ideal-state`, AND a `Backend communication error`
 *   (code 10) naming the dead node. Refused on the error alone, a client read that would have been
 *   served partial a moment later was closed instead.
 * - **The moments after it rejoins**, when writes landed while it was out, every search calls
 *   itself complete (coverage 100, no degraded block) while the rejoined node's documents are
 *   `ready` but not yet `active`: 31,432 of 50,220 counted for 19.5 s, with nothing in the
 *   response to say so. [RecoverySettle] holds strict reads off for a window after the last
 *   answer with documents missing, and serves client reads marked partial through it.
 */
class RecoveryCoverageTest {
    private val mock = MockVespaEngine()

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

    private fun dying() {
        mock.nodeDying = true
        mock.nonIdealStateCoverage = true
    }

    private fun back() {
        mock.nodeDying = false
        mock.nonIdealStateCoverage = false
    }

    private fun pastTheWindow() {
        nanos += (SETTLE_MILLIS + 1) * 1_000_000L
    }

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
        assertEquals(PartialAnswer.ERRORS, refusal { index.count(EventQuery(kinds = listOf(1))) }?.degradation, "a strict count")
    }

    /** No node answered at all: there is nothing partial to serve, whatever the read accepts. */
    @Test
    fun `no node answering is refused even to a client read`() {
        seed()
        mock.contentUnreachable = true
        assertEquals(PartialAnswer.ERRORS, refusal { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }?.degradation)
        assertEquals(PartialAnswer.ERRORS, refusal { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }?.degradation)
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
    fun `a complete answer just after documents were missing is refused to strict reads`() {
        seed()
        mock.nonIdealStateCoverage = true
        assertTrue(marked { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }, "the outage itself")
        back()

        val page = refusal { index.search(EventQuery(kinds = listOf(1), limit = 10)) }
        assertEquals(PartialAnswer.SETTLING, page?.degradation, "a strict page inside the window: $page")
        assertTrue("VESPA_RECOVERY_SETTLE_SECS" in page?.message.orEmpty(), "names its setting: ${page?.message}")
        assertEquals(PartialAnswer.SETTLING, refusal { index.search(EventQuery(kinds = listOf(1))) }?.degradation, "a strict unlimited page")
        assertEquals(PartialAnswer.SETTLING, refusal { index.count(EventQuery(kinds = listOf(1))) }?.degradation, "a strict count (a grouping)")

        pastTheWindow()
        assertEquals(3, runBlocking { index.search(EventQuery(kinds = listOf(1), limit = 10)).size }, "past the window")
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
    }

    @Test
    fun `a client read inside the window is served, marked partial`() {
        seed()
        mock.nonIdealStateCoverage = true
        runBlocking { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }
        back()

        var page = 0
        assertTrue(marked { page = index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)).size }, "inside the window")
        assertEquals(3, page)
        assertTrue(marked { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }, "a grouping inside the window")

        pastTheWindow()
        assertFalse(marked { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) }, "past the window it is whole")
    }

    /** The node's death opens the window too, even when no answer with a coverage hole was ever served. */
    @Test
    fun `a dying node's error opens the window`() {
        seed()
        dying()
        refusal { index.count(EventQuery(kinds = listOf(1))) }
        back()
        assertEquals(PartialAnswer.SETTLING, refusal { index.count(EventQuery(kinds = listOf(1))) }?.degradation)
    }

    /** Every answer with documents missing restarts the window: it is timed from the last, not the first. */
    @Test
    fun `the window runs from the last answer with documents missing`() {
        seed()
        mock.nonIdealStateCoverage = true
        runBlocking { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }
        nanos += SETTLE_MILLIS * 1_000_000L - 1
        runBlocking { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }
        back()
        nanos += 2
        assertEquals(PartialAnswer.SETTLING, refusal { index.count(EventQuery(kinds = listOf(1))) }?.degradation)
    }

    @Test
    fun `a settle of zero turns the window off`() {
        VespaEventIndex(mock.url, recoverySettleMillis = 0, recoveryClock = { nanos }).use { off ->
            runBlocking { repeat(3) { i -> off.put(doc(i.toString().repeat(64))) } }
            mock.nonIdealStateCoverage = true
            runBlocking { off.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }
            back()
            assertEquals(3, runBlocking { off.count(EventQuery(kinds = listOf(1))) })
        }
    }

    @Test
    fun `a cluster that never missed a document never settles`() {
        seed()
        assertEquals(3, runBlocking { index.count(EventQuery(kinds = listOf(1))) })
        assertFalse(marked { index.search(EventQuery(kinds = listOf(1), limit = 10, acceptsPartial = true)) })
    }

    private companion object {
        const val SETTLE_MILLIS = 120_000L
    }
}

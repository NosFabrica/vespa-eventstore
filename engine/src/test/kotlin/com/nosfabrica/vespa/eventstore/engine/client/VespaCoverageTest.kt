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
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * A query with no `limit` asks for the whole match set, and the store's contract is
 * that it gets it — however long that takes. The engine, left alone, does not
 * honour that: Vespa DEGRADES instead of failing. A query it gives up on comes back
 * HTTP 200 with however many hits it had at that moment and `coverage.full: false`,
 * which at the call site is indistinguishable from a filter that genuinely matched
 * that few.
 *
 * The deployed query profile makes that vanishingly rare (no 500 ms deadline, soft
 * timeout off), but "rare" is not a contract — node coverage and match-phase can
 * degrade a query too. So every search response is checked, and a partial one is
 * refused. On a read path a silent partial under-delivers; on a write path it is
 * worse, because dedup and the NIP-09/62 guards decide by "did the query find it"
 * and a partial answer resurrects a deleted event.
 */
class VespaCoverageTest {
    private val mock = MockVespaEngine()
    private val index = VespaEventIndex(mock.url)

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

    @Test
    fun `a complete response is returned normally`() =
        runBlocking {
            index.put(doc("1".repeat(64)))

            val hits = index.search(EventQuery(limit = 10))
            assertEquals(1, hits.size, "full coverage must not be mistaken for degradation")
        }

    @Test
    fun `a soft-timeout partial is refused, not returned as a short result`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.degradeCoverage = "timeout"

            val failure = runCatching { index.search(EventQuery()) }.exceptionOrNull()

            if (failure == null) fail("a partially-searched corpus was returned as if it were the whole answer")
            assertTrue(
                failure.message?.contains("PARTIAL") == true,
                "the failure must name the cause, got: ${failure.message}",
            )
        }

    @Test
    fun `the raw recall path refuses a partial too`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.degradeCoverage = "match-phase"

            assertTrue(
                runCatching { index.rawSearch(EventQuery()) }.isFailure,
                "rawSearch bypasses the EventDoc model, not the coverage check",
            )
        }

    /** Counts degrade the same way, and a short count is a wrong number, not a small one. */
    @Test
    fun `the count path refuses a partial too`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.degradeCoverage = "timeout"

            assertTrue(
                runCatching { index.count(EventQuery()) }.isFailure,
                "an aggregation over part of the corpus is not the aggregation that was asked for",
            )
        }

    /**
     * The ONE accepted degradation: a limit'd unranked query rides the
     * `recency` match-phase profile, which ASKS the engine to cut the match
     * phase — that cut arriving as match-phase-degraded coverage is the
     * optimization working, not a partial answer.
     */
    @Test
    fun `match-phase degradation is accepted for the limit'd recency shape`() =
        runBlocking {
            // The client overfetches limit + its tie slack (a cold shape's
            // TIE_SLACK: 65 hits for this limit of 1), so "full
            // degraded page" means the OVERFETCHED page: seed past it, with
            // unique timestamps so no boundary tie demotes the acceptance.
            repeat(70) { i ->
                index.put(doc(i.toString(16).padStart(64, '0')).copy(createdAt = 1_700_000_000L + i))
            }
            mock.degradeCoverage = "match-phase"

            // A FULL degraded page is provably the exact top-limit and is
            // served as-is (a SHORT one is rerun exact — separate test).
            val hits = index.search(EventQuery(limit = 1))
            assertEquals(1, hits.size, "the opted-in match-phase cut must be served, not refused")
            assertEquals(1_700_000_069L, hits.single().createdAt, "and it must be the newest doc")
        }

    /**
     * The shape that names NO reason, and the one that took the relay's feeds
     * down: `full: false` at a rounded 100% with no `degraded` block.
     *
     * `full` is `docs == active`, an exact equality; the percentage rounds
     * `docs / targetActive`; and Vespa emits `degraded` only when its own
     * `isDegraded()` holds, which at a rounded 100% and no flag set it does
     * not. A node a hair short of its target hits all three at once — and this
     * guard, keyed on `full` alone, refused it with "vespa searched only 100%
     * of the corpus (degraded: unspecified)". Every read on that relay, for as
     * long as the node stayed short. Nothing there is actionable, so it is
     * served.
     *
     * Both funnels, because they differ on [allowMatchPhase] and the bug was in
     * neither branch of that: the limit'd shape is the empty-search feed
     * (`recency`, match-phase allowed) and the unlimited one is plain recall.
     */
    @Test
    fun `a not-full response the engine itself calls undegraded is served`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.roundedCompleteCoverage = true

            assertEquals(1, index.search(EventQuery(limit = 10)).size, "the empty-search feed shape must be served")
            assertEquals(1, index.search(EventQuery()).size, "and so must plain unlimited recall")
        }

    /**
     * The write-side counterpart of the carve-out above: a reader that DERIVES
     * and DELETES from what it reads (the trust projection's card fetch) asks
     * for `complete`, and the same not-full-at-a-rounded-100 answer that the
     * read path rightly serves is refused to it — a node still opening its
     * buckets is exactly the engine that removed 17k parents on staging.
     */
    @Test
    fun `a complete read refuses the rounded-100 shape the read path serves`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.roundedCompleteCoverage = true

            assertEquals(1, index.search(EventQuery()).size, "the read path still serves it")
            val refused = runCatching { index.search(EventQuery(complete = true)) }.exceptionOrNull() ?: fail("a complete read must refuse full: false")
            assertTrue("full: false" in refused.message.orEmpty(), "names the reason: ${refused.message}")

            mock.roundedCompleteCoverage = false
            assertEquals(1, index.search(EventQuery(complete = true)).size, "…and serves once the engine calls itself full")
        }

    /**
     * The other short answer that passes every coverage flag: a deployment whose query profile caps
     * hits. Told the cap (`VESPA_UNBOUNDED_HITS`), the client reads the match set in pages under it
     * and serves it whole (#245). NOT told, it cannot page either: every page comes back trimmed to
     * the cap and reads as the walk's last, so the ids walked fall short of the count, and the read
     * is still refused rather than served short.
     */
    @Test
    fun `a complete read refuses a hits-capped answer it cannot page`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            index.put(doc("2".repeat(64)))
            mock.hitsCap = 1

            val refused = runCatching { index.search(EventQuery(complete = true)) }.exceptionOrNull() ?: fail("one of two served must refuse")
            assertTrue("walked 1 ids in pages where the engine counted 2" in refused.message.orEmpty(), "names the shortfall: ${refused.message}")
            assertTrue(VespaEventIndex.UNBOUNDED_HITS_HINT in refused.message.orEmpty(), "and the setting that explains it: ${refused.message}")

            VespaEventIndex(mock.url, tuning = ClientTuning(unboundedHits = 1)).use { told ->
                assertEquals(setOf("1".repeat(64), "2".repeat(64)), told.search(EventQuery(complete = true)).map { it.id }.toSet(), "a client told the cap pages under it")
            }

            mock.hitsCap = null
            assertEquals(2, index.search(EventQuery(complete = true)).size)
        }

    /** The grouping funnel checks coverage separately (queryRoot), so it needs its own proof. */
    @Test
    fun `the count path serves an undegraded not-full response too`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.roundedCompleteCoverage = true

            assertEquals(1, index.count(EventQuery()), "a count must not refuse what the recall path serves")
        }

    /**
     * The mirror shape, and the one keying on `full` used to serve at ANY
     * percentage: `docs == active`, so the engine says `full: true`, but both
     * below `targetActive` — documents the ideal state expects that are not
     * active anywhere yet, which Vespa names `non-ideal-state`. Nothing can
     * return those documents, so this is a partial answer whatever `full` says,
     * and the guard that refuses partial answers has to refuse it.
     *
     * Both funnels: the limit'd feed shape (match-phase allowed, and this flag
     * is not match-phase) and the count path, which checks coverage separately.
     */
    @Test
    fun `a full response the engine names non-ideal-state on is refused`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.nonIdealStateCoverage = true

            val failure = runCatching { index.search(EventQuery(limit = 10)) }.exceptionOrNull()
            if (failure == null) fail("a response the engine calls degraded was served because it also called itself full")
            assertTrue(
                failure.message?.contains("full: true") == true,
                "the message must name the contradiction it refused on, got: ${failure.message}",
            )
            assertTrue(
                runCatching { index.count(EventQuery()) }.isFailure,
                "a count over a corpus missing documents is not the count that was asked for",
            )
        }

    /**
     * The relaxation is for the shape that names NO reason. A node that is both
     * a hair short AND degraded for a stated reason is still a partial answer —
     * the rounded-100 carve-out must not swallow the flag underneath it.
     */
    @Test
    fun `a named reason is refused even on the rounded-complete shape`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.roundedCompleteCoverage = true
            mock.degradeCoverage = "timeout"

            assertTrue(
                runCatching { index.search(EventQuery()) }.isFailure,
                "a stated degradation must outrank the not-full-but-undegraded carve-out",
            )
        }

    /** The carve-out is match-phase ONLY — a timeout on the same limit'd shape is still a partial answer. */
    @Test
    fun `a timeout partial is refused even on the limit'd recency shape`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.degradeCoverage = "timeout"

            assertTrue(
                runCatching { index.search(EventQuery(limit = 10)) }.isFailure,
                "timeout degradation must not slip through the match-phase carve-out",
            )
        }

    /**
     * A content node OFFLINE: its documents have no live searchable replica,
     * so every response is `non-ideal-state` below 100% until it returns. A
     * read that only serves a client ([EventQuery.acceptsPartial]) is answered
     * from what the cluster could still search, on both funnels and both
     * shapes (the limit'd feed hydrates its id-first page under the same
     * allowance), while the same read without the flag still refuses.
     */
    @Test
    fun `a read that accepts a partial answer is served while a node is missing`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.nonIdealStateCoverage = true

            assertEquals(1, index.search(EventQuery(limit = 10, acceptsPartial = true)).size, "the limit'd feed is served")
            assertEquals(1, index.search(EventQuery(acceptsPartial = true)).size, "and so is unlimited recall")
            assertEquals(1, index.rawSearch(EventQuery(limit = 10, acceptsPartial = true)).size, "and the raw path")
            assertEquals(1, index.count(EventQuery(acceptsPartial = true)), "the grouping funnel honours it too")
            assertTrue(runCatching { index.search(EventQuery(limit = 10)) }.isFailure, "without the flag it is still refused")
        }

    /** The allowance is for a cluster MISSING documents; the engine giving up is still a refusal. */
    @Test
    fun `accepting a partial answer does not accept a timeout`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.degradeCoverage = "timeout"

            val refused = runCatching { index.search(EventQuery(acceptsPartial = true)) }.exceptionOrNull()
            assertEquals("timeout", (refused as? PartialAnswer)?.degradation, "refused, and labelled by the timeout: $refused")
        }

    /** A content node the container could not reach answers as an EMPTY corpus; no allowance serves that. */
    @Test
    fun `accepting a partial answer does not accept a backend error`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.contentUnreachable = true

            val refused = runCatching { index.search(EventQuery(acceptsPartial = true)) }.exceptionOrNull()
            assertEquals(PartialAnswer.ERRORS, (refused as? PartialAnswer)?.degradation, "refused on its errors: $refused")
        }

    /**
     * The verdict itself, on the shapes the mock cannot compose: a response
     * that searched NOTHING is every node gone, not part of the corpus; and a
     * match-phase cut beside `non-ideal-state` on a read that accepts a missing
     * node is refused AS the cut, so the callers that rerun a cut still do.
     */
    @Test
    fun `the partial allowance covers a missing node and nothing else`() {
        fun cov(
            coverage: Int,
            documents: Long,
            vararg flags: String,
        ) = SearchCoverage(
            full = false,
            coverage = coverage,
            nodes = 3,
            degraded = if (flags.isEmpty()) null else buildJsonObject { flags.forEach { put(it, JsonPrimitive(true)) } },
            documents = documents,
        )

        val missing = cov(75, 624_268_162, "non-ideal-state")
        assertNull(missing.refusal(acceptsPartial = true), "the production shape is served")
        assertNotNull(missing.refusal(), "and still refused by default")
        assertNull(cov(97, 10).refusal(acceptsPartial = true), "a bare shortfall is the same missing documents")
        assertNotNull(cov(97, 10).refusal(allowMatchPhase = true), "but the match-phase carve-out alone never covered it")
        assertEquals("non-ideal-state", cov(0, 0, "non-ideal-state").refusal(acceptsPartial = true)?.degradation, "searching nothing is not part of the corpus")

        val both = cov(40, 1_000, "match-phase", "non-ideal-state")
        assertNull(both.refusal(allowMatchPhase = true, acceptsPartial = true), "a recency profile's own cut, on a missing node, is served")
        val cut = assertNotNull(both.refusal(acceptsPartial = true), "a cut the profile did not ask for is refused")
        assertTrue(cut.cutByMatchPhase, "labelled as the cut alone, so its rerun fallback runs: ${cut.degradation}")
        assertEquals("match-phase+non-ideal-state", both.refusal()?.degradation, "a strict read keeps the full label")
    }

    /** The grouping funnel books what it serves partial (and refuses) the way the page funnel does. */
    @Test
    fun `a grouping served partial is booked in DegradedReads`() =
        runBlocking {
            index.put(doc("1".repeat(64)))
            mock.nonIdealStateCoverage = true
            DegradedReads.reset()

            assertEquals(1, index.count(EventQuery(acceptsPartial = true)))
            assertTrue(runCatching { index.count(EventQuery()) }.isFailure)
            val booked = DegradedReads.snapshot().filter { it.flags == "non-ideal-state" }.associate { it.refused to it.count }
            assertEquals(mapOf(false to 1L, true to 1L), booked, "one served, one refused: ${DegradedReads.line()}")
        }

    /**
     * A page past one hydrate chunk reads its documents in concurrent chunks, every one of them
     * under the recall's allowance: a REQ at the relay's max_limit is three.
     */
    @Test
    fun `a page past one hydrate chunk is served partial too`() =
        runBlocking {
            val n = VespaEventIndex.HYDRATE_CHUNK + 50
            repeat(n) { i -> mock.inner.put(doc(i.toString(16).padStart(64, '0')).copy(createdAt = 1_700_000_000L + i)) }
            mock.nonIdealStateCoverage = true

            assertEquals(n, index.search(EventQuery(kinds = listOf(1), limit = n, acceptsPartial = true)).size)
        }

    /**
     * [ServedDegraded] says whether a read was served PART of the corpus: marked by a served
     * partial page (through the speculative read's own tracker), and a served partial grouping;
     * not by a complete answer, nor by one refused, which never reached the caller.
     */
    @Test
    fun `a read served part of the corpus marks ServedDegraded`() =
        runBlocking {
            index.put(doc("1".repeat(64)))

            suspend fun marked(read: suspend () -> Unit): Boolean = ServedDegraded().also { t -> withContext(t) { val _ = runCatching { read() } } }.seen

            assertFalse(marked { index.search(EventQuery(limit = 10, acceptsPartial = true)) }, "a complete page")
            mock.nonIdealStateCoverage = true
            assertTrue(marked { index.search(EventQuery(limit = 10, acceptsPartial = true)) }, "a limit'd page, through the speculative read")
            assertTrue(marked { index.search(EventQuery(acceptsPartial = true)) }, "an unlimited page")
            assertTrue(marked { index.count(EventQuery(acceptsPartial = true)) }, "a grouping")
            assertFalse(marked { index.search(EventQuery(limit = 10)) }, "a refused page reached nobody")
        }

    /** A recency profile's own match-phase cut is proven or rerun by the recall, so it is not partial. */
    @Test
    fun `a match-phase cut the profile asked for does not mark ServedDegraded`() =
        runBlocking {
            repeat(70) { i -> index.put(doc(i.toString(16).padStart(64, '0')).copy(createdAt = 1_700_000_000L + i)) }
            mock.degradeCoverage = "match-phase"

            val tracker = ServedDegraded()
            withContext(tracker) { assertEquals(1, index.search(EventQuery(limit = 1, acceptsPartial = true)).size) }
            assertFalse(tracker.seen)
        }

    @Test
    fun `missing documents is any degradation but a match-phase cut`() {
        fun cov(
            coverage: Int,
            vararg flags: String,
        ) = SearchCoverage(
            full = false,
            coverage = coverage,
            degraded = if (flags.isEmpty()) null else buildJsonObject { flags.forEach { put(it, JsonPrimitive(true)) } },
            documents = 10,
        )
        assertFalse(cov(100).missingDocuments, "undegraded")
        assertFalse(cov(40, "match-phase").missingDocuments)
        assertTrue(cov(75, "non-ideal-state").missingDocuments)
        assertTrue(cov(40, "match-phase", "non-ideal-state").missingDocuments)
        assertTrue(cov(97).missingDocuments, "a bare shortfall")
    }
}

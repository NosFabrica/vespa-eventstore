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

import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The gated-profile compatibility net, on a serving schema that predates the
 * observer gate (`deployIfAbsent` never redeploys onto a running cluster, so
 * this is reachable in production). The net fails OPEN — the demoted query is
 * ungated — and these are the assertions the wire tests CANNOT make:
 * [MockVespaEngine] does not rank, so a demoted relevance query and a demoted
 * recency query return the same order there, and the difference only appears
 * on an engine that really scores. The contract is therefore pinned on the
 * demoted query itself.
 */
class SchemaFallbacksTest {
    /** Drive [SchemaFallbacks.withProfileFallback] with an engine that 400s the gated profile; return the query the RERUN used. */
    private fun demoted(q: EventQuery): EventQuery =
        runBlocking {
            val fallbacks = SchemaFallbacks()
            val attempts = mutableListOf<EventQuery>()
            fallbacks.withProfileFallback(q) { attempt ->
                attempts += attempt
                // The 400 a pre-gate schema answers, naming the missing profile.
                if (attempt.ranking == EventYql.RANK_RECENCY_GATED || attempt.ranking == EventYql.RANK_RECENCY_GATED_EXACT) {
                    throw IllegalArgumentException("400 Bad Request: Requested rank profile '${EventYql.RANK_RECENCY_GATED}' is undefined for document type 'event'")
                }
            }
            assertEquals(2, attempts.size, "the net must rerun exactly once")
            attempts.last()
        }

    /**
     * TERMLESS gated recall (the observer gate on a plain filter) demotes to a
     * RANKING-FREE query: that is what hands it back the recency profile and
     * the count-probe planner, both of which key on `ranking == null`.
     */
    @Test
    fun `a plain gated feed demotes to a ranking-free query`() {
        val q = demoted(EventQuery(kinds = listOf(1), limit = 50, ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0, observer = "ab".repeat(32)))
        assertNull(q.ranking, "ranking-free is what the recency profile and the planner key on")
        assertTrue("order by created_at desc" in EventYql.build(q)!!.yql, "still NIP-01 order")
    }

    /**
     * A `sort:recent` SEARCH must NOT take that demotion. Ranking-free WITH
     * terms selects a RELEVANCE profile, so the engine would return the
     * top-`limit` by relevance — and since the store re-sorts the page by date,
     * the result reads chronological while holding the wrong events, with
     * nothing anywhere reporting a fault. The unranked profile keeps both the
     * recall and `order by created_at desc`.
     */
    @Test
    fun `a sort recent search demotes to unranked so the page stays the NEWEST limit`() {
        val q = demoted(EventQuery(kinds = listOf(1), search = "vitor", limit = 50, ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0, observer = "ab".repeat(32)))
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        assertEquals("vitor", q.search, "the demotion touches the order, never the recall")
        assertTrue("order by created_at desc" in EventYql.build(q)!!.yql, "the engine, not the client, must pick the newest page")
    }

    /** Phrases are search text too — a phrase-only `sort:recent` takes the same demotion. */
    @Test
    fun `a phrase-only sort recent search demotes to unranked as well`() {
        val q = demoted(EventQuery(kinds = listOf(1), phrases = listOf("new york"), limit = 50, ranking = EventYql.RANK_RECENCY_GATED, observer = "ab".repeat(32)))
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        assertTrue("order by created_at desc" in EventYql.build(q)!!.yql)
    }

    /**
     * Drive [SchemaFallbacks.withNearFallback] against a schema missing
     * [missing] columns; return every query the net attempted.
     *
     * The engine answers the YQL parser's wording for a schema gap, and only
     * for a column the attempt actually carried — a demoted attempt that no
     * longer references the field must not keep 400ing, or the net would spin.
     */
    private fun columnAttempts(
        q: EventQuery,
        vararg missing: String,
    ): List<EventQuery> =
        runBlocking {
            val attempts = mutableListOf<EventQuery>()
            SchemaFallbacks().withNearFallback(q) { attempt ->
                attempts += attempt
                val sent = EventYql.build(attempt)!!.yql
                missing.firstOrNull { it in sent }?.let {
                    throw IllegalArgumentException("400 Bad Request: Field '$it' does not exist.")
                }
            }
            attempts
        }

    /**
     * `search_text_gram` shipped after the near columns, so a schema can carry
     * the near columns and lack this one. Demoting it must leave them alone —
     * stripping name/title prefix reach from a schema that has it would be a
     * silent recall outage in the opposite direction.
     */
    @Test
    fun `a schema missing only the body gram column keeps its near columns`() {
        val attempts = columnAttempts(EventQuery(search = "testin"), "search_text_gram")
        assertEquals(2, attempts.size, "one demotion, one rerun")
        assertTrue(attempts.last().nearMatching, "the near columns are a different schema generation")
        assertEquals(false, attempts.last().bodyGramMatching)
        assertEquals("testin", attempts.last().search, "the demotion touches the reach, never the recall")
    }

    /** The older gap still demotes on its own, with the body column untouched. */
    @Test
    fun `a schema missing only the near columns keeps the body gram column`() {
        val attempts = columnAttempts(EventQuery(search = "testin"), "name_near")
        assertEquals(2, attempts.size)
        assertEquals(false, attempts.last().nearMatching)
        assertTrue(attempts.last().bodyGramMatching)
    }

    /**
     * A schema old enough lacks BOTH, which needs two demotions — the single
     * retry the net had before this column existed would have thrown on the
     * second gap.
     */
    @Test
    fun `a schema missing both columns demotes twice rather than failing`() {
        val attempts = columnAttempts(EventQuery(search = "testin"), "name_near", "search_text_gram")
        assertEquals(3, attempts.size, "two gaps, two demotions")
        assertEquals(false, attempts.last().nearMatching)
        assertEquals(false, attempts.last().bodyGramMatching)
    }

    /**
     * The PROTOTYPE edge column (#161) demotes on its own: the query answers its
     * body partial words with the phrase again, and the other columns stay.
     */
    @Test
    fun `a schema missing only the edge column falls back to the body phrase`() {
        val attempts = columnAttempts(EventQuery(search = "tarantella", bodyEdgeMatching = true), "search_text_edge")
        assertEquals(2, attempts.size, "one demotion, one rerun")
        assertEquals(false, attempts.last().bodyEdgeMatching)
        assertTrue(attempts.last().bodyGramMatching && attempts.last().nearMatching)
        assertTrue("search_text_gram contains phrase(" in EventYql.build(attempts.last())!!.yql, "the phrase answers again")
    }

    /**
     * Three schema generations can all be missing: near, then the edge column
     * (whose term replaces the phrase), then the phrase the edge demotion brings
     * back. Each round flips one flag; the net must have room for all three.
     */
    @Test
    fun `a schema missing all three columns demotes three times rather than failing`() {
        val attempts = columnAttempts(EventQuery(search = "tarantella", bodyEdgeMatching = true), "name_near", "search_text_edge", "search_text_gram")
        assertEquals(4, attempts.size, "three gaps, three demotions")
        val last = attempts.last()
        assertEquals(listOf(false, false, false), listOf(last.nearMatching, last.bodyEdgeMatching, last.bodyGramMatching))
    }

    /**
     * A 400 that merely MENTIONS a near column must not demote — and Vespa
     * produces exactly such messages, because some of its parse errors ECHO THE
     * QUERY. Measured on Vespa 8 (2026-08-15), a stray syntax error answers
     * `no viable alternative at input '(name_near contains ({prefix:true}"x"))
     * and'`: it carries both "400" and a near-field name while saying nothing
     * about a missing column.
     *
     * The demotion is PERMANENT for the life of the client, so treating that as
     * evidence would end prefix and typo recall silently, from one malformed
     * query, until the process restarts. The net must key on the parser's actual
     * wording for a missing column instead.
     */
    @Test
    fun `a 400 that merely echoes the query must not demote anything`() {
        val echoed =
            "vespa search 400: Could not create query from YQL: query:L1:70 no viable alternative " +
                "at input '(name_near contains ({prefix:true}\"x\")) and (search_text_gram contains phrase(\"tes\"))'"
        val fallbacks = SchemaFallbacks()
        val thrown =
            runCatching {
                runBlocking {
                    fallbacks.withNearFallback(EventQuery(search = "testin")) {
                        throw IllegalArgumentException(echoed)
                    }
                }
            }.exceptionOrNull()
        assertTrue(thrown is IllegalArgumentException, "an unrelated 400 must propagate, not be swallowed as a demotion")
        assertTrue(fallbacks.nearFieldsAvailable, "prefix/typo recall must survive a 400 that only echoes the query")
        assertTrue(fallbacks.bodyGramAvailable, "body reach must survive it too")
    }

    /**
     * A REFUSED `select` IS PARKED, NOT DROPPED. The first refusal parks it and says so once,
     * however many reads in flight met the same refusal; while parked reads go as YQL, and once
     * the park ends the next read tries `select` again, so an engine upgraded meanwhile gets it back.
     */
    @Test
    fun `a refused select is parked once and tried again when the park ends`() {
        var now = 1_000L
        val fallbacks = SchemaFallbacks(clock = { now })
        assertTrue(fallbacks.selectAvailable)
        assertTrue(fallbacks.markSelectRefused(), "the first refusal parks it")
        assertFalse(fallbacks.markSelectRefused(), "a second read meeting the same refusal books nothing")
        assertFalse(fallbacks.selectAvailable)
        now += SchemaFallbacks.SELECT_RETRY_AFTER_MS - 1
        assertFalse(fallbacks.selectAvailable, "still parked")
        now += 1
        assertTrue(fallbacks.selectAvailable, "tried again once the park ends")
        assertTrue(fallbacks.markSelectRefused(), "a refusal after the park parks it again, and says so")
    }

    /** A mirror started before the relay deployed the schema reads without bodies again once the park ends, not at its next restart. */
    @Test
    fun `a missing header summary is tried again when its park ends`() {
        var now = 1_000L
        val fallbacks = SchemaFallbacks(clock = { now })
        assertTrue(fallbacks.headerSummaryAvailable)
        fallbacks.markHeaderSummaryMissing()
        assertFalse(fallbacks.headerSummaryAvailable)
        now += SchemaFallbacks.SELECT_RETRY_AFTER_MS
        assertTrue(fallbacks.headerSummaryAvailable)
    }

    /** One caller asks a schema past its park, the rest wait for what it learns, and only so long. */
    @Test
    fun `the words are asked again by one caller at a time`() {
        var now = 1_000_000L
        val fallbacks = SchemaFallbacks(clock = { now })

        fun first() = fallbacks.idMatches().first()
        assertEquals(SchemaFallbacks.IdMatch.WORDS, first())
        fallbacks.markIdMatch(SchemaFallbacks.IdMatch.STRING, attempt = 1, asked = now)
        now += SchemaFallbacks.ID_WORDS_RETRY_AFTER_MS - 1
        assertEquals(SchemaFallbacks.IdMatch.STRING, first())
        // Taken as parked: not a reason to park again.
        fallbacks.markIdMatch(SchemaFallbacks.IdMatch.STRING, attempt = 0, asked = now)
        now += 1
        assertEquals(SchemaFallbacks.IdMatch.WORDS, first())
        repeat(3) { assertEquals(SchemaFallbacks.IdMatch.STRING, first()) }
        // The one asking never came back: nobody waits for it past this.
        now += SchemaFallbacks.ID_WORDS_PROBE_MS
        repeat(2) { assertEquals(SchemaFallbacks.IdMatch.WORDS, first()) }
        // The words are taken at once: everyone turns to them.
        fallbacks.markIdMatch(SchemaFallbacks.IdMatch.WORDS, attempt = 0, asked = now)
        repeat(2) { assertEquals(SchemaFallbacks.IdMatch.WORDS, first()) }
        // Parked from when it was asked, not from its answer.
        val asked = now
        now += 40_000
        fallbacks.markIdMatch(SchemaFallbacks.IdMatch.STRING, attempt = 1, asked = asked)
        now = asked + SchemaFallbacks.ID_WORDS_RETRY_AFTER_MS
        assertEquals(SchemaFallbacks.IdMatch.WORDS, first())
    }
}

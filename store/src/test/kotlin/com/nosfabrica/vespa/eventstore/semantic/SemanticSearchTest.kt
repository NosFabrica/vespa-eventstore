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
package com.nosfabrica.vespa.eventstore.semantic

import com.nosfabrica.vespa.eventstore.engine.Passage
import com.nosfabrica.vespa.eventstore.engine.PassageIndex
import com.nosfabrica.vespa.eventstore.engine.Ranked
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryPassageIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.search.PageAssembly
import com.nosfabrica.vespa.eventstore.search.SearchExpansionLimits
import com.nosfabrica.vespa.eventstore.search.SubjectKeys
import com.nosfabrica.vespa.eventstore.trust.Enrolment
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNull

/** `sort:semantic` against a scripted similarity: the token, the arithmetic, the page, and failing open. */
class SemanticSearchTest {
    private val text = "how do lightning nodes work"

    /** A passage's "similarity" to any question is the number it holds. */
    private val passages =
        InMemoryPassageIndex { _, passage -> passage.toDouble() }.also { index ->
            runBlocking { index.putAll(listOf(passage("a", 0.78), passage("b", 0.80), passage("c", 0.88), passage("far", 0.70))) }
        }

    private fun passage(
        id: String,
        cosine: Double,
    ) = Passage(id, "author", cosine.toString(), recallable = true)

    private val semantic = SemanticSearch(passages)

    private fun query(question: Boolean = true) = EventQuery(search = text, limit = 2, question = question)

    @Test
    fun `the token asks, and recall is its own word`() {
        fun asked(search: String) = semantic.requested(listOf(Filter(search = search)))
        assertEquals(SemanticSearch.Mode.RERANK, asked("$text sort:semantic"))
        assertEquals(SemanticSearch.Mode.RECALL, asked("$text sort:semantic:recall"))
        assertEquals(SemanticSearch.Mode.RERANK, asked("$text sort:semantic:more"), "an unknown argument reranks")
        assertNull(asked("$text sort:links"))
        assertNull(asked(text))
    }

    @Test
    fun `a hit is judged against the page, an unknown one is left alone, and the boost is bounded`() =
        runBlocking {
            val (a, b, c, unknown) = semantic.multipliers(text, listOf("a", "b", "c", "none"))!!
            assertEquals(1.0, unknown)
            assertEquals(true, a < b && b < 1.0 && c > 1.0, "$a $b $c")
            passages.putAll(listOf(passage("z", 0.0), passage("y", 1.0)))
            val (least, most) = semantic.multipliers(text, listOf("z", "y"))!!
            assertEquals(1 / SemanticSearch.MAX_BOOST, least, 1e-9)
            assertEquals(SemanticSearch.MAX_BOOST, most, 1e-9)
            assertNull(semantic.multipliers(text, listOf("a", "none")), "one cosine has nothing to be judged against")
        }

    @Test
    fun `recall gives a sentence the closest ids and leaves any other query alone`() =
        runBlocking {
            val (sentence, name) = semantic.recalled(listOf(query(), query(question = false)))
            assertEquals(mapOf("a" to 18, "b" to 29, "c" to 76, "far" to 1), sentence.semanticIds)
            assertEquals(emptyMap(), name.semanticIds)
        }

    private val scores = listOf("a" to 10.0, "b" to 9.0, "c" to 8.0, "d" to 7.0)
    private val limits = ArrayList<Int?>()

    private fun recall(q: EventQuery): List<Ranked<String>> {
        limits += q.limit
        return scores.take(q.limit!!).map { (id, s) -> Ranked(id, s) }
    }

    private fun serve(
        search: SemanticSearch,
        token: String = " sort:semantic",
        question: Boolean = true,
    ): List<String> =
        runBlocking {
            val projection =
                PageAssembly.Projection<String>(
                    newestFirst = compareBy { it },
                    keys = SubjectKeys(idOf = { it }, authorOf = { "author" }, addressOf = { null }),
                    idOf = { it },
                    kindOf = { 1 },
                    authorOf = { "author" },
                    pointerOf = { null },
                    search = { q -> recall(q).map { it.hit } },
                    searchRanked = ::recall,
                    scoreLinks = { _, _, _ -> emptyMap() },
                )
            PageAssembly(SearchExpansionLimits(enabled = false), null, { Enrolment.NONE }, semantic = search)
                .serve(listOf(query(question).copy(observer = "c".repeat(64), minRank = 2.0)), listOf(Filter(search = text + token, limit = 2)), projection)
        }

    @Test
    fun `the page is widened, reordered by meaning and cut back`() {
        assertEquals(listOf("c", "d"), serve(semantic), "c is the closest; d has no vector and keeps its 7, a and b fall under it")
        assertEquals(listOf<Int?>(SemanticSearch.WINDOW), limits)
    }

    @Test
    fun `no token or no sentence is the page as it was, and not widened`() {
        assertEquals(listOf("a", "b"), serve(semantic, token = ""))
        assertEquals(listOf("a", "b"), serve(semantic, question = false))
        assertEquals(listOf<Int?>(2, 2), limits)
    }

    @Test
    fun `an engine that fails serves the page the words made, a cancelled read stays cancelled`() {
        fun failing(how: () -> Nothing) =
            SemanticSearch(
                object : PassageIndex by passages {
                    override suspend fun similarities(
                        text: String,
                        ids: List<String>,
                    ): Map<String, Double> = how()

                    override suspend fun nearest(
                        text: String,
                        count: Int,
                    ): Map<String, Double> = how()
                },
            )
        assertEquals(listOf("a", "b"), serve(failing { error("no such embedder") }))
        runBlocking { assertEquals(emptyMap(), failing { error("timeout") }.recalled(listOf(query())).single().semanticIds) }
        assertFailsWith<CancellationException> { serve(failing { throw CancellationException("client left") }) }
    }
}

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

import com.nosfabrica.vespa.eventstore.engine.PassageIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.runtime.BackgroundFailures
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip50Search.SearchQuery
import kotlinx.coroutines.CancellationException
import kotlin.math.exp
import kotlin.math.ln
import kotlin.math.roundToInt

/**
 * SEARCH BY MEANING, opt-in per query and only for a SENTENCE (`search/SentenceQuery`), over the
 * [PassageIndex] a deployment with an embedding model has. docs/semantic-search-plan.md §8.
 *
 *  - `sort:semantic` REORDERS the page's head: the engine's score of each hit, times how much
 *    closer than the rest of the page it is to the question ([multipliers]);
 *  - `sort:semantic:recall` also lets the closest articles and wiki pages ONTO the page, words or no
 *    words ([recalled]). Its own choice, because it pays across languages (a Portuguese question, an
 *    English article: 3% found in the first ten by words, 18% with it) and costs a little within one.
 *
 * A MULTIPLIER ON THE ENGINE'S SCORE, for [com.nosfabrica.vespa.eventstore.search.LinkRerank]'s
 * reason: trust, recency and the words are already in it, and nearness alone finds fewer of the right
 * articles than words do (0.54 against 0.65).
 *
 * It FAILS OPEN: an engine with no model, no vector or no time leaves the page the words made. Not
 * silently, though: the failure is counted ([BackgroundFailures.SEMANTIC_READ]).
 */
class SemanticSearch(
    private val passages: PassageIndex,
) {
    enum class Mode { RERANK, RECALL }

    /** What [filters] asked for; the first filter that names it decides. An unknown argument reranks. */
    fun requested(filters: List<Filter>): Mode? {
        for (f in filters) {
            val sort = SearchQuery.parse(f.search ?: continue).extensions["sort"] ?: continue
            if (sort == "$TOKEN:recall") return Mode.RECALL
            if (sort == TOKEN || sort.startsWith("$TOKEN:")) return Mode.RERANK
        }
        return null
    }

    /** Every sentence in [queries] with the ids closest to it, for the engine to match beside its words. */
    suspend fun recalled(queries: List<EventQuery>): List<EventQuery> {
        val found = queries.mapNotNull(::sentenceOf).distinct().associateWith { text -> optional { passages.nearest(text, NEAREST) }.orEmpty() }
        return queries.map { q -> sentenceOf(q)?.let { q.copy(semanticIds = found.getValue(it).mapValues { (_, cosine) -> strengthOf(cosine) }) } ?: q }
    }

    /** The one sentence [queries] all ask, or null: hits of two questions cannot be put on one scale. */
    fun sentenceOf(queries: List<EventQuery>): String? = queries.map(::sentenceOf).distinct().singleOrNull()

    private fun sentenceOf(q: EventQuery): String? = q.search?.takeIf { q.question }

    /**
     * What each of [ids]' score is multiplied by, or null to leave the page alone.
     *
     * AGAINST THE PAGE'S OWN MEAN: this model puts almost every pair of texts between 0.75 and 0.88, so a
     * cosine means nothing alone. It also gives a hit with no vector (a profile, a note stored before
     * the model was turned on) its fair value, 1: not knowing is no reason to move it.
     */
    suspend fun multipliers(
        text: String,
        ids: List<String>,
    ): List<Double>? {
        val cosines = optional { passages.similarities(text, ids) }?.takeIf { it.size > 1 } ?: return null
        val mean = cosines.values.average()
        return ids.map { id -> cosines[id]?.let { exp((STRENGTH * (it - mean)).coerceIn(-ln(MAX_BOOST), ln(MAX_BOOST))) } ?: 1.0 }
    }

    private suspend fun <T> optional(read: suspend () -> T): T? =
        try {
            read().also { BackgroundFailures.succeeded(BackgroundFailures.SEMANTIC_READ) }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            BackgroundFailures.record(BackgroundFailures.SEMANTIC_READ, e)
            null
        }

    companion object {
        /** The `sort:` value that asks for it. */
        const val TOKEN = "semantic"

        /** Rescored head, and what a shorter read is widened to. */
        const val WINDOW = 100

        /** Closest passages offered to the engine, which still drops the ones the reader does not trust. */
        const val NEAREST = 200

        /**
         * MEASURED on 220 development cases (plan §8.2), S@10 / MRR: 0.650 / 0.507 without, 0.695 / 0.559
         * at 10, 0.736 / 0.597 at 30, 0.741 / 0.604 at 40. The bound decides nothing up to 100 and keeps
         * a body match from passing a name (30 to 50 times apart, LinkRerank).
         */
        const val STRENGTH = 40.0
        const val MAX_BOOST = 30.0

        /** A cosine as [EventQuery.semanticIds]' 1..100, over the band this model uses. */
        fun strengthOf(cosine: Double): Int = ((cosine - 0.75) / 0.17 * 100).roundToInt().coerceIn(1, 100)
    }
}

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
package com.nosfabrica.vespa.eventstore.engine.query

import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields

/**
 * What a SENTENCE matches ([EventQuery.question]): a document holding ANY of its
 * words in a title, tag, summary, body or place, best first, where
 * [FuzzyWordGroup] requires every word. docs/semantic-search-plan.md §2 holds
 * the measurement: over 3,256 production articles, a reader's sentence found its
 * article in the first ten 23% of the time under the every-word rule and 81%
 * ranked by bm25 over any word.
 *
 * One Vespa `weakAnd` per column, so the engine keeps the best [TARGET_HITS] by
 * word rarity and skips the rest: a plain OR over "how", "the" and "with"
 * matched 30-42% of the corpus. It chooses them BEFORE the trust gate, which is
 * an imported number no matcher can see, so the target has to be well over the
 * page: with 11% of authors trusted, 1,000 left 136 hits on average, 100 left
 * 16, and 10 left 16 of 40 queries empty.
 *
 * Profiles keep the every-word rule, in their own columns: a profile that holds
 * one word of a sentence in its bio answers nothing, while a four-word NAME is
 * also a "sentence". Nothing here is fuzzy, prefixed or cut into trigrams for
 * the other kinds. Those exist so that one bad word does not empty the page,
 * and here it cannot.
 */
internal object QuestionClause {
    /** The columns a sentence is matched in; event.sd `question_evidence()` sums their bm25, so the two lists move together. */
    val FIELDS = listOf("search_primary", "search_secondary", "search_text", "search_location")

    /** Best documents each `weakAnd` keeps, PER CONTENT NODE. */
    const val TARGET_HITS = 1_000

    /** The whole sentence, out-of-band like every typed word. */
    private const val P_SENTENCE = "ws"

    fun clause(
        words: List<String>,
        params: MutableMap<String, String>,
        semanticIds: Map<String, Int>,
        nearFields: Boolean,
    ): String {
        val profiles = FuzzyWordGroup.clause(words, params, nearFields = nearFields, bodyGram = false, profileOnly = true)
        params[P_SENTENCE] = words.joinToString(" ")
        val any = FIELDS.map { "({defaultIndex:\"$it\",grammar:\"weakAnd\",targetHits:$TARGET_HITS}userInput(@$P_SENTENCE))" }
        val found = if (semanticIds.isEmpty()) null else EventYql.hexDotProduct("id", semanticIds)
        return (any + listOfNotNull(found) + profiles).joinToString(" or ", prefix = "(", postfix = ")")
    }

    /** The in-memory reference's half: whether [fields] holds any word of [search] in a [FIELDS] column. */
    fun matches(
        search: String,
        fields: SearchFields,
    ): Boolean = fields.holdsAnyWord(search, FIELDS)
}

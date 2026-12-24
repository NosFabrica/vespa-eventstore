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
package com.nosfabrica.vespa.eventstore.search

import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.engine.text.IndexableChars

/**
 * WHETHER A SEARCH IS A SENTENCE: "how do I run a lightning node at home", not
 * `vitor pamplona` or `the art of war`. Those that are get [EventQuery.question]:
 * a document matches on any of the words and ranks by how much of the sentence
 * it holds. docs/semantic-search-plan.md §6.2.
 *
 * READ OFF THE WORDS ALONE, so a REQ's sibling filters agree and their scores
 * stay on one scale, and so nothing here costs a round trip. [MIN_WORDS] words,
 * at least [MIN_LONG_WORDS] of them [LONG_WORD] characters or more: function
 * words are short in every alphabet this corpus writes, so the second half is
 * a stopword test with no list to maintain, and it is what keeps `the art of
 * war` a title. A word in an unspaced script counts as long whatever its length.
 *
 * Never where the reader said how to match: a quoted phrase, or a `sort:` that
 * is not a rerank of the relevance page, keeps the every-word rule.
 */
internal object SentenceQuery {
    const val MIN_WORDS = 4
    const val MIN_LONG_WORDS = 2
    const val LONG_WORD = 4

    fun reads(text: String): Boolean {
        val words = IndexableChars.searchWords(text)
        return words.size >= MIN_WORDS && words.count(::isLong) >= MIN_LONG_WORDS
    }

    fun apply(queries: List<EventQuery>): List<EventQuery> =
        queries.map { q ->
            if (q.phrases.isEmpty() && EventYql.profileOf(q) == EventYql.RANK_SEARCH && reads(q.search.orEmpty())) q.copy(question = true) else q
        }

    private fun isLong(word: String): Boolean = word.length >= LONG_WORD || word.any { Character.isIdeographic(it.code) || Character.UnicodeScript.of(it.code) in UNSPACED }

    private val UNSPACED = setOf(Character.UnicodeScript.HIRAGANA, Character.UnicodeScript.KATAKANA, Character.UnicodeScript.THAI)
}

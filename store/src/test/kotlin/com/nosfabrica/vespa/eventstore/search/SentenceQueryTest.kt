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

import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals

class SentenceQueryTest {
    private val observer = "a".repeat(64)

    private fun search(text: String) = EventQuery(search = text, observer = observer, minRank = 2.0)

    @Test
    fun `sentences read as sentences, names and titles do not`() {
        for (yes in listOf("how do I run a lightning node", "como configurar uma carteira bitcoin", "warum ist bitcoin mining sinnvoll", "東京 の 新幹線 時刻表")) {
            assertEquals(true, SentenceQuery.reads(yes), yes)
        }
        for (no in listOf("vitor pamplona", "the art of war", "bitcoin white paper", "book of daniel", "a b c d e f", "", "⚡ ⚡ ⚡ ⚡")) {
            assertEquals(false, SentenceQuery.reads(no), no)
        }
    }

    @Test
    fun `a reader who said how to match keeps that rule`() {
        val q = search("how do lightning nodes work")
        assertEquals(true, SentenceQuery.apply(listOf(q)).single().question)
        for (kept in listOf(q.copy(phrases = listOf("lightning node")), q.copy(ranking = EventYql.RANK_DESC), q.copy(ranking = EventYql.RANK_RECENCY_GATED), q.copy(observer = null))) {
            assertEquals(kept, SentenceQuery.apply(listOf(kept)).single())
        }
    }

    @Test
    fun `the reference index serves a page of any-word hits and counts every-word ones`() =
        runBlocking {
            fun note(
                id: Char,
                text: String,
            ) = EventDoc(id = "$id".repeat(64), pubkey = observer, createdAt = 1, kind = 1, tags = emptyList(), content = text, sig = "e".repeat(128), search = SearchFields(text = text))
            val index = InMemoryEventIndex()
            index.putAll(listOf(note('1', "Running Lightning at home"), note('2', "how do lightning nodes work, a guide"), note('3', "nothing here"), note('4', "found by meaning")))
            val q = SentenceQuery.apply(listOf(search("how do lightning nodes work"))).single()
            assertEquals(setOf('1', '2'), index.search(q).map { it.id[0] }.toSet())
            assertEquals(setOf('1', '2', '4'), index.search(q.copy(semanticIds = mapOf("4".repeat(64) to 90))).map { it.id[0] }.toSet())
            assertEquals(1, index.count(q))
        }
}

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
package com.nosfabrica.vespa.eventstore.engine.memory

import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.PhraseRuns
import kotlinx.coroutines.runBlocking
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/** A recall naming its authors or ids answers exactly what a full scan of the same docs would. */
class InMemoryEventIndexRecallTest {
    private val alice = "a1".repeat(32)
    private val bob = "b2".repeat(32)

    private fun doc(
        id: Char,
        author: String,
        kind: Int = 1,
        at: Long = 100,
        tags: List<List<String>> = emptyList(),
    ) = EventDoc(id = id.toString().repeat(64), pubkey = author, createdAt = at, kind = kind, tags = tags, content = "", sig = "", owner = author)

    private suspend fun InMemoryEventIndex.idsOf(query: EventQuery) = search(query).map { it.id.first() }.toSet()

    @Test
    fun `an author recall follows every put and remove`() =
        runBlocking {
            val index = InMemoryEventIndex()
            index.putAll(listOf(doc('1', alice), doc('2', alice), doc('3', bob)))
            index.remove("2".repeat(64))
            assertEquals(setOf('1'), index.idsOf(EventQuery(authors = listOf(alice))))
            assertEquals(setOf('1', '3'), index.idsOf(EventQuery(authors = listOf(alice, bob))))

            index.remove("1".repeat(64))
            assertEquals(emptySet(), index.idsOf(EventQuery(authors = listOf(alice))))

            index.put(doc('1', alice))
            assertEquals(setOf('1'), index.idsOf(EventQuery(authors = listOf(alice.uppercase()))))
            assertEquals(2, index.count(EventQuery(authors = listOf(alice, bob))))
        }

    @Test
    fun `a doc put again under another author moves with it`() =
        runBlocking {
            val index = InMemoryEventIndex()
            index.put(doc('1', alice))
            index.put(doc('1', bob))
            assertEquals(emptySet(), index.idsOf(EventQuery(authors = listOf(alice))))
            assertEquals(setOf('1'), index.idsOf(EventQuery(authors = listOf(bob))))
        }

    @Test
    fun `the narrowed recall still applies every other constraint`() =
        runBlocking {
            val index = InMemoryEventIndex()
            index.putAll(
                listOf(
                    doc('1', alice, kind = 5, at = 200, tags = listOf(listOf("e", "x"))),
                    doc('2', alice, kind = 5, at = 50, tags = listOf(listOf("e", "x"))),
                    doc('3', alice, kind = 1, at = 200, tags = listOf(listOf("e", "x"))),
                    doc('4', alice, kind = 5, at = 200, tags = listOf(listOf("e", "y"))),
                ),
            )
            val deletion = EventQuery(kinds = listOf(5), authors = listOf(alice), tags = mapOf("e" to listOf("x")), since = 100)
            assertEquals(setOf('1'), index.idsOf(deletion))
            assertEquals(index.idsOf(deletion.copy(authors = emptyList())), index.idsOf(deletion))
            assertEquals(setOf('3'), index.idsOf(EventQuery(ids = listOf("3".repeat(64), "9".repeat(64)), authors = listOf(alice))))
        }

    /** Recalls by tag, author and kind, alone and together, against a plain scan, while puts, replacements and removes move the tags. */
    @Test
    fun `a tag, author or kind recall follows every put, replacement and remove`() =
        runBlocking {
            for (addressKeyed in listOf(false, true)) {
                val random = Random(7)
                val index = InMemoryEventIndex(supersedesViaPut = addressKeyed)
                val values = listOf("x", "y", "z")
                repeat(600) { step ->
                    val id = "0123456789abcdef"[random.nextInt(16)]
                    val tags = List(random.nextInt(4)) { listOf(listOf("e", "a", "d", "long").random(random), values.random(random)) }
                    when (random.nextInt(4)) {
                        0 -> index.remove(id.toString().repeat(64))
                        1 -> index.putAllIfStored(listOf(doc(id, alice, tags = tags)))
                        else -> index.put(doc(id, listOf(alice, bob).random(random), kind = listOf(1, 5, 30_023).random(random), at = step.toLong(), tags = tags))
                    }
                    val all = index.search(EventQuery())
                    for (name in listOf("e", "d", "a")) {
                        for (asked in listOf(null, listOf("x"), listOf("x", "y"), listOf("absent"), emptyList())) {
                            for (authors in listOf(emptyList(), listOf(alice), listOf(alice, bob))) {
                                for (kinds in listOf(emptyList(), listOf(5), listOf(1, 5), listOf(62))) {
                                    val expected =
                                        all.filter { d ->
                                            (authors.isEmpty() || d.pubkey in authors) &&
                                                (kinds.isEmpty() || d.kind in kinds) &&
                                                (asked == null || d.tagIndex().any { it in asked.map { value -> "$name:$value" } })
                                        }
                                    val q = EventQuery(authors = authors, kinds = kinds, tags = asked?.let { mapOf(name to it) }.orEmpty())
                                    assertEquals(expected, index.search(q), "step $step, $q, addressKeyed=$addressKeyed")
                                    assertEquals(expected.size, index.count(q))
                                }
                            }
                        }
                    }
                }
            }
        }

    /**
     * The reference runs the phrases and exclusions the engine is sent ([PhraseRuns.phrasesOf],
     * [PhraseRuns.exclusionsOf]): a note holding only the first phrases is served, as the engine
     * asks for no more, and an exclusion past the cap, never sent, drops nothing.
     */
    @Test
    fun `phrases and exclusions past the caps are not asked for`() =
        runBlocking {
            val index = InMemoryEventIndex()

            fun note(
                id: Char,
                text: String,
            ) = EventDoc(id = id.toString().repeat(64), pubkey = alice, createdAt = 100, kind = 1, tags = emptyList(), content = text, sig = "", search = SearchFields(text = text))
            val phrases = (0 until 20).map { "p$it q$it" }
            val held = phrases.take(PhraseRuns.MAX_PHRASES).joinToString(" ")
            index.putAll(listOf(note('1', held), note('2', "$held x0"), note('3', "$held x${PhraseRuns.MAX_EXCLUSIONS}")))
            val q = EventQuery(phrases = phrases, notSearch = (0 until 100).map { "x$it" })
            assertEquals(setOf('1', '3'), index.idsOf(q))
        }
}

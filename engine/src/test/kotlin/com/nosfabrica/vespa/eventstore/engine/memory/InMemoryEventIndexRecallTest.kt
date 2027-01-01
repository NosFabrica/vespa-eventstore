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
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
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

    /** Tags that count how often they are walked. */
    private class CountedTags(
        private val tags: List<List<String>>,
        private val walks: AtomicInteger,
    ) : AbstractList<List<String>>() {
        override val size get() = tags.size

        override fun get(index: Int) = tags[index]

        override fun iterator() = tags.iterator().also { walks.incrementAndGet() }
    }

    @Test
    fun `asking whether an event is deleted reads only the deletions naming it`() =
        runBlocking {
            val index = InMemoryEventIndex()
            val walks = AtomicInteger()
            val named = (0 until 50).map { it.toString(16).padStart(64, '0') }
            named.forEachIndexed { i, target ->
                index.put(EventDoc("$i".padStart(64, 'f'), alice, 100, 5, CountedTags(listOf(listOf("e", target), listOf("a", "30023:$alice:$i")), walks), "", ""))
            }
            walks.set(0)
            named.forEachIndexed { i, target ->
                assertEquals(1, index.count(EventQuery(kinds = listOf(5), authors = listOf(alice), tags = mapOf("e" to listOf(target)), since = 100)))
                assertEquals(1, index.count(EventQuery(kinds = listOf(5), authors = listOf(alice), tags = mapOf("a" to listOf("30023:$alice:$i")))))
            }
            assertEquals(2 * named.size, walks.get(), "one deletion read per question")
        }

    @Test
    fun `an address recall reads only the versions holding it`() =
        runBlocking {
            val index = InMemoryEventIndex()
            val walks = AtomicInteger()
            repeat(50) { i -> index.put(EventDoc("$i".padStart(64, 'f'), alice, 100, 30382, CountedTags(listOf(listOf("d", "$i")), walks), "", "")) }
            walks.set(0)
            repeat(50) { i -> assertEquals(1, index.count(EventQuery(kinds = listOf(30382), authors = listOf(alice), tags = mapOf("d" to listOf("$i"))))) }
            assertEquals(50, walks.get())
        }

    @Test
    fun `a tag recall by author follows every put, re-put and remove`() =
        runBlocking {
            for (addressKeyed in listOf(false, true)) {
                val index = InMemoryEventIndex(supersedesViaPut = addressKeyed)

                fun deletion(vararg targets: String) = doc('1', alice, kind = 5, tags = targets.map { listOf("e", it) })

                fun naming(vararg targets: String) = EventQuery(kinds = listOf(5), authors = listOf(alice), tags = mapOf("e" to targets.toList()))
                index.put(deletion("x", "y"))
                assertEquals(1, index.search(naming("x", "y")).size, "served once, however many targets match")
                index.put(deletion("y", "z"))
                assertEquals(listOf(0, 1, 1), listOf("x", "y", "z").map { index.count(naming(it)) })
                index.putAllIfStored(listOf(deletion("x")))
                assertEquals(listOf(1, 0, 0), listOf("x", "y", "z").map { index.count(naming(it)) })
                index.remove("1".repeat(64))
                assertEquals(0, index.count(naming("x")))

                // A tag recall outside what is held by tag still reads the author's docs.
                index.put(doc('2', alice, kind = 1, tags = listOf(listOf("e", "x"), listOf("t", "q"))))
                index.put(doc('3', alice, kind = 30023, tags = listOf(listOf("d", "x"), listOf("t", "q"))))
                index.put(deletion("x"))
                assertEquals(setOf('2', '3'), index.idsOf(EventQuery(authors = listOf(alice), tags = mapOf("t" to listOf("q")))))
                assertEquals(setOf('1', '2'), index.idsOf(EventQuery(kinds = listOf(1, 5), authors = listOf(alice), tags = mapOf("e" to listOf("x")))))
                assertEquals(setOf('3'), index.idsOf(EventQuery(authors = listOf(alice), tags = mapOf("t" to listOf("q"), "d" to listOf("x")))))
            }
        }

    /** The real engine replaces a document in place, so a reader beside the writer always finds one version. */
    @Test
    fun `a reader beside a replacement always finds a version`() {
        val index = InMemoryEventIndex(supersedesViaPut = true)

        fun version(i: Int) = EventDoc(i.toString().padStart(64, '0'), alice, i.toLong(), 30023, listOf(listOf("d", "x"), listOf("title", "$i")), "", "")
        runBlocking { index.put(version(0)) }
        val writer = thread { runBlocking { for (i in 1..50_000) index.put(version(i)) } }
        runBlocking {
            while (writer.isAlive) {
                assertEquals(1, index.count(EventQuery(authors = listOf(alice))))
                assertEquals(1, index.count(EventQuery(authors = listOf(alice), tags = mapOf("d" to listOf("x")))))
            }
        }
        writer.join()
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

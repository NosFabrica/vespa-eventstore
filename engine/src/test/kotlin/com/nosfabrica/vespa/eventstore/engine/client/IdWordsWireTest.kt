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
import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import kotlin.random.Random
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** The client over the four schemas ids can be kept in ([IdForm]), and the move between them. */
class IdWordsWireTest {
    private val mock = MockVespaEngine()
    private val index = VespaEventIndex(mock.url, dataBounds = false)

    @AfterTest
    fun tearDown() {
        index.close()
        mock.stop()
    }

    private val author = "a1".repeat(32)

    private val docs =
        List(40) { i ->
            val id = Random(i).nextBytes(32).joinToString("") { "%02x".format(it) }
            EventDoc(id = id, pubkey = author, createdAt = 1_000L + i, kind = 3, tags = emptyList(), content = "c$i", sig = "e".repeat(128), owner = author)
        }

    /** Every read that names ids answers what the reference does, whichever form the schema is in. */
    @Test
    fun `every form answers the same`() =
        runBlocking {
            index.putAll(docs)
            val reference = InMemoryEventIndex().also { it.putAll(docs) }
            val asked = docs.take(5).map { it.id } + "f".repeat(64)
            for (form in IdForm.entries) {
                mock.idForm = form
                // Its own client: what one learns of a schema it keeps for a while.
                VespaEventIndex(mock.url, dataBounds = false).use { client ->
                    assertEquals(reference.existingIds(asked), client.existingIds(asked), "$form")
                    for (q in listOf(EventQuery(ids = asked), EventQuery(idPrefix = docs[3].id.take(9)), EventQuery(authors = listOf(author), limit = 7))) {
                        assertEquals(reference.search(q), client.search(q), "$form: $q")
                    }
                    assertEquals(reference.newestVersions(3, listOf(author)), client.newestVersions(3, listOf(author)), "$form")
                }
            }
        }

    /** The schema dropping the string id under a client that was using it: refused by name, never answered as "not stored". */
    @Test
    fun `a client on string ids follows the schema that drops them at once`() =
        runBlocking {
            index.putAll(docs)
            val asked = docs.take(3).map { it.id }
            mock.idForm = IdForm.BOTH
            repeat(2) { assertEquals(asked.toSet(), index.existingIds(asked)) }
            mock.idForm = IdForm.READY
            repeat(2) { assertEquals(asked.toSet(), index.existingIds(asked)) }
            mock.idForm = IdForm.LONGS
            repeat(2) { assertEquals(asked.toSet(), index.existingIds(asked)) }
            assertEquals(1, index.newestVersions(3, listOf(author)).size)
        }

    @Test
    fun `a schema matching strings is asked by words once, then left alone`() =
        runBlocking {
            index.putAll(docs)
            mock.idForm = IdForm.STRING
            val asked = docs.take(3).map { it.id }
            val before = mock.protocols.count { it.first == "/search/" }
            repeat(4) { assertEquals(asked.toSet(), index.existingIds(asked)) }
            assertEquals(7, mock.protocols.count { it.first == "/search/" } - before, "three refusals, once, and four answers")
        }

    @Test
    fun `the backfill writes the ids that have no words, once`() =
        runBlocking {
            index.putAll(docs)
            mock.idForm = IdForm.BOTH
            mock.withoutIdWords += docs.take(25).map { it.id }
            assertEquals(25, index.missingIdWords())
            val progress = IdWordsProgress()
            assertEquals(0, index.backfillIdWords(progress))
            assertEquals(25, progress.moved.get(), "the others had theirs")
            assertEquals(40, progress.visited.get())
            assertTrue(mock.withoutIdWords.isEmpty())
            val again = IdWordsProgress()
            assertEquals(0, index.backfillIdWords(again))
            assertEquals(0, again.visited.get(), "nothing missing, nothing walked")
        }

    @Test
    fun `the backfill refuses a schema that derives no words`() {
        mock.idForm = IdForm.STRING
        assertFailsWith<IllegalStateException> { runBlocking { index.backfillIdWords() } }
    }
}

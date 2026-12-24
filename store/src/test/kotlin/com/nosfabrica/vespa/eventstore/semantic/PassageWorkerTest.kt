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

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryPassageIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals

class PassageWorkerTest {
    private val trusted = "a".repeat(64)
    private val stranger = "b".repeat(64)
    private val events = InMemoryEventIndex()
    private val passages = InMemoryPassageIndex { _, _ -> 0.0 }
    private val reputations = InMemoryReputationIndex().also { index -> runBlocking { index.put(ReputationDoc(trusted, mapOf(ServiceKey("5e".repeat(32)) to 40))) } }

    /** As the real engine answers a search: the event, without the search columns it was stored with. */
    private val worker =
        PassageWorker(
            object : EventIndex by events {
                override suspend fun search(query: EventQuery): List<EventDoc> = events.search(query).map { it.copy(search = SearchFields.NONE) }
            },
            passages,
            reputations,
        )
    private val index: EventIndex = PassageProjection(events, worker)

    private fun doc(
        id: Char,
        kind: Int = 30023,
        pubkey: String = trusted,
        text: String = "lightning ".repeat(30),
        createdAt: Long = 1,
        tags: List<List<String>> = listOf(listOf("d", "$id")),
    ) = EventDoc("$id".repeat(64), pubkey, createdAt, kind, tags, text, "e".repeat(128), search = SearchFields(primary = "Title", text = text))

    private fun stored() =
        passages.passages.keys
            .map { it[0] }
            .sorted()

    @Test
    fun `what a trusted author writes gets a vector, articles findable and long notes not`() =
        runBlocking {
            index.putAll(listOf(doc('1'), doc('2', kind = 1), doc('3', kind = 1, text = "gm"), doc('4', kind = 7), doc('5', pubkey = stranger)))
            index.put(doc('6', kind = 30818, tags = listOf(listOf("d", "6"), listOf("expiration", "999"))))
            assertEquals(emptyList(), stored(), "never inside the write")
            worker.drainNow()
            assertEquals(listOf('1', '2', '6'), stored())
            assertEquals(mapOf('1' to true, '2' to false, '6' to true), passages.passages.values.associate { it.id[0] to it.recallable })
            assertEquals(999, passages.passages.getValue("6".repeat(64)).expiresAt)
            assertEquals(PassageWorker.passageOf(doc('1', text = "x".repeat(9_000)))!!.text.length, PassageWorker.MAX_CHARS)
        }

    @Test
    fun `every way an event leaves takes its vector along`() =
        runBlocking {
            val docs = ('1'..'4').map { doc(it) }
            index.putAll(docs)
            worker.drainNow()
            index.remove(docs[0].id)
            index.removeAll(listOf(docs[1].id))
            index.removeDocs(listOf(docs[2]))
            worker.drainNow()
            assertEquals(listOf('4'), stored())

            // Written and deleted before the worker woke: nothing is left behind.
            index.put(docs[0])
            index.remove(docs[0].id)
            worker.drainNow()
            assertEquals(listOf('4'), stored())
        }

    @Test
    fun `an event deleted while it was being embedded does not live on as a vector`() =
        runBlocking {
            index.put(doc('1'))
            // The removal the queue never heard of: another process, or a full queue.
            events.remove("1".repeat(64))
            worker.drainNow()
            assertEquals(emptyList(), stored())
        }

    @Test
    fun `a reconcile backfills what was stored before, for whoever is trusted now, and sweeps orphans`() =
        runBlocking {
            events.putAll(listOf(doc('1'), doc('2', pubkey = stranger), doc('3', kind = 1), doc('4')))
            worker.reconcile()
            assertEquals(listOf('1', '4'), stored(), "old notes are not backfilled")

            reputations.put(ReputationDoc(stranger, mapOf(ServiceKey("5e".repeat(32)) to 2)))
            events.remove("4".repeat(64))
            worker.reconcile()
            assertEquals(listOf('1', '2'), stored())
        }

    @Test
    fun `a full queue drops instead of waiting`() =
        runBlocking {
            repeat(3) { index.putAll(List(2_000) { doc('1') }) }
            assertEquals(4_096, worker.queued())
            worker.drainNow()
            assertEquals(0, worker.queued())
        }
}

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
package com.nosfabrica.vespa.eventstore

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/**
 * [NostrSemanticsStore.eraseAuthor]: an author's whole history goes, named to the caller before
 * it does, without holding the writer locks for longer than a page.
 */
class EraseAuthorTest {
    private val spammer = "a1".repeat(32)
    private val alice = "b2".repeat(32)
    private var seq = 0

    private fun id() = (++seq).toString(16).padStart(64, '0')

    private fun note(
        author: String,
        kind: Int = 4,
    ) = Event(id(), author, 1_700_000_000L + seq, kind, emptyArray(), "n$seq", "")

    private fun card(signer: String) = id().let { UserAssertionEvent(it, signer, 1_700_000_000L + seq, arrayOf(arrayOf("d", alice), arrayOf("rank", "50")), "", "") }

    private fun store(index: EventIndex) = NostrSemanticsStore(index, expirySweepPage = PAGE)

    private suspend fun stored(index: EventIndex) = index.search(EventQuery()).mapTo(HashSet()) { it.id }

    @Test
    fun `everything the author signed goes and nobody else's does`() =
        runBlocking {
            val index = InMemoryEventIndex()
            val store = store(TrustProjection(index, InMemoryReputationIndex()))
            val theirs = List(25) { note(spammer) } + note(spammer, kind = 1) + card(spammer)
            val others = List(3) { note(alice) } + card(alice)
            store.batchInsert(theirs + others)

            val named = ArrayList<ErasedEvent>()
            val erased = store.eraseAuthor(spammer) { named += it }

            assertEquals(theirs.size.toLong(), erased)
            assertEquals(others.mapTo(HashSet()) { it.id }, stored(index))
            assertEquals(theirs.map { ErasedEvent(it.id, it.createdAt, it.kind) }.toSet(), named.toSet())
            assertEquals(theirs.size, named.size, "each event is named once")
            assertEquals(0L, store.eraseAuthor(spammer), "a second call finds nothing")
        }

    @Test
    fun `an event is still stored when the caller hears of it`() =
        runBlocking {
            val index = InMemoryEventIndex()
            val store = store(index)
            store.batchInsert(List(PAGE * 3) { note(spammer) })
            store.eraseAuthor(spammer) { batch ->
                assertTrue(batch.size <= PAGE)
                assertTrue(stored(index).containsAll(batch.map { it.id }))
            }
            assertTrue(stored(index).isEmpty())
        }

    @Test
    fun `a caller that cannot record a batch keeps it stored`() =
        runBlocking {
            val index = InMemoryEventIndex()
            val store = store(index)
            store.batchInsert(List(PAGE * 3) { note(spammer) })
            var batches = 0
            assertFailsWith<IllegalStateException> { store.eraseAuthor(spammer) { if (++batches == 2) error("disk full") } }
            assertEquals(PAGE * 2, stored(index).size, "only the recorded batch went")
        }

    @Test
    fun `a publish lands between batches`(): Unit =
        runBlocking {
            val index = InMemoryEventIndex()
            val store = store(index)
            store.batchInsert(List(PAGE * 3) { note(spammer) })
            val publish = note(alice)
            var batches = 0
            store.eraseAuthor(spammer) {
                if (++batches == 2) withTimeout(5_000) { store.insert(publish) }
            }
            assertEquals(setOf(publish.id), stored(index))
        }

    @Test
    fun `an unreadable pubkey erases nothing`() =
        runBlocking {
            val index = InMemoryEventIndex()
            val store = store(index)
            store.batchInsert(List(3) { note(spammer) })
            assertFailsWith<IllegalArgumentException> { store.eraseAuthor("") }
            assertFailsWith<IllegalArgumentException> { store.eraseAuthor("npub1nothex") }
            assertFalse(stored(index).isEmpty())
        }

    private companion object {
        const val PAGE = 10
    }
}

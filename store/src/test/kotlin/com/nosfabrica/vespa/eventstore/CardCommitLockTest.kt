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

import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationCells
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * A contact card's commit (kind 30382) must not hold the lock a PLAIN writer
 * needs. Production: a provider re-signing its cards (150,000 every five
 * minutes from one GrapeRank assistant) kept every kind-1 queued behind the
 * card commits' marker writes, card puts and cell updates — work that only
 * other trust writes (cards, provider lists, kind 5/62) and the drain can
 * conflict with, and every one of those takes the trust gate.
 *
 * Deterministic in the direction that matters: the card's commit is parked
 * inside its own cell write until the test releases it, so "did not wait" is
 * "completed while the card was still parked", not a latency budget. The
 * guards ("still waits") watch a short window, which can only pass a store
 * that excludes them.
 */
class CardCommitLockTest {
    private val alice = "a1".repeat(32)
    private val observer = "0b".repeat(32)
    private val service = "5e".repeat(32)
    private val subject = "ab".repeat(32)
    private var seq = 0
    private var t = 1_000_000L

    private fun id() = (++seq).toString(16).padStart(64, '0')

    private fun note() = Event(id(), alice, t++, 1, emptyArray(), "hello", "")

    private fun list10040() = TrustProviderListEvent(id(), observer, t++, arrayOf(arrayOf("30382:rank", service, "wss://scores.example.com/")), "", "")

    private fun card(about: String = subject) = UserAssertionEvent(id(), service, t++, arrayOf(arrayOf("d", about), arrayOf("rank", "87")), "", "")

    /** Parks the first cell write after [armed] until [release] completes: the card commit making it holds its locks meanwhile. */
    private class ParkingReputations(
        private val inner: InMemoryReputationIndex,
    ) : ReputationIndex by inner {
        @Volatile var armed = false
        val parked = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()

        override suspend fun updateCells(updates: List<ReputationCells>) {
            if (armed) {
                armed = false
                parked.complete(Unit)
                release.await()
            }
            inner.updateCells(updates)
        }
    }

    /** Runs [body] while [holding] — a card write — is parked in its cell write, then lets it finish. */
    private fun whileCardCommits(
        holding: suspend (NostrSemanticsStore) -> Unit,
        body: suspend CoroutineScope.(NostrSemanticsStore, InMemoryEventIndex, ParkingReputations) -> Unit,
    ) = runBlocking {
        val events = InMemoryEventIndex()
        val reputations = ParkingReputations(InMemoryReputationIndex())
        val store = NostrSemanticsStore(TrustProjection(events, reputations))
        // The list first, uncontended: a card under an unmapped service writes no cell to park in.
        store.insert(list10040())
        reputations.armed = true
        coroutineScope {
            val card = async { holding(store) }
            reputations.parked.await()
            body(store, events, reputations)
            reputations.release.complete(Unit)
            card.await()
        }
    }

    @Test
    fun `a plain insert is answered while a card's commit holds the trust gate`() =
        whileCardCommits({ it.insert(card()) }) { store, events, _ ->
            val note = note()
            // Far longer than an in-memory insert takes; while the card holds the writer lock it waits forever.
            withTimeout(5_000) { store.insert(note) }
            assertNotNull(events.get(note.id), "the note is stored while the card is still committing")
        }

    @Test
    fun `a plain batch commits while a card batch's commit holds the trust gate`() =
        whileCardCommits({ it.batchInsert(listOf(card("c1".repeat(32)), card("c2".repeat(32)), card("c3".repeat(32)))) }) { store, events, _ ->
            val notes = (1..8).map { note() }
            val outcomes = withTimeout(5_000) { store.batchInsert(notes) }
            assertEquals(notes.map { IEventStore.InsertOutcome.Accepted }, outcomes)
            notes.forEach { assertNotNull(events.get(it.id), "every note is stored while the cards are still committing") }
        }

    /** The guard the fix must keep: a second card is trust work, and still queues behind the first. */
    @Test
    fun `a second card still waits for the first card's commit`() =
        whileCardCommits({ it.insert(card()) }) { store, events, reputations ->
            val second = card("c4".repeat(32))
            val done = async { store.insert(second) }
            assertNull(withTimeoutOrNull(300) { done.await() }, "a second card committed inside the first one's commit")
            assertNull(events.get(second.id))
            reputations.release.complete(Unit)
            withTimeout(5_000) { done.await() }
            assertNotNull(events.get(second.id))
        }

    /** And a kind 5 can remove a card, so it is trust work too: it must not sweep around a card mid-commit. */
    @Test
    fun `a deletion still waits for a card's commit`() =
        whileCardCommits({ it.insert(card()) }) { store, _, reputations ->
            val deletion = DeletionRequestEvent(id(), service, t++, arrayOf(arrayOf("e", "ff".repeat(32))), "", "")
            val done = async { store.insert(deletion) }
            assertNull(withTimeoutOrNull(300) { done.await() }, "a kind 5 committed inside a card's commit")
            reputations.release.complete(Unit)
            withTimeout(5_000) { done.await() }
            assertTrue(done.isCompleted)
        }
}

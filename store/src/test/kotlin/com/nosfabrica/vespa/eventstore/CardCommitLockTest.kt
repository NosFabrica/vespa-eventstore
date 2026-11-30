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
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.CellRemoval
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationCells
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.ingest.Rejections
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * A contact card's commit (kind 30382) must not hold the lock a PLAIN writer
 * needs. It used to take the trust gate and `writes`, and hold `writes` for its
 * marker writes, card puts and cell updates — work that only other trust writes
 * (cards, provider lists, kind 5/62) and the drain can conflict with, and every
 * one of those takes the trust gate. Production ingest stalled under provider
 * card bursts (one GrapeRank assistant re-signs 150,000 cards every five
 * minutes); these tests show the wait in memory, not its production size.
 *
 * Deterministic in the direction that matters: the card's commit is parked
 * until the test releases it, so "did not wait" is "completed while the card
 * was still parked", not a latency budget. The guards ("still waits") watch a
 * short window, which can only pass a store that excludes them.
 */
class CardCommitLockTest {
    private val alice = "a1".repeat(32)
    private val observer = "0b".repeat(32)
    private val service = "5e".repeat(32)
    private val subject = "ab".repeat(32)
    private var seq = 0
    private var t = 1_000_000L

    private fun id() = (++seq).toString(16).padStart(64, '0')

    private fun note(eventId: String = id()) = Event(eventId, alice, t++, 1, emptyArray(), "hello", "")

    private fun list10040() = TrustProviderListEvent(id(), observer, t++, arrayOf(arrayOf("30382:rank", service, "wss://scores.example.com/")), "", "")

    private fun card(about: String = subject) = UserAssertionEvent(id(), service, t++, arrayOf(arrayOf("d", about), arrayOf("rank", "87")), "", "")

    /** A one-shot park: the first caller of [park] once [armed] waits there for [release]. */
    private class Park {
        @Volatile var armed = false
        val parked = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()

        suspend fun park() {
            if (!armed) return
            armed = false
            parked.complete(Unit)
            release.await()
        }
    }

    /** Parks the first cell write or cell removal once armed: the writer making it holds its locks meanwhile. */
    private class ParkingReputations(
        private val inner: InMemoryReputationIndex,
        val park: Park,
    ) : ReputationIndex by inner {
        override suspend fun updateCells(updates: List<ReputationCells>) {
            park.park()
            inner.updateCells(updates)
        }

        override suspend fun removeCells(removals: List<CellRemoval>) {
            park.park()
            inner.removeCells(removals)
        }
    }

    /** Parks the first put of [parkId] once armed — after the writer's dedup probe, before its document lands. */
    private class ParkingEvents(
        private val inner: InMemoryEventIndex,
        val park: Park,
    ) : EventIndex by inner {
        @Volatile var parkId: String? = null

        private suspend fun parkFor(ids: List<String>) {
            if (parkId != null && parkId in ids) park.park()
        }

        override suspend fun put(doc: EventDoc) {
            parkFor(listOf(doc.id))
            inner.put(doc)
        }

        override suspend fun putAll(docs: List<EventDoc>) {
            parkFor(docs.map { it.id })
            inner.putAll(docs)
        }

        // The port's default, so a read-then-supersede put reaches [put] above.
        override suspend fun putIfNewer(doc: EventDoc): Boolean = super<EventIndex>.putIfNewer(doc)
    }

    /**
     * Wait until [park] has parked its writer, or fail: a writer that throws, or
     * finishes without reaching the park, ends the test instead of hanging it.
     */
    private suspend fun awaitParked(
        park: Park,
        writer: Deferred<Unit>,
    ) = withTimeout(5_000) {
        select {
            park.parked.onAwait {}
            writer.onAwait { error("the card finished without reaching its park") }
        }
    }

    /** Runs [body] while [holding] — a card write — is parked in its cell write, or in the put of [parkInPutOf] when given, then lets it finish. */
    private fun whileCardCommits(
        holding: suspend (NostrSemanticsStore) -> Unit,
        parkInPutOf: String? = null,
        body: suspend CoroutineScope.(NostrSemanticsStore, InMemoryEventIndex, Park) -> Unit,
    ) = runBlocking {
        val park = Park()
        val inner = InMemoryEventIndex()
        val events = ParkingEvents(inner, park)
        val reputations = ParkingReputations(InMemoryReputationIndex(), if (parkInPutOf == null) park else Park())
        val store = NostrSemanticsStore(TrustProjection(events, reputations))
        // The list first, uncontended: a card under an unmapped service writes no cell to park in.
        store.insert(list10040())
        events.parkId = parkInPutOf
        park.armed = true
        coroutineScope {
            val card = async { holding(store) }
            awaitParked(park, card)
            body(store, inner, park)
            park.release.complete(Unit)
            withTimeout(5_000) { card.await() }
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
        whileCardCommits({ it.insert(card()) }) { store, events, park ->
            val second = card("c4".repeat(32))
            val done = async { store.insert(second) }
            assertNull(withTimeoutOrNull(300) { done.await() }, "a second card committed inside the first one's commit")
            assertNull(events.get(second.id))
            park.release.complete(Unit)
            withTimeout(5_000) { done.await() }
            assertNotNull(events.get(second.id))
        }

    /** And a kind 5 can remove a card, so it is trust work too: it must not sweep around a card mid-commit. */
    @Test
    fun `a deletion still waits for a card's commit`() =
        whileCardCommits({ it.insert(card()) }) { store, _, park ->
            val deletion = DeletionRequestEvent(id(), service, t++, arrayOf(arrayOf("e", "ff".repeat(32))), "", "")
            val done = async { store.insert(deletion) }
            assertNull(withTimeoutOrNull(300) { done.await() }, "a kind 5 committed inside a card's commit")
            park.release.complete(Unit)
            withTimeout(5_000) { done.await() }
            assertTrue(done.isCompleted)
        }

    /**
     * The store never checks that an id is its event's hash. A plain event
     * carrying a card's id, offered while that card is between its dedup probe
     * and its put, used to wait for `writes` and then read the card as stored
     * (`duplicate:`). Split, both probes miss and the later put overwrites the
     * earlier: the note is acked and then gone. The second claimant is refused
     * instead, as a transient failure.
     */
    @Test
    fun `a plain event under a card's id is refused while the card is being written`() {
        val held = card()
        whileCardCommits({ it.insert(held) }, parkInPutOf = held.id) { store, events, _ ->
            assertFailsWith<IllegalStateException> { withTimeout(5_000) { store.insert(note(eventId = held.id)) } }
            assertNull(events.get(held.id), "nothing is written under the id while the card is still parked")
        }
    }

    @Test
    fun `a plain batch fails only the event under a card's id while the card is being written`() {
        val held = card()
        whileCardCommits({ it.insert(held) }, parkInPutOf = held.id) { store, events, _ ->
            val clash = note(eventId = held.id)
            val fine = note()
            val outcomes = withTimeout(5_000) { store.batchInsert(listOf(clash, fine)) }
            assertEquals(listOf(IEventStore.InsertOutcome.Failed(Rejections.INSERT_FAILED), IEventStore.InsertOutcome.Accepted), outcomes)
            assertNotNull(events.get(fine.id))
            assertNull(events.get(held.id), "the clashing note was not written")
        }
    }

    /**
     * The expiry sweep's trust pass removes cards a batch at a time, and each
     * batch's removal is a trust reaction (cells removed, the marker
     * bracketed). It held both locks for that, so a provider whose cards carry
     * `expiration` stalled every plain writer for each batch; it now takes the
     * gate alone, like a card's own commit.
     */
    @Test
    fun `a plain insert is answered while the expiry sweep removes a card batch`() =
        runBlocking {
            var clock = 2_000_000L
            val park = Park()
            val events = InMemoryEventIndex()
            val store = NostrSemanticsStore(TrustProjection(events, ParkingReputations(InMemoryReputationIndex(), park), nowSecs = { clock }), nowSecs = { clock })
            store.insert(list10040())
            val expiring = UserAssertionEvent(id(), service, clock, arrayOf(arrayOf("d", subject), arrayOf("rank", "87"), arrayOf("expiration", (clock + 10).toString())), "", "")
            store.insert(expiring)
            clock += 100
            park.armed = true
            coroutineScope {
                val sweep = async { store.deleteExpiredEvents() }
                awaitParked(park, sweep)
                val note = Event(id(), alice, clock, 1, emptyArray(), "hello", "")
                withTimeout(5_000) { store.insert(note) }
                assertNotNull(events.get(note.id), "the note is stored while the sweep is still removing the card")
                park.release.complete(Unit)
                withTimeout(5_000) { sweep.await() }
            }
            assertNull(events.get(expiring.id), "the expired card is swept")
        }

    /** Once the card has landed and released its id, the same note meets it the old way: `duplicate:`. */
    @Test
    fun `after the card lands, a plain event under its id is a duplicate`() =
        runBlocking {
            val events = InMemoryEventIndex()
            val store = NostrSemanticsStore(TrustProjection(events, InMemoryReputationIndex()))
            store.insert(list10040())
            val held = card()
            store.insert(held)
            assertEquals(Rejections.DUPLICATE, assertFailsWith<RejectedException> { store.insert(note(eventId = held.id)) }.message)
            assertEquals(UserAssertionEvent.KIND, events.get(held.id)?.kind)
        }
}

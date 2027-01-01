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
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationCells
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.trust.Outcome
import com.nosfabrica.vespa.eventstore.trust.ProjectionLedger
import com.nosfabrica.vespa.eventstore.trust.ProjectionWork
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.nosfabrica.vespa.eventstore.trust.WriteGate
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * Card commits in LANES by the person scored (`VESPA_TRUST_LANES`): what runs
 * side by side, what still excludes everything, and that the store ends where
 * one commit at a time would have left it.
 */
class TrustLanesTest {
    private val observer = "0b".repeat(32)
    private val service = "5e".repeat(32)
    private var seq = 0
    private var t = 1_000_000L

    private fun id() = (++seq).toString(16).padStart(64, '0')

    private fun person(n: Int) = (n + 0xa000).toString(16).padStart(64, 'c')

    private fun list(of: String = service) = TrustProviderListEvent(id(), observer, t++, arrayOf(arrayOf("30382:rank", of, "wss://scores.example.com/")), "", "")

    private fun card(
        about: String,
        rank: Int = 87,
        by: String = service,
        at: Long = t++,
    ) = UserAssertionEvent(id(), by, at, arrayOf(arrayOf("d", about), arrayOf("rank", rank.toString())), "", "")

    /** Parks, or fails, the cell write that carries [subject]'s cell; everyone else's goes through. */
    private class Reputations(
        private val inner: InMemoryReputationIndex = InMemoryReputationIndex(),
    ) : ReputationIndex by inner {
        @Volatile var subject: String? = null

        @Volatile var failing = false
        val parked = CompletableDeferred<Unit>()
        val release = CompletableDeferred<Unit>()

        override suspend fun updateCells(updates: List<ReputationCells>) {
            if (updates.any { it.subject == subject }) {
                if (failing) error("the engine refused the cells")
                parked.complete(Unit)
                release.await()
            }
            inner.updateCells(updates)
        }
    }

    /** An engine that takes its time: in memory every call is instant, and writers that should exclude each other never overlap. */
    private class SlowEvents(
        private val inner: InMemoryEventIndex,
    ) : EventIndex by inner {
        override suspend fun search(query: EventQuery): List<EventDoc> = inner.search(query).also { delay(2) }

        override suspend fun putAll(docs: List<EventDoc>) {
            delay(2)
            inner.putAll(docs)
        }
    }

    private class Fixture(
        lanes: Int,
        val reputations: Reputations = Reputations(),
        val events: InMemoryEventIndex = InMemoryEventIndex(),
        background: Boolean = true,
        slow: Boolean = false,
    ) {
        val projection = TrustProjection(if (slow) SlowEvents(events) else events, reputations).also { if (background) it.backlog.drainInBackground {} }
        val store = NostrSemanticsStore(projection, trustLanes = lanes)

        suspend fun drain() = projection.backlog.drain(WriteGate { store.withWriteLock(it) })
    }

    private val lanes = 4

    /** The store's own split (`trustLaneOf`), repeated: the waiting tests fail if the two disagree. */
    private fun lane(about: String): Int {
        val h = about.hashCode()
        return Math.floorMod(h xor (h ushr 16), lanes)
    }

    private val first = person(0)
    private val sameLane = (1..200).map(::person).filter { lane(it) == lane(first) }.take(8)
    private val otherLane = (1..200).map(::person).first { lane(it) != lane(first) }

    private fun whileOneCardCommits(body: suspend CoroutineScope.(Fixture) -> Unit) =
        runBlocking {
            val f = Fixture(lanes)
            f.store.insert(list())
            f.reputations.subject = first
            coroutineScope {
                val held = async { f.store.insert(card(first)) }
                withTimeout(5_000) { f.reputations.parked.await() }
                body(f)
                f.reputations.release.complete(Unit)
                withTimeout(5_000) { held.await() }
            }
            f.drain()
            assertTrue(f.reputations.get(ProjectionLedger.laneMarker(lane(first)))?.isEmpty() ?: true, "nothing left insured")
        }

    private suspend fun CoroutineScope.assertWaits(
        f: Fixture,
        what: String,
        write: suspend () -> Unit,
    ) {
        val done = async { write() }
        assertNull(withTimeoutOrNull(300) { done.await() }, "$what went through inside a card's commit")
        f.reputations.release.complete(Unit)
        withTimeout(5_000) { done.await() }
    }

    @Test
    fun `a card about someone in another lane commits beside one in flight`() =
        whileOneCardCommits { f ->
            withTimeout(5_000) { f.store.insert(card(otherLane, rank = 12)) }
            assertEquals(
                12,
                f.reputations
                    .get(otherLane)
                    ?.influenceScores
                    ?.get(ServiceKey(service)),
            )
        }

    @Test
    fun `cards in the same lane wait`() =
        whileOneCardCommits { f ->
            val waiting = sameLane.map { async { f.store.insert(card(it)) } }
            delay(300)
            assertTrue(waiting.none { it.isCompleted }, "a card of the same lane went through inside another's commit")
            f.reputations.release.complete(Unit)
            withTimeout(5_000) { waiting.awaitAll() }
        }

    @Test
    fun `a provider list waits for every lane`() = whileOneCardCommits { f -> assertWaits(f, "a provider list") { f.store.insert(list("5f".repeat(32))) } }

    @Test
    fun `a deletion waits for every lane`() =
        whileOneCardCommits { f ->
            assertWaits(f, "a kind 5") { f.store.insert(DeletionRequestEvent(id(), service, t++, arrayOf(arrayOf("e", "ff".repeat(32))), "", "")) }
        }

    @Test
    fun `reputation work under the gate waits for every lane`() = whileOneCardCommits { f -> assertWaits(f, "the drain's gate") { f.store.withWriteLock { } } }

    /** An inline drain derives whoever is queued, so its commit must exclude every other. */
    @Test
    fun `without a background drain cards commit one at a time`() =
        runBlocking {
            val f = Fixture(lanes, background = false)
            f.store.insert(list())
            f.reputations.subject = first
            coroutineScope {
                val held = async { f.store.insert(card(first)) }
                withTimeout(5_000) { f.reputations.parked.await() }
                assertWaits(f, "another lane's card") { f.store.insert(card(otherLane)) }
                held.await()
            }
        }

    @Test
    fun `a batch over every lane answers by position`() =
        runBlocking {
            val f = Fixture(lanes)
            val stored = card(person(3), rank = 9)
            f.store.insert(stored)
            // The list is last in the batch and still names the service for the cards before it.
            val fresh = (0 until 600).map { card(person(it), rank = it % 100) }
            val batch = fresh.take(300) + card(person(5), at = 1) + stored + fresh.drop(300) + list()
            val outcomes = f.store.batchInsert(batch)
            batch.forEachIndexed { i, e ->
                when {
                    e === stored -> assertEquals("duplicate", (outcomes[i] as IEventStore.InsertOutcome.Rejected).reason.substringBefore(":"))
                    e.createdAt == 1L -> assertEquals("replaced", (outcomes[i] as IEventStore.InsertOutcome.Rejected).reason.substringBefore(":"))
                    else -> assertEquals(IEventStore.InsertOutcome.Accepted, outcomes[i], "row $i")
                }
            }
            f.drain()
            fresh.forEachIndexed { i, _ ->
                assertEquals(
                    i % 100,
                    f.reputations
                        .get(person(i))
                        ?.influenceScores
                        ?.get(ServiceKey(service)),
                    "person $i",
                )
            }
        }

    /**
     * One lane's cells fail: the batch throws, the other lanes' cards and cells
     * are all there, and what the failed lane owed is in ITS marker — which a
     * process with no lanes at all reads and heals.
     */
    @Test
    fun `a failed lane is healed by a process with one lane`() =
        runBlocking {
            val f = Fixture(lanes)
            f.store.insert(list())
            f.reputations.subject = first
            f.reputations.failing = true
            val cards = (0 until 600).map { card(person(it), rank = it % 100) }
            assertFailsWith<IllegalStateException> { f.store.batchInsert(cards) }
            cards.forEachIndexed { i, c ->
                assertNotNull(f.events.get(c.id), "card $i is stored")
                if (lane(person(i)) != lane(first)) assertNotNull(f.reputations.get(person(i)), "person $i's cell: another lane")
            }
            val marker = assertNotNull(f.reputations.get(ProjectionLedger.laneMarker(lane(first))), "what the lane owed is written down")
            assertTrue(ServiceKey(first) in marker.influenceScores.keys)
            assertTrue(marker.influenceScores.keys.all { lane(it.hex) == lane(first) }, "and nobody else's")

            f.reputations.subject = null
            val next = Fixture(lanes = 1, reputations = f.reputations, events = f.events)
            next.drain()
            cards.indices.forEach {
                assertEquals(
                    it % 100,
                    f.reputations
                        .get(person(it))
                        ?.influenceScores
                        ?.get(ServiceKey(service)),
                    "person $it",
                )
            }
            assertNull(f.reputations.get(ProjectionLedger.laneMarker(lane(first))), "the marker is gone once healed")
        }

    /**
     * Two lanes insure the same SERVICE, as batches past the subject cap do. The
     * first to finish clears what it wrote, and the other's insurance must
     * outlive that: in one shared marker document it did not.
     */
    @Test
    fun `a lane that finishes leaves another lane's insurance of the same service`() =
        runBlocking {
            val f = Fixture(lanes)
            val ledger = f.projection.backlog
            val work = ProjectionWork(emptySet(), setOf(service))
            val done = Outcome(Unit, ProjectionWork.NONE)
            ledger.insuring(work, lane = 0) {
                ledger.insuring(work, lane = 1) { done }
                assertTrue(ServiceKey(service) in assertNotNull(f.reputations.get(ProjectionLedger.laneMarker(0))).followerCounts.keys, "lane 0 is still insured")
                done
            }
            assertTrue(f.reputations.get(ProjectionLedger.laneMarker(0))?.isEmpty() ?: true)
        }

    /**
     * Writers racing versions of the same people, lists and deletions between
     * them: every person's cell is the newest stored card's, and no marker
     * names anyone. Versions carry their own stamp, so the end is the same in
     * whatever order they land.
     */
    @Test
    fun `racing batches end where the newest versions say`() =
        runBlocking {
            val f = Fixture(lanes, slow = true)
            val services = listOf("51", "52", "53").map { it.repeat(32) }
            services.take(2).forEach { s -> f.store.insert(TrustProviderListEvent(id(), s, t++, arrayOf(arrayOf("30382:rank", s, "wss://s.example.com/")), "", "")) }
            val rnd = Random(7)
            // Enough for every batch to be split: under LANE_MIN (64) cards a lane it is one commit under all of them.
            val people = 512
            val newest = HashMap<Pair<String, Int>, UserAssertionEvent>()
            val batches =
                (1..24).map { round ->
                    val batch: List<Event> =
                        (0 until people).map { p ->
                            val by = services[rnd.nextInt(3)]
                            val c = card(person(p), rank = rnd.nextInt(100), by = by, at = 2_000_000L + round * 1000 + rnd.nextInt(900))
                            newest.merge(by to p, c) { a, b -> if (b.createdAt > a.createdAt || (b.createdAt == a.createdAt && b.id < a.id)) b else a }
                            c
                        }
                    // The third service is named half way, by a list racing the cards it makes count.
                    if (round == 12) batch + TrustProviderListEvent(id(), services[2], t++, arrayOf(arrayOf("30382:rank", services[2], "wss://s.example.com/")), "", "") else batch
                }
            withTimeout(60_000) {
                coroutineScope {
                    val drains = launch(Dispatchers.Default) { while (true) f.drain().also { delay(5) } }
                    batches.shuffled(rnd).chunked(4).forEach { group -> group.map { async(Dispatchers.Default) { f.store.batchInsert(it) } }.awaitAll() }
                    drains.cancel()
                }
            }
            f.drain()
            newest.forEach { (key, c) ->
                val (by, p) = key
                assertNotNull(f.events.get(c.id), "the newest version is stored")
                assertEquals(
                    c.rank(),
                    f.reputations
                        .get(person(p))
                        ?.influenceScores
                        ?.get(ServiceKey(by)),
                    "person $p by ${by.take(4)}",
                )
            }
            assertEquals(newest.size, f.events.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND))), "one version per address")
            (0 until lanes).forEach { assertTrue(f.reputations.get(ProjectionLedger.laneMarker(it))?.isEmpty() ?: true, "lane $it's marker") }
        }
}

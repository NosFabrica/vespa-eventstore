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
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.nosfabrica.vespa.eventstore.trust.CellsBehind
import com.nosfabrica.vespa.eventstore.trust.ProjectionLedger
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.nosfabrica.vespa.eventstore.trust.WriteGate
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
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

/** Reputation written behind the commit (`VESPA_TRUST_BEHIND`): what no longer waits, and that the store ends where it would have. */
class TrustBehindTest {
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

    /** Holds, or fails, every cell write about a person; marker writes go through. */
    private class Reputations(
        val inner: InMemoryReputationIndex = InMemoryReputationIndex(),
    ) : ReputationIndex by inner {
        @Volatile var hold: CompletableDeferred<Unit>? = null

        @Volatile var failing = false

        @Volatile var writes = 0

        /** In memory a write is instant, and a cell is never on its way while something else happens. */
        @Volatile var slow = false

        override suspend fun updateCells(updates: List<ReputationCells>) {
            if (updates.any { it.subject.length == 64 }) {
                writes++
                if (failing) error("the engine refused the cells")
                hold?.await()
                if (slow) delay(10)
            }
            inner.updateCells(updates)
        }

        override suspend fun removeCells(removals: List<CellRemoval>) {
            if (removals.any { it.subject.length == 64 }) hold?.await()
            inner.removeCells(removals)
        }
    }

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
        val reputations: Reputations = Reputations(),
        val events: InMemoryEventIndex = InMemoryEventIndex(),
        behind: Boolean = true,
        lanes: Int = 1,
        slow: Boolean = false,
    ) : AutoCloseable {
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val projection =
            TrustProjection(if (slow) SlowEvents(events) else events, reputations).also {
                it.backlog.drainInBackground {}
                if (behind) it.backlog.writeBehind(scope)
            }
        val store = NostrSemanticsStore(projection, trustLanes = lanes)

        suspend fun drain() = projection.backlog.drain(WriteGate { store.withWriteLock(it) })

        suspend fun rank(
            of: String,
            by: String,
        ) = reputations.get(of)?.influenceScores?.get(ServiceKey(by))

        suspend fun insured(): Set<String> =
            ProjectionLedger.BEHIND_MARKERS.flatMapTo(HashSet()) { m ->
                reputations
                    .get(m)
                    ?.influenceScores
                    ?.keys
                    ?.map { it.hex }
                    .orEmpty()
            }

        /** The markers are cleared after the cells land, so waited for. */
        suspend fun assertNothingInsured() {
            withTimeoutOrNull(5_000) { while (insured().isNotEmpty()) delay(5) }
            assertEquals(emptySet(), insured())
        }

        override fun close() = scope.cancel()
    }

    private fun on(
        f: Fixture,
        body: suspend CoroutineScope.(Fixture) -> Unit,
    ) = f.use { runBlocking { withTimeout(60_000) { body(f) } } }

    @Test
    fun `a card is accepted before its cell lands, and the barrier waits for the cell`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            val hold = CompletableDeferred<Unit>().also { f.reputations.hold = it }
            val card = card(person(0))
            f.store.insert(card)
            assertNotNull(f.events.get(card.id))
            assertNull(f.rank(person(0), service), "the cell is still on its way")
            assertEquals(setOf(person(0)), f.insured(), "and written down until it lands")

            val barrier = async { f.drain() }
            assertNull(withTimeoutOrNull(200) { barrier.await() }, "the barrier returned without the cell")
            val gate = async { f.store.withWriteLock { } }
            assertNull(withTimeoutOrNull(200) { gate.await() }, "reputation work got the gate with a cell on its way")
            hold.complete(Unit)
            barrier.await()
            gate.await()
            assertEquals(87, f.rank(person(0), service))
            f.assertNothingInsured()
        }

    @Test
    fun `versions that wait together land as one write of the newest`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            val hold = CompletableDeferred<Unit>().also { f.reputations.hold = it }
            f.store.insert(card(person(0), rank = 1))
            withTimeout(5_000) { while (f.reputations.writes == 0) delay(1) }
            (2..8).forEach { f.store.insert(card(person(0), rank = it)) }
            hold.complete(Unit)
            f.drain()
            assertEquals(8, f.rank(person(0), service))
            assertEquals(2, f.reputations.writes)
        }

    @Test
    fun `a deletion behind a card still in flight wins`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            val hold = CompletableDeferred<Unit>().also { f.reputations.hold = it }
            val card = card(person(0))
            f.store.insert(card)
            f.store.insert(DeletionRequestEvent(id(), service, t++, arrayOf(arrayOf("e", card.id)), "", ""))
            hold.complete(Unit)
            f.drain()
            assertNull(f.rank(person(0), service))
            f.assertNothingInsured()
        }

    @Test
    fun `cells lost with the process are healed by one that writes inline`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            f.reputations.hold = CompletableDeferred()
            val cards = (0 until 20).map { card(person(it), rank = it) }
            cards.chunked(5).forEach { f.store.batchInsert(it) }
            f.close() // the process dies: nothing waiting is written
            f.reputations.hold = null
            assertNull(f.rank(person(7), service))

            on(Fixture(f.reputations, f.events, behind = false)) { next ->
                next.drain()
                cards.indices.forEach { assertEquals(it, next.rank(person(it), service), "person $it") }
                next.assertNothingInsured()
            }
        }

    @Test
    fun `a round that fails is re-derived, and the cards stay accepted`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            f.reputations.failing = true
            val cards = (0 until 300).map { card(person(it), rank = it % 100) }
            f.store.batchInsert(cards)
            f.projection.backlog.settleBehind()
            assertEquals(300, f.projection.backlog.pendingSubjects())
            assertEquals(300, f.insured().size)
            f.reputations.failing = false
            f.drain()
            cards.indices.forEach { assertEquals(it % 100, f.rank(person(it), service), "person $it") }
            f.assertNothingInsured()
        }

    @Test
    fun `commits wait once every marker is taken`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            f.projection.backlog.settleBehind()
            f.assertNothingInsured()
            val hold = CompletableDeferred<Unit>().also { f.reputations.hold = it }
            repeat(CellsBehind.SLOTS) { f.store.insert(card(person(it), rank = it)) }
            val next = async { f.store.insert(card(person(99), rank = 99)) }
            assertNull(withTimeoutOrNull(300) { next.await() }, "a commit went through with no marker of its own")
            hold.complete(Unit)
            next.await()
            f.drain()
            assertEquals(99, f.rank(person(99), service))
            f.assertNothingInsured()
        }

    @Test
    fun `a commit caught waiting for a marker fails when the store closes`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            f.projection.backlog.settleBehind()
            f.assertNothingInsured()
            f.reputations.hold = CompletableDeferred()
            repeat(CellsBehind.SLOTS) { f.store.insert(card(person(it))) }
            val next = async { runCatching { f.store.insert(card(person(99))) } }
            delay(100)
            f.close()
            assertFailsWith<IllegalStateException> { withTimeout(5_000) { next.await() }.getOrThrow() }
        }

    /** More people than a commit keeps in its marker: it lands its cells on the way. */
    @Test
    fun `a service that vanishes takes every cell with it`() =
        on(Fixture()) { f ->
            f.store.insert(list())
            val people = 12_000
            (0 until people).map { card(person(it), rank = 50) }.chunked(4_000).forEach { f.store.batchInsert(it) }
            f.drain()
            assertEquals(50, f.rank(person(people - 1), service))
            f.store.insert(RequestToVanishEvent(id(), service, t++, arrayOf(arrayOf("relay", "ALL_RELAYS")), "", ""))
            f.drain()
            assertEquals(0, f.events.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND))))
            (0 until people step 37).forEach { assertNull(f.rank(person(it), service), "person $it") }
            f.assertNothingInsured()
        }

    @Test
    fun `racing batches, lists and deletions end where the stored cards say`() = race(lanes = 1)

    @Test
    fun `and with lanes`() = race(lanes = 4)

    private fun race(lanes: Int) =
        on(Fixture(lanes = lanes, slow = true)) { f ->
            f.reputations.slow = true
            val services = listOf("51", "52", "53").map { it.repeat(32) }
            services.take(2).forEach { s -> f.store.insert(TrustProviderListEvent(id(), s, t++, arrayOf(arrayOf("30382:rank", s, "wss://s.example.com/")), "", "")) }
            val rnd = Random(11)
            val people = 300
            val batches =
                (1..30).map { round ->
                    val batch: List<Event> = (0 until people).map { p -> card(person(p), rank = rnd.nextInt(100), by = services[rnd.nextInt(3)], at = 2_000_000L + round * 1000 + rnd.nextInt(900)) }
                    when {
                        // The third service is named half way, by a list racing the cards it makes count.
                        round == 15 -> {
                            batch + TrustProviderListEvent(id(), services[2], t++, arrayOf(arrayOf("30382:rank", services[2], "wss://s.example.com/")), "", "")
                        }

                        round % 5 == 0 -> {
                            batch +
                                DeletionRequestEvent(
                                    id(),
                                    batch[0].pubKey,
                                    3_000_000L,
                                    batch
                                        .filter { it.pubKey == batch[0].pubKey }
                                        .take(20)
                                        .map { arrayOf("e", it.id) }
                                        .toTypedArray(),
                                    "",
                                    "",
                                )
                        }

                        else -> {
                            batch
                        }
                    }
                }
            // Some rounds are lost on the way.
            val faults =
                launch(Dispatchers.Default) {
                    while (true) {
                        delay(15)
                        f.reputations.failing = true
                        delay(3)
                        f.reputations.failing = false
                    }
                }
            val drains = launch(Dispatchers.Default) { while (true) runCatching { f.drain() }.also { delay(5) } }
            coroutineScope { batches.shuffled(rnd).chunked(5).forEach { group -> group.map { async(Dispatchers.Default) { f.store.batchInsert(it) } }.awaitAll() } }
            faults.cancel()
            drains.cancel()
            faults.join()
            drains.join()
            f.reputations.failing = false
            f.drain()
            val stored = f.events.search(EventQuery(kinds = listOf(UserAssertionEvent.KIND), limit = 10_000)).associate { (it.dTagOrEmpty() to it.pubkey) to (it.toEvent() as UserAssertionEvent).rank() }
            assertTrue(stored.size > people, "${stored.size} cards")
            for (p in 0 until people) for (s in services) assertEquals(stored[person(p) to s], f.rank(person(p), s), "person $p by ${s.take(4)}")
            f.assertNothingInsured()
        }
}

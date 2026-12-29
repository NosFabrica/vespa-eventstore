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
package com.nosfabrica.vespa.eventstore.trust

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.client.PartialAnswer
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.mapping.toDoc
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * The two answers a stored set of 10040s gives: which services are NAMED (the
 * write side's gate — a card by a named service becomes a cell under that
 * service) and each observer's LENS (the read side's resolution — the one
 * service per dimension a query carries). Pure parsing, no store — and the
 * live gate's read of the pass ([ProviderMap.live]), over a counting index.
 */
class ProviderMapTest {
    private val observer = "0b".repeat(32)
    private val observer2 = "2b".repeat(32)
    private val service = "5e".repeat(32)
    private val service2 = "6e".repeat(32)

    private var seq = 0

    private fun id() = (++seq).toString(16).padStart(64, '0')

    private fun list(
        author: String,
        vararg entries: Pair<String, String>,
    ) = TrustProviderListEvent(id(), author, 1_000L + seq, entries.map { (type, key) -> arrayOf(type, key, "wss://scores.example.com/") }.toTypedArray(), "", "").toDoc()

    @Test
    fun `a list names its services and resolves its owner's lens per dimension`() {
        val p = ProviderMap.providersOf(listOf(list(observer, "30382:rank" to service, "30382:followers" to service2)))
        assertEquals(setOf(service), p.rankServices)
        assertEquals(setOf(service2), p.followerServices)
        assertTrue(p.maps(service) && p.maps(service2))
        assertEquals(TrustProviders.Lens(rank = service, followers = service2), p.lensOf(observer))
        assertEquals(TrustProviders.NO_LENS, p.lensOf(observer2), "an observer with no list resolves to nothing")
    }

    /** NIP-85 prescribes no merge across providers for one metric; the first entry per dimension is the lens, the rest still project. */
    @Test
    fun `the first entry per dimension is the lens, the rest are still named`() {
        val p = ProviderMap.providersOf(listOf(list(observer, "30382:rank" to service, "30382:rank" to service2)))
        assertEquals(service, p.lensOf(observer).rank)
        assertEquals(setOf(service, service2), p.rankServices, "the second provider's cards still become cells")
    }

    /** A popular provider is one set entry and one lens per list — never a copy per observer. */
    @Test
    fun `a shared provider is named once and resolved by every observer naming it`() {
        val p = ProviderMap.providersOf(listOf(list(observer, "30382:rank" to service), list(observer2, "30382:rank" to service)))
        assertEquals(setOf(service), p.rankServices)
        assertEquals(service, p.lensOf(observer).rank)
        assertEquals(service, p.lensOf(observer2).rank)
        assertEquals(listOf(service), ProviderMap.trustServicesOf(listOf(list(observer, "30382:rank" to service))))
    }

    /** Only `30382:rank` and `30382:followers` feed the tensors; other delegations name no service here. */
    @Test
    fun `other delegation kinds name no trust service`() {
        val p = ProviderMap.providersOf(listOf(list(observer, "30383:rank" to service, "30392" to service2, "30382:hops" to service2)))
        assertTrue(p.isEmpty())
        assertFalse(p.maps(service) || p.maps(service2))
        assertEquals(TrustProviders.NO_LENS, p.lensOf(observer))
    }

    /**
     * A stale extra version of an observer's list — what a supersession whose
     * sweep failed leaves behind, since the winner is written first — neither
     * names its services nor decides the lens: the pass reads the newest list.
     */
    @Test
    fun `a stale extra version of a list is ignored by the pass`() =
        runBlocking {
            val old = list(observer, "30382:rank" to service2)
            val new = list(observer, "30382:rank" to service)
            // Stored in both orders, so the engine's listing order cannot decide it.
            for (docs in listOf(listOf(old, new), listOf(new, old))) {
                val idx = InMemoryEventIndex()
                docs.forEach { idx.put(it) }
                val p = ProviderMap(idx) { 1_700_000_000L }.get()
                assertEquals(service, p.lensOf(observer).rank)
                assertEquals(setOf(service), p.rankServices, "the replaced list names nothing")
            }
        }

    /** Counts the pass's 10040 queries, and can hold them open so callers pile up behind the first. */
    private class CountingLists(
        private val inner: InMemoryEventIndex = InMemoryEventIndex(),
    ) : EventIndex by inner {
        val queries = AtomicInteger()

        @Volatile var gate: CompletableDeferred<Unit>? = null

        /** An engine that answers but serves none of its lists: what a refresh must not take for "no lists". */
        @Volatile var servesNothing = false

        override suspend fun search(query: EventQuery): List<EventDoc> {
            queries.incrementAndGet()
            gate?.await()
            return if (servesNothing) emptyList() else inner.search(query)
        }
    }

    /**
     * NO PASS READS A LIST'S BODY, the strict one or the one a degraded engine is asked for: 150
     * lists of 3 MB, which anyone may publish, killed a 512 MB query container, and every process
     * reads them all again each tick (LargeBodyTrustReadsIT).
     */
    @Test
    fun `a pass reads the lists without their bodies`() =
        runBlocking {
            val inner = InMemoryEventIndex().also { it.put(list(observer, "30382:rank" to service)) }
            val asked = mutableListOf<EventQuery>()
            var degraded = false
            val index =
                object : EventIndex by inner {
                    override suspend fun search(query: EventQuery): List<EventDoc> {
                        asked += query
                        if (degraded && !query.acceptsPartial) throw PartialAnswer(PartialAnswer.LENS, "a node is down")
                        return inner.search(query)
                    }
                }
            assertEquals(service, ProviderMap(index) { 1_700_000_000L }.get().lensOf(observer).rank)
            degraded = true
            assertEquals(service, ProviderMap(index) { 1_700_000_000L }.servingTrust().lensOf(observer).rank)
            assertEquals(3, asked.size)
            assertTrue(asked.all { it.headersOnly }, "$asked")
        }

    @Test
    fun `the live read keeps an empty pass, which the cache never does`() {
        val index = CountingLists()
        val map = ProviderMap(index) { 1_700_000_000L }
        runBlocking {
            repeat(20) { assertTrue(map.live().isEmpty()) }
        }
        assertEquals(1, index.queries.get(), "a store with no lists: one query, not one per live event")
        assertTrue(map.livePeek()?.isEmpty() == true)
    }

    @Test
    fun `after a 10040 write the live read is stale, and every waiting caller shares one rebuild`() {
        val index = CountingLists()
        runBlocking { index.put(list(observer, "30382:rank" to service)) }
        val map = ProviderMap(index) { 1_700_000_000L }
        runBlocking {
            assertEquals(service, map.live().lensOf(observer).rank)
            map.invalidate()
            assertNull(map.livePeek(), "invalidated: not current")
            index.queries.set(0)
            index.gate = CompletableDeferred()
            val waiting = (1..50).map { async(Dispatchers.Default) { map.live() } }
            delay(200)
            index.gate?.complete(Unit)
            assertTrue(waiting.awaitAll().all { it.lensOf(observer).rank == service })
        }
        assertEquals(1, index.queries.get(), "fifty callers, one rebuild")
        assertEquals(service, map.livePeek()?.lensOf(observer)?.rank)
    }

    @Test
    fun `a refresh that reads no lists leaves the live read on the pass the stored reads keep`() {
        val index = CountingLists()
        runBlocking { index.put(list(observer, "30382:rank" to service)) }
        val map = ProviderMap(index) { 1_700_000_000L }
        runBlocking {
            assertEquals(service, map.get().lensOf(observer).rank)
            index.servesNothing = true
            map.refresh()
            assertEquals(service, map.get().lensOf(observer).rank, "the stored reads keep the pass, by design")
            assertEquals(service, map.livePeek()?.lensOf(observer)?.rank, "and the live read must agree with them")
        }
    }

    /** A 10040 write empties the cache, and every waiting reader read every list: as many copies of the answer in the query container. */
    @Test
    fun `readers of a cold cache share one build, and none is given one older than a write`() {
        val index = CountingLists()
        runBlocking { index.put(list(observer, "30382:rank" to service)) }
        val map = ProviderMap(index) { 1_700_000_000L }
        runBlocking {
            index.gate = CompletableDeferred()
            val waiting = (1..50).map { n -> async(Dispatchers.Default) { if (n % 2 == 0) map.get() else map.servingTrust() } }
            delay(200)
            assertEquals(1, index.queries.get(), "fifty readers, one read")
            // A list stored while that build is under way: a reader asking after it must see it.
            map.invalidate()
            val after = async(Dispatchers.Default) { map.get() }
            delay(200)
            assertEquals(2, index.queries.get(), "its own build, not the one begun before the write")
            index.gate?.complete(Unit)
            assertTrue((waiting.awaitAll() + after.await()).all { it.lensOf(observer).rank == service })
        }
    }

    @Test
    fun `readers waiting on a build that was cancelled build one themselves`() {
        val index = CountingLists()
        runBlocking { index.put(list(observer, "30382:rank" to service)) }
        val map = ProviderMap(index) { 1_700_000_000L }
        runBlocking {
            index.gate = CompletableDeferred()
            val builder = async(Dispatchers.Default) { map.get() }
            delay(100)
            val waiting = (1..10).map { async(Dispatchers.Default) { map.get() } }
            delay(100)
            builder.cancel()
            delay(100)
            index.gate?.complete(Unit)
            assertTrue(waiting.awaitAll().all { it.lensOf(observer).rank == service })
            assertEquals(2, index.queries.get(), "one more, shared")
        }
    }
}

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

import com.nosfabrica.vespa.eventstore.engine.MockVespaEngine
import com.nosfabrica.vespa.eventstore.engine.client.EngineGate
import com.nosfabrica.vespa.eventstore.trust.WriteGate
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip10Notes.TextNoteEvent
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNull
import kotlin.test.assertTrue

/**
 * `open(gate = …)` over the wire: what a held store refuses, in the words its consumers test for.
 * Verified to fail with `gate` left out of [open]: the writes then land.
 */
class StoreGateTest {
    private val mock = MockVespaEngine().also { it.contentNodes = 2 }

    @AfterTest
    fun stopMock() = mock.stop()

    private fun note(n: Int): Event = TextNoteEvent(n.toString().repeat(64), "b".repeat(64), 1_700_000_000L + n, emptyArray(), "note $n", "e".repeat(128))

    private fun open() = VespaEventStore.open(url = mock.url, autoDeploy = false, gate = StoreGateSettings(openProbeMillis = 50, heldProbeMillis = 50), tuning = EngineTuning(recoverySettleSecs = 0))

    private suspend fun VespaEventStore.until(what: (StoreGateState) -> Boolean) = withTimeout(20_000) { gate!!.first(what) }

    private fun memory(share: Double) = 200 to """{"nodes":[{"hostname":"c7","services":[{"name":"vespa.searchnode","metrics":[{"values":{"content.proton.resource_usage.memory.average":$share,"content.proton.resource_usage.disk.average":0.1}}]}]}]}"""

    @Test
    fun `while a node is down every write is refused as try-later, and a partial read is served`() =
        runBlocking {
            open().use { store ->
                withTimeout(20_000) { store.awaitCorpus() }
                store.insert(note(1))
                mock.nonIdealStateCoverage = true
                mock.answeringNodes = 1
                store.until { it.writes != null }
                assertTrue(assertFailsWith<Exception> { store.insert(note(2)) }.isStoreRefusingWrites())
                assertTrue(assertFailsWith<Exception> { store.batchInsert(listOf(note(2), note(3))) }.isStoreRefusingWrites())
                assertTrue(assertFailsWith<Exception> { store.delete(Filter(ids = listOf(note(1).id))) }.isStoreRefusingWrites())
                assertTrue(assertFailsWith<Exception> { store.query<Event>(Filter(kinds = listOf(1))) }.isStoreNotReady())
                assertEquals(1, withContext(AcceptPartial) { store.query<Event>(Filter(kinds = listOf(1))) }.size)
                assertEquals(
                    EngineGate.Reason.NODES_MISSING,
                    store
                        .telemetry()
                        .gate
                        ?.writes
                        ?.reason,
                )

                mock.nonIdealStateCoverage = false
                mock.answeringNodes = null
                store.until { it.writes == null }
                store.insert(note(2))
                assertEquals(2, store.count(Filter(kinds = listOf(1))))
            }
        }

    @Test
    fun `while Vespa compacts, on any process's word, every write and strict read is refused and a client page is marked partial`() =
        runBlocking {
            open().use { store ->
                withTimeout(20_000) { store.awaitCorpus() }
                store.insert(note(1))
                mock.compactionMarked = true
                store.until { it.writes?.reason == EngineGate.Reason.COMPACTING }
                assertTrue(assertFailsWith<Exception> { store.insert(note(2)) }.isStoreRefusingWrites())
                assertTrue(assertFailsWith<Exception> { store.delete(Filter(ids = listOf(note(1).id))) }.isStoreRefusingWrites())
                assertTrue(assertFailsWith<Exception> { store.query<Event>(Filter(kinds = listOf(1))) }.isStoreNotReady())
                val served = PartialServed()
                assertEquals(1, withContext(AcceptPartial + served) { store.query<Event>(Filter(kinds = listOf(1))) }.size)
                assertTrue(served.served)

                mock.compactionMarked = false
                store.until { it.writes == null }
                store.insert(note(2))
            }
        }

    @Test
    fun `a store with no gate cannot hold for a compaction`() =
        runBlocking {
            VespaEventStore.open(url = mock.url, autoDeploy = false).use { store ->
                assertFailsWith<IllegalStateException> { store.holdForCompaction() }
            }
            Unit
        }

    @Test
    fun `a node short of memory refuses inserts, and takes deletes and reads`() =
        runBlocking {
            mock.metricsReply = memory(0.93)
            open().use { store ->
                withTimeout(20_000) { store.awaitCorpus() }
                val held = store.until { it.writes?.reason == EngineGate.Reason.MEMORY }
                assertTrue("c7" in held.writes!!.detail, held.writes!!.detail)
                assertTrue(assertFailsWith<Exception> { store.insert(note(1)) }.isStoreRefusingWrites())
                assertEquals(0, store.count(Filter(kinds = listOf(1))))
                store.delete(Filter(ids = listOf(note(1).id)))
            }
        }

    /** The background trust writes take this gate and never pass the store's own entry points. */
    @Test
    fun `trust writes wait out a hold before they take the writer lock`() =
        runBlocking {
            mock.metricsReply = memory(0.93)
            open().use { store ->
                store.until { it.writes?.reason == EngineGate.Reason.MEMORY }
                var locked = false
                val gate =
                    WriteGate.after({ store.awaitWritable() }) {
                        locked = true
                        it()
                    }
                assertNull(withTimeoutOrNull(300) { gate.holding { } })
                assertFalse(locked)
            }
            VespaEventStore.open(url = mock.url, autoDeploy = false).use { store ->
                var wrote = false
                WriteGate.after({ store.awaitWritable() }) { it() }.holding { wrote = true }
                assertTrue(wrote)
            }
        }

    @Test
    fun `a store opened without a gate holds nothing`() =
        runBlocking {
            mock.metricsReply = memory(0.93)
            VespaEventStore.open(url = mock.url, autoDeploy = false).use { store ->
                assertNull(store.gate)
                store.awaitCorpus()
                store.insert(note(1))
                assertEquals(1, store.count(Filter(kinds = listOf(1))))
            }
        }
}

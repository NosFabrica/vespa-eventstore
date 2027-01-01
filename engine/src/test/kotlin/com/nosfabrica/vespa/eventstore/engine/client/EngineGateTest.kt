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
import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.metrics.Activity
import com.nosfabrica.vespa.eventstore.engine.metrics.withActivity
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.yield
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import java.io.IOException
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** [EngineGate]: what each answer of the engine holds, and that a held request never reaches the engine. */
class EngineGateTest {
    private var now = 1_000L
    private var nanos = 0L
    private var usage: EngineResources.Usage? = nodes(0.5, 0.5)
    private var answer: suspend () -> SearchRoot = { whole() }

    private val gate =
        EngineGate(
            EngineGateSettings(readFloor = 50, memoryHold = 0.90, memoryResume = 0.88, lockedProofMillis = 200),
            probe = { answer() },
            usage = { usage },
            recovery = RecoverySettle(SETTLE_NANOS) { nanos },
            nowMillis = { now },
            compacting = { marker() },
        )

    private var marker: suspend () -> Boolean = { false }

    private val state get() = gate.state.value

    private fun nodes(
        vararg memory: Double,
        blocked: Boolean = false,
    ) = EngineResources.Usage(memory.mapIndexed { i, m -> EngineResources.NodeUsage("c$i", m, 0.2, blocked) }, 0)

    private fun whole(
        nodes: Int = 6,
        documents: Long = 100,
    ) = SearchRoot(coverage = SearchCoverage(nodes = nodes, documents = documents))

    private fun partial(
        percent: Int,
        nodes: Int,
    ) = SearchRoot(coverage = SearchCoverage(full = true, coverage = percent, nodes = nodes, documents = percent.toLong(), degraded = JsonObject(mapOf("non-ideal-state" to JsonPrimitive(true)))))

    /** What Vespa 8.763 sends with no content node up: complete coverage, over nothing, beside an error. */
    private fun nobody() = SearchRoot(coverage = SearchCoverage(nodes = 0, documents = 0), errors = listOf(SearchError(SearchError.BACKEND_COMMUNICATION_ERROR, "Backend communication error")))

    private suspend fun heard(root: SearchRoot) {
        answer = { root }
        gate.ask()
    }

    private suspend fun open() {
        gate.readUsage()
        heard(whole())
        assertNull(state.writes, "$state")
    }

    @Test
    fun `everything is held until the engine has answered whole and its memory was read`() =
        runBlocking {
            assertEquals(EngineGate.Reason.STARTING, state.reads?.reason)
            assertEquals(EngineGate.Reason.STARTING, state.writes?.reason)
            heard(whole())
            assertNotNull(state.writes, "the memory was not read yet")
            gate.readUsage()
            assertNull(state.corpus)
            assertNull(state.reads)
            assertNull(state.writes)
        }

    @Test
    fun `while the compaction marker stands strict reads, walks and every write are held, and partial reads go through`() =
        runBlocking<Unit> {
            open()
            marker = { true }
            heard(whole())
            assertEquals(EngineGate.Reason.COMPACTING, state.writes?.reason)
            gate.admitRead(whole = false)
            assertFailsWith<PartialAnswer> { gate.admitRead(whole = true) }
            assertFalse(gate.stillWhole(), "a walk's page read across it does not count")
            assertFailsWith<EngineRefusesWrites> { gate.admitWrite(freesSpace = true) }
        }

    @Test
    fun `the marker missed by an answer or two, or by one missing a node, does not end the hold`() =
        runBlocking {
            open()
            marker = { true }
            heard(whole())
            marker = { false }
            repeat(3) { heard(partial(83, 5)) }
            repeat(2) { heard(whole(nodes = 5)) }
            assertNotNull(state.writes)
            marker = { true }
            heard(whole())
            marker = { false }
            repeat(2) { heard(whole()) }
            assertEquals(EngineGate.Reason.COMPACTING, state.writes?.reason)
            nanos += SETTLE_NANOS
            heard(whole())
            assertNull(state.writes, "$state")
        }

    @Test
    fun `a gate that cannot read the marker ends up holding`() =
        runBlocking {
            open()
            marker = { error("503") }
            repeat(EngineGate.UNANSWERED_LIMIT) { heard(whole()) }
            assertEquals(EngineGate.Reason.UNANSWERED, state.writes?.reason)
        }

    @Test
    fun `an answer over no node is nothing reachable, though it says coverage 100`() =
        runBlocking {
            open()
            heard(nobody())
            assertEquals(0, state.reachable)
            assertEquals(EngineGate.Reason.UNREACHABLE, state.reads?.reason)
            assertEquals(EngineGate.Reason.UNREACHABLE, state.writes?.reason)
        }

    @Test
    fun `one node of six down holds writes and strict reads, and lets a partial read through`() =
        runBlocking<Unit> {
            open()
            heard(partial(83, 5))
            assertEquals(EngineGate.Reason.NODES_MISSING, state.writes?.reason)
            assertTrue("5 of 6" in state.writes!!.detail, state.writes!!.detail)
            assertNull(state.reads)
            gate.admitRead(whole = false)
            assertEquals(PartialAnswer.NOT_READY, assertFailsWith<PartialAnswer> { gate.admitRead(whole = true) }.degradation)
            assertFailsWith<EngineRefusesWrites> { gate.admitWrite(freesSpace = false) }
            assertFailsWith<EngineRefusesWrites> { gate.admitWrite(freesSpace = true) }
        }

    /** Coverage 100 over 5 of 6: Vespa for the seconds between a node dying and its being marked down. */
    @Test
    fun `a node gone that Vespa has not reported holds writes and strict reads until its replicas took over`() =
        runBlocking {
            open()
            heard(whole(nodes = 5, documents = 83))
            assertEquals(EngineGate.Reason.NODES_MISSING, state.writes?.reason)
            assertTrue("5 of 6" in state.writes!!.detail, state.writes!!.detail)
            assertNull(state.reads)
            assertFailsWith<PartialAnswer> { gate.admitRead(whole = true) }
            heard(partial(83, 5))
            heard(whole(nodes = 5, documents = 120))
            assertNotNull(state.writes, "the hole was reported a moment ago, whatever was written since")
            nanos += 11_000_000_000L
            heard(whole(nodes = 5, documents = 120))
            assertNull(state.writes, "the other nodes hold everything")
        }

    @Test
    fun `under the read floor no read goes through`() =
        runBlocking {
            open()
            heard(partial(49, 3))
            assertNotNull(state.reads)
            assertFailsWith<PartialAnswer> { gate.admitRead(whole = false) }
            heard(partial(50, 3))
            assertNull(state.reads)
        }

    @Test
    fun `a rejoined node holds writes until it has settled, and client reads not at all`() =
        runBlocking {
            open()
            heard(partial(83, 5))
            heard(whole())
            assertEquals(EngineGate.Reason.SETTLING, state.writes?.reason)
            assertNull(state.reads)
            nanos += SETTLE_NANOS + 1
            heard(whole())
            assertNull(state.writes)
        }

    @Test
    fun `a probe that times out changes nothing, either way`() =
        runBlocking {
            open()
            val slow = SearchRoot(coverage = SearchCoverage(full = false, coverage = 10, nodes = 6, documents = 10, degraded = JsonObject(mapOf("timeout" to JsonPrimitive(true)))))
            heard(slow)
            assertNull(state.writes)
            heard(partial(83, 5))
            heard(slow)
            assertEquals(EngineGate.Reason.NODES_MISSING, state.writes?.reason)
        }

    @Test
    fun `an engine refusing connections is down at the second refusal`() =
        runBlocking {
            open()
            answer = { throw IOException("refused") }
            gate.ask()
            assertNull(state.reads)
            gate.ask()
            assertEquals(EngineGate.Reason.UNREACHABLE, state.reads?.reason)
        }

    @Test
    fun `memory holds writes from the upper line until every node is under the lower one`() =
        runBlocking {
            open()
            usage = nodes(0.5, 0.905)
            gate.readUsage()
            assertEquals(EngineGate.Reason.MEMORY, state.writes?.reason)
            assertTrue("c1" in state.writes!!.detail, state.writes!!.detail)
            assertNull(state.corpus, "reads and walks go on")
            gate.admitRead(whole = true)
            gate.admitWrite(freesSpace = true)
            assertFailsWith<EngineRefusesWrites> { gate.admitWrite(freesSpace = false) }
            usage = nodes(0.5, 0.885)
            gate.readUsage()
            assertNotNull(state.writes, "between the lines it stays held")
            usage = nodes(0.5, 0.879)
            gate.readUsage()
            assertNull(state.writes)
            usage = nodes(0.5, 0.895)
            gate.readUsage()
            assertNull(state.writes, "between the lines it stays open")
        }

    @Test
    fun `a node that dies over the memory line is still held to the lower one when it comes back`() =
        runBlocking {
            open()
            usage = nodes(0.5, 0.91)
            gate.readUsage()
            heard(partial(83, 5))
            usage = nodes(0.5)
            gate.readUsage()
            heard(whole())
            usage = nodes(0.5, 0.89)
            gate.readUsage()
            nanos += SETTLE_NANOS + 1
            heard(whole())
            assertNull(state.corpus)
            assertEquals(EngineGate.Reason.MEMORY, state.writes?.reason)
            usage = nodes(0.5)
            gate.readUsage()
            assertNull(state.writes, "a node that left the cluster holds nothing")
        }

    @Test
    fun `memory nobody can read is said, and an old reading does not pass for a new one`() =
        runBlocking {
            usage = null
            gate.readUsage()
            heard(whole())
            assertNull(state.writes)
            assertTrue(state.memoryUnread)
            usage = nodes(0.5)
            gate.readUsage()
            assertFalse(state.memoryUnread)
            now += EngineGate.MEMORY_STALE_MILLIS + 1
            gate.readUsage()
            assertTrue(state.memoryUnread, "the client keeps answering with its last good reading")
        }

    @Test
    fun `an engine that stops answering in time is held after a few probes, client reads too`() =
        runBlocking {
            open()
            answer = { throw IllegalStateException("vespa probe 504") }
            repeat(EngineGate.UNANSWERED_LIMIT - 1) { gate.ask() }
            assertNull(state.writes)
            gate.ask()
            assertEquals(EngineGate.Reason.UNANSWERED, state.writes?.reason)
            assertEquals(EngineGate.Reason.UNANSWERED, state.reads?.reason)
            heard(whole())
            assertNull(state.writes)
        }

    @Test
    fun `endpoints that hang are asked two at a time, so the hold is not late, and the rest get their turn`() =
        runBlocking {
            val asked = ArrayList<Int>()
            val many =
                EngineGate(
                    EngineGateSettings(memoryHold = null),
                    probe = {
                        asked += it
                        if (it < 3) error("504") else whole()
                    },
                    usage = { usage },
                    recovery = RecoverySettle(SETTLE_NANOS) { nanos },
                    endpoints = 5,
                )
            many.ask()
            assertEquals(listOf(0, 1), asked)
            many.ask()
            assertEquals(listOf(0, 1, 2, 3), asked)
            assertNull(many.state.value.corpus)
        }

    @Test
    fun `the marker is asked beside the probe, not after it`() =
        runBlocking {
            val markerAsked = CompletableDeferred<Unit>()
            marker = { markerAsked.complete(Unit) && false }
            answer = {
                markerAsked.await()
                whole()
            }
            gate.readUsage()
            withTimeout(3_000) { gate.ask() }
            assertNull(state.corpus, "${state.corpus}")
        }

    @Test
    fun `one query container down of two holds nothing, both down hold everything`() =
        runBlocking {
            val down = mutableSetOf(0)
            val asked = ArrayList<Int>()
            val two =
                EngineGate(
                    EngineGateSettings(),
                    probe = {
                        asked += it
                        if (it in down) throw IOException("refused") else whole()
                    },
                    usage = { usage },
                    recovery = RecoverySettle(SETTLE_NANOS) { nanos },
                    nowMillis = { now },
                    endpoints = 2,
                )
            two.readUsage()
            repeat(4) { two.ask() }
            assertNull(two.state.value.writes)
            assertEquals(listOf(0, 1, 1, 1, 1), asked, "the one that answered is asked first")
            down += 1
            repeat(2) { two.ask() }
            assertEquals(
                EngineGate.Reason.UNREACHABLE,
                two.state.value.reads
                    ?.reason,
            )
        }

    @Test
    fun `what waited out a long hold resumes spread out, and looks again`() =
        runBlocking {
            open()
            heard(partial(83, 5))
            now += 5_000
            val waiters = List(20) { async { gate.awaitCorpus() } }
            val heavy = async { gate.awaitCorpus(heavy = true) }
            repeat(50) { yield() }
            nanos += SETTLE_NANOS + 1
            heard(whole())
            nanos += SETTLE_NANOS + 1
            heard(whole())
            repeat(50) { yield() }
            assertTrue(waiters.any { !it.isCompleted }, "not all in one instant")
            assertFalse(heavy.isCompleted)
            withTimeout(10_000) { waiters.forEach { it.await() } }
            withTimeout(10_000) { heavy.await() }
        }

    @Test
    fun `a refusal names no host and no figure`() =
        runBlocking {
            open()
            usage = nodes(0.5, 0.93)
            gate.readUsage()
            val write = assertFailsWith<EngineRefusesWrites> { gate.admitWrite(freesSpace = false) }.message!!
            heard(partial(40, 5))
            val read = assertFailsWith<PartialAnswer> { gate.admitRead(whole = true) }.message!!
            for (said in listOf(write, read)) assertFalse("c1" in said || "0.9" in said || "40" in said, said)
        }

    @Test
    fun `a blocked feed holds writes whatever the memory`() =
        runBlocking {
            open()
            usage = nodes(0.2, blocked = true)
            gate.readUsage()
            assertEquals(EngineGate.Reason.FEED_BLOCKED, state.writes?.reason)
        }

    @Test
    fun `a hold dates from when it began, not from its latest reason`() =
        runBlocking {
            open()
            now = 5_000
            heard(partial(83, 5))
            now = 9_000
            heard(nobody())
            assertEquals(5_000, state.writes?.sinceMillis)
            assertEquals(9_000, state.reads?.sinceMillis)
            assertEquals(EngineGate.Reason.UNREACHABLE, state.writes?.reason)
        }

    @Test
    fun `background work waits out a hold, but never under a writer lock`() =
        runBlocking {
            open()
            heard(partial(83, 5))
            assertFailsWith<PartialAnswer> { withContext(WriterLockHeld) { withActivity(Activity.Drain) { gate.admitRead(whole = true) } } }
            val drain = async { withActivity(Activity.Drain) { gate.admitRead(whole = true) } }
            repeat(20) { yield() }
            assertFalse(drain.isCompleted)
            heard(whole())
            nanos += SETTLE_NANOS + 1
            heard(whole())
            withTimeout(10_000) { drain.await() }
        }

    @Test
    fun `settings that could never open are refused`() {
        assertFailsWith<IllegalArgumentException> { EngineGateSettings(readFloor = 101) }
        assertFailsWith<IllegalArgumentException> { EngineGateSettings(memoryHold = 0.8, memoryResume = 0.9) }
        assertFailsWith<IllegalArgumentException> { EngineGateSettings(memoryHold = 90.0) }
    }

    /** Verified to fail with the index opened without a gate: every read then reaches the engine. */
    @Test
    fun `a held read never reaches the engine, and an open one does`() {
        val mock = MockVespaEngine().also { it.contentNodes = 6 }
        VespaEventIndex(mock.url, recoverySettleMillis = 0, gateSettings = EngineGateSettings(openProbeMillis = 50, heldProbeMillis = 50)).use { index ->
            runBlocking {
                val gate = index.gate!!
                assertNotNull(withTimeoutOrNull(20_000) { gate.awaitCorpus() }, "${gate.state.value}")
                index.put(EventDoc("1".repeat(64), "a1".repeat(32), 1_700_000_000L, 1, emptyList(), "hello", "b2".repeat(32)))
                assertEquals(1, index.count(EventQuery(kinds = listOf(1))))

                mock.contentUnreachable = true
                withTimeout(20_000) { gate.state.first { it.reads != null } }
                val asked = ArrayList<String>()
                mock.answerWhere = { method, path, _ ->
                    if (path.startsWith("/document/")) synchronized(asked) { asked += "$method $path" }
                    null
                }
                val before = mock.searchRequests.size
                assertEquals(PartialAnswer.NOT_READY, assertFailsWith<PartialAnswer> { index.count(EventQuery(kinds = listOf(1), acceptsPartial = true)) }.degradation)
                assertFailsWith<PartialAnswer> { index.search(EventQuery(kinds = listOf(1), limit = 1, acceptsPartial = true)) }
                assertFailsWith<PartialAnswer> { index.get("1".repeat(64)) }
                val walk = async { index.visitDocsPage(EventQuery(kinds = listOf(1)), null, 10) }
                delay(300)
                assertFalse(walk.isCompleted, "a walk waits")
                assertEquals(emptyList(), asked)
                assertEquals(before, mock.searchRequests.size)

                mock.contentUnreachable = false
                withTimeout(20_000) { walk.await() }
                assertEquals(1, index.count(EventQuery(kinds = listOf(1))))
            }
        }
        mock.stop()
    }

    /**
     * A visit answers 200 with a dead node's documents left out. The loop's own probe is a minute away here, so
     * only the walk's can tell. Verified to fail with [EngineGate.wholePage] and the slice's proof returning at once.
     */
    @Test
    fun `a walk reads again what a dying node was missing from, streamed and paged`() {
        for (streamed in listOf(true, false)) {
            val mock = MockVespaEngine().also { it.contentNodes = 6 }
            VespaEventIndex(mock.url, visitStreaming = streamed, recoverySettleMillis = 0, gateSettings = EngineGateSettings(openProbeMillis = 60_000, heldProbeMillis = 50)).use { index ->
                runBlocking {
                    assertNotNull(withTimeoutOrNull(20_000) { index.gate!!.awaitCorpus() })
                    repeat(40) { i -> index.put(EventDoc("%064x".format(i + 1), "a1".repeat(32), 1_700_000_000L + i, 1, listOf(listOf("t", "$i")), "hello", "b2".repeat(32))) }
                    val seen = ArrayList<String>()
                    val pages = ArrayList<String>()

                    mock.nodeDiesOnNextVisit = true
                    val walk = async { index.visitTags(EventQuery(kinds = listOf(1))) { page -> seen.addAll(page.map { "$it" }) } }
                    withTimeout(20_000) { index.gate!!.state.first { it.corpus != null } }
                    delay(200)
                    assertEquals(emptyList(), seen, "nothing of a short answer is handed on")
                    mock.contentUnreachable = false
                    withTimeout(20_000) { walk.await() }
                    assertEquals(40, seen.size, "streamed=$streamed")
                    assertEquals(40, seen.toSet().size)

                    withTimeout(20_000) { index.gate!!.awaitCorpus() }
                    mock.nodeDiesOnNextVisit = true
                    val reindex =
                        async {
                            var at: String? = null
                            do {
                                val page = index.visitDocsPage(EventQuery(kinds = listOf(1)), at, 7)
                                pages += page.docs.map { it.id }
                                at = page.continuation
                            } while (at != null)
                        }
                    withTimeout(20_000) { index.gate!!.state.first { it.corpus != null } }
                    mock.contentUnreachable = false
                    withTimeout(20_000) { reindex.await() }
                    assertEquals(40, pages.size)
                    assertEquals(40, pages.toSet().size)
                }
            }
            mock.stop()
        }
    }

    @Test
    fun `a page is asked about after it arrived, and callers at once share a probe`() =
        runBlocking {
            open()
            var reads = 0
            answer = { if (reads == 1) partial(83, 5) else whole() }
            val page =
                async {
                    gate.wholePage {
                        reads++
                        reads
                    }
                }
            withTimeout(5_000) { while (state.corpus == null) yield() }
            reads = 5
            heard(whole())
            nanos += SETTLE_NANOS + 1
            heard(whole())
            assertEquals(6, withTimeout(5_000) { page.await() })
            var asked = 0
            answer = {
                asked++
                yield()
                whole()
            }
            val all = List(20) { async { gate.stillWhole() } }
            assertTrue(all.all { it.await() })
            assertTrue(asked < 20, "$asked probes for 20 callers")
        }

    @Test
    fun `a probe a walk asked for does not count towards an engine too slow to answer`() =
        runBlocking {
            open()
            answer = { throw IllegalStateException("vespa probe 504") }
            assertNull(withTimeoutOrNull(300) { gate.stillWhole() }, "it asks until it knows")
            assertNull(state.corpus)
        }

    /** The loop's own probe is a minute away, so only the removal's can tell. Fails with [EngineGate.proveRemoved] doing nothing. */
    @Test
    fun `a removal answered while a node is gone is refused, and is done when sent again`() {
        for (addressKeyed in listOf(false, true)) {
            val mock = MockVespaEngine(InMemoryEventIndex(supersedesViaPut = addressKeyed)).also { it.contentNodes = 6 }
            VespaEventIndex(mock.url, addressKeyed = addressKeyed, recoverySettleMillis = 0, gateSettings = EngineGateSettings(openProbeMillis = 60_000, heldProbeMillis = 50)).use { index ->
                runBlocking {
                    assertNotNull(withTimeoutOrNull(20_000) { index.gate!!.awaitWrites() })
                    val docs = List(3) { i -> EventDoc("%064x".format(i + 1), "a1".repeat(32), 1_700_000_000L + i, 30_382, listOf(listOf("d", "$i")), "", "b2".repeat(32)) }
                    index.putAll(docs)
                    val removals =
                        listOf<suspend () -> Unit>(
                            { index.remove(docs[0].id) },
                            { index.removeAll(listOf(docs[1].id)) },
                            { index.removeDocs(listOf(docs[2])) },
                        )
                    for (remove in removals.drop(if (addressKeyed) 2 else 0)) {
                        mock.contentUnreachable = true
                        assertFailsWith<EngineRefusesWrites> { remove() }
                        assertNotNull(
                            index.gate!!
                                .state.value.corpus,
                            "and every write is held from then on",
                        )
                        mock.contentUnreachable = false
                        withTimeout(20_000) { index.gate.awaitWrites() }
                        remove()
                    }
                }
            }
            mock.stop()
        }
    }

    /** [write] refused as a caller knows to send again: by its own proof, or before it by a gate that has already noticed (`isStoreRefusingWrites`). */
    private suspend fun assertHeld(write: suspend () -> Unit) {
        val refusal = assertNotNull(runCatching { write() }.exceptionOrNull(), "it was answered")
        assertTrue(refusal is EngineRefusesWrites || (refusal is PartialAnswer && refusal.degradation == PartialAnswer.NOT_READY), "$refusal")
    }

    /** The older version meets an address whose document is there, then one that seems empty because its node is gone. */
    @Test
    fun `at an address nothing is created while a node is gone`() {
        val mock = MockVespaEngine(InMemoryEventIndex(supersedesViaPut = true)).also { it.contentNodes = 6 }
        VespaEventIndex(mock.url, addressKeyed = true, recoverySettleMillis = 0, gateSettings = EngineGateSettings(openProbeMillis = 60_000, heldProbeMillis = 50)).use { index ->
            runBlocking {
                assertNotNull(withTimeoutOrNull(20_000) { index.gate!!.awaitWrites() })
                val docs = List(4) { i -> EventDoc("%064x".format(i + 1), "a1".repeat(32), 1_700_000_000L, 30_382, listOf(listOf("d", "$i")), "", "b2".repeat(32)) }

                fun EventDoc.moved(by: Int) = copy(id = "%064x".format(createdAt * 100 + by * 10 + id.last().digitToInt()), createdAt = createdAt + by)
                assertTrue(index.putIfNewer(docs[0]))
                assertEquals(setOf(docs[1].id), index.putAllIfNewer(listOf(docs[1], docs[0].moved(-1))))
                assertFalse(index.putIfNewer(docs[0].moved(-1)))
                assertEquals(setOf(docs[1].moved(1).id), index.putAllIfNewer(listOf(docs[1].moved(1), docs[0].moved(-2))))

                mock.contentUnreachable = true
                assertHeld { index.putAllIfNewer(docs.drop(2)) }
                mock.contentUnreachable = false
                withTimeout(20_000) { index.gate!!.awaitWrites() }
                mock.contentUnreachable = true
                assertHeld { index.putIfNewer(docs[2]) }
                mock.contentUnreachable = false
                withTimeout(20_000) { index.gate!!.awaitWrites() }
                assertEquals(2, index.count(EventQuery(kinds = listOf(30_382))), "neither was stored")
                assertTrue(index.putIfNewer(docs[2]))
            }
        }
        mock.stop()
    }

    /** Vespa says when it met a newer version, so nothing is looked up, and nothing need be proven, to refuse an older one. */
    @Test
    fun `an older version is refused without a search`() {
        val mock = MockVespaEngine(InMemoryEventIndex(supersedesViaPut = true)).also { it.contentNodes = 6 }
        VespaEventIndex(mock.url, addressKeyed = true, recoverySettleMillis = 0, gateSettings = EngineGateSettings(openProbeMillis = 60_000, heldProbeMillis = 50)).use { index ->
            runBlocking {
                assertNotNull(withTimeoutOrNull(20_000) { index.gate!!.awaitWrites() })
                val docs = List(20) { i -> EventDoc("%064x".format(i + 100), "a1".repeat(32), 1_700_000_001L, 30_382, listOf(listOf("d", "$i")), "", "b2".repeat(32)) }
                assertEquals(20, index.putAllIfNewer(docs).size)
                // Not the gate's own coverage probes, which run on a clock.
                val searches = { mock.searchRequests.count { "limit 0" !in it["yql"].orEmpty() } }
                val before = searches()
                val older = docs.mapIndexed { i, doc -> doc.copy(id = "%064x".format(i + 1), createdAt = doc.createdAt - 1) }
                assertEquals(emptySet(), index.putAllIfNewer(older))
                assertFalse(index.putIfNewer(older[0]))
                assertEquals(before, searches())
            }
        }
        mock.stop()
    }

    /** The caller read before it, and that read may have missed the newer version that is there. */
    @Test
    fun `while a store is moved, no version is answered as stored while a node is gone`() {
        val mock = MockVespaEngine(InMemoryEventIndex(supersedesViaPut = true)).also { it.contentNodes = 6 }
        VespaEventIndex(mock.url, keying = DocumentKeying(DocumentKeying.Stage.MOVING), recoverySettleMillis = 0, gateSettings = EngineGateSettings(openProbeMillis = 60_000, heldProbeMillis = 50)).use { index ->
            runBlocking {
                assertNotNull(withTimeoutOrNull(20_000) { index.gate!!.awaitWrites() })
                val newer = EventDoc("2".repeat(64), "a1".repeat(32), 1_700_000_001L, 30_382, listOf(listOf("d", "x")), "", "b2".repeat(32))
                index.put(newer)
                mock.contentUnreachable = true
                assertHeld { index.put(newer.copy(id = "1".repeat(64), createdAt = newer.createdAt - 1)) }
            }
        }
        mock.stop()
    }

    @Test
    fun `under a writer lock an engine that cannot prove a removal refuses it in bounded time`() =
        runBlocking {
            open()
            answer = { throw IllegalStateException("vespa probe 504") }
            assertFailsWith<EngineRefusesWrites> { withContext(WriterLockHeld) { gate.proveRemoved() } }
            answer = { whole() }
            withContext(WriterLockHeld) { gate.proveRemoved() }
        }

    private companion object {
        const val SETTLE_NANOS = 1_000L
    }
}

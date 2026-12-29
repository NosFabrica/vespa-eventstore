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
package com.nosfabrica.vespa.eventstore.benchmark

import com.nosfabrica.vespa.eventstore.engine.client.AddressKeyMigration
import com.nosfabrica.vespa.eventstore.engine.client.DocumentKeying
import com.nosfabrica.vespa.eventstore.engine.client.DocumentKeying.Stage
import com.nosfabrica.vespa.eventstore.engine.client.EngineGateSettings
import com.nosfabrica.vespa.eventstore.engine.client.KeyingMarker
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.client.VespaReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.containers.GenericContainer
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.random.Random
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.minutes

/**
 * [AddressKeyMigration] on two content nodes, one of which crashes, comes back, and is then gone for longer than Vespa
 * waits before it gives its buckets to the other; and the process that moves the store dies too. With one copy of a
 * document, as production keeps, what a node held is simply not there while it is down, and a deletion sent before
 * anyone knows is lost ([NOTICED_NANOS]): those are counted, and any other event that comes back fails.
 */
@Tag("integration")
class AddressKeyMigrationNodeFailureIT {
    private class Deletion(
        val asked: Long,
        val answered: Long,
        val words: String,
    )

    private class Process(
        url: String,
    ) : AutoCloseable {
        private val marker: KeyingMarker
        val keying = DocumentKeying(Stage.EVENT_ID, leaseMillis = LEASE) { writing -> marker.load(writing) }
        val index = VespaEventIndex(url, keying = keying, gateSettings = EngineGateSettings(memoryHold = null))
        private val reputations = VespaReputationIndex(url, gate = index.gate)

        init {
            marker = KeyingMarker(reputations, index, adoptsEmpty = false)
        }

        fun migration() = AddressKeyMigration(index, keying, marker, reputations, noticeMillis = NOTICE, beatMillis = 1_000)

        override fun close() {
            index.close()
            reputations.close()
        }
    }

    @Test
    fun `with one copy, a move survives a node that crashes, a node that is gone, and its own death`() = survives(copies = 1)

    @Test
    fun `with two copies, a move survives a node that crashes, a node that is gone, and its own death`() = survives(copies = 2)

    private fun survives(copies: Int) =
        SmallVespa.onSmallVespa(redundancy = copies) { vespa, url, _ ->
            Process(url).use { a -> Process(url).use { b -> withContext(Dispatchers.Default) { withTimeout(15.minutes) { moveUnderFailures(vespa, url, a, b, copies) } } } }
        }

    private suspend fun moveUnderFailures(
        vespa: GenericContainer<*>,
        url: String,
        a: Process,
        b: Process,
        copies: Int,
    ) {
        a.index.gate!!.awaitWrites()
        b.index.gate!!.awaitWrites()
        val stored = (0 until ADDRESSES).map { version(it, 0) }
        a.index.putAll(stored)
        SmallVespa.awaitCount(a.index, EventQuery(kinds = listOf(CARD)), ADDRESSES)

        // What each address must hold in the end; only ever written by the one worker that owns it.
        val expected = ConcurrentHashMap<Int, EventDoc>()
        stored.forEachIndexed { i, doc -> expected[i] = doc }
        val wrong = ConcurrentLinkedQueue<String>()
        val deleted = ConcurrentHashMap<String, Deletion>()
        val left = ConcurrentLinkedQueue<Long>()
        val started = System.nanoTime()
        val writes = AtomicInteger()
        val failed = AtomicInteger()
        val writing = AtomicBoolean(true)
        val moved = AtomicLong()
        val movedByNext = AtomicLong()
        val phase =
            java.util.concurrent.atomic
                .AtomicReference("before")
        var runs = 0

        fun at(name: String) {
            phase.set(name)
            println("NODE $name at ${(System.nanoTime() - started) / 1_000_000} ms")
        }

        coroutineScope {
            val load =
                launch {
                    repeat(WORKERS) { worker -> launch { write(worker, if (worker % 2 == 0) a.index else b.index, writing, expected, wrong, writes, failed, deleted) { "${phase.get()} ${(System.nanoTime() - started) / 1_000_000} ms, ${a.keying.stage}" } } }
                }
            val failures =
                launch {
                    while (moved.get() < ADDRESSES / 8) delay(20)
                    at("crash")
                    left += System.nanoTime()
                    SmallVespa.crashSecondNode(vespa)
                    while (movedByNext.get() < ADDRESSES / 8) delay(20)
                    at("gone")
                    left += System.nanoTime()
                    SmallVespa.secondNode(vespa, run = false)
                    delay(GONE_MILLIS)
                    at("back")
                    SmallVespa.secondNode(vespa, run = true)
                }
            // The process that moves dies once with pages under way, and another goes on; then as an operator would, until it says it is done.
            val first = launch { a.migration().run { moved.set(it) } }
            while (moved.get() < ADDRESSES / 8) delay(10)
            first.cancelAndJoin()
            println("NODE the first mover died at ${(System.nanoTime() - started) / 1_000_000} ms")
            while (true) {
                runs++
                try {
                    b.migration().run { movedByNext.set(it) }
                    break
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    println("NODE run $runs stopped in ${phase.get()}: ${e::class.simpleName} ${e.message?.take(200)}")
                    delay(1_000)
                }
            }
            println("NODE moved in $runs runs, ended in ${phase.get()}")
            failures.join()
            delay(15_000)
            writing.set(false)
            load.join()
        }
        a.index.gate!!.awaitCorpus()
        b.index.gate!!.awaitCorpus()
        println("NODE ${writes.get()} writes, ${failed.get()} failed and were sent again")
        assertEquals(emptyList(), wrong.toList().take(20), "what a write was answered (${wrong.size})")
        assertEquals(Stage.ADDRESS, b.keying.stage)
        val held = b.index.search(EventQuery(kinds = listOf(CARD), complete = true)).associateBy { it.addressOrNull()!! }
        val want = expected.values.associateBy { it.addressOrNull()!! }
        assertEquals(emptyList(), (want.keys - held.keys).take(20), "lost")
        val (unheard, back) =
            (held.keys - want.keys).partition { address ->
                copies == 1 && deleted[address]?.let { d -> left.any { d.answered >= it && d.asked <= it + NOTICED_NANOS } } == true
            }
        println("NODE ${unheard.size} of ${deleted.size} deleted addresses are back: deleted in the moment a node left with their only copy")
        assertEquals(emptyList(), back.map { "$it ${held.getValue(it).createdAt}: ${deleted[it]?.words}" }.take(20), "back from the dead")
        assertEquals(emptyList(), want.filter { (address, doc) -> held.getValue(address).id != doc.id }.map { (address, doc) -> "$address holds ${held.getValue(address).createdAt}, not ${doc.createdAt}" }.take(20))
        assertEquals(want.keys + unheard, AddressKeyMigrationIT.documentIds(url).toSet(), "every one at its address, and no other document")
        assertTrue(writes.get() > 200)
    }

    /** Newer versions, stale ones and deletions of [worker]'s own addresses, each sent until it is answered. */
    private suspend fun write(
        worker: Int,
        index: VespaEventIndex,
        writing: AtomicBoolean,
        expected: ConcurrentHashMap<Int, EventDoc>,
        wrong: ConcurrentLinkedQueue<String>,
        writes: AtomicInteger,
        failed: AtomicInteger,
        deleted: ConcurrentHashMap<String, Deletion>,
        where: () -> String,
    ) {
        val random = Random(worker)
        var turn = 0

        suspend fun <T> untilAnswered(write: suspend (first: Boolean) -> T): T {
            var first = true
            while (true) {
                try {
                    return write(first).also { writes.incrementAndGet() }
                } catch (e: CancellationException) {
                    throw e
                } catch (_: Exception) {
                    first = false
                    failed.incrementAndGet()
                    delay(100)
                }
            }
        }
        while (writing.get()) {
            // The last quarter is only ever moved.
            val i = random.nextInt(ADDRESSES * 3 / 4 / WORKERS) * WORKERS + worker
            val held = expected[i]
            when (turn++ % 4) {
                0, 1 -> {
                    val next = version(i, turn)
                    // Refused after a failure, the write that failed was stored.
                    untilAnswered { first -> if (!index.putIfNewer(next) && first) wrong += "newer refused at $i: ${where()}" }
                    expected[i] = next
                }

                2 -> {
                    if (held != null) untilAnswered { if (index.putIfNewer(version(i, -1 - turn))) wrong += "stale stored at $i: ${where()}" }
                }

                else -> {
                    if (held != null) {
                        val from = System.nanoTime()
                        val during = where()
                        untilAnswered { index.removeDocs(listOf(held)) }
                        expected.remove(i)
                        deleted[held.addressOrNull()!!] = Deletion(from, System.nanoTime(), "${held.createdAt} deleted from $during to ${where()}")
                    }
                }
            }
        }
    }

    private fun version(
        address: Int,
        n: Int,
    ) = EventDoc(
        id = SmallVespa.sha256("$address:$n"),
        pubkey = SmallVespa.sha256("author ${address % 50}"),
        createdAt = 1_700_000_000L + n,
        kind = CARD,
        tags = listOf(listOf("d", "s$address"), listOf("rank", "1")),
        content = "",
        sig = "e".repeat(128),
    )

    private companion object {
        const val CARD = 30382
        const val ADDRESSES = 24_000
        const val WORKERS = 8
        const val LEASE = 500L

        /** Past the 30 s a copy sent to a node that is down may still land after. */
        const val NOTICE = 35_000L

        /**
         * How long the gate may take to see that a node left: it asks every 5 s. Until then Vespa answers 200 to the
         * removal of a document whose only copy was on that node, and the document is back when the node is. Moved or
         * not, and by event id as at an address (measured on both: 2,306 of 6,303 removals sent without a gate).
         */
        const val NOTICED_NANOS = 8_000_000_000L

        /** Past the minute Vespa leaves a node's buckets to it (`transition-time`). */
        const val GONE_MILLIS = 80_000L
    }
}

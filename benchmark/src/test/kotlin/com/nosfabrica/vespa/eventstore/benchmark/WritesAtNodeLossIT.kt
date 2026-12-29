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

import com.nosfabrica.vespa.eventstore.engine.client.EngineGateSettings
import com.nosfabrica.vespa.eventstore.engine.client.EngineRefusesWrites
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.minutes

/**
 * With one copy of a document, Vespa answers 200 to its removal while the node that holds it is gone, and the document is
 * back when the node is. A removal this client confirmed must stay done, through a node that is stopped and one that crashes.
 * And a newest-wins put at an address finds nothing there while that node is gone: an older version must not be stored
 * over the newer one it cannot see, which is then lost when the node is back.
 */
@Tag("integration")
class WritesAtNodeLossIT {
    @Test
    fun `a removal stays done and an older version stays out when the node that held the document comes back`() =
        SmallVespa.onSmallVespa { vespa, url, _ ->
            VespaEventIndex(url, gateSettings = EngineGateSettings(memoryHold = null)).use { byId ->
                VespaEventIndex(url, addressKeyed = true, gateSettings = EngineGateSettings(memoryHold = null)).use { byAddress ->
                    withContext(Dispatchers.Default) {
                        withTimeout(8.minutes) {
                            round("stopped", byId, byAddress, leave = { SmallVespa.secondNode(vespa, run = false) }, back = { SmallVespa.secondNode(vespa, run = true) })
                            round("crashed", byId, byAddress, leave = { SmallVespa.crashSecondNode(vespa) }, back = {})
                        }
                    }
                }
            }
        }

    private suspend fun round(
        name: String,
        byId: VespaEventIndex,
        byAddress: VespaEventIndex,
        leave: () -> Unit,
        back: () -> Unit,
    ) {
        byId.gate!!.awaitWrites()
        byAddress.gate!!.awaitWrites()
        // Half stored by event id, half by address, told apart by their kind.
        val docs = (0 until DOCS).map { doc(name, it) }
        byId.putAll(docs.filter { it.kind == NOTE })
        byAddress.putAll(docs.filter { it.kind == CARD })
        val replaced = (0 until DOCS).map { doc(name, it, REPLACED) }
        byAddress.putAll(replaced)
        val stale = ConcurrentHashMap.newKeySet<Int>()
        val offered = AtomicInteger()
        val kept = AtomicInteger()
        val confirmed = ConcurrentHashMap.newKeySet<String>()
        val afterwards = ConcurrentHashMap.newKeySet<String>()
        val refused = AtomicInteger()
        val next = AtomicInteger()
        val gone = AtomicBoolean(false)
        val going = AtomicBoolean(true)
        coroutineScope {
            repeat(WORKERS) {
                launch {
                    while (going.get()) {
                        val doc = docs.getOrNull(next.getAndIncrement()) ?: break
                        val late = gone.get()
                        try {
                            (if (doc.kind == NOTE) byId else byAddress).removeDocs(listOf(doc))
                            confirmed += doc.id
                            if (late) afterwards += doc.id
                        } catch (_: EngineRefusesWrites) {
                            refused.incrementAndGet()
                        } catch (_: java.io.IOException) {
                            refused.incrementAndGet()
                        } catch (_: java.util.concurrent.CompletionException) {
                            refused.incrementAndGet()
                        } catch (_: java.util.concurrent.ExecutionException) {
                            refused.incrementAndGet()
                        } catch (_: ai.vespa.feed.client.FeedException) {
                            refused.incrementAndGet()
                        }
                        // The store asks this before a write; here every removal goes to the engine, held or not.
                        delay(2)
                    }
                }
            }
            repeat(WORKERS) {
                launch {
                    while (going.get()) {
                        // Every address over and over, alone and in batches: an older version of each.
                        val i = offered.getAndIncrement() % DOCS
                        try {
                            if (i % 20 == 0) {
                                val some = (i until i + 20).associateBy { older(replaced[it]).id }
                                byAddress.putAllIfNewer(some.values.map { older(replaced[it]) }).mapTo(stale) { some.getValue(it) }
                            } else if (byAddress.putIfNewer(older(replaced[i]))) {
                                stale += i
                            }
                        } catch (e: Exception) {
                            if (e !is EngineRefusesWrites && e !is java.io.IOException && e !is ai.vespa.feed.client.FeedException) throw e
                            kept.incrementAndGet()
                        }
                        delay(2)
                    }
                }
            }
            launch(Dispatchers.IO) {
                delay(5_000)
                gone.set(true)
                leave()
                delay(6_000)
                going.set(false)
            }
        }
        back()
        delay(15_000)
        byAddress.gate!!.awaitCorpus()
        val held = whole(byAddress, NOTE, CARD)
        println("REMOVED $name: ${confirmed.size} confirmed, ${afterwards.size} of them asked once the node was leaving, ${refused.get()} refused, ${confirmed.count { it in held }} back")
        assertEquals(emptyList(), confirmed.filter { it in held }.take(20), name)
        val newest = whole(byAddress, REPLACED)
        println("STALE $name: ${offered.get()} offered, ${kept.get()} refused, ${stale.size} stored; ${replaced.count { it.id !in newest }} of $DOCS newer versions lost")
        assertEquals(0, replaced.count { it.id !in newest }, "newer versions lost, $name")
        assertEquals(emptySet<Int>(), stale, "older versions stored, $name")
        assertTrue(confirmed.size > 100, "it removes while all is well: ${confirmed.size}")
        assertTrue(refused.get() > 50, "and met a node that was gone: ${refused.get()}")
    }

    /** The ids stored, asked until Vespa has merged what the node came back with and a read of everything is answered. */
    private suspend fun whole(
        index: VespaEventIndex,
        vararg kinds: Int,
    ): Set<String> {
        repeat(60) {
            try {
                return index.search(EventQuery(kinds = kinds.toList(), complete = true)).mapTo(HashSet()) { it.id }
            } catch (e: IllegalArgumentException) {
                println("not whole yet: ${e.message?.take(150)}")
            } catch (e: IllegalStateException) {
                println("not whole yet: ${e.message?.take(150)}")
            }
            delay(2_000)
        }
        error("the store never answered whole again")
    }

    private fun older(doc: EventDoc) = doc.copy(id = SmallVespa.sha256("older ${doc.id}"), createdAt = doc.createdAt - 1)

    private fun doc(
        round: String,
        n: Int,
        kind: Int = if (n % 2 == 0) NOTE else CARD,
    ) = EventDoc(
        id = SmallVespa.sha256("$round $n $kind"),
        pubkey = SmallVespa.sha256("author ${n % 50}"),
        createdAt = 1_700_000_000L + n,
        kind = kind,
        tags = listOf(listOf("d", "$round$n")),
        content = "",
        sig = "e".repeat(128),
    )

    private companion object {
        const val NOTE = 1
        const val CARD = 30382
        const val REPLACED = 30000
        const val DOCS = 12_000
        const val WORKERS = 8
    }
}

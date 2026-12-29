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

import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.awaitCount
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.containerPid
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.onSmallVespa
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.sha256
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.client.VespaReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.utils.EventFactory
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * NO TRUST READ CARRIES AN EVENT'S BODY, on a real Vespa of two content nodes (#257).
 *
 * The heap dump of staging's crash held a 70 MB block of one node's documents, where ~5,300
 * ordinary cards make one of under 3 MB, and its field list names `content`, which an empty body
 * never does: a few cards of that answer had bodies of megabytes. Anyone can publish such a card,
 * or such a provider list (kind 10040), and every process reads every list again after each
 * 10040 write. [EVENTS] of each, [BODY] bytes a body, is more than a [SmallVespa.HEAP] container holds either
 * way: the provider pass, the derive and the batch replacing them all must be served by the
 * container that started.
 *
 * Tagged `integration`; skips without Docker.
 */
@Tag("integration")
class LargeBodyTrustReadsIT {
    @Test
    fun `a rebuild and a replacement of cards and lists with large bodies fit a small query container`() {
        onSmallVespa { vespa, queryUrl, configUrl ->
            // Fed under the store, so nothing is projected until the rebuild asks.
            VespaEventIndex(queryUrl).use { feeder ->
                // One at a time: the bodies are the point, and they must not fill the container on the way in.
                for (n in 0 until EVENTS) feeder.putAll(listOf(list(n), card(n)))
                awaitCount(feeder, EventQuery(kinds = listOf(CARD, LIST)), 2 * EVENTS)
            }
            val serving = containerPid(vespa)
            VespaEventStore.open(url = queryUrl, autoDeploy = false, configUrl = configUrl).use { store ->
                store.rebuildTrust()
                assertEquals(serving, containerPid(vespa), "the rebuild never restarted the query container")
                // Every stored version replaced in one batch: each is read for the projection's reaction.
                // One large body at a time in this JVM too, hence no list of them.
                val newer = (0 until EVENTS).flatMap { listOf(replacing(list(it)), replacing(card(it))) }
                val outcomes = store.batchInsert(newer)
                assertTrue(outcomes.all { it is IEventStore.InsertOutcome.Accepted }, "$outcomes")
            }
            VespaEventIndex(queryUrl).use { index ->
                val left = index.search(EventQuery(kinds = listOf(CARD, LIST), headersOnly = true))
                assertEquals(2 * EVENTS to setOf(AT + 1), left.size to left.mapTo(HashSet()) { it.createdAt }, "every large version replaced")
            }
            VespaReputationIndex(queryUrl).use { reputations ->
                assertEquals(EVENTS, reputations.get(SUBJECT)?.influenceScores?.size, "every service's cell")
            }
            assertEquals(serving, containerPid(vespa), "the query container was never restarted")
        }
    }

    /**
     * The guards of a batch are its authors' stored deletions and vanishes, and one vanish an author
     * is enough to be read by every later batch holding one of their events: tags and dates decide
     * all three verdicts, so none of those reads carries a body either, on the record path, the
     * mixed one, or a single insert's.
     */
    @Test
    fun `batches by authors whose deletions and vanishes have large bodies fit a small query container`() {
        onSmallVespa { vespa, queryUrl, configUrl ->
            VespaEventIndex(queryUrl).use { feeder ->
                for (n in 0 until EVENTS) feeder.putAll(listOf(vanish(n), tombstone(n)))
                awaitCount(feeder, EventQuery(kinds = listOf(DELETION, VANISH)), 2 * EVENTS)
            }
            val serving = containerPid(vespa)
            VespaEventStore.open(url = queryUrl, autoDeploy = false, configUrl = configUrl, relay = RelayUrlNormalizer.normalize(RELAY)).use { store ->
                val byAuthor = (0 until EVENTS).flatMap { listOf(note(it, "before the vanish", AT - 1), note(it, DELETED, AT + 1), note(it, "kept", AT + 2)) }
                val verdicts = store.batchInsert(byAuthor).map { (it as? IEventStore.InsertOutcome.Rejected)?.reason ?: "stored" }
                assertEquals(3, verdicts.take(3).toSet().size, "a vanish, a deletion and neither: ${verdicts.take(3)}")
                assertEquals(verdicts.take(3), verdicts.chunked(3).toSet().single(), "every author's events judged alike")
                assertEquals("stored", verdicts[2])
                assertEquals(serving, containerPid(vespa), "the record path never restarted the query container")

                val deletion = EventFactory.create<Event>(sha256("a deletion"), sha256("someone else"), AT, DELETION, arrayOf(arrayOf("e", sha256("nothing stored"))), "", "e".repeat(128))
                val mixed = store.batchInsert(listOf(deletion) + (0 until EVENTS).map { note(it, "kept too", AT + 3) })
                assertTrue(mixed.all { it is IEventStore.InsertOutcome.Accepted }, "$mixed")
            }
            assertEquals(serving, containerPid(vespa), "the query container was never restarted")
        }
    }

    private fun card(n: Int): EventDoc = event("card $n", service(n), CARD, listOf(listOf("d", SUBJECT), listOf("rank", "${1 + n % 100}")))

    /** One observer's provider list naming [service], so its cards are projected. */
    private fun list(n: Int): EventDoc = event("list $n", sha256("observer $n"), LIST, listOf(listOf("30382:rank", service(n), "wss://scores.test/")))

    /** Author [n]'s request that every relay forget them up to [AT]. */
    private fun vanish(n: Int): EventDoc = event("vanish $n", sha256("author $n"), VANISH, listOf(listOf("relay", "ALL_RELAYS")))

    /** Author [n]'s deletion of the note [note] names [DELETED], dated after it. */
    private fun tombstone(n: Int): EventDoc = event("tombstone $n", sha256("author $n"), DELETION, listOf(listOf("e", sha256("$DELETED $n"))), at = AT + 5)

    private fun note(
        n: Int,
        name: String,
        at: Long,
    ): Event = EventFactory.create(sha256("$name $n"), sha256("author $n"), at, 1, emptyArray(), name, "e".repeat(128))

    /** [old]'s next version, with no body. */
    private fun replacing(old: EventDoc): Event = EventFactory.create(sha256("newer ${old.id}"), old.pubkey, old.createdAt + 1, old.kind, old.tags.map { it.toTypedArray() }.toTypedArray(), "", old.sig)

    private fun event(
        name: String,
        author: String,
        kind: Int,
        tags: List<List<String>>,
        at: Long = AT,
    ): EventDoc {
        // Hex of a running hash: the summary store's compression must not shrink it to nothing.
        val body = buildString(BODY) { while (length < BODY) append(sha256("$name $length")) }
        return EventDoc(id = sha256(name), pubkey = author, createdAt = at, kind = kind, tags = tags, content = body, sig = "e".repeat(128))
    }

    private fun service(n: Int): String = sha256("service $n")

    private companion object {
        const val CARD = 30382
        const val LIST = 10040
        const val DELETION = 5
        const val VANISH = 62
        const val DELETED = "deleted"
        const val RELAY = "ws://localhost:7777"

        const val EVENTS = 150
        const val BODY = 3_000_000
        val SUBJECT = "5b".repeat(32)
        const val AT = 1_700_000_000L
    }
}

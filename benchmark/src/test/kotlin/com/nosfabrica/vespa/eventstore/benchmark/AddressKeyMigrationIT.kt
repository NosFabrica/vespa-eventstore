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
import com.nosfabrica.vespa.eventstore.engine.app.SchemaDeployer
import com.nosfabrica.vespa.eventstore.engine.client.AddressKeyMigration
import com.nosfabrica.vespa.eventstore.engine.client.DocumentKeying
import com.nosfabrica.vespa.eventstore.engine.client.DocumentKeying.Stage
import com.nosfabrica.vespa.eventstore.engine.client.KeyingMarker
import com.nosfabrica.vespa.eventstore.engine.client.PartialAnswer
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.client.VespaReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.security.MessageDigest
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** [AddressKeyMigration] and the default it allows, against a real Vespa: only the engine shows two documents of one event. */
@Tag("integration")
class AddressKeyMigrationIT {
    /** One process: its own index, its own idea of the stage. */
    private class Process(
        url: String,
        adoptsEmpty: Boolean = false,
    ) : AutoCloseable {
        val marker: KeyingMarker
        val keying = DocumentKeying(Stage.EVENT_ID, leaseMillis = LEASE) { writing -> marker.load(writing) }
        val index = VespaEventIndex(url, keying = keying)
        val reputations = VespaReputationIndex(url)

        init {
            marker = KeyingMarker(reputations, index, adoptsEmpty)
        }

        fun migration() = AddressKeyMigration(index, keying, marker, reputations, noticeMillis = 6 * LEASE, settleMillis = 1_000, beatMillis = 1_000)

        override fun close() {
            index.close()
            reputations.close()
        }
    }

    /** [read]'s answer, asked again for a minute while it is refused: Vespa may move or remove what a read has just matched, and refused is not wrong. */
    private suspend fun <T> answered(read: suspend () -> T): T {
        val until = System.nanoTime() + 60_000_000_000L
        while (true) {
            try {
                return read()
            } catch (e: PartialAnswer) {
                if (System.nanoTime() > until) throw e
                delay(200)
            }
        }
    }

    @Test
    fun `a store is moved to address keys while two processes write, delete and read it`() =
        vespa { url ->
            Process(url).use { mover ->
                Process(url).use { other ->
                    val stored = (0 until ADDRESSES).map { version(it, 0) }
                    val notes = (0 until 500).map { note(it) }
                    // Never written while the store is moved, and more than one page: a trust derive reads its cards so.
                    val folded = (0 until 3_000).map { version(ADDRESSES + it, 0, "f$it").copy(kind = LIST) }
                    mover.index.putAll(stored + notes + folded)
                    // A version a second writer left beside the newer one, which the move settles. Not where the load
                    // below deletes: that takes the version it names, and would leave this one.
                    mover.index.putAll((ADDRESSES - 20 until ADDRESSES).map { version(it, -1) })

                    // What the store must hold in the end, by address: each is only ever written by one coroutine.
                    val expected = ConcurrentHashMap<Int, EventDoc>()
                    stored.forEachIndexed { i, doc -> expected[i] = doc }
                    val writing = AtomicBoolean(true)
                    val writes = AtomicInteger()
                    val missing = ConcurrentHashMap<String, Int>()
                    val twice = AtomicInteger()
                    val folds = AtomicInteger()
                    val refusals = AtomicInteger()
                    val moved =
                        withContext(Dispatchers.Default) {
                            coroutineScope {
                                val load =
                                    launch {
                                        for (worker in 0 until WORKERS) {
                                            launch {
                                                val index = if (worker % 2 == 0) mover.index else other.index
                                                val random = Random(worker)
                                                var turn = 0
                                                while (writing.get()) {
                                                    // The last quarter is never written, so a read of it must always answer.
                                                    val i = random.nextInt(ADDRESSES * 3 / 4 / WORKERS) * WORKERS + worker
                                                    val held = expected[i]
                                                    when (turn++ % 4) {
                                                        0, 1 -> {
                                                            val next = version(i, turn)
                                                            if (index.putIfNewer(next)) expected[i] = next
                                                        }

                                                        2 -> {
                                                            // A stale one must lose, whichever id the winner is under.
                                                            if (held != null) assertTrue(!index.putIfNewer(version(i, -2)), "a stale version was stored over address $i")
                                                        }

                                                        else -> {
                                                            if (held != null) {
                                                                index.removeDocs(listOf(held))
                                                                expected.remove(i)
                                                            }
                                                        }
                                                    }
                                                    writes.incrementAndGet()
                                                }
                                            }
                                        }
                                        launch {
                                            while (writing.get()) {
                                                // Refused is an answer here, a wrong one is not: a quarter of the store is read
                                                // whole while all of it is moved, so its documents go away under every ask.
                                                try {
                                                    val met = cardsOf(other.index, LIST)
                                                    if (met.toSet().size != folded.size) missing.merge("visitHeaders", 1, Int::plus)
                                                    if (met.toSet().size != met.size) twice.incrementAndGet()
                                                    folds.incrementAndGet()
                                                } catch (_: PartialAnswer) {
                                                    refusals.incrementAndGet()
                                                } catch (_: IllegalArgumentException) {
                                                    // A match set that moved, or an answer Vespa itself does not call whole.
                                                    refusals.incrementAndGet()
                                                }
                                            }
                                        }
                                        launch {
                                            val random = Random(99)
                                            while (writing.get()) {
                                                val doc = stored[random.nextInt(ADDRESSES * 3 / 4, ADDRESSES)]
                                                if (answered { other.index.get(doc.id) }?.id != doc.id) missing.merge("get", 1, Int::plus)
                                                if (answered { other.index.existingIds(listOf(doc.id)) }.isEmpty()) missing.merge("existingIds", 1, Int::plus)
                                                val page =
                                                    try {
                                                        other.index.search(EventQuery(kinds = listOf(CARD), authors = listOf(doc.pubkey)))
                                                    } catch (_: PartialAnswer) {
                                                        // Its hits were removed as it read them, under every ask: refused, not wrong.
                                                        refusals.incrementAndGet()
                                                        continue
                                                    }
                                                if (page.none { it.id == doc.id }) missing.merge("search", 1, Int::plus)
                                                if (page.distinctBy { it.id }.size != page.size) twice.incrementAndGet()
                                            }
                                        }
                                    }
                                val moved = mover.migration().run()
                                // Still running once every process is at ADDRESS.
                                delay(3 * LEASE)
                                writing.set(false)
                                load.join()
                                moved
                            }
                        }

                    println("moved $moved during ${writes.get()} writes and ${folds.get()} whole reads, ${refusals.get()} refused")
                    assertTrue(moved >= ADDRESSES / 4, "moved $moved")
                    assertTrue(writes.get() > 200, "the writers were running: ${writes.get()}")
                    assertEquals(emptyMap(), missing.toMap(), "an untouched event was always found")
                    assertEquals(0, twice.get(), "and never twice in one answer")
                    for (process in listOf(mover, other)) {
                        assertEquals(Stage.ADDRESS, process.keying.stage)
                        val held = answered { process.index.search(EventQuery(kinds = listOf(CARD))) }
                        assertEquals(expected.values.map { it.id }.sorted(), held.map { it.id }.sorted(), "one version of each address, the one last written")
                    }
                    // By document id: nothing is left under an event id but the notes.
                    val ids = documentIds(url)
                    assertEquals((expected.values + folded).map { it.addressOrNull()!! }.toSet() + notes.map { it.id }, ids.toSet())
                    assertEquals(ids.size, ids.toSet().size)

                    // At rest: replaced in place, removed by id, a note found by its own.
                    val doc = expected.values.first()
                    assertTrue(other.index.supersedesViaPut)
                    assertEquals(doc.id, other.index.get(doc.id)?.id)
                    assertEquals(notes[0].id, other.index.get(notes[0].id)?.id)
                    other.index.remove(doc.id)
                    assertNull(mover.index.get(doc.id))
                    assertEquals(0, mover.migration().run(), "and a second run has nothing to do")
                    assertNull(mover.reputations.get(AddressKeyMigration.CLAIM))

                    // Its marker lost, or never written by a store run with the setting: a new process still does not take
                    // the replaceables for id-keyed, whose new versions would land beside the old.
                    mover.reputations.remove(KeyingMarker.KEY)
                    Process(url).use { late ->
                        val (i, held) = expected.entries.last().toPair()
                        assertEquals(held.id, late.index.get(held.id)?.id)
                        assertEquals(Stage.MOVING, late.keying.stage)
                        val next = held.copy(id = version(i, 9_999).id, createdAt = held.createdAt + 1)
                        assertTrue(late.index.putIfNewer(next))
                        assertNull(mover.index.get(held.id))
                        assertEquals(0, late.migration().run())
                        assertEquals(Stage.ADDRESS, late.marker.read())
                        assertEquals(expected.size - 1 + folded.size + notes.size, documentIds(url).size)
                    }
                }
            }
        }

    @Test
    fun `a move that dies goes on from what is left, and two never run at once`() =
        vespa { url ->
            Process(url).use { a ->
                Process(url).use { b ->
                    val stored = (0 until ADDRESSES).map { version(it, 0) }
                    a.index.putAll(stored)
                    // Dies in its first pass, some of it moved.
                    assertFailsWith<IllegalStateException> { a.migration().run { moved -> if (moved > 0) error("the process died") } }
                    assertEquals(Stage.MOVING, a.marker.read())
                    // What it had copied is stored twice, and stays so until the move is run again.
                    b.keying.refresh(strict = true)
                    assertTrue(documentIds(url).size > ADDRESSES)
                    val ids = stored.map { it.id }.sorted()
                    assertEquals(ids, cardsOf(b.index, CARD).sorted(), "a trust derive's read counts each once")
                    assertEquals(
                        ids,
                        b.index
                            .search(EventQuery(kinds = listOf(CARD), complete = true))
                            .map { it.id }
                            .sorted(),
                    )
                    // Deleted after the dead mover read it and before its copy landed: the copy is all there is of it.
                    val there = documentIds(url).toSet()
                    val pending =
                        (0 until 32).flatMap { slot ->
                            a.reputations
                                .get("document-keying-pending-$slot")
                                ?.influenceScores
                                .orEmpty()
                                .keys
                                .map { it.hex }
                        }
                    val back = stored.first { it.id in pending && it.id in there && it.addressOrNull() in there }
                    deleteDocument(url, back.id)
                    coroutineScope {
                        // Held at its first page until the other has been refused: that takes the other a while to know.
                        val refusedYet = CountDownLatch(1)
                        val first = launch(Dispatchers.IO) { a.migration().run { refusedYet.await() } }
                        while (a.reputations.get(AddressKeyMigration.CLAIM) == null) delay(20)
                        val refused = runCatching { assertFailsWith<IllegalStateException> { b.migration().run() } }.also { refusedYet.countDown() }.getOrThrow()
                        assertTrue("another process" in refused.message.orEmpty(), refused.message)
                        first.join()
                    }
                    delay(2 * LEASE)
                    b.keying.refresh(strict = true)
                    assertEquals(Stage.ADDRESS, b.keying.stage)
                    assertEquals((stored - back).map { it.addressOrNull() }.toSet(), documentIds(url).toSet(), "the deleted one stays deleted, and only that one")
                    // One that waits for a claim while its holder finishes leaves the store finished.
                    a.marker.write(Stage.MOVING)
                    a.reputations.put(ReputationDoc(AddressKeyMigration.CLAIM, emptyMap(), mapOf(ServiceKey("dead") to 1.0)))
                    coroutineScope {
                        val late = async { b.migration().run() }
                        delay(1_000)
                        a.marker.write(Stage.ADDRESS)
                        while (late.isActive) {
                            assertEquals(Stage.ADDRESS, a.marker.read())
                            delay(20)
                        }
                        assertEquals(0, late.await())
                    }
                    assertTrue((0 until 32).all { a.reputations.get("document-keying-pending-$it") == null })
                }
            }
        }

    @Test
    fun `a store that starts empty is address-keyed, one that does not is left as it is`() =
        vespa { url ->
            // Not adopting: what a store written before address keys looks like.
            Process(url).use { old ->
                val profile = version(1, 0)
                old.index.put(profile)
                assertEquals(listOf(profile.id), documentIds(url))
                Process(url, adoptsEmpty = true).use { later ->
                    assertNotNull(later.index.get(profile.id))
                    assertTrue(!later.index.putIfNewer(profile))
                    assertEquals(Stage.EVENT_ID, later.keying.stage)
                    assertNull(later.marker.read())
                    later.index.remove(profile.id)
                }
                Process(url, adoptsEmpty = true).use { fresh ->
                    // The second is a `d` tag longer than a document id may be.
                    val odd = listOf("a/../b ?", "x".repeat(70_000), "plain").map { version(1, 0, it) }
                    odd.forEach { assertTrue(fresh.index.putIfNewer(it)) }
                    assertEquals(Stage.ADDRESS, fresh.marker.read())
                    val newer = listOf("a/../b ?", "x".repeat(70_000), "plain").map { version(1, 1, it) }
                    assertEquals(newer.map { it.id }.toSet(), fresh.index.putAllIfNewer(newer))
                    assertEquals(
                        newer.map { it.id }.toSet(),
                        fresh.index
                            .search(EventQuery(kinds = listOf(CARD)))
                            .map { it.id }
                            .toSet(),
                    )
                    fresh.index.removeDocs(odd)
                    assertEquals(3, documentIds(url).size, "removing what was replaced leaves what replaced it")
                    fresh.index.removeDocs(newer)
                    assertEquals(emptyList(), documentIds(url))
                    // The process that was here before sees it too.
                    delay(2 * LEASE)
                    assertTrue(old.index.putIfNewer(profile))
                    assertEquals(listOf(profile.addressOrNull()), documentIds(url))
                }
            }
            // And through the front door, whose processes rebuild the trust view over the same `reputation` type.
            VespaEventStore.open(url, autoDeploy = false).use { store ->
                store.rebuildTrust()
                assertEquals(0, store.migrateToAddressKeys())
            }
        }

    /** Every event id of [kind], as a trust derive reads its cards. */
    private suspend fun cardsOf(
        index: VespaEventIndex,
        kind: Int,
    ): List<String> = buildList { index.visitHeaders(EventQuery(kinds = listOf(kind))) { page -> page.mapTo(this) { it.id } } }

    private fun deleteDocument(
        url: String,
        id: String,
    ) = with(
        java.net
            .URI("$url/document/v1/event/event/docid/$id")
            .toURL()
            .openConnection() as java.net.HttpURLConnection,
    ) {
        requestMethod = "DELETE"
        assertEquals(200, responseCode)
    }

    private fun version(
        address: Int,
        n: Int,
        d: String = "s$address",
    ) = EventDoc(
        id = hex(address * 1_000_003L + d.hashCode().toLong().and(0xffff) * 7_000_000_000L, n),
        pubkey = (address % 50 + 1).toString(16).padStart(64, 'a'),
        createdAt = 1_700_000_000L + n,
        kind = CARD,
        tags = listOf(listOf("d", d), listOf("rank", "$n")),
        content = "",
        sig = "e".repeat(128),
    )

    private fun note(n: Int) = EventDoc(id = hex(n.toLong(), 0xffff), pubkey = "f".repeat(64), createdAt = 1_700_000_000L + n, kind = 1, tags = emptyList(), content = "note $n", sig = "e".repeat(128))

    /** Hashes, as real ids are: Vespa matches one by its first and last 64 bits. */
    private fun hex(
        a: Long,
        b: Int,
    ) = MessageDigest.getInstance("SHA-256").digest("$a:$b".encodeToByteArray()).joinToString("") { "%02x".format(it) }

    private fun vespa(test: suspend (url: String) -> Unit) {
        assumeTrue(runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false), "Docker not available")
        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(8080, 19071)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(19071).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val url = "http://${vespa.host}:${vespa.getMappedPort(8080)}"
                SchemaDeployer("http://${vespa.host}:${vespa.getMappedPort(19071)}").deployIfAbsent(url)
                runBlocking { test(url) }
            }
    }

    internal companion object {
        /** The document ids stored, off a visit of the document API. */
        fun documentIds(url: String): List<String> {
            val out = ArrayList<String>()
            var continuation: String? = null
            do {
                val body =
                    java.net
                        .URI("$url/document/v1/event/event/docid?fieldSet=event:id&wantedDocumentCount=1024" + (continuation?.let { "&continuation=$it" } ?: ""))
                        .toURL()
                        .readText()
                Regex("\"id\":\"id:event:event::([^\"]+)\"").findAll(body).mapTo(out) { it.groupValues[1] }
                continuation = Regex("\"continuation\":\"([^\"]+)\"").find(body)?.groupValues?.get(1)
            } while (continuation != null)
            return out
        }

        private const val CARD = 30382
        private const val LIST = 30000
        private const val ADDRESSES = 8_000
        private const val WORKERS = 8
        private const val LEASE = 500L
    }
}

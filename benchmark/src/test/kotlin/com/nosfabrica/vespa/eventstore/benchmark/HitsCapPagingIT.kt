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

import com.nosfabrica.vespa.eventstore.engine.app.SchemaDeployer
import com.nosfabrica.vespa.eventstore.engine.app.VespaApp
import com.nosfabrica.vespa.eventstore.engine.client.ClientTuning
import com.nosfabrica.vespa.eventstore.engine.client.PartialAnswer
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.metrics.DegradedReads
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.int
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.security.MessageDigest
import java.time.Duration
import java.util.zip.ZipEntry
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertTrue
import kotlin.test.fail

/**
 * A LIMIT-LESS READ PAST A DEPLOYED HITS CAP, ON A REAL VESPA OF TWO CONTENT NODES (#245).
 *
 * Staging caps the query profile's `maxHits` at 100,000 (the multi-node survival move) and
 * sets `VESPA_UNBOUNDED_HITS` to match. A `complete` read past it (the trust drain's derive
 * fetch: 145,562 cards for one chunk) was refused on every retry, and a read that was not
 * `complete` was served the cap's worth with nothing said. This deploys the bundled package
 * with `maxHits` at [CAP] and a second content node, which is the dispatch path a request's
 * `hits` sizes (one node does not), and pins on the engine itself:
 * - the cap is live: a request past it is refused 400, and the answers come from two nodes;
 * - the derive's `complete` read is served whole, in NIP-01 order, through a second of [TIED]
 *   cards that the walk must split by id prefix, both asked at the cap and sized under it;
 * - a plain limit-less read is served whole on both front doors and when it takes a partial
 *   answer (the provider pass read while a node is down);
 * - a searching limit-less read, which cannot be paged in its order, is served the cap and
 *   booked as cut ([PartialAnswer.HITS_CAP]).
 *
 * The mock models the cap's two halves (`hitsCap`, `refuseHitsAbove`); this is the proof the
 * engine behaves as modelled. Tagged `integration`; skips without Docker.
 */
@Tag("integration")
class HitsCapPagingIT {
    @Test
    fun `limit-less reads past a deployed hits cap are paged on two content nodes, or booked as cut`() {
        assumeTrue(dockerAvailable(), "Docker not available — skipping the hits-cap paging IT")

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val queryUrl = "http://${vespa.host}:${vespa.getMappedPort(QUERY_PORT)}"
                SchemaDeployer("http://${vespa.host}:${vespa.getMappedPort(CONFIG_PORT)}").deployIfAbsent(queryUrl, cappedTwoNodePackage())

                // THE CAP IS LIVE, AND THE ANSWERS ARE TWO NODES'. Asked past the cap, Vespa refuses.
                val http = HttpClient.newHttpClient()

                fun get(params: String): HttpResponse<String> = http.send(HttpRequest.newBuilder(URI.create("$queryUrl/search/?$params")).GET().build(), HttpResponse.BodyHandlers.ofString())
                val yql = "yql=" + URLEncoder.encode("select * from event where true", Charsets.UTF_8)
                assertEquals(400, get("$yql&hits=${CAP + 1}").statusCode(), "a request past the deployed cap is refused")

                runBlocking {
                    val cards = cards()
                    val notes = notes()
                    VespaEventIndex(queryUrl).use { feeder ->
                        (cards + notes).chunked(200).forEach { feeder.putAll(it) }
                        awaitCount(feeder, EventQuery(kinds = listOf(CARD)), cards.size)
                        awaitCount(feeder, EventQuery(kinds = listOf(1), authors = listOf(AUTHOR)), notes.size)
                    }
                    val nodes =
                        Json
                            .parseToJsonElement(get("$yql&hits=0").body())
                            .jsonObject["root"]!!
                            .jsonObject["coverage"]!!
                            .jsonObject["nodes"]!!
                            .jsonPrimitive.int
                    assertEquals(2, nodes, "two content nodes answer")

                    val nip01 = compareByDescending<EventDoc> { it.createdAt }.thenBy { it.id }
                    val derive = EventQuery(kinds = listOf(CARD), tags = mapOf("d" to listOf(SUBJECT, OTHER)), notExpiredAt = 1_900_000_000L, complete = true)
                    val builds =
                        mapOf(
                            "asked at the cap" to VespaEventIndex(queryUrl, tuning = ClientTuning(unboundedHits = CAP)),
                            "sized under it" to VespaEventIndex(queryUrl, tuning = ClientTuning(unboundedHits = CAP), directHitsMax = 20, firstAskHits = 5),
                        )
                    try {
                        for ((name, index) in builds) {
                            IngestStats.reset()
                            assertEquals(cards.sortedWith(nip01).map { it.id }, index.search(derive).map { it.id }, "$name: the derive's whole card set, in NIP-01 order")
                            val stages = IngestStats.snapshot()
                            assertNotNull(stages["search.complete.paged"], "$name: read in pages")
                            assertNotNull(stages["walk.ties.dense"], "$name: through a second too dense for one page")
                        }

                        val index = builds.getValue("asked at the cap")
                        val plain = EventQuery(kinds = listOf(1), authors = listOf(AUTHOR))
                        val expected = notes.sortedWith(nip01).map { it.id }
                        DegradedReads.reset()
                        assertEquals(expected, index.search(plain).map { it.id }, "search: every note")
                        assertEquals(expected, index.rawSearch(plain).map { it.id }, "rawSearch: every note")
                        assertEquals(expected, index.search(plain.copy(acceptsPartial = true)).map { it.id }, "a read taking a partial answer: every note")
                        assertTrue(DegradedReads.snapshot().none { PartialAnswer.HITS_CAP in it.flags }, "nothing paged is booked as cut: ${DegradedReads.line()}")

                        val searching = plain.copy(search = "pizza")
                        assertEquals(CAP, index.search(searching).size, "a searching read is served the cap")
                        val row = DegradedReads.snapshot().singleOrNull { PartialAnswer.HITS_CAP in it.flags } ?: fail("the cut is booked: ${DegradedReads.line()}")
                        assertEquals(notes.size.toLong(), row.lastDocuments, "with the matches counted")
                        assertFalse(row.refused)
                    } finally {
                        builds.values.forEach { it.close() }
                        DegradedReads.reset()
                        IngestStats.reset()
                    }
                }
            }
    }

    /**
     * [TIED] cards about [SUBJECT] on one second, each from its own service as a provider's run
     * is, [AROUND] more on later seconds, and [AROUND] about [OTHER]: one derive chunk holding
     * well past [CAP]. Ids are hashes, so the walk's id-prefix split has digits to spread over.
     */
    private fun cards(): List<EventDoc> =
        (0 until TIED + 2 * AROUND).map { n ->
            val about = if (n < TIED + AROUND) SUBJECT else OTHER
            val at = if (n < TIED) DENSE_AT else DENSE_AT + 1 + n % 23
            EventDoc(
                id = sha256("card $n"),
                pubkey = n.toString(16).padStart(64, '7'),
                createdAt = at,
                kind = CARD,
                tags = listOf(listOf("d", about), listOf("rank", "${n % 100}")),
                content = "",
                sig = "e".repeat(128),
            )
        }

    /** One author's notes, every one searchable by "pizza": past [CAP], over 40 seconds. */
    private fun notes(): List<EventDoc> =
        (0 until NOTES).map { n ->
            EventDoc(
                id = sha256("note $n"),
                pubkey = AUTHOR,
                createdAt = DENSE_AT + n % 40,
                kind = 1,
                tags = emptyList(),
                content = "pizza night $n",
                sig = "e".repeat(128),
                search = SearchFields(text = "pizza night $n"),
            )
        }

    /**
     * The bundled package with the query profile's `maxHits` at [CAP] and a second content node
     * on the same host, so dispatch interleaves over two (`InterleavedSearchInvoker`).
     */
    private fun cappedTwoNodePackage(): ByteArray {
        val out = ByteArrayOutputStream()
        var profiled = false
        var noded = false
        ZipOutputStream(out).use { zout ->
            ZipInputStream(ByteArrayInputStream(VespaApp.zipBytes(null))).use { zin ->
                while (true) {
                    val entry = zin.nextEntry ?: break
                    var bytes = zin.readBytes()
                    if (entry.name == "search/query-profiles/default.xml") {
                        val text = bytes.decodeToString()
                        val capped = text.replace("<field name=\"maxHits\">2147483647</field>", "<field name=\"maxHits\">$CAP</field>")
                        check(capped != text) { "the bundled profile no longer sets maxHits as this test expects" }
                        bytes = capped.encodeToByteArray()
                        profiled = true
                    }
                    if (entry.name == "services.xml") {
                        val text = bytes.decodeToString()
                        // The content cluster's one node, however the package writer serialized it.
                        val node =
                            CONTENT_NODE.find(text)
                                ?: error("the bundled services.xml names no content node as this test expects: ${Regex("<node[^>]*>").findAll(text).map { it.value }.toList()}")
                        bytes = text.replaceRange(node.range, "${node.value}<node distribution-key=\"1\" hostalias=\"node1\"/>").encodeToByteArray()
                        noded = true
                    }
                    zout.putNextEntry(ZipEntry(entry.name))
                    zout.write(bytes)
                    zout.closeEntry()
                }
            }
        }
        check(profiled && noded) { "the bundled package lacks the profile or services.xml" }
        return out.toByteArray()
    }

    private fun sha256(s: String): String = MessageDigest.getInstance("SHA-256").digest(s.toByteArray()).joinToString("") { "%02x".format(it) }

    private suspend fun awaitCount(
        index: VespaEventIndex,
        query: EventQuery,
        expected: Int,
    ) {
        repeat(240) {
            if (index.count(query) >= expected) return
            delay(500)
        }
        error("corpus never became searchable ($expected docs for $query)")
    }

    private companion object {
        /** A `<node>` carrying `distribution-key="0"`, in either attribute order, self-closed. */
        val CONTENT_NODE = Regex("""<node\s+(?=[^>]*distribution-key="0")[^>]*/>""")

        const val QUERY_PORT = 8080
        const val CONFIG_PORT = 19071
        const val CAP = 50
        const val CARD = 30382
        const val TIED = 120
        const val AROUND = 40
        const val NOTES = 130
        const val DENSE_AT = 1_793_074_186L
        const val SUBJECT = "e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1e1"
        const val OTHER = "e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2e2"
        const val AUTHOR = "a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3a3"

        fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)
    }
}

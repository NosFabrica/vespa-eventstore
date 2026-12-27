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
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.security.MessageDigest
import java.time.Duration
import java.util.zip.ZipEntry
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull

/**
 * A WALK THE ENGINE CUTS SERVES THE IDS OF ONE IT DOES NOT, ON A REAL VESPA OF TWO CONTENT NODES
 * (#253).
 *
 * The id walk's wide pages bound what each node sorts, and the walk discards a page the engine cut.
 * What only the engine can say is whether it cuts at all under the parameters the client sends
 * (`ranking.matchPhase.maxHits` on a profile that declares no match phase, for a query sorted on
 * `created_at`), and whether it flags every answer it cut. Two nodes, because the client strips a
 * recency read's depth past one, and an id walk's must survive that.
 */
@Tag("integration")
class CutWalkIT {
    @Test
    fun `a walk the engine cuts serves the ids of one it does not`() {
        assumeTrue(dockerAvailable(), "requires a Docker daemon with Linux containers")

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val queryUrl = "http://${vespa.host}:${vespa.getMappedPort(QUERY_PORT)}"
                SchemaDeployer("http://${vespa.host}:${vespa.getMappedPort(CONFIG_PORT)}").deployIfAbsent(queryUrl, twoNodePackage())

                runBlocking {
                    val corpus = corpus()
                    VespaEventIndex(queryUrl).use { feeder ->
                        corpus.chunked(500).forEach { feeder.putAll(it) }
                        awaitCount(feeder, corpus.size)
                    }
                    val expected = corpus.sortedWith(compareByDescending<EventDoc> { it.createdAt }.thenBy { it.id }).map { it.id }
                    try {
                        for (limit in listOf(null, PAGE, 5 * PAGE + 7)) {
                            val q = EventQuery(kinds = listOf(1), limit = limit)
                            val want = limit?.let(expected::take) ?: expected
                            assertEquals(want, walk(queryUrl, q, sortMaxHits = Int.MAX_VALUE), "limit $limit, never cut")
                            assertNull(IngestStats.snapshot()["walk.open.cut"], "limit $limit: the control must not have been cut")
                            assertEquals(want, walk(queryUrl, q, sortMaxHits = DEPTH), "limit $limit, cut")
                            val stages = IngestStats.snapshot()
                            assertNotNull(stages["walk.open.cut"], "limit $limit: real Vespa must have cut the open page; stages: ${stages.keys.sorted()}")
                            assertNull(stages["walk.cut.unsplittable"], "limit $limit: every cut cleared by narrowing")
                            assertNull(stages["walk.scan"], "limit $limit: no scan")
                        }
                    } finally {
                        IngestStats.reset()
                    }
                }
            }
    }

    private suspend fun walk(
        queryUrl: String,
        q: EventQuery,
        sortMaxHits: Int,
    ): List<String> {
        IngestStats.reset()
        val ids = ArrayList<String>()
        VespaEventIndex(queryUrl, idPageSize = PAGE, walkSortMaxHits = sortMaxHits).use { index ->
            index.visitIds(q) { page ->
                ids += page.map { it.id }
                true
            }
        }
        return ids
    }

    /**
     * Two runs of notes a year apart, the older one dense: past the five [DEPTH]s a node sorts
     * before it cuts, with three notes on every tenth second so pages end inside ties.
     */
    private fun corpus(): List<EventDoc> =
        (0 until NOTES).map { n ->
            val at = if (n < RECENT) NEWEST - 60L * n else NEWEST - YEAR - 10L * (n / 3)
            EventDoc(id = sha256("note $n"), pubkey = AUTHOR, createdAt = at, kind = 1, tags = emptyList(), content = "note $n", sig = "e".repeat(128))
        }

    /** The bundled package with a second content node on the same host. */
    private fun twoNodePackage(): ByteArray {
        val out = ByteArrayOutputStream()
        var noded = false
        ZipOutputStream(out).use { zout ->
            ZipInputStream(ByteArrayInputStream(VespaApp.zipBytes(null))).use { zin ->
                while (true) {
                    val entry = zin.nextEntry ?: break
                    var bytes = zin.readBytes()
                    if (entry.name == "services.xml") {
                        val text = bytes.decodeToString()
                        val node = CONTENT_NODE.find(text) ?: error("the bundled services.xml names no content node as this test expects")
                        bytes = text.replaceRange(node.range, "${node.value}<node distribution-key=\"1\" hostalias=\"node1\"/>").encodeToByteArray()
                        noded = true
                    }
                    zout.putNextEntry(ZipEntry(entry.name))
                    zout.write(bytes)
                    zout.closeEntry()
                }
            }
        }
        check(noded) { "the bundled package lacks services.xml" }
        return out.toByteArray()
    }

    private fun sha256(s: String): String = MessageDigest.getInstance("SHA-256").digest(s.toByteArray()).joinToString("") { "%02x".format(it) }

    private suspend fun awaitCount(
        index: VespaEventIndex,
        expected: Int,
    ) {
        repeat(240) {
            if (index.count(EventQuery(kinds = listOf(1))) >= expected) return
            delay(500)
        }
        error("corpus never became searchable ($expected docs)")
    }

    private companion object {
        /** A `<node>` carrying `distribution-key="0"`, in either attribute order, self-closed. */
        val CONTENT_NODE = Regex("""<node\s+(?=[^>]*distribution-key="0")[^>]*/>""")

        const val QUERY_PORT = 8080
        const val CONFIG_PORT = 19071
        const val PAGE = 100
        const val DEPTH = 200
        const val NOTES = 12_000
        const val RECENT = 20
        const val NEWEST = 1_790_000_000L
        const val YEAR = 365 * 86_400L
        const val AUTHOR = "a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4a4"

        fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)
    }
}

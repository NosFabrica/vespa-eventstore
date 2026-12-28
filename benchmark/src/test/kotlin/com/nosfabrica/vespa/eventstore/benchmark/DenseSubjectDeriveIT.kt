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
import com.nosfabrica.vespa.eventstore.engine.app.VespaApp
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.client.VespaReputationIndex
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

/**
 * DENSE SUBJECTS DO NOT KILL THE QUERY CONTAINER (#257), on a real Vespa of two content nodes.
 *
 * On staging (2026-12-28) two derive chunks of 50 subjects matched 36,870 and 35,247 cards; read
 * whole, they filled the query container's 3 GB heap, it died, and the drain asked again after
 * every restart. This is that shape scaled to a [HEAP] container: [SUBJECTS] subjects in the four
 * chunks a derive keeps in flight, [SERVICES] cards each, every card carrying a [PADDING]-byte
 * tag, so the padding is in what the derive DOES read and only the paging can bound it.
 * `rebuildTrust` must land every cell with the container that started still serving.
 *
 * Tagged `integration`; skips without Docker.
 */
@Tag("integration")
class DenseSubjectDeriveIT {
    @Test
    fun `a rebuild over dense subjects fits a small query container`() {
        assumeTrue(dockerAvailable(), "Docker not available — skipping the dense-subject derive IT")

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val queryUrl = "http://${vespa.host}:${vespa.getMappedPort(QUERY_PORT)}"
                val configUrl = "http://${vespa.host}:${vespa.getMappedPort(CONFIG_PORT)}"
                SchemaDeployer(configUrl).deployIfAbsent(queryUrl, smallTwoNodePackage())
                runBlocking {
                    // Fed under the store, so nothing is projected until the rebuild asks.
                    VespaEventIndex(queryUrl).use { feeder ->
                        feeder.putAll((0 until SERVICES).map(::list))
                        (0 until SUBJECTS).chunked(5).forEach { some -> feeder.putAll(some.flatMap { s -> (0 until SERVICES).map { card(it, s) } }) }
                        awaitCount(feeder, EventQuery(kinds = listOf(CARD)), SUBJECTS * SERVICES)
                    }
                    val serving = containerPid(vespa)
                    VespaEventStore.open(url = queryUrl, autoDeploy = false, configUrl = configUrl).use { store ->
                        IngestStats.reset()
                        val t0 = System.nanoTime()
                        store.rebuildTrust()
                        println("dense-derive-it: rebuilt ${SUBJECTS * SERVICES} cards in ${(System.nanoTime() - t0) / 1_000_000}ms")
                    }
                    assertNotNull(IngestStats.snapshot()["search.headers.paged"], "the chunks were denser than a page")
                    VespaReputationIndex(queryUrl).use { reputations ->
                        for (s in 0 until SUBJECTS) assertEquals(SERVICES, reputations.get(subject(s))?.influenceScores?.size, "subject $s has every service's cell")
                    }
                    assertEquals(serving, containerPid(vespa), "the query container was never restarted")
                }
            }
    }

    /** The query container's pid as Vespa's sentinel has it: a new one is a restart. */
    private fun containerPid(vespa: GenericContainer<*>): String {
        val listing = vespa.execInContainer("/opt/vespa/bin/vespa-sentinel-cmd", "list").stdout
        return Regex("""^container state=RUNNING .*?pid=(\d+)""", RegexOption.MULTILINE).find(listing)?.groupValues?.get(1) ?: error("no running query container:\n$listing")
    }

    private fun card(
        service: Int,
        about: Int,
    ): EventDoc {
        val id = sha256("card $service $about")
        // Hex of a running hash: the summary store's compression must not shrink it to nothing.
        val padding = buildString { while (length < PADDING) append(sha256("$id $length")) }
        return EventDoc(
            id = id,
            pubkey = service(service),
            createdAt = AT + service,
            kind = CARD,
            tags = listOf(listOf("d", subject(about)), listOf("rank", "${1 + service % 100}"), listOf("padding", padding)),
            content = "",
            sig = "e".repeat(128),
        )
    }

    /** One observer's provider list naming [service], so its cards are projected. */
    private fun list(service: Int): EventDoc =
        EventDoc(
            id = sha256("list $service"),
            pubkey = sha256("observer $service"),
            createdAt = AT,
            kind = LIST,
            tags = listOf(listOf("30382:rank", service(service), "wss://scores.test/")),
            content = "",
            sig = "e".repeat(128),
        )

    private fun service(n: Int): String = sha256("service $n")

    private fun subject(n: Int): String = sha256("subject $n")

    /** The bundled package with the query container's heap at [HEAP] and a second content node, the dispatch path production has. */
    private fun smallTwoNodePackage(): ByteArray {
        val out = ByteArrayOutputStream()
        ZipOutputStream(out).use { zout ->
            ZipInputStream(ByteArrayInputStream(VespaApp.zipBytes(null))).use { zin ->
                while (true) {
                    val entry = zin.nextEntry ?: break
                    var bytes = zin.readBytes()
                    if (entry.name == "services.xml") {
                        val text = bytes.decodeToString()
                        val node = CONTENT_NODE.find(text) ?: error("the bundled services.xml names no content node as this test expects")
                        val two = text.replaceRange(node.range, "${node.value}<node distribution-key=\"1\" hostalias=\"node1\"/>")
                        val small = two.replace("-XX:MaxDirectMemorySize=512m", "-Xms$HEAP -Xmx$HEAP -XX:MaxDirectMemorySize=512m")
                        check(small != two) { "the bundled services.xml no longer sets the JVM options this test expects" }
                        bytes = small.encodeToByteArray()
                    }
                    zout.putNextEntry(ZipEntry(entry.name))
                    zout.write(bytes)
                    zout.closeEntry()
                }
            }
        }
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
        const val HEAP = "512m"
        const val CARD = 30382
        const val LIST = 10040

        /** Four of the derive's 50-subject chunks: what it keeps in flight. */
        const val SUBJECTS = 200
        const val SERVICES = 200
        const val PADDING = 8_000
        const val AT = 1_700_000_000L

        fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)
    }
}

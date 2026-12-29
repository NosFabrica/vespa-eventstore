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
import com.nosfabrica.vespa.eventstore.engine.client.RecencyStrategy
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.io.ByteArrayOutputStream
import java.time.Duration
import java.util.zip.ZipEntry
import java.util.zip.ZipInputStream
import java.util.zip.ZipOutputStream
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals

/**
 * The feed of an author who holds much of the corpus and went quiet. Vespa's match phase keeps the
 * newest documents of the whole corpus, none of them this author's, and fills the page from the
 * sample it matched before the cut: a full page of old notes from one healthy node, which the client
 * used to trust. Only a real Vespa cuts this way, so only one can show the page is right.
 */
@Tag("integration")
class QuietAuthorFeedIT {
    @Test
    fun `a quiet author's feed is their newest notes`() {
        assumeTrue(runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false), "requires a Docker daemon with Linux containers")
        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(8080, 19071)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(19071).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val url = "http://${vespa.host}:${vespa.getMappedPort(8080)}"
                val deployer = SchemaDeployer("http://${vespa.host}:${vespa.getMappedPort(19071)}")
                deployer.deployIfAbsent(url, zip = VespaApp.zipBytes(null))
                val quiet = notes(QUIET, 20_000, NOW - 3 * DAY)
                val feed = quiet.sortedWith(compareByDescending<EventDoc> { it.createdAt }.thenBy { it.id }).map { it.id }
                runBlocking {
                    VespaEventIndex(url).use { it.putAll((quiet + notes(BUSY, 20_000, NOW)).shuffled(Random(3))) }
                    val wrong = ArrayList<String>()

                    suspend fun read(
                        deployment: String,
                        limits: List<Int>,
                        tuning: ClientTuning,
                    ) {
                        for (strategy in listOf(RecencyStrategy.SPECULATIVE, RecencyStrategy.MATCH_PHASE)) {
                            VespaEventIndex(url, recencyStrategy = strategy, tuning = tuning).use { index ->
                                // Twice: the first read of a shape learns what the second one plans from.
                                for (limit in List(2) { limits }.flatten()) {
                                    val got = runCatching { index.search(EventQuery(authors = listOf(QUIET), kinds = listOf(1), limit = limit)).map { it.id } }
                                    val rows = got.getOrNull()
                                    if (rows != feed.take(limit)) wrong += "$deployment, $strategy, limit $limit: ${rows?.let { "${(it - feed.take(limit).toSet()).size} rows wrong" } ?: got.exceptionOrNull()}"
                                }
                            }
                        }
                    }
                    read("as shipped", listOf(1, 5, 20, 100, 500), ClientTuning())
                    // A deployment that caps what a request may ask for: Vespa then cuts the exact
                    // read's sort too, once its span holds more than the cap can.
                    deployer.awaitConverged(SchemaDeployer.generationOf(deployer.deploy(capped(VespaApp.zipBytes(null)))))
                    read("capped", listOf(1, 5, 20, 100), ClientTuning(unboundedHits = CAP))
                    assertEquals(emptyList(), wrong)
                }
            }
    }

    /** The package with its query profile capped at [CAP] hits. */
    private fun capped(zip: ByteArray): ByteArray {
        val out = ByteArrayOutputStream()
        ZipOutputStream(out).use { to ->
            ZipInputStream(zip.inputStream()).use { from ->
                for (entry in generateSequence { from.nextEntry }) {
                    to.putNextEntry(ZipEntry(entry.name))
                    val bytes = from.readBytes()
                    to.write(if (entry.name.endsWith("query-profiles/default.xml")) bytes.decodeToString().replace("${Int.MAX_VALUE}", "$CAP").encodeToByteArray() else bytes)
                }
            }
        }
        return out.toByteArray()
    }

    private fun notes(
        author: String,
        n: Int,
        newest: Long,
    ): List<EventDoc> {
        val random = Random(author.hashCode())
        return List(n) {
            EventDoc(id = random.nextBytes(32).joinToString("") { b -> "%02x".format(b) }, pubkey = author, createdAt = newest - random.nextLong(30 * DAY), kind = 1, tags = emptyList(), content = "note $it", sig = "e".repeat(128))
        }
    }

    private companion object {
        const val DAY = 86_400L
        const val CAP = 300
        val NOW = System.currentTimeMillis() / 1000
        val QUIET = "a1".repeat(32)
        val BUSY = "b2".repeat(32)
    }
}

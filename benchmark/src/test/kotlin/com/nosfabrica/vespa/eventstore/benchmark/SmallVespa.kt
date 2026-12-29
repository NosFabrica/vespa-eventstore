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
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assumptions.assumeTrue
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

/**
 * A real Vespa whose query container has a third of the shipped heap, for the tests of what fills
 * it. That container exits when its heap is full, so a changed [containerPid] is the crash.
 */
internal object SmallVespa {
    /** [block] on a fresh two-node Vespa whose query container has a [heap] heap, holding [redundancy] copies of a document. */
    fun onSmallVespa(
        heap: String = HEAP,
        redundancy: Int = 1,
        block: suspend (vespa: GenericContainer<*>, queryUrl: String, configUrl: String) -> Unit,
    ) {
        assumeTrue(dockerAvailable(), "Docker not available — skipping")

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val queryUrl = "http://${vespa.host}:${vespa.getMappedPort(QUERY_PORT)}"
                val configUrl = "http://${vespa.host}:${vespa.getMappedPort(CONFIG_PORT)}"
                SchemaDeployer(configUrl).deployIfAbsent(queryUrl, smallTwoNodePackage(heap, redundancy))
                runBlocking {
                    block(vespa, queryUrl, configUrl)
                }
            }
    }

    /** The query container's pid as Vespa's sentinel has it: a new one is a restart. */
    fun containerPid(vespa: GenericContainer<*>): String {
        val listing = vespa.execInContainer("/opt/vespa/bin/vespa-sentinel-cmd", "list").stdout
        return Regex("""^container state=RUNNING .*?pid=(\d+)""", RegexOption.MULTILINE).find(listing)?.groupValues?.get(1) ?: error("no running query container:\n$listing")
    }

    /** The second content node, as the sentinel names it. */
    const val SECOND_NODE = "searchnode2"

    /** Kills [SECOND_NODE] as a crash would; the sentinel starts it again. */
    fun crashSecondNode(vespa: GenericContainer<*>) {
        val listing = vespa.execInContainer("/opt/vespa/bin/vespa-sentinel-cmd", "list").stdout
        val pid = Regex("""^$SECOND_NODE state=RUNNING .*?pid=(\d+)""", RegexOption.MULTILINE).find(listing)?.groupValues?.get(1) ?: error("no running second content node:\n$listing")
        check(vespa.execInContainer("kill", "-9", pid).exitCode == 0) { "could not kill $pid" }
    }

    /** Stops [SECOND_NODE], or starts it again. */
    fun secondNode(
        vespa: GenericContainer<*>,
        run: Boolean,
    ) = check(vespa.execInContainer("/opt/vespa/bin/vespa-sentinel-cmd", if (run) "start" else "stop", SECOND_NODE).exitCode == 0) { "the sentinel did not take the order" }

    /** The bundled package with the query container's heap at [heap] and a second content node, the dispatch path production has. */
    private fun smallTwoNodePackage(
        heap: String,
        redundancy: Int,
    ): ByteArray {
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
                        val small = two.replace("-XX:MaxDirectMemorySize=512m", "-Xms$heap -Xmx$heap -XX:MaxDirectMemorySize=512m")
                        check(small != two) { "the bundled services.xml no longer sets the JVM options this test expects" }
                        check(REDUNDANCY in small) { "the bundled services.xml no longer keeps one copy" }
                        bytes = small.replace(REDUNDANCY, "<redundancy>$redundancy</redundancy>").encodeToByteArray()
                    }
                    zout.putNextEntry(ZipEntry(entry.name))
                    zout.write(bytes)
                    zout.closeEntry()
                }
            }
        }
        return out.toByteArray()
    }

    fun sha256(s: String): String = MessageDigest.getInstance("SHA-256").digest(s.toByteArray()).joinToString("") { "%02x".format(it) }

    suspend fun awaitCount(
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

    /** A `<node>` carrying `distribution-key="0"`, in either attribute order, self-closed. */
    private val CONTENT_NODE = Regex("""<node\s+(?=[^>]*distribution-key="0")[^>]*/>""")

    private const val REDUNDANCY = "<redundancy>1</redundancy>"
    private const val QUERY_PORT = 8080
    private const val CONFIG_PORT = 19071
    const val HEAP = "512m"

    private fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)
}

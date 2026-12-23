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

import com.nosfabrica.vespa.eventstore.ErasedEvent
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.core.Event
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.time.Duration
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * `eraseAuthor` against a REAL Vespa: its walk pages an author bigger than one engine page while
 * removing what it walked, and its attribute-only reads must name every event's kind and stamp.
 *
 * Tagged `integration`, excluded from the default `:benchmark:test`; run with
 * `-Pintegration` where Docker is available. Skips cleanly without a daemon.
 */
@Tag("integration")
class EraseAuthorIT {
    @Test
    fun `an author bigger than one page is erased whole and named whole`() {
        assumeTrue(runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false), "Docker not available")

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val at = { port: Int -> "http://${vespa.host}:${vespa.getMappedPort(port)}" }
                VespaEventStore.open(url = at(QUERY_PORT), autoDeploy = true, configUrl = at(CONFIG_PORT)).use { store ->
                    runBlocking {
                        val theirs = List(THEIRS) { n -> event(n, BLOCKED, kind = KINDS[n % KINDS.size]) }
                        val others = List(OTHERS) { n -> event(THEIRS + n, BYSTANDER, kind = 1) }
                        (theirs + others).chunked(2_000).forEach { store.batchInsert(it) }
                        assertEquals(THEIRS, store.engine.count(EventQuery(authors = listOf(BLOCKED))))

                        val named = ArrayList<ErasedEvent>()
                        val started = System.nanoTime()
                        val erased = store.eraseAuthor(BLOCKED) { named += it }
                        println("eraseAuthor: $erased events in ${(System.nanoTime() - started) / 1_000_000} ms")

                        assertEquals(THEIRS.toLong(), erased)
                        assertEquals(THEIRS, named.size)
                        assertEquals(theirs.map { ErasedEvent(it.id, it.createdAt, it.kind) }.toSet(), named.toSet())
                        assertEquals(0, store.engine.count(EventQuery(authors = listOf(BLOCKED))))
                        assertEquals(OTHERS, store.engine.count(EventQuery(authors = listOf(BYSTANDER))))
                        assertTrue(store.eraseAuthor(BLOCKED) == 0L, "a second erase finds nothing")
                    }
                }
            }
    }

    /** Several events a second, as a machine posts them, so walk pages split inside a second. */
    private fun event(
        n: Int,
        author: String,
        kind: Int,
    ) = Event("%064x".format(n + 1), author, 1_700_000_000L + n / 7, kind, emptyArray(), "?iv=$n", "")

    private companion object {
        const val QUERY_PORT = 8080
        const val CONFIG_PORT = 19071
        const val THEIRS = 25_000
        const val OTHERS = 500
        val KINDS = listOf(4, 1059, 1)
        val BLOCKED = "b3".repeat(32)
        val BYSTANDER = "c4".repeat(32)
    }
}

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
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.utils.EventFactory
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import kotlin.test.assertEquals
import kotlin.time.Duration.Companion.seconds
import kotlin.time.TimeSource

/**
 * Removing many documents must not make reads miss the ones that stay. Vespa's default starts a
 * lid-space compaction within 10 s of the last remove, and for about half a second every read of
 * the documents it moves came back short with coverage 100 (services.xml has the numbers). With
 * the default setting this failed 5 runs of 5.
 */
@Tag("integration")
class LidSpaceCompactionIT {
    @Test
    fun `documents that never change are all found after a mass delete below them`() {
        assumeTrue(dockerAvailable(), "Docker not available — skipping the lid space compaction IT")

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val queryUrl = "http://${vespa.host}:${vespa.getMappedPort(QUERY_PORT)}"
                val configUrl = "http://${vespa.host}:${vespa.getMappedPort(CONFIG_PORT)}"
                SchemaDeployer(configUrl).deployIfAbsent(queryUrl)
                VespaEventStore.open(url = queryUrl, autoDeploy = false, configUrl = configUrl).use { front ->
                    runBlocking { massDeleteUnderReads(front.store) }
                }
            }
    }

    private suspend fun massDeleteUnderReads(store: IEventStore) {
        // Fed first, so they hold the low slots that their removal frees.
        val doomed = notes("a".repeat(64), DOOMED)
        val kept = notes("b".repeat(64), KEPT)
        for (batch in (doomed + kept).chunked(1_000)) store.batchInsert(batch)
        val keptIds = kept.map { it.id }.toSet()
        val filter = Filter(authors = listOf("b".repeat(64)))
        assertEquals(keptIds, store.query<Event>(filter).map { it.id }.toSet(), "before the delete")
        for (batch in doomed.chunked(1_000)) store.delete(Filter(ids = batch.map { it.id }))

        val short = ConcurrentLinkedQueue<Int>()
        val until = TimeSource.Monotonic.markNow() + WATCH
        coroutineScope {
            repeat(READERS) { n ->
                launch(Dispatchers.IO) {
                    while (until.hasNotPassedNow()) {
                        val seen = if (n % 2 == 0) store.count(filter) else store.query<Event>(filter).size
                        if (seen != KEPT) short += seen
                    }
                }
            }
        }
        assertEquals(emptyList(), short.toList(), "reads that found fewer than the $KEPT documents nobody touched")
    }

    private fun notes(
        author: String,
        count: Int,
    ): List<Event> =
        List(count) { i ->
            val id = author.take(8) + i.toString(16).padStart(56, '0')
            EventFactory.create(id, author, 1_700_000_000L + i, 1, emptyArray(), "note $i", "0".repeat(128))
        }

    private fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)

    private companion object {
        const val QUERY_PORT = 8080
        const val CONFIG_PORT = 19071
        const val DOOMED = 6_000
        const val KEPT = 1_500
        const val READERS = 6

        /** Compaction is considered every 10 s, and not while removes are still coming in. */
        val WATCH = 40.seconds
    }
}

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

import com.nosfabrica.vespa.eventstore.EngineTuning
import com.nosfabrica.vespa.eventstore.VespaEventStore
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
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
 * SENTENCE MODE end to end on a real Vespa (engine `QuestionClause`, event.sd `question_text()`,
 * store `search/SentenceQuery`, docs/semantic-search-plan.md §8.1), over [TopicalIntentIT]'s
 * production fixture. It pins, against the same corpus with the switch off:
 *
 *  - a sentence holding words no document has serves the article it is about, where the every-word
 *    rule serves none;
 *  - the trust gate still holds: nobody below the floor is let in by the looser matching;
 *  - a query that does not read as a sentence gets the same page, in the same order.
 */
@Tag("integration")
class SentenceSearchIT {
    @Test
    fun `a sentence is served by any of its words, everything else as before`() {
        assumeTrue(dockerAvailable(), "Docker not available — skipping the sentence-search IT")
        val events =
            Json
                .parseToJsonElement(javaClass.getResource("/topical_intent_export.json")!!.readText())
                .jsonArray
                .map { Event.fromJson(it.toString()) }

        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(QUERY_PORT, CONFIG_PORT)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(CONFIG_PORT).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val queryUrl = "http://${vespa.host}:${vespa.getMappedPort(QUERY_PORT)}"
                val configUrl = "http://${vespa.host}:${vespa.getMappedPort(CONFIG_PORT)}"
                runBlocking {
                    VespaEventStore.open(queryUrl, configUrl = configUrl).use { store ->
                        store.batchInsert(events)
                        store.awaitTrustProjection()
                        var waited = 0
                        while (page(store, "odell").none { it.id == ODELL } && waited++ < 120) delay(500)

                        VespaEventStore.open(queryUrl, configUrl = configUrl, tuning = EngineTuning(sentenceSearch = true)).use { on ->
                            assertEquals(emptyList(), page(store, SENTENCE).filter { it.kind in REFERENCE_KINDS }, "no article holds every word")
                            val served = page(on, SENTENCE)
                            assertTrue(served.first().kind in REFERENCE_KINDS, "an article leads: ${served.describe()}")
                            assertTrue("lightning" in served.first().content.lowercase(), served.describe())

                            // Every author the sentence serves is one the lens clears: the same floor "lightning" is held to.
                            val cleared = store.query<Event>(Filter(authors = served.map { it.pubKey }.distinct(), search = "observer:$OBSERVER", limit = 100)).map { it.pubKey }.toSet()
                            assertEquals(emptySet(), served.map { it.pubKey }.toSet() - cleared, "the trust gate still holds")

                            for (text in listOf("odell", "lightning", "the art of war", "bitcoin lightning")) {
                                assertEquals(page(store, text).map { it.id }, page(on, text).map { it.id }, text)
                            }
                        }
                    }
                }
            }
    }

    private suspend fun page(
        store: VespaEventStore,
        text: String,
    ): List<Event> = store.query(Filter(search = "$text observer:$OBSERVER", limit = 20))

    private fun List<Event>.describe() = joinToString(prefix = "[", postfix = "]") { "${it.kind}:${it.id.take(8)}" }

    private companion object {
        const val QUERY_PORT = 8080
        const val CONFIG_PORT = 19071

        /** The reporting observer (AGENTS.md, "The live system"); its 10040 is in the fixture. */
        const val OBSERVER = "460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c"

        const val ODELL = "dbb082bfa6e295d317d46c829b59b0a7cb971509dfa64c057b6f4e15c4375329"

        /** "newcomers" and "comprehend" are in no fixture document. */
        const val SENTENCE = "how can newcomers comprehend lightning network payments"

        /** event.sd reference_kind(). */
        val REFERENCE_KINDS = setOf(30023, 30818)

        fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)
    }
}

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
import com.nosfabrica.vespa.eventstore.engine.client.VespaPassageIndex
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
 * SEARCH BY MEANING end to end on a real Vespa with a real model (`semantic/SemanticSearch`,
 * docs/semantic-search-plan.md §8), over [TopicalIntentIT]'s production fixture. It pins what no unit test can:
 * that Vespa takes the package with the type and the embedder in it, that the cosines it answers ARE cosines, that
 * a stored corpus is backfilled for trusted authors alone, that a question in another language finds an
 * article sharing no word with it, and that a deleted article takes its vector along.
 *
 * NEEDS A MODEL, by URL, that the Vespa container can download, so it runs only where VESPA_SEMANTIC_MODEL
 * and VESPA_SEMANTIC_TOKENIZER name one (multilingual-e5-small; from this host, `http://172.17.0.1:<port>/…`).
 */
@Tag("integration")
class SemanticSearchIT {
    @Test
    fun `an article is found by meaning, across languages, and forgotten when deleted`() {
        assumeTrue(dockerAvailable(), "Docker not available — skipping the semantic-search IT")
        val tuning = EngineTuning(semanticModel = System.getenv("VESPA_SEMANTIC_MODEL"), semanticTokenizer = System.getenv("VESPA_SEMANTIC_TOKENIZER"))
        assumeTrue(tuning.semanticModel != null, "no embedding model named — skipping the semantic-search IT")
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
                    VespaEventStore.open(queryUrl, configUrl = configUrl, tuning = tuning).use { store ->
                        store.batchInsert(events)
                        store.awaitTrustProjection()
                        var waited = 0
                        while (page(store, "odell").none { it.id == ODELL } && waited++ < 120) delay(500)

                        VespaPassageIndex(queryUrl).use { passages ->
                            assertTrue(events.any { it.id == TARGET })
                            // The pass the store ran on open found no events, and the articles came with their
                            // authors' cards, so nobody was trusted yet when they were first considered.
                            store.reconcilePassages()
                            assertEquals(setOf(TARGET), passages.existing(listOf(TARGET, ODELL)), "an article, not a profile")

                            val near = passages.nearest(QUESTION, 100)
                            assertTrue(near.isNotEmpty() && near.values.all { it in 0.5..1.0 }, "cosines, so the embedder normalises: $near")
                            assertEquals(near.filterKeys { it == TARGET }, passages.similarities(QUESTION, listOf(TARGET, ODELL)), "one number by both reads, and none for a profile")

                            assertTrue(page(store, QUESTION).none { it.id == TARGET }, "no word of it is in the article")
                            assertTrue(page(store, "$QUESTION sort:semantic").none { it.id == TARGET }, "a rerank finds nothing new")
                            val found = page(store, "$QUESTION sort:semantic:recall")
                            assertTrue(found.take(3).any { it.id == TARGET }, "found by meaning: ${found.describe()}")
                            assertEquals(page(store, "odell").map { it.id }, page(store, "odell sort:semantic:recall").map { it.id }, "a name is not a sentence")

                            store.delete(Filter(ids = listOf(TARGET)))
                            waited = 0
                            while (passages.existing(listOf(TARGET)).isNotEmpty() && waited++ < 60) delay(500)
                            assertEquals(emptySet(), passages.existing(listOf(TARGET)), "a deleted event does not live on as a vector")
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

        /** The English wiki page "The Art of War", and a question about it in Portuguese. */
        const val TARGET = "790ccfd7e9653858492b4aaf095b752895a3b2cda0dd048dc6623c545886bad0"
        const val QUESTION = "antigo tratado chinês sobre estratégia militar"

        /** event.sd reference_kind(). */
        val REFERENCE_KINDS = setOf(30023, 30818)

        fun dockerAvailable(): Boolean = runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false)
    }
}

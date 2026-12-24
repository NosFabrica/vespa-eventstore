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
package com.nosfabrica.vespa.eventstore.benchmark.probe

import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.client.VespaPassageIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.semantic.SemanticSearch
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.nio.file.Files
import java.nio.file.Path

/**
 * SENTENCE MODE ON A REAL ENGINE, with real trust and recency: known-item retrieval over a captured
 * corpus (`benchmark/embedding/sentence_corpus.py` writes it, `exportLoad` feeds it). Each case is an
 * author's own title or summary, cut out of the stored article, and the one right answer is that
 * article: no judge is involved, so no model can favour its own kind (docs/search-evaluation.md §5.3).
 *
 * Prints, per config, S@10 (found in the first ten), MRR@100, the paired S@10 change against today's
 * every-word rule, and latency. Sweep on `split=dev`; confirm once on `split=test`.
 *
 *     VESPA_URL=http://localhost:8080 ./gradlew :benchmark:sentenceProbe --args="cases.json dev"
 */
object SentenceProbe {
    private data class Case(
        val kind: String,
        val query: String,
        val expect: String,
        val split: String,
    )

    private const val OBSERVER = "460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c"
    private const val PROVIDER = "7d7ffd720b907fe597a7f454afe02f2dc1eca440baa029e9117b1c3209839377"
    private const val DEPTH = 100

    private val CONFIGS: Map<String, Map<String, Double>?> =
        linkedMapOf(
            "every word (today)" to null,
            "shipped" to emptyMap(),
            "rerank 1000" to mapOf("_rerank" to 1000.0),
            "full trust" to mapOf("question_trust" to 1.0),
            "trust 0.5" to mapOf("question_trust" to 0.5),
            "trust 0.2" to mapOf("question_trust" to 0.2),
            "gate only" to mapOf("question_trust" to 0.0),
            // Need the `passage` type and its vectors (VESPA_SEMANTIC_MODEL).
            "semantic" to mapOf("_semantic" to 0.0),
            "semantic:recall" to mapOf("_semantic" to 1.0),
        )

    private fun casesOf(file: Path): List<Case> =
        Json.parseToJsonElement(Files.readString(file)).jsonArray.map { row ->
            fun text(key: String) =
                row.jsonObject
                    .getValue(key)
                    .jsonPrimitive.content
            Case(text("kind"), text("query"), text("expect"), text("split"))
        }

    @JvmStatic
    fun main(args: Array<String>) =
        runBlocking {
            val split = args.getOrNull(1) ?: "dev"
            val only = args.getOrNull(2)?.split(';')?.toSet()
            val cases = casesOf(Path.of(args[0])).filter { it.split == split }
            val semantic = SemanticSearch(VespaPassageIndex())
            VespaEventIndex(System.getenv("VESPA_URL") ?: "http://localhost:8080").use { index ->
                val base = HashMap<Int, Boolean>()
                for ((name, features) in CONFIGS) {
                    if (only != null && features != null && name !in only) continue
                    val runs =
                        cases.mapBounded(2) { c ->
                            val q =
                                EventQuery(search = c.query, observer = OBSERVER, rankKey = PROVIDER, minRank = 2.0, limit = DEPTH, question = features != null, rerankCount = features?.get("_rerank")?.toInt(), rankFeatures = features.orEmpty().filterKeys { !it.startsWith("_") })
                            val t0 = System.nanoTime()
                            val byMeaning = features?.get("_semantic")
                            val asked = if (byMeaning == 1.0) semantic.recalled(listOf(q)).single() else q
                            val hits = index.searchRanked(asked)
                            val boosts = byMeaning?.let { semantic.multipliers(c.query, hits.map { h -> h.hit.id }) }
                            val order = if (boosts == null) hits else hits.zip(boosts).sortedByDescending { (h, b) -> h.score!! * b }.map { it.first }
                            val at = order.indexOfFirst { it.hit.id == c.expect }
                            at to (System.nanoTime() - t0) / 1e6
                        }
                    if (features == null) runs.forEachIndexed { i, r -> base[i] = r.first in 0..9 }
                    val ms = runs.map { it.second }.sorted()
                    val won = runs.indices.count { runs[it].first in 0..9 && base[it] == false }
                    val lost = runs.indices.count { runs[it].first !in 0..9 && base[it] == true }
                    val byKind =
                        cases.indices.groupBy { cases[it].kind }.entries.sortedBy { it.key }.joinToString("  ") { (kind, at) ->
                            "%s S@10 %.3f S@100 %.3f MRR %.3f".format(
                                kind,
                                at.count { runs[it].first in 0..9 } / at.size.toDouble(),
                                at.count { runs[it].first >= 0 } / at.size.toDouble(),
                                at.sumOf { if (runs[it].first < 0) 0.0 else 1.0 / (runs[it].first + 1) } / at.size,
                            )
                        }
                    println("%-20s n=%d  %s  won %d lost %d  p50 %.0f ms p95 %.0f ms".format(name, cases.size, byKind, won, lost, ms[ms.size / 2], ms[ms.size * 95 / 100]))
                }
            }
        }
}

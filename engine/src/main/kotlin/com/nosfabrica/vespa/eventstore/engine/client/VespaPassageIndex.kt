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
package com.nosfabrica.vespa.eventstore.engine.client

import ai.vespa.feed.client.DocumentId
import ai.vespa.feed.client.OperationParameters
import com.nosfabrica.vespa.eventstore.engine.Passage
import com.nosfabrica.vespa.eventstore.engine.PassageIndex
import kotlinx.coroutines.future.await
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonObjectBuilder
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.double
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import kotlinx.serialization.json.putJsonObject
import java.time.Duration

/**
 * The real [PassageIndex]: the `passage` document type VespaApp adds to the package when an embedder
 * is configured. Vespa runs the model, on the feed path (`embed passage`, passage.sd) and in
 * the query (`embed(@text)`), so this sends text and reads numbers.
 *
 * Its queries are OPTIONAL to whoever asks: bounded by [QUERY_TIMEOUT], sent once, and anything but a
 * clean answer throws, for the caller to serve the page it already has.
 */
class VespaPassageIndex(
    baseUrl: String = System.getenv("VESPA_URL") ?: "http://localhost:8080",
    /** The document-API containers, as [VespaReputationIndex]'s. */
    feedEndpoints: List<String> = emptyList(),
    queryEndpoints: List<String> = emptyList(),
    tuning: ClientTuning = ClientTuning(),
) : PassageIndex {
    private val documentApi = EndpointRotation(feedEndpoints, baseUrl)
    private val search = EndpointRotation(queryEndpoints, baseUrl)
    private val http = VespaHttp()

    // Built on the first write: a reader never opens a feed connection.
    private val feed = VespaFeed(documentApi.urls, eager = false, tuning = tuning)
    private val authorClusters = AuthorClusters(tuning.bucketMap(), http, documentApi::next)

    override suspend fun putAll(passages: List<Passage>) =
        passages.chunked(VespaEventIndex.FEED_CHUNK).forEach { chunk ->
            feed.enqueueAll(chunk) { feed.client.put(documentId(it.id), body(it), PARAMS) }.forEach { it.await() }
        }

    override suspend fun removeAll(ids: List<String>) =
        ids.chunked(VespaEventIndex.FEED_CHUNK).forEach { chunk ->
            feed.enqueueAll(chunk) { feed.client.remove(documentId(it), PARAMS) }.forEach { it.await() }
        }

    private fun documentId(id: String) = DocumentId.of(NAMESPACE, DOCTYPE, id)

    private fun body(p: Passage): String =
        buildJsonObject {
            putJsonObject("fields") {
                put("id", p.id)
                put("pubkey", p.pubkey)
                put("expires_at", p.expiresAt)
                put(if (p.recallable) "page_text" else "note_text", p.text)
            }
        }.toString()

    override suspend fun existing(ids: List<String>): Set<String> {
        val out = HashSet<String>()
        ids.chunked(ID_CHUNK).forEach { chunk ->
            // Unranked and patient: the sweep and the backfill read this, not a search.
            out +=
                hits("where id in (@ids)", chunk.size, SWEEP_TIMEOUT) {
                    put("ids", chunk.joinToString(","))
                    put("ranking", "unranked")
                }.keys
        }
        return out
    }

    override suspend fun similarities(
        text: String,
        ids: List<String>,
    ): Map<String, Double> {
        if (ids.isEmpty()) return emptyMap()
        return hits("where id in (@ids)", ids.size, QUERY_TIMEOUT) {
            put("ids", ids.joinToString(","))
            embedding(text)
        }
    }

    override suspend fun nearest(
        text: String,
        count: Int,
    ): Map<String, Double> = hits("where ({targetHits:$count}nearestNeighbor(page_vector,q))", count, QUERY_TIMEOUT) { embedding(text) }

    private fun JsonObjectBuilder.embedding(text: String) {
        put("ranking", "similarity")
        put("text", text)
        // The query side of the model's own prefix pair, by the embedder's configuration.
        put("input.query(q)", "embed(passage, @text)")
    }

    private suspend fun hits(
        where: String,
        count: Int,
        timeout: Duration,
        more: JsonObjectBuilder.() -> Unit,
    ): Map<String, Double> {
        val body =
            buildJsonObject {
                put("yql", "select id from $DOCTYPE $where")
                put("hits", count)
                put("timeout", "${timeout.toMillis()}ms")
                put("presentation.summary", "similarity")
                more()
            }
        val resp = http.postJsonOnce("${search.next()}/search/", body.toString())
        check(resp.statusCode() < 400) { "vespa passage query ${resp.statusCode()}: ${resp.body().take(300)}" }
        val root = resp.decode(Json, JsonObject.serializer()).getValue("root").jsonObject
        check("errors" !in root) { "vespa passage query: ${root["errors"].toString().take(300)}" }
        return root["children"]?.jsonArray.orEmpty().associate { hit ->
            hit.jsonObject
                .getValue("fields")
                .jsonObject
                .getValue("id")
                .jsonPrimitive.content to
                hit.jsonObject
                    .getValue("relevance")
                    .jsonPrimitive.double
        }
    }

    override suspend fun visitIds(onPage: suspend (List<String>) -> Boolean) {
        authorClusters.verify()
        for (cluster in authorClusters.visitClusters) {
            val base =
                "${documentApi.next()}/document/v1/$NAMESPACE/$DOCTYPE/docid?selection=$DOCTYPE&wantedDocumentCount=$VISIT_PAGE" +
                    "&fieldSet=$DOCTYPE:id&timeout=$VISIT_TIMEOUT_SECONDS&concurrency=$VISIT_CONCURRENCY" + cluster?.let { "&cluster=$it" }.orEmpty()
            var continuation: String? = null
            do {
                val resp = http.getVisit(continuation?.let { "$base&continuation=$it" } ?: base)
                check(resp.statusCode() < 400) { "vespa passage visit ${resp.statusCode()}: ${resp.body().take(300)}" }
                val page = resp.decode(Json, JsonObject.serializer())
                val ids =
                    page["documents"]?.jsonArray.orEmpty().mapNotNull {
                        it.jsonObject["id"]
                            ?.jsonPrimitive
                            ?.content
                            ?.substringAfter("::")
                    }
                if (ids.isNotEmpty() && !onPage(ids)) return
                continuation = page["continuation"]?.jsonPrimitive?.content
            } while (continuation != null)
        }
    }

    override fun close() {
        try {
            feed.close()
        } finally {
            http.close()
        }
    }

    private companion object {
        const val NAMESPACE = "passage"
        const val DOCTYPE = "passage"
        const val ID_CHUNK = 400
        const val VISIT_PAGE = 1024
        const val VISIT_TIMEOUT_SECONDS = 90
        const val VISIT_CONCURRENCY = 4

        /** What a page may wait on this: a query embeds in ~2 ms and reads ~100 vectors. */
        val QUERY_TIMEOUT: Duration = Duration.ofSeconds(1)
        val SWEEP_TIMEOUT: Duration = Duration.ofSeconds(20)

        /** Longer than the event feed's 30 s: the engine runs the model inside the put. */
        val PARAMS: OperationParameters = OperationParameters.empty().timeout(Duration.ofSeconds(120))
    }
}

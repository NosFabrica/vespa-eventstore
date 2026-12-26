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

import com.nosfabrica.vespa.eventstore.engine.DocsPage
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.serialization.decodeFromString
import java.io.IOException
import java.net.URLEncoder

/**
 * The document-API visit: a streaming, selection-filtered scan with
 * continuation tokens — the walk behind every full-corpus read (sync
 * snapshots, tag discovery, reindex).
 *
 * Two transports, chosen by what the A/B against a live corpus measured:
 * [slices] STREAMED slices walked concurrently (2.2x the serial paged walk;
 * the plateau was the node's cores, not the transport), or ONE serial paged
 * walk when streaming is off or the server doesn't speak JSON Lines. The
 * paged fallback is deliberately UNSLICED: sliced paged requests return
 * roughly one small bucket per round trip instead of a full page — measured
 * 11x SLOWER than the serial walk. Slicing pays only when the slice streams.
 */
internal class VespaVisits(
    private val http: VespaHttp,
    /** The endpoint for one HTTP read — the owner round-robins across the cluster. */
    private val endpoint: () -> String,
    /** Concurrent streamed slices (document-API `slices`/`sliceId`); see [VespaEventIndex]'s constructor for the sizing rationale. */
    private val slices: Int,
    /** Backend bucket parallelism per paged request; used only by the paged fallback (streamed slices pin it to 1 for exactly-once resume). */
    private val bucketConcurrency: Int,
    /** Whether to try the streamed JSON-Lines transport at all (`VESPA_VISIT_STREAM=0` forces the paged fallback). */
    private val streaming: Boolean,
    /**
     * The content clusters a walk covers, in order: `[null]` (no `cluster` parameter) on the one
     * cluster the bundled package declares; one per author shard otherwise
     * ([com.nosfabrica.vespa.eventstore.engine.app.AuthorShards]). Vespa visits ONE cluster per
     * request and refuses a visit that names none once there are several.
     */
    private val clusters: List<String?> = listOf(null),
    /** Run before every walk: the check that [clusters] are the deployment's ([AuthorClusters.verify]). */
    private val verify: suspend () -> Unit = {},
    /** Pauses a walk while the engine is held off, and has a response a node was missing from read again ([EngineGate.wholePage]). */
    private val gate: EngineGate? = null,
) {
    init {
        require(clusters.isNotEmpty()) { "a visit covers at least one cluster" }
    }

    /**
     * Page every match of [selection] out of the visit, calling [onDocuments]
     * with lists of lean [VisitedDoc]s; a false return stops the walk.
     * Producer slices meet a single consumer through a channel, so
     * [onDocuments] runs strictly serially (callers mutate plain collections)
     * and an early stop cancels every in-flight slice.
     */
    suspend fun pages(
        selection: String,
        fieldSet: String,
        onDocuments: suspend (List<VisitedDoc>) -> Boolean,
    ) {
        gate?.admitRead(whole = true, waits = true)
        verify()
        // Every cluster AT ONCE, into the one serial consumer: under author sharding the clusters
        // are separate nodes, and walking them one after another made a full walk K times its
        // slowest shard. The [slices] budget is SPLIT across them rather than multiplied, since
        // every slice is a visitor session on the container this client talks to, and the
        // session count is what wedged a small node's document API (see [SLICES_MAX]). One
        // cluster keeps every slice, the walk it always was.
        val perCluster = (slices / clusters.size).coerceAtLeast(1)
        coroutineScope {
            val pages = Channel<List<VisitedDoc>>(slices)
            val producers =
                launch {
                    try {
                        coroutineScope {
                            for (cluster in clusters) launch { produce(cluster, perCluster, selection, fieldSet) { pages.send(it) } }
                        }
                    } finally {
                        // Close on completion AND failure: a stuck-open channel
                        // would leave the consumer below suspended forever.
                        pages.close()
                    }
                }
            for (page in pages) {
                if (!onDocuments(page)) {
                    producers.cancelAndJoin()
                    break
                }
            }
        }
    }

    /** One cluster's whole walk, in [sliceCount] streamed slices, or paged where the server does not stream. */
    private suspend fun produce(
        cluster: String?,
        sliceCount: Int,
        selection: String,
        fieldSet: String,
        emit: suspend (List<VisitedDoc>) -> Unit,
    ) {
        val streamed =
            streaming &&
                coroutineScope {
                    (0 until sliceCount)
                        .map { sliceId -> async { streamedSlice(cluster, selection, fieldSet, sliceId, sliceCount, emit) } }
                        .awaitAll()
                }.also { oks ->
                    // A server either speaks JSON Lines or doesn't — for
                    // every slice alike. A mixed answer means some slice
                    // DELIVERED while another wants the whole walk redone
                    // as paged, which would duplicate; refuse loudly.
                    check(oks.all { it } || oks.none { it }) { "vespa answered JSON Lines for only some visit slices" }
                }.all { it }
        if (!streamed) pagedWalk(cluster, selection, fieldSet, emit)
    }

    /**
     * One page of FULL docs — the reindex primitive. `[document]` selects every
     * real document field (the search columns included: they are stored
     * fields), so the page decodes through the same [VespaSummary] a get
     * returns. The continuation token is opaque to callers.
     */
    suspend fun docsPage(
        selection: String,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage {
        if (clusters.size == 1) return clusterDocsPage(clusters[0], selection, resumeFrom, maxDocs)
        gate?.admitRead(whole = true, waits = true)
        verify()
        // Several clusters: the token is `<cluster count>/<cluster index>:<that cluster's token>`
        // ([ClusterToken]), and a cluster walked to its end hands over to the next one within the
        // same call, so a page comes back empty only when the last cluster is done.
        var (index, inner) = resumeFrom?.let { ClusterToken.parse(it, clusters.size) } ?: (0 to null)
        while (true) {
            val page = clusterDocsPage(clusters[index], selection, inner, maxDocs)
            val next =
                when {
                    page.continuation != null -> ClusterToken.format(clusters.size, index, page.continuation)
                    index + 1 < clusters.size -> ClusterToken.format(clusters.size, index + 1, null)
                    else -> null
                }
            if (page.docs.isNotEmpty() || next == null) return DocsPage(page.docs, next)
            val (i, t) = ClusterToken.parse(next, clusters.size)
            index = i
            inner = t
        }
    }

    /**
     * A multi-cluster walk's continuation: `<cluster count>/<cluster index>:<that cluster's token>`.
     * The count is in it so a token saved under another shard count is REFUSED: its index would
     * name a different cluster's walk (the first cut carried the index alone, and resumed such a
     * token into the wrong cluster). So is a token with no prefix, one saved before sharding,
     * which read as "cluster 0, from the start" would silently restart the walk.
     */
    internal object ClusterToken {
        fun format(
            clusters: Int,
            index: Int,
            inner: String?,
        ): String = "$clusters/$index:${inner.orEmpty()}"

        /** (cluster index, that cluster's token or null) for a token issued by a walk over [clusters] clusters. */
        fun parse(
            token: String,
            clusters: Int,
        ): Pair<Int, String?> {
            val head = token.substringBefore(':', "")
            val count = head.substringBefore('/', "").toIntOrNull()
            val index = head.substringAfter('/', "").toIntOrNull()
            require(count == clusters && index != null && index in 0 until clusters) {
                "visit continuation '${token.take(40)}' was not issued by a walk over these $clusters clusters"
            }
            return index to token.substringAfter(':').takeIf { it.isNotEmpty() }
        }
    }

    private suspend fun page(url: String) = gate?.wholePage { http.getVisit(url) } ?: http.getVisit(url)

    private suspend fun clusterDocsPage(
        cluster: String?,
        selection: String,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage {
        val base =
            visitUrl(endpoint(), selection, "[document]", cluster) +
                "&wantedDocumentCount=${maxDocs.coerceIn(1, VISIT_PAGE)}" +
                "&concurrency=$bucketConcurrency"
        val resp = page(resumeFrom?.let { "$base&continuation=$it" } ?: base)
        require(resp.statusCode() < 400) { "vespa visit ${resp.statusCode()}: ${resp.body().take(300)}" }
        val env = resp.decode(VESPA_JSON, DocVisitEnvelope.serializer())
        return DocsPage(env.documents.mapNotNull { it.fields?.toDoc(withNearState = true) }, env.continuation)
    }

    /**
     * The serial paged walk: each round trip returns up to [VISIT_PAGE] docs
     * plus a continuation token, with the backend reading [bucketConcurrency]
     * buckets in parallel to fill each page.
     */
    private suspend fun pagedWalk(
        cluster: String?,
        selection: String,
        fieldSet: String,
        emit: suspend (List<VisitedDoc>) -> Unit,
    ) {
        val base =
            visitUrl(endpoint(), selection, fieldSet, cluster) +
                "&wantedDocumentCount=$VISIT_PAGE" +
                "&concurrency=$bucketConcurrency"
        var continuation: String? = null
        while (true) {
            val resp = page(continuation?.let { "$base&continuation=$it" } ?: base)
            require(resp.statusCode() < 400) { "vespa visit ${resp.statusCode()}: ${resp.body().take(300)}" }
            val env = resp.decode(VESPA_JSON, PagedVisitEnvelope.serializer())
            if (env.documents.isNotEmpty()) emit(env.documents.map { VisitedDoc(it.id, it.fields) })
            continuation = env.continuation ?: return
        }
    }

    /** A streamed slice's documents since the last proven token may lack a node's: read them again. */
    private class NodeWasMissing : RuntimeException("a content node was missing from a visit")

    /** How one streamed response ended — see [streamedSlice] for what each means to the resume loop. */
    private enum class StreamEnd { COMPLETE, INTERRUPTED, NOT_JSONL }

    /**
     * Walk one slice as a single streamed JSON-Lines response (`stream=true` +
     * `Accept: application/jsonl`): put lines arrive as the backend visits,
     * with NO per-page round trip. Returns false (nothing consumed, nothing
     * emitted) when the server doesn't answer in JSON Lines, so the caller can
     * fall back to the paged walk against an older Vespa.
     *
     * EXACTLY-ONCE across broken streams: Vespa emits a `continuation` line
     * whenever a backend bucket completes, and resuming from a token
     * re-streams every bucket still ACTIVE when the stream broke. Bucket
     * concurrency is pinned to 1 precisely so "active" is at most ONE bucket:
     * docs are buffered until their bucket's continuation line certifies them,
     * so a broken stream drops the uncertified buffer and resumes from the
     * last token — nothing delivered twice, nothing lost. The retry budget
     * counts CONSECUTIVE failures (progress resets it), so a dead engine still
     * fails loudly instead of looping.
     */
    private suspend fun streamedSlice(
        cluster: String?,
        selection: String,
        fieldSet: String,
        sliceId: Int,
        sliceCount: Int,
        emit: suspend (List<VisitedDoc>) -> Unit,
    ): Boolean {
        val base =
            visitUrl(endpoint(), selection, fieldSet, cluster) +
                "&stream=true&concurrency=1&slices=$sliceCount&sliceId=$sliceId"
        var token: String? = null
        var delivered = false
        var failures = 0
        // Docs since the last continuation line: certain to be exactly the one
        // in-flight bucket (concurrency=1), so at most a few hundred docs.
        val uncertified = ArrayList<VisitedDoc>()
        // Under a gate: docs of finished buckets, and the token before them, until a probe says no node was missing.
        val unproven = ArrayList<VisitedDoc>()
        var provenToken: String? = null
        var provenAt = System.nanoTime()

        suspend fun deliver(docs: MutableList<VisitedDoc>) {
            if (docs.isEmpty()) return
            docs.chunked(VISIT_PAGE).forEach { emit(it) }
            docs.clear()
            delivered = true
        }

        suspend fun certify(upToToken: String?) {
            if (upToToken != null) {
                token = upToToken
                failures = 0
            }
            if (gate == null) return deliver(uncertified)
            unproven += uncertified
            uncertified.clear()
            // A page's worth at a time, not a probe per bucket; by the clock too, for a selection that matches little.
            if (upToToken != null && unproven.size < VISIT_PAGE && System.nanoTime() - provenAt < PROVE_EVERY_NANOS) return
            if (!gate.stillWhole()) throw NodeWasMissing()
            deliver(unproven)
            provenToken = token
            provenAt = System.nanoTime()
        }

        while (true) {
            val url = token?.let { "$base&continuation=$it" } ?: base
            uncertified.clear()
            gate?.admitRead(whole = true, waits = true)
            var thrown: IOException? = null
            val end =
                try {
                    streamOnce(url, into = uncertified, onContinuation = { certify(it) })
                } catch (_: NodeWasMissing) {
                    unproven.clear()
                    token = provenToken
                    continue
                } catch (e: IOException) {
                    currentCoroutineContext().ensureActive()
                    thrown = e
                    StreamEnd.INTERRUPTED
                }
            when (end) {
                StreamEnd.COMPLETE -> {
                    // A conforming stream has nothing uncertified after its
                    // final marker; if put lines ever trail it, deliver them
                    // rather than silently dropping real docs.
                    if (uncertified.isNotEmpty()) certify(null)
                    return true
                }

                // Resume from the last certified token — on a BUDGET even when
                // the stream ended without an exception (a clean close before
                // the final marker): with no token advance, an unbudgeted loop
                // would replay the identical request forever.
                StreamEnd.INTERRUPTED -> {
                    if (++failures > STREAM_RETRIES) {
                        throw thrown ?: IOException("vespa streamed visit slice $sliceId kept ending without progress")
                    }
                    delay(500L * failures)
                }

                StreamEnd.NOT_JSONL -> {
                    // Only a fallback signal while nothing has been consumed;
                    // mid-walk it is a server misbehaving, not a version gap.
                    check(token == null && !delivered) { "vespa streamed visit refused mid-walk (400 or non-JSONL answer after progress)" }
                    return false
                }
            }
        }
    }

    /**
     * One streamed request: open, read JSON-Lines until the stream ends, and
     * classify how it ended. Put lines land in [into]; each continuation line
     * fires [onContinuation] with its token (null on the final 100% marker,
     * which certifies the tail). Blocking reads run on [Dispatchers.IO]; a
     * cancelled coroutine aborts the in-flight call via the guard child, which
     * is the only thing that unblocks a socket read.
     */
    private suspend fun streamOnce(
        url: String,
        into: MutableList<VisitedDoc>,
        onContinuation: suspend (String?) -> Unit,
    ): StreamEnd =
        withContext(Dispatchers.IO) {
            val call =
                http.newVisitCall(
                    http
                        .request()
                        .url(url)
                        .header("Accept", "application/jsonl")
                        .get()
                        .build(),
                )
            // Aborts the blocking read when this coroutine is cancelled (a no-op
            // after normal completion). UNCONFINED, not the surrounding IO
            // dispatcher: the abort must not wait for an IO thread when every IO
            // thread is parked in these blocking reads.
            val guard =
                launch(Dispatchers.Unconfined, start = CoroutineStart.UNDISPATCHED) {
                    try {
                        awaitCancellation()
                    } finally {
                        call.cancel()
                    }
                }
            try {
                call.execute().use { resp ->
                    if (resp.code >= 400) {
                        val preview = runCatching { resp.body.string().take(300) }.getOrDefault("")
                        // 400 = the server refused the request shape (no
                        // stream support) -> fall back; 5xx/429 = transient.
                        if (resp.code == 400) return@use StreamEnd.NOT_JSONL
                        throw IOException("vespa streamed visit ${resp.code}: $preview")
                    }
                    if (resp.header("Content-Type")?.contains("jsonl") != true) {
                        // An overloaded container also sheds a request as a 200 with no body
                        // ([VespaHttp]): its 503, to resume from, not a server without streams.
                        if (resp.body.source().exhausted()) throw IOException("vespa answered a streamed visit 200 with an empty body (overloaded)")
                        return@use StreamEnd.NOT_JSONL
                    }
                    val source = resp.body.source()
                    var complete = false
                    while (true) {
                        val line = source.readUtf8Line() ?: break
                        if (line.isEmpty()) continue
                        // A stream cut mid-line leaves a truncated tail that no
                        // longer parses — an interruption to resume from, not a
                        // fatal decode error.
                        val obj = runCatching { VESPA_JSON.decodeFromString<StreamLine>(line) }.getOrNull() ?: break
                        when {
                            obj.put != null -> {
                                into += VisitedDoc(obj.put, obj.fields ?: continue)
                            }

                            obj.continuation != null -> {
                                val t = obj.continuation.token
                                onContinuation(t)
                                if (t == null) complete = true // the final 100% marker carries no token
                            }

                            obj.message != null -> {
                                if (obj.message.severity == "error") {
                                    throw IOException("vespa streamed visit error: ${obj.message.text}")
                                }
                            }

                            else -> {} // sessionStats and friends
                        }
                    }
                    if (complete) StreamEnd.COMPLETE else StreamEnd.INTERRUPTED
                }
            } finally {
                guard.cancel()
            }
        }

    companion object {
        /** Docs asked for per visit response (Vespa's per-request ceiling is 1024). */
        const val VISIT_PAGE = 1024

        /** The longest a streamed slice goes on under a gate without asking whether a node is missing. */
        private const val PROVE_EVERY_NANOS = 5_000_000_000L

        /**
         * Bounds on the derived streamed-slice default (2 x host cores). The
         * floor keeps tiny hosts from serializing the walk; the cap keeps huge
         * hosts from opening visitor sessions far past where scaling stopped
         * in the A/B, and comfortably below the ~64-session pressure that
         * wedged a small node's document API.
         */
        const val SLICES_MIN = 4
        const val SLICES_MAX = 32

        /** Default bucket concurrency for the paged fallback: 8 halved its wall clock in the A/B; the measured wedge needed ~64 sessions. */
        const val DEFAULT_BUCKET_CONCURRENCY = 8

        /** Server-side timeout on visit requests — strictly under the client's visit read deadline, see [pagedWalk]. */
        const val SERVER_TIMEOUT_SECONDS = 90L

        /**
         * EVERY document-API visit URL, from one place — because the bug this
         * exists to prevent was one of three hand-assembled URLs forgetting
         * the server deadline, and the one that forgot was the STREAMED path,
         * which is the path that runs.
         *
         * `timeout` must sit UNDER the client's read deadline
         * ([VespaHttp.VISIT_READ_TIMEOUT_SECONDS]). A sparse selection — one
         * author's cards across a 196M-document corpus, say — can honestly go
         * a long time without emitting a matching document. If the server
         * outlives the client, the client kills the stream and the retry
         * re-issues the identical request, forever.
         *
         * Staging, 2026-09-06: service walks died over and over with
         * SocketTimeoutException raised from Http2Stream$FramingSource.read —
         * the visit body. Services cycled, each restarting from zero, none
         * finishing, so the drain never emptied and coverage was never
         * measured. Two earlier fixes treated the client side and could not
         * have worked: nothing the client does makes a silent server speak.
         *
         * With the server timing out first it returns what it has plus a
         * continuation, and the walk keeps moving.
         */
        internal fun visitUrl(
            endpoint: String,
            selection: String,
            fieldSet: String,
            cluster: String? = null,
        ): String =
            "$endpoint/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid" +
                "?selection=${URLEncoder.encode(selection, "UTF-8")}" +
                "&fieldSet=${URLEncoder.encode(fieldSet, "UTF-8")}" +
                "&timeout=$SERVER_TIMEOUT_SECONDS" +
                (cluster?.let { "&cluster=${URLEncoder.encode(it, "UTF-8")}" } ?: "")

        /** Consecutive stream interruptions tolerated before the walk fails loudly. */
        const val STREAM_RETRIES = 3
    }
}

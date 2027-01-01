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

import com.nosfabrica.vespa.eventstore.engine.AbandonedReads
import com.nosfabrica.vespa.eventstore.engine.EngineDeadline
import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.sun.management.HotSpotDiagnosticMXBean
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.DeserializationStrategy
import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.decodeFromStream
import okhttp3.Call
import okhttp3.Callback
import okhttp3.ConnectionPool
import okhttp3.Dispatcher
import okhttp3.HttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.OkHttpClient
import okhttp3.Protocol
import okhttp3.Request
import okhttp3.RequestBody
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response
import okio.Buffer
import java.io.IOException
import java.lang.management.ManagementFactory
import java.net.InetAddress
import java.net.Proxy
import java.net.Socket
import java.time.Duration
import java.util.concurrent.TimeUnit
import javax.net.SocketFactory
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.time.Duration.Companion.minutes
import kotlin.time.Duration.Companion.seconds

/**
 * The READ-side transport to Vespa: how bytes move and fail, with no knowledge
 * of what a request means ([VespaEventIndex]/[VespaReputationIndex] decide
 * that). Owns four transport-correctness decisions: clear-text HTTP/2 by
 * prior knowledge (the only way Vespa serves h2c), no read deadline on the wait for
 * an answer (HTTP/2 PING liveness instead, and only the far-off [answerWait] for a
 * request the engine lost), an idle deadline on a body once it has started ([bodyIdleTimeout]), and brief retries for transient
 * overload (5xx/429/IOException) so one failed page cannot kill a multi-hour walk —
 * except under a store writer lock ([WriterLockHeld]), where [send] asks a failure once and
 * re-asks only a 429, briefly.
 */
internal class VespaHttp(
    /**
     * How long a response BODY may go silent once its headers have arrived; see
     * [BODY_IDLE_TIMEOUT_SECONDS]. A test passes seconds instead of minutes.
     */
    private val bodyIdleTimeout: Duration = Duration.ofSeconds(BODY_IDLE_TIMEOUT_SECONDS),
    /** How far past an [EngineDeadline] an answer is still waited for; see [DEADLINE_GRACE]. */
    private val deadlineGrace: kotlin.time.Duration = DEADLINE_GRACE,
    /** How long an answer is waited for with no [EngineDeadline]; see [ANSWER_WAIT]. */
    private val answerWait: kotlin.time.Duration = ANSWER_WAIT,
    /** [answerWait] under a writer lock; see [LOCKED_ANSWER_WAIT]. */
    private val lockedAnswerWait: kotlin.time.Duration = LOCKED_ANSWER_WAIT,
    /** See [ABANDONED_WAIT]. */
    private val abandonedWait: kotlin.time.Duration = ABANDONED_WAIT,
) {
    /** The waits for answers whose callers left. */
    private val leftovers = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    // Prior-knowledge h2c: Vespa serves h2c only that way, not via the
    // `Upgrade` handshake — a negotiating client (e.g. the JDK HttpClient)
    // silently falls back to HTTP/1.1, one TCP connection per in-flight read.
    // No fallback list: every endpoint here is Vespa.
    private val http =
        OkHttpClient
            .Builder()
            // A single-endpoint deployment sends every request to ONE host, so
            // OkHttp's per-host default of 5 was the real ceiling; with no read
            // deadline (below), five wedged requests froze the store permanently
            // (observed: snapshots stalled for minutes, relay idle at 2.5% CPU).
            // Both limits are the same number, so spreading over several
            // endpoints (or feed and query clusters) changes neither.
            .dispatcher(
                Dispatcher().apply {
                    maxRequests = MAX_CONCURRENT_REQUESTS
                    maxRequestsPerHost = MAX_CONCURRENT_REQUESTS
                },
            ).protocols(listOf(Protocol.H2_PRIOR_KNOWLEDGE))
            .connectTimeout(Duration.ofSeconds(5))
            .writeTimeout(Duration.ofSeconds(60))
            // NO read/call deadline here ([ANSWER_WAIT] is far past any query): an unlimited query may legitimately take as
            // long as it takes, and OkHttp cannot tell "engine still matching"
            // from "connection dead". Dead peers are caught by HTTP/2 PINGs
            // instead — unanswered pings fail the connection as a retryable
            // IOException in seconds. That covers the wait for the HEADERS only:
            // a body that stops on a live connection is [bodyIdleTimeout]'s.
            .readTimeout(Duration.ZERO)
            .callTimeout(Duration.ZERO)
            .pingInterval(Duration.ofSeconds(PING_INTERVAL_SECONDS))
            // Vespa is local; never route through the egress proxy.
            .proxy(Proxy.NO_PROXY)
            // TCP_NODELAY: OkHttp never sets it, so Nagle stays ON and a
            // multi-segment POST (a 500-id existence query is ~35KB) can stall
            // a delayed-ACK quantum (~40ms) mid-upload. Measured (benchmark
            // transportProbe): 55.6ms -> 10.7ms via docker-proxy; 26.2ms mean /
            // 78ms p95 -> ~10 / 11 direct. Writes are already frame-batched by
            // okio/h2c, so Nagle has nothing to save us from.
            .socketFactory(NoDelaySocketFactory)
            // Uncompressed answers. A request without `Accept-Encoding` gets
            // `gzip` from OkHttp's bridge, and Vespa then gzips every answer on
            // its container's rendering threads (4 on staging). Measured on
            // staging 2026-11-13: `Deflater` was the top frame on those threads,
            // all four were taken in 7 of 8 thread dumps, and rendering was 42%
            // of the container's CPU while small reads waited behind it. A
            // 3,000-hit page is 17.8 MB plain against 3.2 MB gzipped, and the
            // saving only crosses the pod network. OkHttp's bridge adds gzip
            // only when the header is absent, so every request this client
            // builds carries `identity` from the start ([request]) — on
            // [visitHttp] too. (An application interceptor did this before,
            // rebuilding every Request a second time to add one header.)
            .build()

    /**
     * The visit walk's client: HTTP/1.1 on connections of its own, plus a READ
     * timeout, which visits need and queries must not have.
     *
     * NOT THE SHARED HTTP/2 CONNECTION. Measured against Vespa 8.781.11 with a
     * packet capture (benchmark/README.md, "A visit page that stops mid-body"):
     * a visit page multiplexed on the store's busy h2c connection sometimes got
     * its 200 headers and its first bytes, once exactly `{"pathId":`, and then
     * nothing, until this client's read timeout reset the stream 120 s later.
     * It happened in 4 of 15 reindex walks. Flow control was not the cause: the
     * stream had 16 MB of credit, the connection over 11 MB, and other streams
     * on the connection kept flowing throughout. The same visits from a
     * separate HTTP/1.1 client, during the same minutes, never stalled in
     * 2,400+ pages. Over HTTP/1.1 here, 0 of 30 walks stalled. It fits the
     * production report this timeout was added for (pings stay answered while
     * the response never comes), unconfirmed as the same cause: a PING proves
     * the connection, not a stream.
     * Visit pages are serial, so this costs one keep-alive connection per
     * running walk, not one per page.
     *
     * The timeout stays: it is what turns any silence left, on either
     * protocol, into an IOException the paged retry and the streamed resume
     * handle.
     */
    private val visitHttp =
        http
            .newBuilder()
            .protocols(listOf(Protocol.HTTP_1_1))
            .connectionPool(ConnectionPool())
            .readTimeout(Duration.ofSeconds(VISIT_READ_TIMEOUT_SECONDS))
            .build()

    private val jsonMedia = "application/json; charset=utf-8".toMediaType()

    /**
     * A request builder already asking for an UNCOMPRESSED answer (see the
     * client builder's comment): every request to Vespa starts here, the
     * streamed visit's included ([newVisitCall]'s caller).
     */
    fun request(): Request.Builder = Request.Builder().header("Accept-Encoding", "identity")

    /**
     * Releases this client's own threads and sockets: its [Dispatcher]'s executor (whose threads
     * are not daemons, and idle a minute before exiting) and its connection pool (every idle
     * HTTP/2 connection, each with its reader on OkHttp's task runner, kept five minutes and
     * PINGed meanwhile). [visitHttp] shares the dispatcher and has a pool of its own (HTTP/1.1
     * connections), evicted here too. There is no cache.
     *
     * OkHttp's own recipe, and graceful the way it is: a call already running finishes, one
     * enqueued after this fails with an [IOException], and the connection a running call returns
     * to the pool after [evictAll][okhttp3.ConnectionPool.evictAll] is left to the pool's own
     * idle eviction. The index owning this client closes it last, after its feed has drained.
     */
    fun close() {
        leftovers.cancel()
        http.dispatcher.executorService.shutdown()
        http.connectionPool.evictAll()
        visitHttp.connectionPool.evictAll()
    }

    /** GET [url], retrying transient overload — the document-API get path. */
    suspend fun get(url: String): HttpResp =
        send(
            request()
                .url(url)
                .get()
                .build(),
        )

    /** [get] on the visit client — visit page requests carry a read deadline (see [visitHttp]). */
    suspend fun getVisit(url: String): HttpResp =
        send(
            request()
                .url(url)
                .get()
                .build(),
            visitHttp,
        )

    /**
     * A visit that WRITES inside Vespa, on the visit client: `POST` with `destinationCluster`
     * copies the selected documents into another cluster, `DELETE` with `selection` removes them.
     * Both are idempotent, so a page retried on overload does no harm.
     */
    suspend fun writeVisit(
        url: String,
        delete: Boolean,
    ): HttpResp =
        send(
            request()
                .url(url)
                .let { if (delete) it.delete() else it.post(ByteArray(0).toRequestBody(null)) }
                .build(),
            visitHttp,
        )

    /**
     * A raw call on the visit client, for the streamed JSON-Lines walk: the
     * caller runs the blocking read loop and owns the call's lifecycle
     * (cancel on coroutine cancellation). Same read deadline as [getVisit].
     * [req] is built from [request], so it asks for an uncompressed answer.
     */
    fun newVisitCall(req: Request): Call = visitHttp.newCall(req)

    /** POST [body] as JSON to [url], retrying transient overload — the `/search/` query path. */
    suspend fun postJson(
        url: String,
        body: String,
    ): HttpResp =
        send(
            request()
                .url(url)
                .post(body.toRequestBody(jsonMedia))
                .build(),
        )

    /**
     * POST [body] as JSON to [url] ONCE, with no retry: for a caller that has its own way to
     * handle whatever does not come back 2xx (the lone document write, which hands it to the feed
     * client). A transport failure throws, as [postJson]'s last attempt does.
     */
    suspend fun postJsonOnce(
        url: String,
        body: String,
    ): HttpResp =
        http
            .newCall(
                request()
                    .url(url)
                    .post(body.toRequestBody(jsonMedia))
                    .build(),
            ).await()

    /**
     * POST [body] to [url], retrying transient overload like [postJson]: a body written as it is sent.
     * A non-null [callTimeout] bounds each attempt whole (OkHttp's call timeout: the wait for the
     * headers and the body alike), for a caller whose handler is itself told how long to take
     * (the batch feed, [VespaBatchFeed.CALL_BOUND]); past it the attempt fails as an
     * [IOException], which [send] treats as any other transport failure. Null waits [ANSWER_WAIT],
     * then throws [EngineNeverAnswered]: never sent again by then, since it may have been applied
     * and a later write may have replaced what it wrote.
     */
    suspend fun post(
        url: String,
        body: RequestBody,
        callTimeout: Duration? = null,
    ): HttpResp =
        send(
            request()
                .url(url)
                .post(body)
                .build(),
            callTimeout = callTimeout,
            replayable = false,
        )

    /** [post] to a url parsed once by the caller — the `/search/` path, which would otherwise parse its url per query. */
    suspend fun post(
        url: HttpUrl,
        body: RequestBody,
    ): HttpResp =
        send(
            request()
                .url(url)
                .post(body)
                .build(),
        )

    /**
     * Send [req], briefly retrying transient overload: 5xx (engine load-shed),
     * 429 (document-API pushback past 256 enqueued — not failure), and
     * transport [IOException]s (a body stalling past the read timeout is the
     * same overload arriving as an exception), and a 200 holding nothing. Shared by every read path — one
     * 504/429 page must not abort a full-corpus walk.
     *
     * UNDER A WRITER LOCK ([WriterLockHeld]), NO BACK-OFF FOR A FAILURE, as the id
     * walk does: a 5xx or an [IOException] is asked once, since the back-off
     * (0.5 + 1 + 1.5 s) would be paid with every other writer queued behind this
     * one, and the caller (a batch re-offered, an insert retried) already owns the
     * retry. Measured without this rule (WriterLockRetryHoldTest, mock engine, two
     * runs): a second writer waited 3,060-3,067 ms behind the first's 503 back-off
     * on the batch-feed POST; with it, 59 ms. A 429 is NOT that: it is the document
     * API's queue being full, an engine that is working, and failing the whole
     * commit on it (every locked read asks here: the insert's dup probe, `get`,
     * `stubs`, the version reads) answered a healthy burst `error:`. So a 429 under
     * the lock is asked again after [LOCKED_PUSHBACK_DELAYS_MS] (50 + 100 + 150 ms,
     * 300 ms in all), then surfaced. The answer is surfaced exactly as the last
     * retry's is otherwise: a 5xx/429 returned, an [IOException] thrown. Unlocked
     * callers (walks, reads, the projection drain) keep [QUERY_RETRIES].
     *
     * NO ANSWER AT ALL ([ANSWER_WAIT], [LOCKED_ANSWER_WAIT], or an [EngineDeadline] and its grace)
     * is [EngineNeverAnswered]. Only an unlocked read with no deadline is asked again, once: a lost
     * request's second ask is normally answered, a hopeless query would spend the wait each time,
     * and [replayable] false is a write, whose first send may have been applied.
     */
    private suspend fun send(
        req: Request,
        client: OkHttpClient = http,
        callTimeout: Duration? = null,
        replayable: Boolean = true,
    ): HttpResp {
        val locked = currentCoroutineContext()[WriterLockHeld.Key] != null
        val deadline = currentCoroutineContext()[EngineDeadline]?.timeout
        // A visit and a bounded call end a silence themselves.
        val patience =
            when {
                client !== http || callTimeout != null -> null
                deadline != null -> deadline + deadlineGrace
                locked -> lockedAnswerWait
                else -> answerWait
            }
        val abandoned = currentCoroutineContext()[AbandonedReads]?.takeIf { client === http }
        var attempt = 0
        var lostBefore = false
        while (true) {
            val resp =
                try {
                    val call = client.newCall(req).apply { callTimeout?.let { timeout().timeout(it.toMillis(), TimeUnit.MILLISECONDS) } }
                    if (abandoned != null) {
                        call.await(patience, abandoned)
                    } else if (patience == null) {
                        call.await()
                    } else {
                        withTimeoutOrNull(patience) { call.await() }
                    }
                } catch (e: IOException) {
                    if (locked || attempt++ >= QUERY_RETRIES) throw e
                    delay(500L * attempt)
                    continue
                }
            if (resp == null) {
                if (replayable && !locked && deadline == null && !lostBefore) {
                    lostBefore = true
                    continue
                }
                throw EngineNeverAnswered("vespa gave no answer in $patience: ${req.method} ${req.url.encodedPath}")
            }
            val code = resp.statusCode()
            // An overloaded container also sheds a request as a 200 with no body at all.
            // MEASURED on 8.763 (2026-12-26): 2,000 searches at once came back as up to 124 empty
            // 200s (`content-length: 0`, a json content type) beside its bodiless 503s. No answer
            // asked for here is ever empty, so it is that 503, not the "JSON input: " it decoded to.
            if (code == 200 && resp.isEmpty()) {
                if (locked || attempt++ >= QUERY_RETRIES) throw IOException("vespa answered 200 with an empty body (overloaded): ${req.url.encodedPath}")
                delay(500L * attempt)
                continue
            }
            if (locked) {
                if (code == 429 && attempt < LOCKED_PUSHBACK_DELAYS_MS.size) {
                    delay(LOCKED_PUSHBACK_DELAYS_MS[attempt++])
                    continue
                }
                return resp
            }
            // Under an [EngineDeadline] a 504 is that deadline passing ("Timed out", or a request
            // that spent it in the queue): asking again would spend the whole of it again.
            if (code == 504 && deadline != null) return resp
            if ((code in 500..599 || code == 429) && attempt++ < QUERY_RETRIES) {
                delay(500L * attempt)
                continue
            }
            return resp
        }
    }

    /**
     * A response held as okio segments, never as one array: a 500-hit page is a megabyte, which
     * G1 allocates humongous and answers with a concurrent cycle. [decode] streams a large one off
     * the segments; [body] is the text, for error messages and the paths that still need it.
     */
    internal class HttpResp(
        private val code: Int,
        private val payload: Buffer,
    ) {
        fun statusCode() = code

        fun isEmpty(): Boolean = size == 0L

        /** The payload's length, before [decode] consumed any of it. */
        val size: Long = payload.size

        fun body(): String {
            check(!consumed) { "a large answer is decoded once, off its segments: it has no text left" }
            return text
        }

        private var consumed = false

        private val text by lazy(LazyThreadSafetyMode.NONE) { payload.clone().readUtf8() }

        /**
         * The payload decoded by [deserializer]. A SMALL one — most answers: a feed page, a
         * hydrate, an existence check — goes through the string lexer: the stream path's
         * Reader and buffered lexer were 15-20% of a relay's CPU in a JFR profile, far more
         * than the one String they avoid. Past [STRING_DECODE_MAX_BYTES] the stream path
         * stays, for the reason above: that String would be allocated humongous.
         */
        @OptIn(ExperimentalSerializationApi::class)
        fun <T> decode(
            json: Json,
            deserializer: DeserializationStrategy<T>,
        ): T =
            if (size <= STRING_DECODE_MAX_BYTES) {
                json.decodeFromString(deserializer, payload.clone().readUtf8())
            } else {
                // READ, not cloned: segments go back to the pool as the decoder passes them. A clone
                // kept the whole payload alive beside what was decoded from it: 100 events of 3 MB
                // held 593 MB, and 302 this way. So a large payload is decoded once, and has no
                // [body] afterwards, which only a failed response is asked for.
                check(!consumed) { "a large answer is decoded once, off its segments" }
                consumed = true
                json.decodeFromStream(deserializer, payload.inputStream())
            }

        /**
         * The payload as a page of ids, read off its segments ([IdPageDecoder]); [decodeSearch] when it is not that
         * shape, counted, since a field Vespa adds would send every page there with nothing else to show for it.
         */
        fun decodeIds(): SearchEnvelope = IdPageDecoder.decode(payload) ?: decodeSearch().also { IngestStats.tick(IDS_HANDED_OVER_STAGE) }

        /**
         * The payload as a search answer: [FastSearchDecoder] where it reads the shape, else
         * kotlinx on the same text. A payload past [STRING_DECODE_MAX_BYTES] is never one String,
         * and kotlinx's stream decoder reads it ([decode]): splitting it into hits a byte at a time
         * and hand-decoding each was 14x slower on a page of 500 gift wraps (1 MB: 23.9 ms against
         * 1.7 ms), and still 1.4x once it copied hits in bulk and skipped string bodies, the strict
         * UTF-8 decode of each hit being the part kotlinx's stream does not pay. Through the relay
         * that was every DM and Concord page: 11-23% fewer reads a second.
         */
        fun decodeSearch(): SearchEnvelope {
            if (size > STRING_DECODE_MAX_BYTES) return decode(VESPA_JSON, SearchEnvelope.serializer())
            val text = payload.clone().readUtf8()
            return FastSearchDecoder.decode(text) ?: VESPA_JSON.decodeFromString(SearchEnvelope.serializer(), text)
        }
    }

    /**
     * Bridge OkHttp's async [Call.enqueue] to a cancellable suspend; the body
     * is read on the callback thread inside [Response.use]. INVARIANT:
     * [onResponse] must complete the continuation on EVERY path — OkHttp never
     * routes an exception thrown there to [onFailure] (only logs it), so an
     * unguarded body read that throws would leave this coroutine suspended
     * forever, hanging the single-writer store.
     */
    private suspend fun Call.await(): HttpResp =
        suspendCancellableCoroutine { cont ->
            cont.invokeOnCancellation { val _ = runCatching { cancel() } }
            enqueue(
                object : Callback {
                    override fun onFailure(
                        call: Call,
                        e: IOException,
                    ) {
                        if (!cont.isCancelled) cont.resumeWithException(e)
                    }

                    override fun onResponse(
                        call: Call,
                        response: Response,
                    ) {
                        val result = runCatching { response.read() }
                        if (cont.isCancelled) return
                        result
                            .onSuccess { cont.resume(it) }
                            .onFailure { cont.resumeWithException(it) }
                    }
                },
            )
        }

    /**
     * [await] for a caller under [AbandonedReads]: one that leaves does not reset the stream, and [abandoned] is
     * told of the answer still to come, which is dropped, or reset after [abandonedWait]. Null, with the call
     * cancelled, past [patience].
     */
    private suspend fun Call.await(
        patience: kotlin.time.Duration?,
        abandoned: AbandonedReads,
    ): HttpResp? {
        val answer = CompletableDeferred<HttpResp>()
        currentCoroutineContext().ensureActive()
        enqueue(
            object : Callback {
                override fun onFailure(
                    call: Call,
                    e: IOException,
                ) {
                    answer.completeExceptionally(e)
                }

                override fun onResponse(
                    call: Call,
                    response: Response,
                ) {
                    runCatching { response.read() }.onSuccess { answer.complete(it) }.onFailure { answer.completeExceptionally(it) }
                }
            },
        )
        try {
            val heard = if (patience == null) answer.await() else withTimeoutOrNull(patience) { answer.await() }
            if (heard == null) cancel()
            return heard
        } catch (e: CancellationException) {
            val call = this
            abandoned.add(leftovers.launch { withTimeoutOrNull(abandonedWait) { answer.join() } ?: call.cancel() })
            throw e
        }
    }

    private fun Response.read(): HttpResp =
        use {
            val body = it.body.source()
            // Set here, after the headers: the stream's read timeout
            // also governs the wait for them, which is [send]'s to bound.
            body.timeout().timeout(bodyIdleTimeout.toMillis(), TimeUnit.MILLISECONDS)
            HttpResp(it.code, Buffer().apply { writeAll(body) })
        }

    /** Plain sockets with `tcpNoDelay = true` — see the builder comment. OkHttp calls the no-arg variant and connects the socket itself. */
    private object NoDelaySocketFactory : SocketFactory() {
        private fun on(s: Socket): Socket = s.apply { tcpNoDelay = true }

        override fun createSocket(): Socket = on(Socket())

        override fun createSocket(
            host: String?,
            port: Int,
        ): Socket = on(Socket(host, port))

        override fun createSocket(
            host: String?,
            port: Int,
            localHost: InetAddress?,
            localPort: Int,
        ): Socket = on(Socket(host, port, localHost, localPort))

        override fun createSocket(
            address: InetAddress?,
            port: Int,
        ): Socket = on(Socket(address, port))

        override fun createSocket(
            address: InetAddress?,
            port: Int,
            localAddress: InetAddress?,
            localPort: Int,
        ): Socket = on(Socket(address, port, localAddress, localPort))
    }

    internal companion object {
        /**
         * The largest payload [HttpResp.decode] reads as one String: [stringDecodeMax] of this
         * JVM's G1 region size. 192 KB on the smallest (1 MB) regions, a little under the
         * ~256 KB the profile suggested; a larger heap's larger regions take proportionally
         * larger payloads down the faster string path.
         */
        val STRING_DECODE_MAX_BYTES: Long = stringDecodeMax(g1RegionBytes())

        /** An id page [IdPageDecoder] did not read: an error or a degraded answer, or a shape it should learn. */
        const val IDS_HANDED_OVER_STAGE = "walk.ids.handed-over"

        /** The 1 MB-region answer, and what any JVM that cannot say its region size gets. */
        const val DEFAULT_STRING_DECODE_MAX_BYTES = 192L * 1024

        /**
         * The string-decode ceiling for G1 regions of [regionBytes]: three sixteenths of a
         * region. G1 allocates an object humongous from HALF a region, and the String is UTF-16
         * as soon as one character is outside Latin-1 (an emoji in a note), so it may hold
         * TWICE the payload's bytes — a quarter of a region, less a margin for the array header
         * and the lexer's own buffers, is three sixteenths. 192 KB on 1 MB regions, 768 KB on 4
         * MB. [DEFAULT_STRING_DECODE_MAX_BYTES] when the size is unknown (not G1, or not
         * HotSpot).
         */
        fun stringDecodeMax(regionBytes: Long?): Long = if (regionBytes == null || regionBytes <= 0) DEFAULT_STRING_DECODE_MAX_BYTES else regionBytes * 3 / 16

        /** This JVM's G1 heap region size, or null when it is not running G1 or will not say. */
        private fun g1RegionBytes(): Long? =
            try {
                val hotspot = ManagementFactory.getPlatformMXBean(HotSpotDiagnosticMXBean::class.java)
                if (hotspot.getVMOption("UseG1GC").value != "true") null else hotspot.getVMOption("G1HeapRegionSize").value.toLongOrNull()
            } catch (t: Throwable) {
                // Not HotSpot, no jdk.management, an option renamed: the 1 MB answer.
                null
            }

        /** Concurrent engine requests, total and per host: equal, so the total binds however many endpoints there are. */
        const val MAX_CONCURRENT_REQUESTS = 1024

        /** How long a read whose caller left waits for its answer under [AbandonedReads] before its stream is reset. */
        val ABANDONED_WAIT = 10.seconds

        /** Brief 5xx retries per query (transient engine load-shedding, not correctness); none under a writer lock ([send]). */
        const val QUERY_RETRIES = 3

        /**
         * The pauses before each re-ask of a 429 under a writer lock ([send]): three, 300 ms in all.
         *
         * A 429 is the document API refusing past its queue of 256 enqueued operations. The queue
         * drains at the engine's write rate, and the slowest healthy rate measured for this store
         * is ~860 events/s (benchmark/README.md, concurrent-writer ingest, one writer, one shared
         * 4-core node; the write stage alone ran ~2,000 puts/s), so a full queue drains in about
         * 300 ms: the schedule covers one drain at that rate, three at the write stage's. Short
         * pauses first, since pushback is usually a burst's peak. It is a tenth of the unlocked
         * schedule (0.5 + 1 + 1.5 s) because every other writer waits out these pauses too; an
         * engine still pushing back after 300 ms fails the commit for the caller to re-offer.
         */
        val LOCKED_PUSHBACK_DELAYS_MS = longArrayOf(50L, 100L, 150L)

        /** Visit read deadline; see [visitHttp]. */
        const val VISIT_READ_TIMEOUT_SECONDS = 120L

        /**
         * The idle deadline on a response body, every query and page alike. The
         * no-deadline rule above is for the wait on the engine: Vespa sends
         * nothing until it has an answer, so a read timeout there cuts a slow
         * query. Once the headers are out it is writing a result it already
         * holds, and silence is a stalled stream, not matching. Measured
         * (NosFabrica/vespa-relay#289): one `newestVersions` probe got its
         * headers and part of its body, then nothing for 4 h 40 min, on a
         * connection that kept carrying every other call, so its PINGs never
         * failed. The cut is an IOException [send] retries. 120 s, the visit
         * client's bound for the same failure.
         */
        const val BODY_IDLE_TIMEOUT_SECONDS = 120L

        /**
         * What the engine is given past an [EngineDeadline] to say so itself. An overloaded container
         * loses some requests outright: measured on 8.763 (2026-12-26), 2,000 searches at once with
         * `timeout=20s` left 2 with no headers at 70 s, PINGs still answered. Without a deadline there
         * is nothing to hold the engine to, and the wait is [ANSWER_WAIT].
         */
        val DEADLINE_GRACE = 10.seconds

        /**
         * How long a request with no [EngineDeadline] waits, time queued in this client included.
         * It must never cut a query that is only slow, which looks exactly like a lost one, so it
         * is set by the slowest known and not by how soon a caller would like to hear: the longest
         * single query recorded for this store took about 33 s. Before it a lost request held its
         * caller until a restart. No engine-side `timeout` goes with it: the engine loses requests
         * that carry one too ([DEADLINE_GRACE]), so the client's clock is needed either way.
         */
        val ANSWER_WAIT = 10.minutes

        /**
         * [ANSWER_WAIT] under a writer lock, where every other writer waits too. Still far past the
         * slowest locked query (a deletion round matches and sorts all it has left to remove), and
         * the silence a walk is allowed under the same lock ([VISIT_READ_TIMEOUT_SECONDS]).
         */
        val LOCKED_ANSWER_WAIT = 2.minutes

        /**
         * Liveness in place of read deadlines: unanswered HTTP/2 PINGs fail the
         * connection with a ProtocolException [send] retries, so a black-holed
         * socket dies in seconds while a legitimately long query runs
         * undisturbed — a distinction a deadline cannot make.
         */
        const val PING_INTERVAL_SECONDS = 15L
    }
}

/**
 * A request the engine never answered within the time this client gives it. What became of it is
 * UNKNOWN: a write may have been applied, so nothing may send it again blindly.
 */
internal class EngineNeverAnswered(
    message: String,
) : IOException(message)

/**
 * [id] as ONE path segment of a document-API url (`…/docid/<segment>`), or null
 * when it cannot be one, which a get reads as absent. The ids and keys reaching
 * a get come from signed events whose tags only quartz's length check has seen,
 * and `../../../../../search/?yql=…` would leave the document API for any path
 * on the container. Percent-encoding is not enough: Jetty refuses an encoded
 * `/` with a 400 (so one bad tag would fail a whole deletion), and a whole `.`
 * or `..` segment is a dot segment even encoded. So the segment is allow-listed
 * to what this store's docids are made of: hex ids and pubkeys, and the
 * reputation index's marker keys (letters, digits, `-`, `_`, `.`, `:`).
 */
internal fun docIdSegment(id: String): String? {
    if (id.isEmpty() || id == "." || id == "..") return null
    for (c in id) {
        if (!(c in 'a'..'z' || c in 'A'..'Z' || c in '0'..'9' || c == '-' || c == '_' || c == '.' || c == ':')) return null
    }
    return id
}

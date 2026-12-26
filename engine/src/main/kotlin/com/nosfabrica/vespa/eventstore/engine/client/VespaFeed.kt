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
import ai.vespa.feed.client.FeedClient
import ai.vespa.feed.client.FeedClientBuilder
import ai.vespa.feed.client.OperationParameters
import ai.vespa.feed.client.Result
import ai.vespa.feed.client.ResultParseException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.future.await
import kotlinx.coroutines.withContext
import java.io.IOException
import java.net.URI
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.net.ssl.KeyManager
import javax.net.ssl.SSLContext
import javax.net.ssl.TrustManager

/**
 * The WRITE-side transport to Vespa: builds and tunes the official feed client
 * (HTTP/2 multiplexed, per-doc ordering, retries built in) and reads its
 * health back. What gets written stays in [VespaEventIndex]; this owns the
 * measured connection budget and throttle behavior.
 */
internal class VespaFeed(
    urls: List<String>,
    /**
     * Build the client now rather than on the first write. True for a store
     * that writes, so a feed setting the client refuses (a connection budget
     * past its thread pool) still fails the boot rather than the first write.
     * False for a read-only store, which never writes and so never pays for
     * the client's Jetty pool and HTTP/2 connections at all.
     */
    eager: Boolean = true,
    /** The feed settings; a field left null reads its `VESPA_FEED_*` variable as before ([ClientTuning]). */
    private val tuning: ClientTuning = ClientTuning(),
) {
    /**
     * Connections per endpoint. The tuned 32 is a CLUSTER budget, split across
     * [urls], not multiplied: the client sizes one shared Jetty pool at
     * `max(min(cores, 64), 8) + connectionsPerEndpoint * endpoints` and throws
     * at construction unless that total strictly exceeds the threads leased
     * ("Insufficient configured threads: required=76 < max=76"). Splitting
     * keeps total parallelism — what the figure was measured against —
     * identical however the cluster is named. `VESPA_FEED_CONNECTIONS`
     * overrides per endpoint and is NOT divided (deployment tuning is
     * explicit); it can hit the same ceiling but fails loudly at startup.
     */
    private val connectionsPerEndpoint: Int =
        tuning.feedConnectionsOrEnv()
            ?: (32 / urls.size).coerceAtLeast(1)

    /**
     * `VESPA_FEED_COMPRESSION`: `none` (the default, [ClientTuning.DEFAULT_FEED_COMPRESSION]),
     * `auto` (the client's own default, gzip for any body over 512 bytes) or `gzip`. Read
     * strictly: a misspelling fails at startup rather than silently keeping the default.
     */
    private val compression: FeedClientBuilder.Compression = tuning.feedCompressionOrEnv()

    private val built: Lazy<FeedClient> = lazy { Counting(build(urls.map { URI.create(it) }), unanswered) }

    /** Operations handed to [client] and not yet answered: see [idle]. */
    private val unanswered = AtomicInteger()

    /**
     * True when no operation handed to [client] is still unanswered — counted from the moment it is
     * handed over, so one still waiting in the client's own queue for its dispatcher counts too.
     * The client orders operations on one document; a write that bypasses it may only be sent
     * while this holds, so nothing it could overtake is pending.
     */
    fun idle(): Boolean = unanswered.get() == 0

    /** [inner], counting every put, update and remove in [unanswered] from the call until its future completes. */
    private class Counting(
        private val inner: FeedClient,
        private val unanswered: AtomicInteger,
    ) : FeedClient by inner {
        override fun put(
            documentId: DocumentId,
            documentJson: String,
            params: OperationParameters,
        ): CompletableFuture<Result> = counted { inner.put(documentId, documentJson, params) }

        override fun update(
            documentId: DocumentId,
            updateJson: String,
            params: OperationParameters,
        ): CompletableFuture<Result> = counted { inner.update(documentId, updateJson, params) }

        override fun remove(
            documentId: DocumentId,
            params: OperationParameters,
        ): CompletableFuture<Result> = counted { inner.remove(documentId, params) }

        private inline fun counted(op: () -> CompletableFuture<Result>): CompletableFuture<Result> {
            unanswered.incrementAndGet()
            val future =
                try {
                    op()
                } catch (t: Throwable) {
                    unanswered.decrementAndGet()
                    throw t
                }
            // The counted future, never [future]: its waiters run newest first, so one could wake before the count drops.
            return future.whenComplete { _, _ -> unanswered.decrementAndGet() }
        }
    }

    /**
     * The tuned client. Only construction and health live here; operations go through it, but
     * HANDED to it by [send] / [sendAll], never from a caller's own dispatcher.
     */
    val client: FeedClient get() = built.value

    /** One operation handed to [client] and answered: [sendAll] of one. */
    suspend fun send(op: () -> CompletableFuture<Result>): CompletableFuture<Result> = sendAll(listOf(Unit)) { op() }.single()

    /**
     * [op] applied to each of [items] in order on [Dispatchers.IO], cancellation checked before
     * each: the futures of the operations handed to [client], in [items]' order, every one of
     * them ANSWERED (stored, refused or timed out) by the time this returns or throws.
     *
     * WHATEVER WAS HANDED OVER IS WAITED OUT, for a cancelled caller too, and before one failed
     * operation is reported. The store's rules are query-then-write under its lock, so a write
     * still in flight when the lock is released is one the next holder's reads cannot see: a kind 5
     * found none of a cancelled batch's events stored, removed nothing, and the batch then landed
     * behind the tombstone. The client orders operations on one document, which does not help a
     * remove that is never sent.
     *
     * AN ENGINE THAT STOPS ANSWERING ENDS THE HAND-OVER: at the first operation that timed out or
     * lost its connection ([isSilence]) nothing more is handed over, what was is waited out, and
     * that failure is THROWN, so a caller never holds fewer futures than [items]. An operation's
     * deadline starts when it is handed over and only a window's worth (64 by default) is at once,
     * so without this a frozen engine cost ceil(items / window) deadlines, all of them under the
     * writer lock: 1,000 removes at [VespaEventIndex.FEED_TIMEOUT] were about 8 minutes. Now it is
     * about one deadline, two for an operation handed over just as the first ones failed. A
     * REFUSAL (an unknown column, an absent document, a feed block) is an answer and stops
     * nothing: callers read each one.
     *
     * Handing an operation to the client is NOT asynchronous once its throttle window is full.
     * `HttpRequestStrategy.acquireSlot` (vespa-feed-client 8.781.11) spins
     * `while (inflight >= throttler.targetInflight()) Thread.sleep(1)` on the CALLER's thread, and
     * that window sits at 2 x [connectionsPerEndpoint] x endpoints (64 by default) whenever the
     * engine pushes back. A chunk of [VespaEventIndex.FEED_CHUNK] operations enqueued from the
     * store's own `Dispatchers.Default` therefore held one of its threads for as long as the
     * engine took to answer all but the last window of them — seconds, tens under a feed block —
     * and nothing could stop it: cancellation does not interrupt `Thread.sleep`.
     *
     * [Dispatchers.IO] because that wait is exactly a blocking call: the pool is elastic, so a
     * parked enqueuer costs a thread from the pool made for that rather than one of the cores
     * reads and the store run on (and from `Default`, kotlinx.coroutines documents, the switch
     * usually stays on the same thread and only moves it to the other pool's budget). A dedicated narrower dispatcher
     * would bound nothing worth bounding: every enqueuer waits on the same window, and the writes
     * that enqueue are already few (the store serialises its writers), so a limit would only queue
     * a lone reputation update behind another call's whole chunk.
     *
     * Cancellation is checked between operations, never inside one: interrupting the thread
     * would be worse than waiting, since `enqueue` records the operation as its document's
     * in-flight one BEFORE `acquireSlot`, and an interrupt there leaves that record standing, so
     * every later operation on the document would wait on a future that never completes. A
     * cancelled call therefore enqueues at most the one operation whose slot it is waiting for,
     * then stops handing over and waits for what it did. Order within [items] is enqueue order, which
     * is what the client's per-document ordering keys on.
     */
    suspend fun <T> sendAll(
        items: List<T>,
        op: (T) -> CompletableFuture<Result>,
    ): List<CompletableFuture<Result>> {
        val sent = ArrayList<CompletableFuture<Result>>(items.size)
        val silence = AtomicReference<Throwable?>()
        try {
            withContext(Dispatchers.IO) {
                for (item in items) {
                    ensureActive()
                    if (silence.get() != null) break
                    sent += op(item).also { it.whenComplete { _, e -> if (e != null && e.isSilence()) silence.compareAndSet(null, e) } }
                }
            }
        } finally {
            withContext(NonCancellable) { sent.forEach { val _ = runCatching { it.await() } } }
        }
        currentCoroutineContext().ensureActive()
        if (sent.size < items.size) silence.get()?.let { throw (it as? CompletionException)?.cause ?: it }
        return sent
    }

    /**
     * Whether an operation failed for want of an answer: its deadline passed, or its connection
     * failed past the client's retries. An answer the client could not parse is an [IOException]
     * underneath too, but it is an answer.
     */
    private fun Throwable.isSilence(): Boolean {
        val chain = generateSequence(this) { it.cause }.take(MAX_CAUSES).toList()
        return chain.none { it is ResultParseException } && chain.any { it is TimeoutException || it is IOException }
    }

    init {
        if (eager) {
            val _ = built.value
        }
    }

    private fun build(uris: List<URI>): FeedClient =
        FeedClientBuilder
            .create(uris)
            // Every endpoint plaintext (h2c), so TLS is never spoken, but the client builds an
            // SSL context whatever the scheme. Its own builder loads BouncyCastle and verifies the
            // signed jars that ship it: profiled at a relay's boot, about 1 s of a 1.9 s store
            // open. An inert JDK context costs next to nothing.
            .apply { if (uris.all { it.scheme.equals("http", ignoreCase = true) }) setSslContext(PLAINTEXT_ONLY) }
            // Bursty batched ingest idles at the throttle FLOOR (minInflight =
            // 2 x connectionsPerEndpoint) — the throttler never sustains its
            // upward probe. At 8 connections that floor was ~16 in flight,
            // ~1.2k docs/s with the engine ~5x idle; more connections raise the
            // floor AND real HTTP/2 parallelism, and the throttler still adapts
            // DOWN under pushback. Too many starve the client's own Jetty pool
            // on small-core hosts (see [connectionsPerEndpoint]). The defaults
            // are the measured sweet spot for a small-core single-node host.
            .setConnectionsPerEndpoint(connectionsPerEndpoint)
            .setMaxStreamPerConnection(tuning.feedStreamsOrEnv())
            .setCompression(compression)
            // Jetty asks for gzip on every request, so each ~150-byte ack came back gzipped and
            // was inflated with a fresh Inflater and an unpooled 8 KiB buffer per document.
            // A builder header replaces Jetty's own.
            .addRequestHeader("Accept-Encoding", "identity")
            .apply { tuning.feedInflightFactorOrEnv()?.let { setInitialInflightFactor(it) } }
            .setRetryStrategy(
                object : FeedClient.RetryStrategy {
                    // Bounded: a dead Vespa should surface as failed ops, not a hang.
                    override fun retries() = 5
                },
            )
            // The client's default breaker half-opens after 10 s with no success, and every
            // half-open makes its request strategy replace the whole Jetty cluster (one pool of
            // `feedclient-N` threads and up to one HttpClient per connection). The replaced
            // cluster is closed only by a request on it completing AFTER the swap; one idle at
            // the swap, as it is when its last request was a fast refusal, is never closed, not
            // even by close() (vespa-feed-client 8.781.11, HttpRequestStrategy.ResettableCluster).
            // A feed block's 507s are failures, and any success between them (Vespa still takes
            // removes during a block) re-arms the swap: staging relays kept ~500 such threads an
            // hour of block, for good (#199; FeedClientThreadLeakTest holds one swap). Fused,
            // it never half-opens, so nothing is replaced. What that gives up: the half-open
            // trickle (one dispatch per 100 ms) and its uncounted retries, which [retries]
            // already bounds; the breaker never opened anyway (no doom period was set).
            .setCircuitBreaker(FeedClient.CircuitBreaker.FUSED)
            .build()

    /**
     * One-line feed health: cumulative acks, live in-flight window, per-request
     * latency — tells "engine slow" (big window, high latency) from "client not
     * pushing" (tiny window, low latency) at a glance.
     */
    fun statusLine(): String {
        if (!built.isInitialized()) return "feed idle (no writes yet)"
        val s = client.stats()
        // Non-2xx responses get retried and usually succeed (pushback, not
        // loss); only transport exceptions are worth shouting about.
        val retried = s.responses() - s.successes()
        return "feed ok ${s.successes()} inflight ${s.inflight()} lat ${s.averageLatencyMillis()}ms" +
            (if (retried > 0) " retry $retried" else "") +
            if (s.exceptions() > 0) " EXC ${s.exceptions()}" else ""
    }

    /** Feed operations in flight RIGHT NOW — a gauge, not a counter: it has no cumulative form. */
    fun inflight(): Long = if (built.isInitialized()) client.stats().inflight() else 0

    /** Graceful: waits for in-flight feed operations before closing the connections. */
    fun close() {
        if (built.isInitialized()) client.close(true)
    }

    private companion object {
        /** How deep [isSilence] looks: a failure's chain is three or four long, and one can be a cycle. */
        const val MAX_CAUSES = 8

        /**
         * Trusts no certificate and presents none: for a client whose endpoints are all
         * `http://`, where no handshake ever happens. Empty arrays, not nulls, which would load
         * the default trust store for nothing.
         */
        val PLAINTEXT_ONLY: SSLContext by lazy {
            SSLContext.getInstance("TLS").apply { init(arrayOf<KeyManager>(), arrayOf<TrustManager>(), null) }
        }
    }
}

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
package com.nosfabrica.vespa.eventstore.engine
import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.client.EngineGate
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventSelection
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.engine.query.FuzzyWordGroup
import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import com.nosfabrica.vespa.eventstore.engine.text.StemText
import kotlinx.coroutines.runBlocking
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import org.eclipse.jetty.http.HttpHeader
import org.eclipse.jetty.http2.server.HTTP2CServerConnectionFactory
import org.eclipse.jetty.io.Content
import org.eclipse.jetty.server.Handler
import org.eclipse.jetty.server.HttpConfiguration
import org.eclipse.jetty.server.HttpConnectionFactory
import org.eclipse.jetty.server.Request
import org.eclipse.jetty.server.Response
import org.eclipse.jetty.server.Server
import org.eclipse.jetty.server.ServerConnector
import org.eclipse.jetty.util.Callback
import java.io.ByteArrayOutputStream
import java.io.IOException
import java.net.URLDecoder
import java.nio.ByteBuffer
import java.util.Collections
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPInputStream
import java.util.zip.GZIPOutputStream

/**
 * The slice of Vespa [VespaEventIndex] talks to, backed by an
 * [InMemoryEventIndex]: document-API put/get/remove on `/document/v1` plus
 * `/search/` — whose YQL is PARSED back into an [EventQuery] and evaluated by
 * the reference index. That closes the loop: a query only works over the wire
 * if [EventYql]'s output round-trips through a grammar-faithful parser, and
 * the results must agree with the in-memory spec. (It is still a mock: real
 * Vespa acceptance of the YQL is the deploy-time integration test's job.)
 *
 * Runs on Jetty with HTTP/1.1 AND clear-text HTTP/2 on the same port: the
 * feed client writes over h2c (it refuses HTTP/1.1) while the query side and
 * the feed client's `?dryRun=true` handshake stay plain.
 *
 * One mock is one container. By default it serves both roles, as the bundled
 * package's single cluster does; [servesSearch] and [servesDocumentApi] turn one off, the
 * way a container cluster declaring only `<document-api/>` or only `<search/>`
 * answers the other role's paths with 404. Two mocks sharing one [inner] are
 * then a split deployment over one content cluster.
 */
class MockVespaEngine(
    val inner: InMemoryEventIndex = InMemoryEventIndex(),
    /** Whether this container serves `/search/` (`<search/>`). */
    private val servesSearch: Boolean = true,
    /** Whether this container serves `/document/v1` and the batch handler (`<document-api/>`). */
    private val servesDocumentApi: Boolean = true,
) {
    val url: String get() = "http://127.0.0.1:$port"

    /**
     * Abort the next N response bodies mid-stream: send headers and a fragment of
     * JSON, then fail the exchange so the client's body read throws *after* it has
     * already accepted the response.
     *
     * This is the shape that a stalled engine produces, and it lands in a place
     * ordinary error handling misses: the exception surfaces inside OkHttp's
     * `onResponse` callback, which OkHttp only logs ("Callback failure for call
     * to …") instead of routing to `onFailure`. A client that reads the body there
     * without completing its continuation on the failure path hangs forever.
     */
    @Volatile var abortBodiesMidStream: Int = 0

    /**
     * Stall the next N response bodies mid-stream: send headers and a fragment
     * of JSON, then send nothing more, on a connection that stays up and keeps
     * answering everything else. Nothing fails, so only a client-side deadline
     * on the body ends the read. The shape measured on staging
     * (NosFabrica/vespa-relay#289): an OkHttp thread in `onResponse`, inside
     * `GzipSource`, for 4 h 40 min. The fragment is gzipped when the request
     * asked for gzip, as Vespa does, so a client that asks still has its
     * deadline tested through `GzipSource`. Held exchanges end at [stop].
     */
    @Volatile var stallBodiesMidStream: Int = 0

    /** Answer the next N requests 200 with no body, as an overloaded container answers some searches. */
    @Volatile var emptyAnswers: Int = 0

    /**
     * Hold every answer this long before its headers: an engine still matching,
     * which sends nothing at all until it has a result. 0 answers at once.
     */
    @Volatile var delayAnswersMs: Long = 0

    /**
     * While set, every document WRITE (a document-API or batch-handler POST, PUT or DELETE, but
     * not the feed client's `dryRun` handshake) waits for this latch before it is answered: an
     * engine that has stopped acking, held open for exactly as long as a test wants, where
     * [delayAnswersMs] would be a guess at how long is long enough. [heldWrites] counts arrivals.
     * [stop] releases it.
     */
    @Volatile var holdWrites: CountDownLatch? = null

    /**
     * Answer a request with the status this returns instead of serving it (a 503 from a container
     * shedding load, say), or serve it as usual on null. Asked with the method, the path and the
     * raw query string of every request but the feed client's `dryRun` handshake, before
     * [holdWrites]: a test can refuse exactly the requests it means to, count them, or read what
     * a request asked for. Null (the default) refuses nothing.
     */
    @Volatile var answerWhere: ((method: String, path: String, query: String?) -> Int?)? = null

    /** Document writes that have reached [holdWrites] (whether or not it is still closed). */
    val heldWrites: Int get() = heldWritesCount.get()
    private val heldWritesCount = AtomicInteger()

    /**
     * While above 0, every document-API put (`/document/v1` POST) takes this many microseconds
     * of ONE lane, one put after another: an engine with a fixed write rate (a million over this
     * a second) however many puts are in flight, which queues what it has not reached yet, where
     * [delayAnswersMs] delays every answer in parallel. 0 (the default) writes at once.
     */
    @Volatile var documentPutMicros: Long = 0

    private val documentPutLane = Any()

    /**
     * While above 0, the batch handler spends this many milliseconds per MB (10^6 bytes) of a
     * batch's body before it answers: the upload and parse the real `BatchFeedHandler` finishes
     * before its deadline starts. 0 (the default) answers at once.
     */
    @Volatile var batchBodyMsPerMb: Long = 0

    /**
     * How `/metrics/v2/values` (the headroom probe, [EngineResources][com.nosfabrica.vespa.eventstore.engine.client.EngineResources])
     * is answered: by default one content node at half its memory limit and a quarter of its disk.
     */
    @Volatile var metricsReply: Pair<Int, String> =
        200 to
            """{"nodes":[{"hostname":"mock-0.local","services":[{"name":"vespa.searchnode","metrics":[{"values":""" +
            """{"content.proton.resource_usage.memory.average":0.5,"content.proton.resource_usage.disk.average":0.25}}]}]}]}"""

    /** While set, a metrics request waits for this latch before it is answered: a metrics endpoint that never answers. [stop] releases it. */
    @Volatile var holdMetrics: CountDownLatch? = null

    /** `/metrics/v2/values` requests received (counted on arrival, before [holdMetrics]). */
    val metricsRequests: Int get() = metricsRequestsCount.get()
    private val metricsRequestsCount = AtomicInteger()

    /** Document-API removes served. */
    val documentRemoves: Int get() = documentRemovesCount.get()
    private val documentRemovesCount = AtomicInteger()

    /** The docid (URL-decoded) of every document-API remove, in arrival order — the address, under address-keying. */
    val removedDocIds: MutableList<String> = java.util.concurrent.CopyOnWriteArrayList()

    /**
     * Hold every `id in (…)` lookup — the id-first hydration's document read —
     * this long while it counts as in flight, so [idLookupsInFlightPeak] can say
     * how many a client really overlapped. A gauge rather than a stopwatch: two
     * lookups either overlap inside the hold or they do not, however loaded the
     * machine running the test is. 0 holds nothing.
     */
    @Volatile var holdIdLookupsMs: Long = 0

    /** The most `id in (…)` lookups ever in flight at once while [holdIdLookupsMs] held them. Settable to reset. */
    var idLookupsInFlightPeak: Int
        get() = idLookupsPeak.get()
        set(value) = idLookupsPeak.set(value)
    private val idLookupsPeak = AtomicInteger()
    private val idLookupsInFlight = AtomicInteger()

    @Volatile private var nodeGoneFromVisits = false

    /** The exchanges [stallBodiesMidStream] is holding open. */
    private val stalled = Collections.synchronizedList(ArrayList<Callback>())

    /**
     * Answer every search with a DEGRADED coverage block naming this reason
     * (`"timeout"`, `"match-phase"`, …) instead of a complete one. Real Vespa does
     * this whenever it gives up on a query: HTTP 200, fewer hits, `full: false`.
     * Null (the default) means full coverage.
     */
    @Volatile var degradeCoverage: String? = null

    /**
     * Degrade the next [degradeNextSearches] searches with [transientReason],
     * then answer completely — the shape a cluster settling actually has, and
     * the one a permanent flag cannot express.
     *
     * A caller that treats a partial answer as a verdict about the DATA rather
     * than about the moment cannot be told apart from a correct one without
     * this: both refuse, and only one of them should still be refusing a second
     * later.
     */
    @Volatile var degradeNextSearches: Int = 0

    /**
     * Serve each of the first N matches of a hit search TWICE, side by side, before the yql `limit`
     * (and then `hits`) cuts the page: a bucket move's cut-over, where a read over every cluster meets a moved document in
     * its old owner and its new one.
     */
    @Volatile var repeatFirstHits: Int = 0

    /** What [degradeNextSearches] degrades with. `non-ideal-state` is a cluster still settling. */
    @Volatile var transientReason: String = NON_IDEAL_STATE

    /**
     * Answer every search the way a node a hair short of its target does:
     * `full: false`, a percentage that ROUNDS to 100, and NO `degraded` block —
     * Vespa omits it whenever its own `isDegraded()` is false, which at a
     * rounded 100% with no flag set it is. The one coverage shape that arrives
     * with no reason attached, and the one that used to refuse every read.
     *
     * Composes with [degradeCoverage]: a named reason still wins the percentage
     * and the flags, so a genuinely degraded response stays degraded.
     */
    @Volatile var roundedCompleteCoverage: Boolean = false

    /**
     * The mirror of [roundedCompleteCoverage]: `docs == active`, so the engine
     * says `full: TRUE`, but both sit below `targetActive` — documents the ideal
     * state expects that are not active anywhere yet. Vespa reports that as a
     * sub-100 percentage with `non-ideal-state` set (its
     * `isDegradedByNonIdealState()`), i.e. a response that calls itself full
     * while naming a real hole.
     *
     * [degradeCoverage] wins when both are set — an explicitly named reason is
     * the more specific request.
     */
    @Volatile var nonIdealStateCoverage: Boolean = false

    /**
     * Answer every search the way a container answers while its content node is
     * down: HTTP 200, no hits, `totalCount` 0, a coverage block that calls itself
     * `full` at 100% over `nodes: 0`, and an `errors` entry naming the backend.
     * Real Vespa 8 answered a grouping exactly this way during a content node
     * restart (its plain hit queries came back 503 instead); answering every
     * shape this way here covers both of the client's funnels.
     */
    @Volatile var contentUnreachable: Boolean = false

    /**
     * The next visit finds a content node gone: from then on [contentUnreachable] stands, and until it is
     * cleared every visit leaves out half its documents and says nothing of it, as Vespa 8.763 does.
     */
    @Volatile var nodeDiesOnNextVisit: Boolean = false

    /**
     * Answer every search as real Vespa does in the instant one of several content nodes dies: the
     * answer the others gave, plus one `Backend communication error` naming the dead node. Set
     * [nonIdealStateCoverage] and [answeringNodes] beside it for the coverage block that came with
     * it (measured on a two-node Vespa 8.763.13: coverage 50 with `non-ideal-state` over `nodes: 1`,
     * the live node's hits, HTTP 200).
     */
    @Volatile var nodeDying: Boolean = false

    /**
     * How many of the next searches answer as real Vespa does when a document they matched is
     * removed before its summary is fetched: the other hits, and one [REMOVED_HIT_ERRORS] beside them.
     */
    val removedHitAnswers = AtomicInteger()

    /**
     * An operator-capped query profile (`maxHits` below the match set, the
     * multi-node survival move): serve at most this many hits with the
     * coverage complete and `totalCount` still the whole match set — real
     * Vespa trims a `hits` inside its cap silently. Null (the default) serves
     * whatever was asked.
     */
    @Volatile var hitsCap: Int? = null

    /**
     * The other half of an operator-capped `maxHits`: a request ASKING for more
     * hits than the cap is refused outright — HTTP 400 naming the configured
     * limit, the shape real Vespa answers a `hits` above `maxHits` with — where
     * [hitsCap] models the trim of an answer inside it. A client that sizes a
     * request past VESPA_UNBOUNDED_HITS on its own initiative (an overfetch,
     * not the caller's limit) is the bug this exposes. Null (the default)
     * refuses nothing.
     */
    @Volatile var refuseHitsAbove: Int? = null

    /**
     * Serve streamed visits (`stream=true`) the paged JSON shape instead of
     * JSON Lines — an older Vespa that doesn't speak the streamed protocol.
     * The client must detect the content type and fall back to the paged walk.
     */
    @Volatile var ignoreStreamedVisits: Boolean = false

    /**
     * Refuse `ranking=recency` queries the way a schema deployed before the
     * match-phase profile does (HTTP 400 naming the profile). The client must
     * demote the query to `unranked` and remember, not fail the REQ.
     */
    @Volatile var rejectRecencyProfile: Boolean = false

    /**
     * Refuse `ranking=recency_gated` / `recency_gated_exact` queries the way a
     * schema deployed before the observer gate does (HTTP 400 naming the
     * profile). The client must demote to `unranked` (fail-open, the pre-gate
     * behavior) and remember, not fail the REQ.
     */
    @Volatile var rejectGatedProfile: Boolean = false

    /**
     * Refuse any YQL referencing the near attribute fields (name_near/…) the
     * way a schema deployed before the prefix/fuzzy fix does — real Vespa is
     * HTTP 400 `Could not create query from YQL: Field 'name_near' does not
     * exist` on EVERY search query that names the field. The client must
     * demote to exact + gram matching and remember, not fail the REQ.
     */
    @Volatile var rejectNearFields: Boolean = false

    /** A schema predating the PROTOTYPE `search_text_edge` column (#161): refuses documents and queries naming it. */
    @Volatile var rejectEdgeField: Boolean = false

    /** A schema predating the stemmed body columns ([StemText.FIELDS]): refuses documents and queries naming one. */
    @Volatile var rejectStemFields: Boolean = false

    /** Answer the batch handler's path with 404, as an application package that predates it does. */
    @Volatile var batchHandlerAbsent: Boolean = false

    /**
     * Refuse every write as a content cluster past its disk or memory limit does: the batch handler
     * lists each put `INSUFFICIENT_STORAGE`, and `/document/v1` answers 507. [documentPutAttempts]
     * counts the latter, so a test can see whether a refused batch was re-put document by document.
     */
    @Volatile var feedBlocked: Boolean = false

    /** `/document/v1` puts asked of this mock, refused ones included. */
    val documentPutAttempts =
        java.util.concurrent.atomic
            .AtomicInteger()

    /** Answer the batch handler's updates as a package from before it took them does: each refused before dispatch. */
    @Volatile var batchHandlerPredatesUpdates: Boolean = false

    // The counters below are bumped from Jetty's handler threads, several at once over HTTP/2:
    // a `@Volatile var` and `++` lost increments (a feed client's five concurrent re-sends counted 9).

    /** Batches the batch handler stored. */
    var batchRequests: Int
        get() = batchRequestsCount.get()
        set(value) = batchRequestsCount.set(value)
    private val batchRequestsCount = AtomicInteger()

    /** Requests for a role this container does not serve, answered 404 (see the class KDoc). */
    var wrongRoleRequests: Int
        get() = wrongRoleRequestsCount.get()
        set(value) = wrongRoleRequestsCount.set(value)
    private val wrongRoleRequestsCount = AtomicInteger()

    /**
     * How a document UPDATE is answered, as status and body; null answers it 400 like any other
     * request this mock does not model. What a reputation update meets is the whole point of the
     * tests that set it: Vespa 8 answers an update to a missing document 200, an older one might
     * 404 with the missing-document body, and the client must tell either from a real failure.
     */
    @Volatile var updateReply: Pair<Int, String>? = null

    /** Document updates answered through [updateReply]. */
    var updateRequests: Int
        get() = updateRequestsCount.get()
        set(value) = updateRequestsCount.set(value)
    private val updateRequestsCount = AtomicInteger()

    /**
     * The HTTP version each request arrived on (`HTTP/1.1`, `HTTP/2.0`), as path and version, in
     * arrival order: which transport a client path chose, which no response can show.
     */
    val protocols: MutableList<Pair<String, String>> = Collections.synchronizedList(ArrayList())

    /**
     * The `fieldSet` each document GET asked for (null for none: the whole document), in arrival
     * order. Honoured as Vespa does for a `<doctype>:<field>,…` set: only those fields come back.
     */
    val documentGetFieldSets: MutableList<String?> = Collections.synchronizedList(ArrayList())

    /**
     * The `Accept-Encoding` each request carried (`""` when it had none), as path and header, in
     * arrival order. Whether the client asked for gzip decides whether Vespa spends its rendering
     * threads compressing the answer, and no response the client decodes can show which it asked.
     */
    val acceptEncodings: MutableList<Pair<String, String>> = Collections.synchronizedList(ArrayList())

    /**
     * Each `/search/` answer's YQL with the documents it MATCHED and the hits it SERVED, in arrival
     * order. Matched is the whole match set the query's predicate admits, before its `limit` and
     * before the observer gate (which real Vespa applies in the rank phase, after matching): an
     * `order by` with a limit makes the engine match and sort all of it to pick the top N, so the
     * ratio of the two is what a query cost against what it returned, and no response the client
     * decodes shows it whole (`totalCount` is the whole match set, after the gate). Grouped answers are not booked.
     */
    val matchCounts: MutableList<Triple<String, Int, Int>> = Collections.synchronizedList(ArrayList())

    /** Each update answered through [updateReply], as its path and JSON body, in arrival order. */
    val updates: MutableList<Pair<String, String>> = Collections.synchronizedList(ArrayList())

    /**
     * Document-API visit requests served. Both snapshot paths return the SAME
     * ids, so only this distinguishes which one ran — a correctness assertion
     * cannot, and the choice between them is worth 100x either way.
     */
    var visitRequests: Int
        get() = visitRequestsCount.get()
        set(value) = visitRequestsCount.set(value)
    private val visitRequestsCount = AtomicInteger()

    /**
     * Every `/search/` request's rank profile, in order — what lets a test see
     * WHICH profile served a shape and how many round trips it took, neither of
     * which is visible in the returned documents (the paged recall above the
     * match-phase band is otherwise indistinguishable from one big query).
     */
    val searchRankings: MutableList<String> = java.util.Collections.synchronizedList(mutableListOf())

    /**
     * Refuse queries carrying `presentation.summary=dedup` the way a schema
     * deployed before the attribute-only existence summary does — real Vespa
     * is HTTP 400 with `Summary 'dedup' does not exist` in the error body.
     * The client must demote the existence check to the full-summary search
     * and remember, not fail the batch.
     */
    @Volatile var rejectDedupSummary: Boolean = false

    /**
     * How the schema this mock serves keeps event ids ([IdForm]). On [IdForm.LONGS], the shipped one,
     * a match on the string id is refused outright: real Vespa answers it with no hits and no error,
     * which a test would read as "not stored". A match by a name the form does not declare is the
     * 400 real Vespa gives a field it does not have.
     */
    @Volatile var idForm: IdForm = IdForm.LONGS

    /** On [IdForm.BOTH]: the ids whose documents were stored before the schema derived the words, so have none. */
    val withoutIdWords: MutableSet<String> =
        java.util.concurrent.ConcurrentHashMap
            .newKeySet()

    /** The same for the attribute-only `idtime` and `idtimetag` summaries: the id-first fetch's pages, and every id walk. */
    @Volatile var rejectIdTimeSummary: Boolean = false

    /** The same for the `nip01` summary a full read is sent on as `select *` (a schema deployed before it). */
    @Volatile var rejectEventSummary: Boolean = false

    /** The same for the body-less `eventheader` summary a header walk reads. */
    @Volatile var rejectHeaderSummary: Boolean = false

    /**
     * Answer match-phase queries (`ranking=recency` or `recency_gated`) with
     * only this many hits, marked match-phase-degraded — real Vespa's
     * documented under-delivery on an unevenly distributed corpus ("you risk
     * sometimes getting less than the configured hits back", with no automatic
     * re-run). The client must rerun the query on its exact profile (unranked,
     * or recency_gated_exact) instead of serving the short page; the exact
     * profiles are untouched, so the rerun sees the true answer. 0 = off.
     */
    @Volatile var matchPhaseUnderdeliver: Int = 0

    /**
     * Ids a match-phased answer (`ranking=recency` or `recency_gated`) silently leaves out, as a
     * content node that cut early does, on one node or many: the answer looks whole, and only
     * the exact rerun sees them. Pair with [matchPhaseUnderdeliver] to mark the answer degraded. Empty = off.
     */
    @Volatile var matchPhaseMiss: Set<String> = emptySet()

    /**
     * Nodes reported in [matchPhaseUnderdeliver]'s coverage block. A FULL degraded page proves
     * nothing on any number of them, and the client must rerun it exact.
     */
    @Volatile var matchPhaseNodes: Int = 1

    /**
     * Content nodes reported in an UNDEGRADED answer's coverage block (`coverage.nodes`): how a
     * client learns the cluster's width from the answers it already gets.
     */
    @Volatile var contentNodes: Int = 1

    /**
     * Content nodes that ANSWER, when fewer than [contentNodes]: a node gone, as `coverage.nodes`
     * reports it on every answer (degraded or not) until this is null again. The one thing a
     * client sees of a node leaving and coming back ([nonIdealStateCoverage] is the hole it leaves).
     */
    @Volatile var answeringNodes: Int? = null

    /** Documents an undegraded answer leaves out of the count it says it searched: those of a node gone unreported. */
    @Volatile var hiddenDocuments: Int = 0

    /** Whether the last [matchPhaseCutAboveUntil] match dropped a candidate; read and cleared by the same search. */
    private var cutAboveUntilFired = false

    /**
     * Real Vespa's `recency` match-phase cut keeps a node's newest `max-hits` documents by
     * `created_at` BEFORE a `created_at <= until` bound filters them (why
     * [EventYql.RECENT_UNTIL_HORIZON] exists): with this on, a `recency` read with an `until`
     * matches only those of its newest `ranking.matchPhase.maxHits` (else the profile's
     * [EventYql.MATCH_PHASE_MAX_HITS]) candidates, `until` ignored, that lie at or before it —
     * marked match-phase degraded when the cut dropped anything. Off by default.
     */
    @Volatile var matchPhaseCutAboveUntil: Boolean = false

    /**
     * Vespa's SORTING DEGRADER: a query that orders by `created_at` is cut —
     * one hit, match-phase degraded — unless it carries
     * `sorting.degrading=false`, on any profile, because the sort key is a
     * single-value numeric fast-search attribute. Measured on staging
     * 2026-09-12 ([EventYql.SORT_DEGRADING]): the id walk's 30-day page came
     * back at 3% coverage without the flag and 100% with it.
     *
     * Modelled on `unranked` only: the match-phase profiles already degrade
     * under [matchPhaseUnderdeliver], and the flag measured as a no-op on them
     * (their schema match-phase governs). Off by default so every other test
     * keeps the engine it had.
     */
    @Volatile var degradeSortedUnranked: Boolean = false

    /**
     * The sorting degrader as real Vespa bounds it: a query sorted by `created_at`, on the id
     * walk's two profiles, that matches more than its `ranking.matchPhase.maxHits` is cut unless it
     * carries `sorting.degrading=false`. The answer is a full-looking page with every third match
     * missing, marked match-phase degraded, so a walk that keeps any of it loses ids. Off by default.
     */
    @Volatile var cutSortsPastMaxHits: Boolean = false

    /**
     * The match counts of sorted id-walk queries sent with `sorting.degrading=false`: what the
     * engine sorts whole, in memory, on every node.
     */
    val uncutSorts: MutableList<Int> = Collections.synchronizedList(ArrayList())

    /**
     * Cut — one hit, match-phase degraded, as [degradeSortedUnranked] cuts — every non-grouped
     * search whose YQL this answers true for: a cut placed on ONE query of a walk, where
     * [degradeCoverage] cuts every query and [degradeSortedUnranked] none the walk sends. Null
     * (the default) places none.
     */
    @Volatile var cutWhere: ((yql: String) -> Boolean)? = null

    /**
     * A search whose yql [holdSearchWhere] picks waits on [holdSearches] (at most 10s) before it is
     * answered: how a test shows a read does not wait on a query it has no need of.
     */
    @Volatile var holdSearchWhere: ((yql: String) -> Boolean)? = null

    @Volatile var holdSearches: CountDownLatch? = null

    /** The groups the last tag-value grouping was served: what the query container held to answer it. */
    @Volatile var tagGroupsServed: Int = 0
        private set

    /**
     * The relevance a hit is served with, and the order hits come back in
     * when set — the descent decides on the K-th hit's score, so a test of it
     * needs scores that mean something. Null (the default) serves 0.0 and
     * the recency order every other test expects.
     */
    @Volatile var relevanceOf: ((EventDoc) -> Double)? = null

    /**
     * THE OBSERVER GATE, modelled as far as a mock can: authors whose events a
     * query ranked by a GATING profile drops — the recency-gated pair, the trust
     * sorts and `search`, whenever the request carries `query(min_rank)`, which
     * is the `user_score >= min_rank` drop-limit real Vespa applies there
     * (EventYql.gateFloor). The mock holds no reputation tensors, so WHO is below
     * the floor is the test's to say. A document-API visit is not a search and
     * is never gated — exactly real Vespa's asymmetry, and the one a gated walk
     * must not fall through. While it is set, an EMPTY lens (`query(user_q)`
     * = `{}`, what an unresolved observer sends) trusts nobody and drops every
     * document, as real Vespa's empty tensor scores every author 0 — so a read
     * that forgot to resolve its lens shows. Empty (the default) gates nobody.
     */
    @Volatile var belowFloorAuthors: Set<String> = emptySet()

    /** Every `/search/` request's parameters, in order — a test reads the rung each query of a descent asked for. */
    val searchRequests = java.util.concurrent.CopyOnWriteArrayList<Map<String, String>>()

    /** Every JSON `select` query this mock refused, as its request body. */
    val selectRequests = java.util.concurrent.CopyOnWriteArrayList<String>()

    /** False answers a request naming a `searchChain` as a package without that chain does: 400, by Vespa's wording. */
    @Volatile var knowsLeanChain = true

    /**
     * Serve recall hits with the id order REVERSED within each equal-created_at
     * group — the engine's single-key sort leaves tie order ARBITRARY, and the
     * client must restore `id asc` (and exact boundary membership under a
     * limit) itself. Reversal is the adversarial arbitrary order: any client
     * that leans on the mock's naturally sorted ties passes by accident; one
     * that resolves them works against real Vespa too.
     */
    @Volatile var scrambleTieOrder: Boolean = false

    /**
     * Cut the NEXT streamed visit response after this many put lines,
     * mid-bucket and without a final marker — a broken connection. The client
     * must resume from the last continuation token it saw and deliver the
     * complete set exactly once (the cut bucket re-streams in full; its
     * pre-cut docs were never certified). One-shot: resets to 0 when it fires.
     */
    @Volatile var cutStreamedVisitAfterDocs: Int = 0

    private class Reply(
        val status: Int,
        val body: String,
        val contentType: String = "application/json",
    )

    private val server =
        Server().apply {
            val config = HttpConfiguration()
            addConnector(
                ServerConnector(this, HttpConnectionFactory(config), HTTP2CServerConnectionFactory(config)).apply {
                    host = "127.0.0.1"
                    port = 0
                },
            )
            handler =
                object : Handler.Abstract() {
                    override fun handle(
                        request: Request,
                        response: Response,
                        callback: Callback,
                    ): Boolean {
                        protocols += request.httpURI.path to request.connectionMetaData.httpVersion.asString()
                        val acceptEncoding = request.headers.get(HttpHeader.ACCEPT_ENCODING) ?: ""
                        acceptEncodings += request.httpURI.path to acceptEncoding
                        delayAnswersMs.takeIf { it > 0 }?.let { Thread.sleep(it) }
                        if (abortBodiesMidStream > 0) {
                            abortBodiesMidStream--
                            response.status = 200
                            response.headers.put(HttpHeader.CONTENT_TYPE, "application/json")
                            // A length the fragment below will never satisfy, so the
                            // client commits to reading more than will ever arrive.
                            response.headers.put(HttpHeader.CONTENT_LENGTH, 4096L)
                            Content.Sink.write(response, false, """{"root":{"children":[""", Callback.NOOP)
                            callback.failed(IOException("simulated mid-body abort"))
                            return true
                        }
                        if (emptyAnswers > 0) {
                            emptyAnswers--
                            response.status = 200
                            response.headers.put(HttpHeader.CONTENT_TYPE, "application/json")
                            callback.succeeded()
                            return true
                        }
                        if (stallBodiesMidStream > 0) {
                            stallBodiesMidStream--
                            response.status = 200
                            response.headers.put(HttpHeader.CONTENT_TYPE, "application/json")
                            val fragment = """{"root":{"children":[""".encodeToByteArray()
                            // Gzipped only when asked, as Vespa does (measured on staging 2026-11-13: no
                            // Content-Encoding without `Accept-Encoding: gzip`).
                            val bytes =
                                if ("gzip" in acceptEncoding) {
                                    response.headers.put(HttpHeader.CONTENT_ENCODING, "gzip")
                                    // SYNC_FLUSH puts the fragment on the wire without ending the gzip member.
                                    val gzipped = ByteArrayOutputStream()
                                    GZIPOutputStream(gzipped, true).apply {
                                        write(fragment)
                                        flush()
                                    }
                                    gzipped.toByteArray()
                                } else {
                                    fragment
                                }
                            response.write(false, ByteBuffer.wrap(bytes), Callback.NOOP)
                            stalled += callback
                            return true
                        }
                        val reply =
                            try {
                                // The feed client gzips its request bodies; real Vespa inflates them.
                                val raw = Content.Source.asInputStream(request).readBytes()
                                val body =
                                    if (request.headers.get(HttpHeader.CONTENT_ENCODING) == "gzip") {
                                        GZIPInputStream(raw.inputStream()).readBytes().decodeToString()
                                    } else {
                                        raw.decodeToString()
                                    }
                                handle(request.method, request.httpURI.path, request.httpURI.query, body)
                            } catch (e: Exception) {
                                Reply(500, buildJsonObject { put("message", e.toString()) }.toString())
                            }
                        response.status = reply.status
                        response.headers.put(HttpHeader.CONTENT_TYPE, reply.contentType)
                        Content.Sink.write(response, true, reply.body, callback)
                        return true
                    }
                }
            start()
        }

    val port: Int get() = (server.connectors[0] as ServerConnector).localPort

    fun stop() {
        holdWrites?.countDown()
        holdMetrics?.countDown()
        synchronized(stalled) {
            stalled.forEach { it.failed(IOException("mock stopped")) }
            stalled.clear()
        }
        server.stop()
    }

    private fun handle(
        method: String,
        path: String,
        rawQuery: String?,
        body: String,
    ): Reply {
        if (method == "GET" && path == "/metrics/v2/values") {
            metricsRequestsCount.incrementAndGet()
            holdMetrics?.await()
            return metricsReply.let { (status, body) -> Reply(status, body) }
        }
        val documentPath = path.startsWith("/document/v1/") || path == "/eventstore/v1/feed"
        if ((documentPath && !servesDocumentApi) || (path == "/search/" && !servesSearch)) {
            wrongRoleRequestsCount.incrementAndGet()
            // What real Vespa answers: the document API's own refusal is JSON with an error code,
            // an unbound path (a /search/ with no <search/>) is the HTTP server's HTML page.
            return if (documentPath) {
                Reply(404, """{"error-code":"NOT_FOUND","message":"Document API is not configured in this cluster"}""")
            } else {
                Reply(404, "<html><body>404 Not Found</body></html>", contentType = "text/html")
            }
        }
        // The feed client opens with a no-op handshake request (?dryRun=true).
        if (rawQuery.orEmpty().contains("dryRun=true")) return Reply(200, "{}")
        answerWhere?.invoke(method, path, rawQuery)?.let { return Reply(it, """{"message":"refused by the mock (answerWhere)"}""") }
        holdWrites?.takeIf { documentPath && method in WRITE_METHODS }?.let {
            heldWritesCount.incrementAndGet()
            it.await()
        }
        // How a store keys its documents is a marker of its own ([com.nosfabrica.vespa.eventstore.engine.client.KeyingMarker]),
        // and this one keys them as [inner] does.
        if (method == "GET" && path == "/document/v1/reputation/reputation/docid/document-keying") {
            val stage = if (inner.supersedesViaPut) "address" else "event-id"
            return Reply(200, """{"pathId":"$path","fields":{"pubkey":"document-keying","influence_scores":{"type":"tensor<int8>(observer{})","cells":{"$stage":1}}}}""")
        }
        val docPrefix = "/document/v1/event/event/docid/"
        updateReply?.takeIf { method == "PUT" && path.startsWith("/document/v1/") }?.let { (status, reply) ->
            updateRequestsCount.incrementAndGet()
            updates += path to body
            return Reply(status, reply)
        }
        return when {
            // The one event update the store sends: a document's own id assigned to it again, which
            // is what makes Vespa derive its words (IdWordsBackfill).
            method == "PUT" && path.startsWith(docPrefix) -> {
                val docId = URLDecoder.decode(path.removePrefix(docPrefix), Charsets.UTF_8)
                val id = Regex("""^\{"fields":\{"id":\{"assign":"([0-9a-f]{64})"}}}$""").find(body)?.groupValues?.get(1)
                if (id == null || rawQuery?.let { params(it)["condition"] } != "event.id == \"$id\"") return Reply(400, """{"message":"mock: unmodelled event update $body"}""")
                val holds = runBlocking { inner.get(docId) }?.id == id
                if (holds) withoutIdWords -= id
                if (holds) Reply(200, """{"id":"$path"}""") else Reply(412, """{"message":"TEST_AND_SET_CONDITION_FAILED"}""")
            }

            method == "POST" && path.startsWith(docPrefix) -> {
                documentPutAttempts.incrementAndGet()
                documentPutMicros.takeIf { it > 0 }?.let { micros -> synchronized(documentPutLane) { TimeUnit.MICROSECONDS.sleep(micros) } }
                if (feedBlocked) return Reply(507, """{"pathId":"$path","message":"[UNKNOWN(251009) @ tcp/vespa:19115/default]: ReturnCode(NO_SPACE, External feed is blocked due to resource exhaustion)"}""")
                val fields =
                    Json
                        .parseToJsonElement(body)
                        .jsonObject
                        .getValue("fields")
                        .jsonObject
                refusal(fields)?.let { return it }
                val condition = rawQuery?.let { params(it)["condition"] }
                if (condition != null) return conditionalPut(path, path.removePrefix(docPrefix), condition, rawQuery.contains("create=true"), EventDoc.fromSummary(fields))
                runBlocking { inner.put(EventDoc.fromSummary(fields)) }
                Reply(200, """{"id":"$path"}""")
            }

            // The bundled batch handler (BatchFeedHandler): a JSON array of `{"put": id, "fields": …}`.
            // Like the real one, a field the schema lacks fails the WHOLE batch before anything is
            // stored (the document parser refuses it), and the answer comes once every put is done.
            // An `{"update": id, …}` is answered as [updateReply] answers one on /document/v1, and
            // recorded the same way; a missing-document 404 there is a done no-op here, as the
            // real handler's document API answers it.
            method == "POST" && path == "/eventstore/v1/feed" -> {
                if (batchHandlerAbsent) return Reply(404, """{"message":"no handler"}""")
                batchBodyMsPerMb.takeIf { it > 0 }?.let { Thread.sleep(body.encodeToByteArray().size * it / 1_000_000) }
                val all = Json.parseToJsonElement(body).jsonArray.map { it.jsonObject }
                if (all.any { "update" in it }) {
                    batchRequestsCount.incrementAndGet()
                    if (batchHandlerPredatesUpdates) {
                        return Reply(200, """{"count":${all.size},"failed":[${all.indices.joinToString(",") { """{"index":$it,"outcome":"REJECTED","message":"only put and remove are supported, not DocumentUpdate"}""" }}]}""")
                    }
                    val failed =
                        all.mapIndexedNotNull { i, op ->
                            val id = op.getValue("update").jsonPrimitive.content
                            val (namespace, rest) = id.removePrefix("id:").split(":", limit = 2)
                            val (doctype, docId) = rest.split("::", limit = 2)
                            updateRequestsCount.incrementAndGet()
                            updates += "/document/v1/$namespace/$doctype/docid/$docId" to buildJsonObject { put("fields", op.getValue("fields")) }.toString()
                            val (status, reply) = updateReply ?: (400 to "unmodelled")
                            i.takeUnless { status == 200 || (status == 404 && reply.trimStart().startsWith("{") && "error-code" !in reply) }
                        }
                    return Reply(200, """{"count":${all.size},"failed":[${failed.joinToString(",") { """{"index":$it,"outcome":"ERROR"}""" }}]}""")
                }
                val ops = all.map { it.getValue("fields").jsonObject }
                if (feedBlocked) {
                    return Reply(200, """{"count":${all.size},"failed":[${all.indices.joinToString(",") { """{"index":$it,"outcome":"INSUFFICIENT_STORAGE","message":"ReturnCode(NO_SPACE, External feed is blocked due to resource exhaustion)"}""" }}]}""")
                }
                ops.firstNotNullOfOrNull { refusal(it) }?.let { return it }
                batchRequestsCount.incrementAndGet()
                // A put may carry a test-and-set condition, which the real handler's JSON feed
                // reader passes through; one that fails is listed CONDITION_FAILED, not written.
                val failed = ArrayList<Int>()
                all.forEachIndexed { i, op ->
                    val doc = EventDoc.fromSummary(ops[i])
                    val condition = op["condition"]?.jsonPrimitive?.content
                    if (condition == null) {
                        runBlocking { inner.put(doc) }
                    } else {
                        val docId =
                            op
                                .getValue("put")
                                .jsonPrimitive.content
                                .substringAfter("::")
                        val holds = putIfConditionHolds(docId, condition, doc, create = op["create"]?.jsonPrimitive?.content == "true") ?: return Reply(400, """{"message":"mock: unsupported test-and-set condition '$condition'"}""")
                        if (!holds) failed += i
                    }
                }
                Reply(200, """{"count":${ops.size},"failed":[${failed.joinToString(",") { """{"index":$it,"outcome":"CONDITION_FAILED","message":"${refusedAt(all[it])}"}""" }}]}""")
            }

            method == "DELETE" && path.startsWith(docPrefix) -> {
                documentRemovesCount.incrementAndGet()
                val docId = URLDecoder.decode(path.removePrefix(docPrefix), Charsets.UTF_8)
                removedDocIds += docId
                val condition = rawQuery?.let { params(it)["condition"] }
                if (condition == null) {
                    runBlocking { removeAt(docId) }
                    Reply(200, """{"id":"$path"}""")
                } else {
                    val wanted = Regex("""^event\.id\s*==\s*"([0-9a-f]{64})"$""").find(condition.trim())?.groupValues?.get(1)
                    val at = wanted?.let { runBlocking { inner.get(it) } }?.takeIf { it.id == docId || it.addressOrNull() == docId }
                    if (wanted == null) return Reply(400, """{"message":"mock: unsupported test-and-set condition '$condition'"}""")
                    at?.let { runBlocking { inner.remove(it.id) } }
                    // Vespa 8.763.13, measured: 412 for a missing document as for one holding another event.
                    if (at != null) Reply(200, """{"id":"$path"}""") else Reply(412, """{"pathId":"$path","id":"id:event:event::$docId","message":"ReturnCode(TEST_AND_SET_CONDITION_FAILED)"}""")
                }
            }

            method == "GET" && path.startsWith(docPrefix) -> {
                // Address-keyed, a replaceable is not at its event id.
                val docId = URLDecoder.decode(path.removePrefix(docPrefix), Charsets.UTF_8)
                val doc =
                    if (inner.supersedesViaPut && ':' in docId) {
                        runBlocking { inner.search(EventQuery()) }.firstOrNull { it.addressOrNull() == docId }
                    } else {
                        runBlocking { inner.get(docId) }?.takeUnless { inner.supersedesViaPut && it.addressOrNull() != null }
                    }
                val fieldSet = rawQuery?.let { params(it)["fieldSet"] }
                documentGetFieldSets += fieldSet
                if (doc == null) {
                    // Real Vespa's shape for a missing document: the path and the id, no error code.
                    Reply(404, """{"pathId":"$path","id":"id:event:event::${path.removePrefix(docPrefix)}"}""")
                } else {
                    val fields = doc.indexFields()
                    val asked = fieldSet?.substringAfter("event:", "")?.split(',')?.toSet()
                    Reply(
                        200,
                        buildJsonObject {
                            put("id", path)
                            put("fields", if (asked == null) fields else JsonObject(fields.filterKeys { it in asked }))
                        }.toString(),
                    )
                }
            }

            // The visit walk: /document/v1/…/docid (no doc id) with a selection.
            method == "GET" && path == docPrefix.removeSuffix("/") -> {
                visitRequestsCount.incrementAndGet()
                visit(params(rawQuery.orEmpty()))
            }

            method == "GET" && path == "/search/" -> {
                search(params(rawQuery.orEmpty()))
            }

            // The real client POSTs its queries (URL-length safety); the body is
            // a flat JSON object of the same request parameters.
            method == "POST" && path == "/search/" -> {
                val json = Json.parseToJsonElement(body).jsonObject
                // This mock interprets YQL only, so it answers a JSON `select` query as an engine
                // that does not take one: 400, which the client meets by asking the same query as
                // YQL and sending YQL from then on. The refused request is kept, so a test can see
                // the client tried `select` first.
                if ("select" in json) {
                    selectRequests += json.toString()
                    val chain = json["searchChain"]?.jsonPrimitive?.content
                    if (chain != null && !knowsLeanChain) {
                        Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"No search chain named '$chain' was found"}]}}""")
                    } else {
                        Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"this mock does not take select queries"}]}}""")
                    }
                } else {
                    search(json.mapValues { (_, v) -> v.jsonPrimitive.content })
                }
            }

            else -> {
                Reply(400, """{"message":"unexpected request: $method $path"}""")
            }
        }
    }

    /**
     * The 400 a schema predating a fed column answers a document carrying it — the whole
     * DOCUMENT, not just a query, and with a different message than the YQL parser's (verified
     * against real Vespa 29: `Field 'name_near' is not defined in document type 'event'`). Feeding
     * one of these is how a library upgrade meets a cluster whose schema was not redeployed.
     */
    private fun refusal(fields: JsonObject): Reply? {
        val nearField = fields.keys.firstOrNull { it in FuzzyWordGroup.ALL_NEAR_FIELDS }
        if (rejectNearFields && nearField != null) {
            return Reply(400, """{"message":"Field '$nearField' is not defined in document type 'event'"}""")
        }
        if (rejectEdgeField && FuzzyWordGroup.EDGE_FIELD in fields) {
            return Reply(400, """{"message":"Field '${FuzzyWordGroup.EDGE_FIELD}' is not defined in document type 'event'"}""")
        }
        val stemField = fields.keys.firstOrNull { it in StemText.FIELDS }
        if (rejectStemFields && stemField != null) {
            return Reply(400, """{"message":"Field '$stemField' is not defined in document type 'event'"}""")
        }
        return null
    }

    private fun search(params: Map<String, String>): Reply {
        if (contentUnreachable) return Reply(200, CONTENT_UNREACHABLE)
        val reply = searchAnswer(params)
        if (reply.status != 200) return reply
        val errors =
            when {
                nodeDying -> NODE_DYING_ERRORS
                removedHitAnswers.getAndUpdate { maxOf(0, it - 1) } > 0 -> REMOVED_HIT_ERRORS
                else -> return reply
            }
        // The answer as it was, plus the error beside it.
        val root = Json.parseToJsonElement(reply.body).jsonObject
        val inner = root.getValue("root").jsonObject
        return Reply(200, JsonObject(root + ("root" to JsonObject(inner + ("errors" to Json.parseToJsonElement(errors))))).toString())
    }

    /** Whether the gate finds the lid-space compaction marker stored. */
    @Volatile var compactionMarked = false

    private fun searchAnswer(sent: Map<String, String>): Reply {
        if ("\"${EngineGate.COMPACTION_MARKER}\"" in sent["yql"].orEmpty()) {
            return Reply(200, """{"root":{"fields":{"totalCount":${if (compactionMarked) 1 else 0}},"coverage":{"coverage":100,"documents":1,"full":true,"nodes":1}}}""")
        }
        val raw = sent["yql"] ?: return Reply(400, """{"message":"missing yql"}""")
        if (idForm == IdForm.LONGS && MockIdWords.matchesByString(raw)) return Reply(500, """{"message":"mock: the string id is no attribute here, so this matches nothing: $raw"}""")
        MockIdWords.undeclared(raw, idForm)?.let { return Reply(400, """{"message":"Could not create query from YQL: Field '$it' does not exist."}""") }
        idWordsAnswer(raw)?.let { return it }
        val params = sent + ("yql" to MockIdWords.selecting(MockIdWords.toHex(raw) { runBlocking { inner.search(EventQuery()) }.map { it.id } }, sent["presentation.summary"]))
        PROFILE_ONLY_PARAMS.firstOrNull { it in params }?.let {
            return Reply(400, """{"message":"$it must be specified in a query profile."}""")
        }
        // A schema deployed before the `recency` match-phase profile: real
        // Vespa 400s the query naming the missing profile, and the client must
        // demote to unranked instead of failing the REQ.
        if (rejectRecencyProfile && params["ranking"] == "recency") {
            return Reply(400, """{"message":"Requested rank profile 'recency' is undefined for document type 'event'"}""")
        }
        // A schema deployed before the observer gate: both gated profiles are
        // unknown to it, and real Vespa 400s naming whichever was requested.
        if (rejectGatedProfile && (params["ranking"] == "recency_gated" || params["ranking"] == "recency_gated_exact")) {
            return Reply(400, """{"message":"Requested rank profile '${params["ranking"]}' is undefined for document type 'event'"}""")
        }
        val yql = params.getValue("yql")
        if (holdIdLookupsMs > 0 && " where id in (" in yql) {
            idLookupsPeak.accumulateAndGet(idLookupsInFlight.incrementAndGet(), ::maxOf)
            try {
                Thread.sleep(holdIdLookupsMs)
            } finally {
                idLookupsInFlight.decrementAndGet()
            }
        }
        params["ranking"]?.let { searchRankings += it }
        searchRequests += params
        if (holdSearchWhere?.invoke(yql) == true) holdSearches?.await(10, TimeUnit.SECONDS)
        // The existence check rides a dedicated attribute-only summary class; a
        // schema deployed before it 400s naming the class (verified against
        // real Vespa: `Summary 'dedup' does not exist`).
        val dedupSummary = params["presentation.summary"] == "dedup"
        if (dedupSummary && rejectDedupSummary) {
            return Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"Summary 'dedup' does not exist"}]}}""")
        }
        val summaryClass = params["presentation.summary"]
        if ((summaryClass == "idtime" || summaryClass == "idtimetag") && rejectIdTimeSummary) {
            return Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"Summary '$summaryClass' does not exist"}]}}""")
        }
        if (summaryClass == "nip01" && rejectEventSummary) {
            return Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"Summary 'nip01' does not exist"}]}}""")
        }
        if (summaryClass == EventYql.SUMMARY_HEADER && rejectHeaderSummary) {
            return Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"Summary '$summaryClass' does not exist"}]}}""")
        }
        // What a hit carries is its summary class's fields, as real Vespa serves them: the
        // attribute-only classes have no content, sig or tags, so a page resolved off them
        // must read its documents by id. The default summary carries everything.
        val summaryKeys = SUMMARY_CLASS_FIELDS[summaryClass]
        // A schema predating the near attribute fields: real Vespa rejects the
        // whole query the moment the YQL names an unknown field.
        if (rejectNearFields && "name_near" in yql) {
            return Reply(400, """{"message":"Could not create query from YQL: Field 'name_near' does not exist."}""")
        }
        if (rejectEdgeField && FuzzyWordGroup.EDGE_FIELD in yql) {
            return Reply(400, """{"message":"Could not create query from YQL: Field '${FuzzyWordGroup.EDGE_FIELD}' does not exist."}""")
        }
        StemText.FIELDS.firstOrNull { rejectStemFields && it in yql }?.let { field ->
            return Reply(400, """{"message":"Could not create query from YQL: Field '$field' does not exist."}""")
        }
        val hits = params["hits"]?.toIntOrNull() ?: 10
        refuseHitsAbove?.let { max ->
            if (hits > max) return Reply(400, """{"root":{"errors":[{"code":4,"summary":"Invalid query parameter","message":"$hits hits requested, configured limit: $max."}]}}""")
        }
        // The exact-count query (EventYql.buildCount): "… limit 0 | all(output(count()))".
        // The author list/histogram (EventYql.buildDistinctAuthors): "… |
        // all(group(pubkey) each(output(count())))" — the `each(...)` is what
        // asks for one leaf group per author, and the group VALUES are the
        // whole point: a shape that emitted only a bare count would hand the
        // client a grouplist with no values, i.e. "no authors".
        // Both scan the FULL match set, so ignore the hit-limiting `limit 0`.
        val isCount = yql.contains("all(output(count()))")
        val isAuthorHistogram = yql.contains("group(pubkey)") && yql.contains("each(output(count()))")
        // The newest-version groupings (EventYql.buildNewestVersions / buildVersionCensus):
        // author -> its newest second -> every id at it, each author with its version count.
        val isNewestVersions = yql.contains("group(pubkey)") && yql.contains("group(created_at) max(1)")
        // The tag-value grouping (EventYql.buildDistinctTagValues): one leaf group per pair, those its
        // filter() admits, no more than its max(). Without either clause, every pair, as real Vespa.
        val isTagHistogram = yql.contains("group(tag_index)")
        val grouped = isCount || isAuthorHistogram || isNewestVersions || isTagHistogram
        val query = MockYql.parse(yql.substringBefore("|").trim(), params).let { if (grouped) it.copy(limit = null) else it }
        val gates = belowFloorAuthors.isNotEmpty() && params["ranking"] in GATING_PROFILES && "ranking.features.query(min_rank)" in params
        // The limit cut must be applied AFTER any tie scrambling: real Vespa's
        // single-key sort picks boundary-tie MEMBERSHIP arbitrarily, and a cut
        // inside the reference's tiebroken order would hide exactly the bug
        // [scrambleTieOrder] exists to surface.
        // What the predicate MATCHES, before the gate: real Vespa matches a
        // below-floor author's documents and drops them in the rank phase, so
        // they cost the engine the same — [matchCounts] books this, not what
        // the gate let through.
        val cutAboveUntil = matchPhaseCutAboveUntil && !grouped && params["ranking"] == "recency" && query.until != null
        val matched =
            if (cutAboveUntil) {
                val depth = params[EventYql.P_MATCH_PHASE_MAX_HITS]?.toIntOrNull() ?: EventYql.MATCH_PHASE_MAX_HITS
                val candidates = runBlocking { inner.search(query.copy(until = null, limit = null)) }
                candidates.take(depth).filter { it.createdAt <= query.until }.also { if (candidates.size > depth) cutAboveUntilFired = true }
            } else {
                runBlocking { inner.search(query.copy(limit = null)) }
            }
        val admitted =
            matched
                .let { docs ->
                    when {
                        !gates -> docs
                        params["ranking.features.query(user_q)"] == "{}" -> emptyList()
                        else -> docs.filter { it.pubkey !in belowFloorAuthors }
                    }
                }.let { docs ->
                    val matchPhased = params["ranking"] == "recency" || params["ranking"] == "recency_gated"
                    if (matchPhased && matchPhaseMiss.isNotEmpty()) docs.filter { it.id !in matchPhaseMiss } else docs
                }.let { docs -> relevanceOf?.let { score -> docs.sortedByDescending(score) } ?: docs }
                .let { sorted ->
                    if (scrambleTieOrder && !grouped) {
                        // created_at groups stay newest-first; ids within each
                        // group flip — see [scrambleTieOrder].
                        sorted.groupBy { it.createdAt }.values.flatMap { it.reversed() }
                    } else {
                        sorted
                    }
                }
        // Repeats BEFORE the yql limit: real Vespa merges every cluster's hits, repeats and all, and
        // then cuts the page at the query's `limit`, which wins over the `hits` parameter.
        val repeated = if (repeatFirstHits > 0 && !grouped) admitted.flatMapIndexed { i, d -> if (i < repeatFirstHits) listOf(d, d) else listOf(d) } else admitted
        // `order by created_at asc` (EventYql.buildOldest): oldest first, before the limit.
        val ordered = if (" order by created_at asc" in yql) repeated.reversed() else repeated
        val matches = query.limit?.let { ordered.take(it) } ?: ordered
        // Simulated match-phase under-delivery: fewer hits than the limit, with
        // ONLY the match-phase degradation flag set (see [matchPhaseUnderdeliver]).
        val underdeliver = matchPhaseUnderdeliver > 0 && !grouped && (params["ranking"] == "recency" || params["ranking"] == "recency_gated")
        // The sorting degrader (see [degradeSortedUnranked]): keyed on the
        // sort clause and the profile, and switched off ONLY by the exact
        // parameter real Vespa reads — a misspelt name must cut like no name.
        val autoCut =
            degradeSortedUnranked && !grouped &&
                " order by created_at desc" in yql &&
                params["ranking"] == EventYql.RANK_UNRANKED &&
                params[EventYql.SORT_DEGRADING] != EventYql.SORT_DEGRADING_OFF
        val walkSort =
            !grouped && " order by created_at desc" in yql &&
                (params["ranking"] == EventYql.RANK_UNRANKED || params["ranking"] == EventYql.RANK_RECENCY_GATED_EXACT)
        val sortsWhole = params[EventYql.SORT_DEGRADING] == EventYql.SORT_DEGRADING_OFF
        if (walkSort && sortsWhole) uncutSorts += admitted.size
        val depthCut = cutSortsPastMaxHits && walkSort && !sortsWhole && admitted.size > (params[EventYql.P_MATCH_PHASE_MAX_HITS]?.toIntOrNull() ?: 0)
        val placedCut = !grouped && cutWhere?.invoke(yql) == true
        val cut = underdeliver || autoCut || depthCut || placedCut || (cutAboveUntil && cutAboveUntilFired.also { cutAboveUntilFired = false })
        val served =
            when {
                underdeliver -> minOf(matchPhaseUnderdeliver, hits)
                autoCut || placedCut -> minOf(1, hits)
                else -> hitsCap?.let { minOf(it, hits) } ?: hits
            }
        val children =
            when {
                isNewestVersions -> {
                    newestVersionChildren(matches, byWord = "group(id_hi)" in raw)
                }

                isAuthorHistogram -> {
                    histogramChildren("pubkey", matches.groupingBy { it.pubkey }.eachCount().map { (k, v) -> JsonPrimitive(k) to v })
                }

                isTagHistogram -> {
                    val kept = Regex("""filter\(regex\("((?:[^"\\]|\\.)*)", tag_index\)\)""").find(yql)?.let { Regex(it.groupValues[1]) }
                    val max =
                        Regex("""max\((\d+)\)""")
                            .find(yql)
                            ?.groupValues
                            ?.get(1)
                            ?.toInt() ?: Int.MAX_VALUE
                    val pairs =
                        matches
                            .flatMap { d ->
                                d
                                    .indexFields()["tag_index"]
                                    ?.jsonArray
                                    .orEmpty()
                                    .map { it.jsonPrimitive.content }
                            }.filter { kept?.matches(it) != false }
                    val groups =
                        pairs
                            .groupingBy { it }
                            .eachCount()
                            .entries
                            .take(max)
                    tagGroupsServed = groups.size
                    histogramChildren("tag_index", groups.map { (k, v) -> JsonPrimitive(k) to v })
                }

                isCount -> {
                    countChildren(matches.size)
                }

                // The dedup summary class carries ONLY the id attribute — the
                // client must resolve membership from that alone.
                dedupSummary -> {
                    JsonArray(matches.take(served).map { doc -> buildJsonObject { put("fields", MockIdWords.stored(buildJsonObject { put("id", JsonPrimitive(doc.id)) }, idForm)) } })
                }

                else -> {
                    JsonArray(
                        (if (depthCut) ordered.filterIndexed { i, _ -> i % 3 != 1 }.take(query.limit ?: hits) else matches).take(served).map { doc ->
                            buildJsonObject {
                                put("relevance", JsonPrimitive(relevanceOf?.invoke(doc) ?: 0.0))
                                put("fields", doc.indexFields().let { all -> if (summaryKeys == null) all else JsonObject(all.filterKeys { it in summaryKeys }).let { if (summaryClass in ID_CLASSES) MockIdWords.stored(it, idForm) else it } })
                            }
                        },
                    )
                }
            }
        val root =
            buildJsonObject {
                put(
                    "root",
                    buildJsonObject {
                        // The WHOLE match set the query admits, as real Vespa reports
                        // it — not the page: a limit-2,000 walk page on staging said
                        // 2,809,568. A mock that cut it to the limit hid a read that
                        // refused every page of a walk over more than one page.
                        put("fields", buildJsonObject { put("totalCount", JsonPrimitive(if (grouped) matches.size else admitted.size)) })
                        // `documents` is what the engine SEARCHED, not what matched:
                        // real Vespa reports the active corpus it covered (624M on
                        // production while a node was down, over a handful of hits).
                        put("coverage", if (cut) matchPhaseCoverage(inner.size()) else coverage(inner.size()))
                        put("children", children)
                    },
                )
            }
        if (!grouped) matchCounts += Triple(yql, matched.size, children.size)
        return Reply(200, root.toString())
    }

    /** The three reads of the id move (IdWordsBackfill), which name `id_hi` itself; null for any other query. */
    private fun idWordsAnswer(yql: String): Reply? {
        if ("id_key" in yql || "id_hi" !in yql) return null
        if (idForm == IdForm.STRING) return Reply(400, """{"message":"Could not create query from YQL: Field 'id_hi' does not exist."}""")
        val docs = runBlocking { inner.search(EventQuery()) }
        val children =
            if (yql == "select * from event where ${IdForm.WITHOUT_WORDS} limit 0 | all(output(count()))") {
                countChildren(docs.count { it.id in withoutIdWords })
            } else if (yql == "select * from event where ${IdForm.WITHOUT_WORDS}") {
                JsonArray(
                    docs.filter { it.id in withoutIdWords }.map { doc ->
                        buildJsonObject {
                            put(
                                "fields",
                                buildJsonObject {
                                    put("id", doc.id)
                                    put("documentid", "id:event:event::${doc.id}")
                                },
                            )
                        }
                    },
                )
            } else {
                val asked = Regex("""^select \* from event where id_hi in \(([-0-9L, ]+)\) and id_3 in \([-0-9L, ]+\)$""").find(yql) ?: error("unmodelled id word query: $yql")
                val words = asked.groupValues[1].split(", ").mapTo(HashSet()) { it.removeSuffix("L").toLong() }
                JsonArray(
                    docs
                        .filter { it.id !in withoutIdWords && IdWords.word(it.id, 0) in words }
                        .map { buildJsonObject { put("fields", buildJsonObject { put("id", it.id) }) } },
                )
            }
        return Reply(
            200,
            buildJsonObject {
                put(
                    "root",
                    buildJsonObject {
                        put("fields", buildJsonObject { put("totalCount", children.size) })
                        put("coverage", coverage(inner.size()))
                        put("children", children)
                    },
                )
            }.toString(),
        )
    }

    /** Real Vespa's match-phase coverage: full=false, all flags listed, only match-phase set. */
    private fun matchPhaseCoverage(documents: Int): JsonObject =
        buildJsonObject {
            put("coverage", JsonPrimitive(1))
            put("documents", JsonPrimitive(documents))
            put("full", JsonPrimitive(false))
            put("nodes", JsonPrimitive(matchPhaseNodes))
            put("results", JsonPrimitive(1))
            put("resultsFull", JsonPrimitive(0))
            put(
                "degraded",
                buildJsonObject {
                    put("match-phase", JsonPrimitive(true))
                    put("timeout", JsonPrimitive(false))
                    put("adaptive-timeout", JsonPrimitive(false))
                    put("non-ideal-state", JsonPrimitive(false))
                },
            )
        }

    /**
     * The coverage block real Vespa puts on every search response. Complete unless
     * a test asks for degradation via [degradeCoverage] — which is how a caller
     * gets to prove it REFUSES a partial answer, the one thing that looks exactly
     * like a small result set from the outside.
     */
    private fun coverage(documents: Int): JsonObject =
        buildJsonObject {
            // A rounded-100 response is NOT full and carries no reason — the
            // percentage and the flags stay exactly as a complete one's. A
            // non-ideal-state one is the opposite: full, with a reason and a
            // percentage under it. `resultsFull` tracks `full` the way Vespa's
            // fullResultSets does.
            // Consumed here, where a response is actually built, so the count
            // is searches ANSWERED and not searches parsed.
            val transient = if (degradeNextSearches > 0) transientReason.also { degradeNextSearches-- } else null
            val named = degradeCoverage ?: transient
            val reason = named ?: NON_IDEAL_STATE.takeIf { nonIdealStateCoverage }
            val full = named == null && !roundedCompleteCoverage
            put(
                "coverage",
                JsonPrimitive(
                    if (named != null) {
                        42
                    } else if (nonIdealStateCoverage) {
                        60
                    } else {
                        100
                    },
                ),
            )
            put("documents", JsonPrimitive(documents - hiddenDocuments))
            put("full", JsonPrimitive(full))
            // A cluster whose cut pages come from two nodes has two: one that said otherwise would read as a node joining.
            put("nodes", JsonPrimitive(answeringNodes ?: maxOf(contentNodes, matchPhaseNodes)))
            put("results", JsonPrimitive(1))
            put("resultsFull", JsonPrimitive(if (full) 1 else 0))
            reason?.let { put("degraded", buildJsonObject { put(it, JsonPrimitive(true)) }) }
        }

    /** `all(output(count()))`: a single group:root node carrying the doc count() directly. */
    private fun countChildren(count: Int): JsonArray =
        JsonArray(
            listOf(
                buildJsonObject {
                    put("id", JsonPrimitive("group:root:0"))
                    put("fields", buildJsonObject { put("count()", JsonPrimitive(count)) })
                },
            ),
        )

    /** The nested answer real Vespa gives the newest-version groupings, built from [matches]. */
    private fun newestVersionChildren(
        matches: List<EventDoc>,
        byWord: Boolean,
    ): JsonArray {
        fun grouplist(
            label: String,
            groups: List<JsonObject>,
        ) = buildJsonObject {
            put("id", JsonPrimitive("grouplist:$label"))
            put("label", JsonPrimitive(label))
            put("children", JsonArray(groups))
        }
        val authors =
            matches.groupBy { it.pubkey }.map { (author, versions) ->
                val newest = versions.maxOf { it.createdAt }
                val ids = versions.filter { it.createdAt == newest }.map { it.id }
                buildJsonObject {
                    put("id", JsonPrimitive("group:string:$author"))
                    put("value", JsonPrimitive(author))
                    put("fields", buildJsonObject { put("count()", JsonPrimitive(versions.size)) })
                    put(
                        "children",
                        JsonArray(
                            listOf(
                                grouplist(
                                    "created_at",
                                    listOf(
                                        buildJsonObject {
                                            put("id", JsonPrimitive("group:long:$newest"))
                                            put("value", JsonPrimitive(newest.toString()))
                                            put("fields", buildJsonObject { put("max(created_at)", JsonPrimitive(newest)) })
                                            put(
                                                "children",
                                                JsonArray(
                                                    listOf(
                                                        if (byWord) {
                                                            MockIdWords.grouped(ids)
                                                        } else {
                                                            grouplist(
                                                                "id",
                                                                ids.map { id ->
                                                                    buildJsonObject {
                                                                        put("id", JsonPrimitive("group:string:$id"))
                                                                        put("value", JsonPrimitive(id))
                                                                        put("fields", buildJsonObject { put("count()", JsonPrimitive(1)) })
                                                                    }
                                                                },
                                                            )
                                                        },
                                                    ),
                                                ),
                                            )
                                        },
                                    ),
                                ),
                            ),
                        ),
                    )
                }
            }
        return JsonArray(
            listOf(
                buildJsonObject {
                    put("id", JsonPrimitive("group:root:0"))
                    put("children", JsonArray(listOf(grouplist("pubkey", authors))))
                },
            ),
        )
    }

    /**
     * `all(group([field]) each(output(count())))`: the group:root wraps a
     * grouplist of one leaf group per value, each carrying its `value` and
     * `count()` — the shape the author list comes back in.
     */
    private fun histogramChildren(
        field: String,
        counts: List<Pair<JsonPrimitive, Int>>,
    ): JsonArray =
        JsonArray(
            listOf(
                buildJsonObject {
                    put("id", JsonPrimitive("group:root:0"))
                    put(
                        "children",
                        JsonArray(
                            listOf(
                                buildJsonObject {
                                    put("id", JsonPrimitive("grouplist:$field"))
                                    put("label", JsonPrimitive(field))
                                    put(
                                        "children",
                                        JsonArray(
                                            counts.map { (value, count) ->
                                                buildJsonObject {
                                                    put("id", JsonPrimitive("group:$field:${value.content}"))
                                                    put("value", value)
                                                    put("fields", buildJsonObject { put("count()", JsonPrimitive(count)) })
                                                }
                                            },
                                        ),
                                    )
                                },
                            ),
                        ),
                    )
                },
            ),
        )

    /**
     * The document-API visit, paged: the selection is PARSED back into an
     * [EventQuery] (same drift alarm as the YQL side), and pages are kept
     * deliberately small so clients must actually follow continuation tokens
     * — real Vespa also returns fewer documents than asked for.
     */
    private fun visit(params: Map<String, String>): Reply {
        val selection = params["selection"] ?: return Reply(400, """{"message":"missing selection"}""")
        val fieldSet = params["fieldSet"].orEmpty()
        // Drift alarm: real Vespa's fieldSet is "<doctype>:<field>,<field>,…" — the
        // doctype prefixes the list ONCE. A repeated "event:" on a later field (the
        // classic bug) is ILLEGAL_PARAMETERS, so reject it here too instead of
        // leniently matching `.contains("tag_index")`.
        val fullDocument = fieldSet == "[document]" // every real document field, like a doc-API get
        val projected = if (fullDocument) emptyList() else fieldSet.substringAfter(":", "").split(",")
        if (fieldSet.isNotEmpty() && !fullDocument) {
            if (!fieldSet.contains(":") || projected.any { ":" in it }) {
                return Reply(400, """{"message":"ILLEGAL_PARAMETERS: bad fieldSet '$fieldSet'"}""")
            }
        }
        // Exact field-name membership, not substring: "event:tags" must project
        // `tags` (the stored JSON string) and NOT `tag_index`, and vice versa.
        val withTagIndex = "tag_index" in projected
        val withTags = "tags" in projected
        val withId = "id" in projected
        val query = MockSelection.parse(selection)
        if (nodeDiesOnNextVisit) {
            nodeDiesOnNextVisit = false
            nodeGoneFromVisits = true
            contentUnreachable = true
        }
        if (!contentUnreachable) nodeGoneFromVisits = false
        val nodeGone = nodeGoneFromVisits
        // Sliced visiting (`slices`/`sliceId`): each slice sees a disjoint
        // partition of the match set, so the union across all slices is exactly
        // the whole set — the property the parallel client walk depends on.
        // Real Vespa partitions by bucket; a stable id hash models that here.
        val slices = params["slices"]?.toIntOrNull() ?: 1
        val sliceId = params["sliceId"]?.toIntOrNull() ?: 0
        if (slices < 1 || sliceId !in 0 until slices) {
            return Reply(400, """{"message":"ILLEGAL_PARAMETERS: sliceId $sliceId of $slices slices"}""")
        }
        val all =
            runBlocking { inner.search(query) }
                .filter { Math.floorMod(it.id.hashCode(), slices) == sliceId }
                .let { found -> if (nodeGone) found.filterIndexed { i, _ -> i % 2 == 0 } else found }
        val offset = params["continuation"]?.toIntOrNull() ?: 0
        if (params["stream"] == "true" && !ignoreStreamedVisits) {
            return streamedVisit(all, offset, withTagIndex, withTags, withId)
        }
        val wanted = params["wantedDocumentCount"]?.toIntOrNull() ?: 1
        val page = all.drop(offset).take(minOf(wanted, VISIT_PAGE_CAP))
        val body =
            buildJsonObject {
                put("pathId", JsonPrimitive("/document/v1/event/event/docid"))
                put(
                    "documents",
                    JsonArray(
                        page.map { doc ->
                            buildJsonObject {
                                put("id", JsonPrimitive("id:event:event::${doc.id}"))
                                put(
                                    "fields",
                                    if (fullDocument) {
                                        doc.indexFields()
                                    } else {
                                        buildJsonObject {
                                            if (withId) put("id", JsonPrimitive(doc.id))
                                            put("created_at", JsonPrimitive(doc.createdAt))
                                            if (withTagIndex) put("tag_index", JsonArray(doc.tagIndex().map(::JsonPrimitive)))
                                            if (withTags) put("tags", JsonPrimitive(tagsJson(doc)))
                                        }
                                    },
                                )
                            }
                        },
                    ),
                )
                if (offset + page.size < all.size) put("continuation", JsonPrimitive((offset + page.size).toString()))
            }
        return Reply(200, body.toString())
    }

    /**
     * The streamed visit (`stream=true` + JSON Lines): put lines as the backend
     * "visits", a continuation line after every completed [STREAM_BUCKET]-doc
     * bucket (mirroring real Vespa's per-bucket tokens), and a final marker
     * with `percentFinished: 100` and NO token. [cutStreamedVisitAfterDocs]
     * simulates a broken connection: the response just stops mid-bucket, so the
     * client must resume from the last token — and because the cut bucket never
     * got its continuation line, resuming re-streams it IN FULL, which is
     * exactly the duplicate-delivery hazard the client's certification buffer
     * must absorb.
     */
    private fun streamedVisit(
        all: List<EventDoc>,
        offset: Int,
        withTagIndex: Boolean,
        withTags: Boolean,
        withId: Boolean,
    ): Reply {
        val out = StringBuilder()
        val cut = cutStreamedVisitAfterDocs
        var emitted = 0
        var pos = offset
        for (bucket in all.drop(offset).chunked(STREAM_BUCKET)) {
            for (doc in bucket) {
                if (cut > 0 && emitted == cut) {
                    cutStreamedVisitAfterDocs = 0
                    return Reply(200, out.toString(), "application/jsonl")
                }
                out.append(putLine(doc, withTagIndex, withTags, withId)).append('\n')
                emitted++
            }
            pos += bucket.size
            val pct = pos * 100.0 / all.size
            out.append("""{"continuation":{"token":"$pos","percentFinished":$pct}}""").append('\n')
        }
        out.append("""{"continuation":{"percentFinished":100.0}}""").append('\n')
        out.append("""{"sessionStats":{"documentCount":$emitted}}""").append('\n')
        return Reply(200, out.toString(), "application/jsonl")
    }

    private fun putLine(
        doc: EventDoc,
        withTagIndex: Boolean,
        withTags: Boolean,
        withId: Boolean,
    ): String =
        buildJsonObject {
            put("put", JsonPrimitive("id:event:event::${doc.id}"))
            put(
                "fields",
                buildJsonObject {
                    if (withId) put("id", JsonPrimitive(doc.id))
                    put("created_at", JsonPrimitive(doc.createdAt))
                    if (withTagIndex) put("tag_index", JsonArray(doc.tagIndex().map(::JsonPrimitive)))
                    if (withTags) put("tags", JsonPrimitive(tagsJson(doc)))
                },
            )
        }.toString()

    /** The stored `tags` field exactly as a feed wrote it (EventDoc.indexFields serializes the tag array to one JSON string). */
    private fun tagsJson(doc: EventDoc): String = JsonArray(doc.tags.map { tag -> JsonArray(tag.map(::JsonPrimitive)) }).toString()

    /**
     * The engine's `remove(docid)`. Over an ADDRESS-KEYED [inner] (a reference
     * built with `supersedesViaPut = true`, which stores a replaceable at its
     * address as the engine does) an address docid removes whatever version
     * the address holds NOW — not an event id, which is all the reference's
     * own `remove` resolves.
     */
    private suspend fun removeAt(docId: String) {
        val parts = docId.split(":")
        if (!inner.supersedesViaPut || parts.size < 2) return inner.remove(docId)
        inner
            .search(EventQuery(authors = listOf(parts[1])))
            .firstOrNull { it.addressOrNull() == docId }
            ?.let { inner.remove(it.id) }
    }

    /** Serialises [conditionalPut]'s check-and-write, the atomicity a content node gives a test-and-set put. */
    private val conditionalPuts = Any()

    /**
     * A test-and-set put, held as the engine holds it: 412 and nothing written
     * when the condition fails. A missing document fails it unless [create].
     * Any other condition is refused outright, so a new shape cannot pass
     * here on a semantics the mock does not have.
     */
    private fun conditionalPut(
        path: String,
        docId: String,
        condition: String,
        create: Boolean,
        doc: EventDoc,
    ): Reply {
        val holds = putIfConditionHolds(docId, condition, doc, create) ?: return Reply(400, """{"message":"mock: unsupported test-and-set condition '$condition'"}""")
        // Vespa 8.781.11, measured: 412 for a missing document and for one holding another
        // event alike, and nothing written in either case. Only the message tells them apart.
        return if (holds) {
            Reply(200, """{"id":"$path"}""")
        } else {
            Reply(412, """{"pathId":"$path","id":"id:event:event::$docId","message":"${refusedAt(docId)}"}""")
        }
    }

    /** What Vespa (8.763.13) says of a test-and-set put it refused at [docId]. */
    private fun refusedAt(docId: String): String {
        val there = runBlocking { inner.get(docId) != null || (':' in docId && inner.search(EventQuery()).any { it.addressOrNull() == docId }) }
        return "[UNKNOWN(251013) @ mock]: ReturnCode(TEST_AND_SET_CONDITION_FAILED, ${if (there) "Condition did not match document" else "Document does not exist"})"
    }

    private fun refusedAt(op: JsonObject): String =
        refusedAt(
            op
                .getValue("put")
                .jsonPrimitive.content
                .substringAfter("::"),
        )

    /**
     * Write [doc] at [docId] iff [condition] holds there: true when written, false when it failed,
     * null for a shape the mock does not model. The two it does: the stored document holds the event
     * named (`event.id == "<id>"`), and it is older than [doc] (newest-wins, over an address-keyed [inner]).
     */
    private fun putIfConditionHolds(
        docId: String,
        condition: String,
        doc: EventDoc,
        create: Boolean,
    ): Boolean? {
        if (inner.supersedesViaPut && condition == "event.created_at < ${doc.createdAt} or (event.created_at == ${doc.createdAt} and event.id > \"${doc.id}\")") {
            return runBlocking { (create || inner.search(EventQuery(authors = listOf(doc.pubkey))).any { it.addressOrNull() == docId }) && inner.putIfNewer(doc) }
        }
        val wanted = Regex("""^event\.id\s*==\s*"([0-9a-f]{64})"$""").find(condition.trim())?.groupValues?.get(1) ?: return null
        return synchronized(conditionalPuts) {
            val holds = runBlocking { inner.get(docId) }?.id == wanted
            if (holds) runBlocking { inner.put(doc) }
            holds
        }
    }

    private fun params(rawQuery: String): Map<String, String> =
        rawQuery
            .split("&")
            .filter { it.isNotEmpty() }
            .associate { part ->
                val k = part.substringBefore("=")
                val v = URLDecoder.decode(part.substringAfter("=", ""), "UTF-8")
                k to v
            }

    private companion object {
        /** The methods [holdWrites] holds: the document API's put, update and remove, and the batch handler's POST. */
        val WRITE_METHODS = setOf("POST", "PUT", "DELETE")

        /** Vespa's flag for "the cluster is not in its ideal state" — the one degradation it names without a query having asked for anything. */
        const val NON_IDEAL_STATE = "non-ideal-state"

        /** [contentUnreachable]'s body, as Vespa 8.763 sent it for a grouping with its one content node restarting. */
        const val CONTENT_UNREACHABLE =
            """{"root":{"id":"toplevel","relevance":1.0,"fields":{"totalCount":0},""" +
                """"coverage":{"coverage":100,"documents":0,"full":true,"nodes":0,"results":2,"resultsFull":2},""" +
                """"errors":[{"code":10,"summary":"Backend communication error","source":"content",""" +
                """"message":"Connection failure on nodes with distribution-keys: 0"}],""" +
                """"children":[{"id":"group:root:0","relevance":1.0,"continuation":{"this":""}}]}}"""

        /** [nodeDying]'s error, as Vespa 8.763.13 sent it with one of two content nodes killed. */
        const val NODE_DYING_ERRORS =
            """[{"code":10,"summary":"Backend communication error","source":"content",""" +
                """"message":"Error response from rpc node connection to vespa-container:19121: Connection error"}]"""

        /** [removedHitAnswers]' error, as Vespa 8.763.13 sent it (the hit's description cut). */
        const val REMOVED_HIT_ERRORS =
            """[{"code":13,"summary":"Empty document summaries","source":"content",""" +
                """"message":"Missing hit summary data for summary [presentation] for [hit index:content/0/e607d143d18d5a5d47ab5795]"}]"""

        /** Max docs per visit response — small enough that tests always cross a page boundary. */
        const val VISIT_PAGE_CAP = 7

        /** Docs per simulated backend bucket in a STREAMED visit — small so tests cross several continuation tokens. */
        const val STREAM_BUCKET = 5

        /**
         * Settings real Vespa REFUSES to take from a request — it fails the query
         * with `<name> must be specified in a query profile.` rather than applying
         * it (`DefaultProperties.requireNotPresentIn`, `GroupingQueryParser.validate`).
         * Modelled here because a mock that quietly ignores query parameters made
         * exactly this bug invisible: sending `grouping.globalMaxGroups` 400'd every
         * aggregation against a real Vespa while these tests stayed green.
         */
        val PROFILE_ONLY_PARAMS = listOf("maxHits", "maxOffset", "grouping.globalMaxGroups")

        /** The profiles whose first phase drops `user_score < min_rank` — EventYql.gateFloor's list, which [belowFloorAuthors] gates on. */
        val GATING_PROFILES =
            setOf(
                EventYql.RANK_RECENCY_GATED,
                EventYql.RANK_RECENCY_GATED_EXACT,
                EventYql.RANK_DESC,
                EventYql.RANK_ASC,
                EventYql.RANK_FOLLOWERS,
                EventYql.RANK_SEARCH,
            )
    }
}

/**
 * Parses exactly the document-selection grammar [EventSelection] emits back
 * into an [EventQuery] — the visit-side twin of [MockYql], and the same drift
 * alarm: an unparseable selection means builder and spec disagree.
 */
object MockSelection {
    fun parse(selection: String): EventQuery {
        if (selection == "true") return EventQuery()
        var q = EventQuery()
        for (clause in splitTopLevel(selection)) {
            when {
                clause.startsWith("(event.kind==") -> {
                    q = q.copy(kinds = orGroup(clause, "event.kind==").map { it.toInt() })
                }

                clause.startsWith("(event.pubkey==") -> {
                    q = q.copy(authors = orGroup(clause, "event.pubkey==").map(::unquote))
                }

                clause.startsWith("(event.owner==") -> {
                    q = q.copy(owners = orGroup(clause, "event.owner==").map(::unquote))
                }

                clause.startsWith("event.created_at>=") -> {
                    q = q.copy(since = clause.removePrefix("event.created_at>=").toLong())
                }

                clause.startsWith("event.created_at<=") -> {
                    q = q.copy(until = clause.removePrefix("event.created_at<=").toLong())
                }

                clause.startsWith("event.expires_at>") -> {
                    q = q.copy(notExpiredAt = clause.removePrefix("event.expires_at>").toLong())
                }

                clause.startsWith("event.expires_at<") -> {
                    q = q.copy(expiresBefore = clause.removePrefix("event.expires_at<").toLong())
                }

                else -> {
                    error("unparseable selection clause: $clause")
                }
            }
        }
        return q
    }

    /** Split on ` and ` at parenthesis depth zero. */
    private fun splitTopLevel(s: String): List<String> {
        val parts = ArrayList<String>()
        var depth = 0
        var start = 0
        var i = 0
        while (i < s.length) {
            when {
                s[i] == '(' -> {
                    depth++
                }

                s[i] == ')' -> {
                    depth--
                }

                depth == 0 && s.startsWith(" and ", i) -> {
                    parts += s.substring(start, i)
                    i += 5
                    start = i
                    continue
                }
            }
            i++
        }
        parts += s.substring(start)
        return parts
    }

    /** `(event.f==v1 or event.f==v2 …)` -> the raw values. */
    private fun orGroup(
        clause: String,
        prefix: String,
    ): List<String> =
        clause
            .removeSurrounding("(", ")")
            .split(" or ")
            .map {
                require(it.startsWith(prefix)) { "mixed or-group: $clause" }
                it.removePrefix(prefix)
            }

    private fun unquote(s: String): String {
        require(s.length >= 2 && s.first() == '"' && s.last() == '"') { "expected quoted value: $s" }
        return s.substring(1, s.length - 1)
    }
}

/** The attribute-only classes, whose id is the form the schema keeps in memory. */
private val ID_CLASSES = setOf("dedup", "idtime", "idtimetag")

/** The fields each document-summary class in event.sd carries; a class not listed is the default summary, everything. */
private val SUMMARY_CLASS_FIELDS: Map<String, Set<String>> =
    mapOf(
        "idtime" to setOf("id", "created_at"),
        "idtimetag" to setOf("id", "created_at", "tag_index"),
        "nip01" to setOf("id", "pubkey", "created_at", "kind", "tags", "content", "sig", "owner"),
        EventYql.SUMMARY_HEADER to setOf("id", "pubkey", "created_at", "kind", "tags", "owner"),
    )

/**
 * Parses exactly the YQL grammar [EventYql] emits back into an [EventQuery].
 * Throws on anything else — an unparseable query means the builder and this
 * spec drifted apart, which is precisely what the wire tests must catch.
 */
object MockYql {
    fun parse(
        yql: String,
        params: Map<String, String>,
    ): EventQuery {
        // Accept any select list (`select *` or the trimmed reconstruction fields
        // EventYql now emits) — only the WHERE clause carries the query.
        val marker = " from event where "
        require(marker in yql) { "not an event query: $yql" }
        var rest = yql.substringAfter(marker).trim()

        var limit: Int? = null
        Regex(""" limit (\d+)$""").find(rest)?.let {
            limit = it.groupValues[1].toInt()
            rest = rest.removeRange(it.range)
        }
        rest = rest.removeSuffix(" order by created_at desc").removeSuffix(" order by created_at asc")

        var q = EventQuery(limit = limit)
        if (rest == "true") return q
        for (clause in splitTopLevel(rest, " and ")) {
            q =
                when {
                    // The explicit match-all a negation-only query subtracts
                    // from (EventYql.whereOf) — no constraint of its own.
                    clause == "true" -> {
                        q
                    }

                    clause.startsWith("id in (") -> {
                        q.copy(ids = strings(clause))
                    }

                    clause.startsWith("pubkey in (") -> {
                        q.copy(authors = strings(clause))
                    }

                    // EventQuery.idPrefix — the dense-second split's bucket.
                    // Matched EXACTLY, annotation included: without
                    // `{prefix:true}` real Vespa matches the literal as a whole
                    // id, so a drifted grammar must fail here, not pass as a prefix.
                    ID_PREFIX_CLAUSE.matches(clause) -> {
                        q.copy(idPrefix = ID_PREFIX_CLAUSE.find(clause)!!.groupValues[1])
                    }

                    clause.startsWith("owner in (") -> {
                        q.copy(owners = strings(clause))
                    }

                    // THE WEIGHTED KEY SETS (EventQuery.idWeights /
                    // authorWeights): a dotProduct over the id / pubkey
                    // attribute, which recalls exactly those keys AND hands each
                    // hit its own weight back as rawScore for the member rung.
                    // Parsed here so the wire format of a weighted subject
                    // lookup is guarded like every other clause — it had NO
                    // coverage at all, which is how a query carrying one could
                    // take a fast path that silently dropped the constraint
                    // without a mock test noticing. Matching comes for free: the
                    // reference below applies both maps as recall constraints.
                    clause.startsWith("dotProduct(id, ") -> {
                        q.copy(idWeights = weights(clause))
                    }

                    clause.startsWith("dotProduct(pubkey, ") -> {
                        q.copy(authorWeights = weights(clause))
                    }

                    clause.startsWith("kind in (") -> {
                        q.copy(kinds = ints(clause))
                    }

                    // `{hitLimit:1,descending:…}range(created_at, lo, hi)`: the newest (or oldest)
                    // document with `created_at` in [lo, hi] (EventYql.buildNewestAtOrBefore,
                    // buildOldest). Modelled as the range itself, which is exact for both callers,
                    // whose `order by created_at … limit 1` keeps only that one document anyway.
                    HIT_LIMIT_RANGE.matches(clause) -> {
                        val (lo, hi) = HIT_LIMIT_RANGE.find(clause)!!.destructured
                        q.copy(since = lo.toLong(), until = hi.toLong())
                    }

                    clause.startsWith("created_at >= ") -> {
                        q.copy(since = clause.substringAfterLast(' ').toLong())
                    }

                    clause.startsWith("created_at <= ") -> {
                        q.copy(until = clause.substringAfterLast(' ').toLong())
                    }

                    clause.startsWith("expires_at < ") -> {
                        q.copy(expiresBefore = clause.substringAfterLast(' ').toLong())
                    }

                    clause.startsWith("expires_at > ") -> {
                        q.copy(notExpiredAt = clause.substringAfterLast(' ').toLong())
                    }

                    // The word-group search clause (its first sub-clause is always a
                    // field-annotated userInput, behind a paren run whose depth varies
                    // with the word count — single word, AND'd words, AND'd words with
                    // pair coverage): reconstruct the term from the per-word
                    // parameters (@w0..@wN — @wj/@wp* are derived variants). A stemmed
                    // column inside it (`search_text_pt contains @sw0`) is the query's
                    // stemLanguage, which the reference matches the same way.
                    // The same word group wrapped as rank(words, bodyPhrase): Vespa's
                    // rank() matches exactly what its FIRST argument matches, and the
                    // rest only adds match data — the labelled body phrase event.sd's
                    // body_phrase() reads. Accepted only in exactly that shape, so a
                    // drifted second argument fails parsing instead of passing as a
                    // second recall constraint the reference never applies.
                    clause.startsWith("rank(") -> {
                        val args = splitTopLevel(clause.removePrefix("rank(").removeSuffix(")"), ", ")
                        require(
                            args.size in 2..10 &&
                                SEARCH_CLAUSE.containsMatchIn(args[0]) &&
                                args.drop(1).all { arg -> RANK_ONLY_CLAUSES.any { it.matches(arg) } } &&
                                "bp" in params,
                        ) {
                            "unexpected rank() shape: $clause"
                        }
                        val stemLanguage = StemText.LANGUAGES.firstOrNull { "${StemText.field(it)} contains @s" in args[0] }
                        q.copy(search = searchWords(params), stemLanguage = stemLanguage)
                    }

                    SEARCH_CLAUSE.containsMatchIn(clause) -> {
                        val stemLanguage = StemText.LANGUAGES.firstOrNull { "${StemText.field(it)} contains @s" in clause }
                        q.copy(search = searchWords(params), stemLanguage = stemLanguage)
                    }

                    // One required quoted phrase (EventQuery.phrases): a plain
                    // phrase term against the default fieldset. Matched
                    // EXACTLY, annotations included — a drifted phrase grammar
                    // must fail parsing, not silently loosen the requirement.
                    PHRASE_CLAUSE.matches(clause) -> {
                        val param = PHRASE_CLAUSE.find(clause)!!.groupValues[1]
                        q.copy(phrases = q.phrases + params.getValue(param))
                    }

                    // One exclusion word (EventQuery.notSearch): a negated
                    // phrase term against the default fieldset. Matched
                    // EXACTLY, annotations included — a drifted exclusion
                    // grammar must fail parsing, not silently keep the doc.
                    //
                    // A word EventYql had to split (PhraseRuns) negates the AND of
                    // its pieces; they rejoin with a space, which PhraseRuns splits
                    // back into the same pieces — the split points depend only on
                    // the kept tokens — so the in-memory match is the engine's.
                    NOT_SEARCH_CLAUSE.matches(clause) -> {
                        val word = NOT_SEARCH_PARAM.findAll(clause).joinToString(" ") { params.getValue(it.groupValues[1]) }
                        q.copy(notSearch = q.notSearch + word)
                    }

                    clause.startsWith("(tag_index contains ") -> {
                        tagGroup(q, clause)
                    }

                    clause.startsWith("tag_index in (") -> {
                        tagInGroup(q, clause)
                    }

                    else -> {
                        error("unparseable clause: $clause")
                    }
                }
        }
        return q
    }

    /** `id contains ({prefix:true}"<hex>")` — exactly [EventYql]'s id-prefix clause. */
    private val HIT_LIMIT_RANGE = Regex("""^\{hitLimit:1,descending:(?:true|false)\}range\(created_at, (-?\d+), (-?\d+)\)$""")

    private val ID_PREFIX_CLAUSE = Regex("""^id contains \(\{prefix:true\}"([0-9a-f]{1,64})"\)$""")

    /** Exactly 3 parens (one word), 4 (AND'd words), or 5 (AND'd words with pair coverage) — anything else is drift. */
    private val SEARCH_CLAUSE = Regex("""^\({3,5}\{defaultIndex:""")

    /**
     * The rank-only items EventYql adds to a multi-word search on the `search`
     * profile: the body, title and name phrases (event.sd body_phrase() /
     * title_phrase() / name_phrase()) and the weighted joined term (joined_phrase()). None of
     * them constrains recall, so the reference ignores them.
     */
    private val RANK_ONLY_CLAUSES =
        listOf(
            Regex("""^\(\{label:"body_phrase",defaultIndex:"search_text",grammar:"phrase"\}userInput\(@bp\)\)$"""),
            Regex("""^\(\{label:"title_phrase",defaultIndex:"search_primary",grammar:"phrase"\}userInput\(@bp\)\)$"""),
            Regex("""^\(\{label:"name_phrase",defaultIndex:"name_surface",grammar:"phrase"\}userInput\(@bp\)\)$"""),
            Regex("""^\(phrase_surface contains \(\{label:"joined_phrase",weight:\d+\}@wj\)\)$"""),
            Regex("""^\(phrase_surface contains \(\{label:"pair_phrase",weight:\d+\}phrase\(@wv\d+_\d+(, @wv\d+_\d+)+\)\)\)$"""),
        )

    /**
     * The required-phrase clause EventYql emits per quoted phrase — or per PIECE
     * of one it had to split (`@p0c1`), each just another required phrase —
     * pinned annotation-for-annotation; group 1 is the @-parameter carrying it.
     */
    private val PHRASE_CLAUSE = Regex("""^\(\{defaultIndex:"default",grammar:"phrase"\}userInput\(@(p\d+(?:c\d+)?)\)\)$""")

    /** The exclusion clause EventYql emits per notSearch word: the negated AND of its pieces (almost always one), pinned annotation-for-annotation. */
    private val NOT_SEARCH_CLAUSE =
        Regex(
            """^!\((\(\{defaultIndex:"default",grammar:"phrase"\}userInput\(@n\d+(?:c\d+)?\)\))""" +
                """( and \(\{defaultIndex:"default",grammar:"phrase"\}userInput\(@n\d+(?:c\d+)?\)\))*\)$""",
        )

    /** Each piece's @-parameter inside a [NOT_SEARCH_CLAUSE]. */
    private val NOT_SEARCH_PARAM = Regex("""userInput\(@(n\d+(?:c\d+)?)\)""")

    /** w0, w1, … until the first gap — the builder emits one per word, with no upper bound. */
    private fun searchWords(params: Map<String, String>): String {
        val words =
            generateSequence(0) { it + 1 }
                .map { params["w$it"] }
                .takeWhile { it != null }
                .filterNotNull()
                .toList()
        require(words.isNotEmpty()) { "search clause without w0.. parameters" }
        return words.joinToString(" ")
    }

    /** One parenthesized tag group: `or`-joined -> tags, `and`-joined -> tagsAll (identical when single). */
    private fun tagGroup(
        q: EventQuery,
        clause: String,
    ): EventQuery {
        val body = clause.removePrefix("(").removeSuffix(")")
        val all = " and " in splitMarker(body)
        val pairs =
            splitTopLevel(body, if (all) " and " else " or ").map { term ->
                val value = unquote(term.removePrefix("tag_index contains "))
                value.substringBefore(":") to value.substringAfter(":")
            }
        val name = pairs.first().first
        require(pairs.all { it.first == name }) { "mixed tag names in one group: $clause" }
        val values = pairs.map { it.second }
        return if (all) q.copy(tagsAll = q.tagsAll + (name to values)) else q.copy(tags = q.tags + (name to values))
    }

    /** The multi-value OR form EventYql emits for NIP-01 tag lists: `tag_index in ("n:v1", "n:v2", …)` -> tags. */
    private fun tagInGroup(
        q: EventQuery,
        clause: String,
    ): EventQuery {
        val body = clause.removePrefix("tag_index in (").removeSuffix(")")
        val pairs =
            splitTopLevel(body, ", ").map { literal ->
                val value = unquote(literal.trim())
                value.substringBefore(":") to value.substringAfter(":")
            }
        val name = pairs.first().first
        require(pairs.all { it.first == name }) { "mixed tag names in one in-list: $clause" }
        return q.copy(tags = q.tags + (name to pairs.map { it.second }))
    }

    /** Which joiner a group uses, looking only OUTSIDE string literals. */
    private fun splitMarker(body: String): String {
        var inQuote = false
        var i = 0
        while (i < body.length) {
            when {
                inQuote && body[i] == '\\' -> i++
                body[i] == '"' -> inQuote = !inQuote
                !inQuote && body.startsWith(" and ", i) -> return " and "
            }
            i++
        }
        return " or "
    }

    /** Split on [sep] at paren-depth 0, outside string literals. */
    private fun splitTopLevel(
        s: String,
        sep: String,
    ): List<String> {
        val parts = ArrayList<String>()
        var depth = 0
        var inQuote = false
        var start = 0
        var i = 0
        while (i < s.length) {
            val c = s[i]
            when {
                inQuote && c == '\\' -> {
                    i++
                }

                c == '"' -> {
                    inQuote = !inQuote
                }

                !inQuote && c == '(' -> {
                    depth++
                }

                !inQuote && c == ')' -> {
                    depth--
                }

                !inQuote && depth == 0 && s.startsWith(sep, i) -> {
                    parts += s.substring(start, i)
                    i += sep.length - 1
                    start = i + 1
                }
            }
            i++
        }
        parts += s.substring(start)
        return parts
    }

    /**
     * The `{"<64-hex>": <weight>, …}` map of a dotProduct clause. Anchored on
     * the hex so a drifted key shape fails to parse rather than parsing to an
     * empty (and therefore unconstrained) map.
     */
    private fun weights(clause: String): Map<String, Int> =
        WEIGHT_ENTRY
            .findAll(clause.substringAfter('{').substringBeforeLast('}'))
            .associate { it.groupValues[1] to it.groupValues[2].toInt() }

    private val WEIGHT_ENTRY = Regex("\"([0-9a-fA-F]{64})\"\\s*:\\s*(-?\\d+)")

    private fun strings(clause: String): List<String> =
        clause
            .substringAfter('(')
            .substringBeforeLast(')')
            .split(", ")
            .map { it.removeSurrounding("\"") }

    private fun ints(clause: String): List<Int> =
        clause
            .substringAfter('(')
            .substringBeforeLast(')')
            .split(", ")
            .map { it.toInt() }

    /** Reverse of EventYql.quote: strip the quotes and undo its escapes. */
    private fun unquote(literal: String): String {
        require(literal.length >= 2 && literal.startsWith('"') && literal.endsWith('"')) { "not a string literal: $literal" }
        val s = literal.substring(1, literal.length - 1)
        val out = StringBuilder(s.length)
        var i = 0
        while (i < s.length) {
            val c = s[i]
            if (c == '\\' && i + 1 < s.length) {
                i++
                out.append(
                    when (s[i]) {
                        'n' -> '\n'
                        'r' -> '\r'
                        't' -> '\t'
                        else -> s[i]
                    },
                )
            } else {
                out.append(c)
            }
            i++
        }
        return out.toString()
    }
}

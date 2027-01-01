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
import ai.vespa.feed.client.Result
import com.nosfabrica.vespa.eventstore.engine.DocRef
import com.nosfabrica.vespa.eventstore.engine.DocsPage
import com.nosfabrica.vespa.eventstore.engine.EngineDeadline
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.HEADER_PAGE
import com.nosfabrica.vespa.eventstore.engine.LinkScore
import com.nosfabrica.vespa.eventstore.engine.LinkTarget
import com.nosfabrica.vespa.eventstore.engine.LinkWeights
import com.nosfabrica.vespa.eventstore.engine.Linker
import com.nosfabrica.vespa.eventstore.engine.MatchSetMoved
import com.nosfabrica.vespa.eventstore.engine.Ranked
import com.nosfabrica.vespa.eventstore.engine.ScoredHit
import com.nosfabrica.vespa.eventstore.engine.ServedDegraded
import com.nosfabrica.vespa.eventstore.engine.VersionCensus
import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.app.VespaApp
import com.nosfabrica.vespa.eventstore.engine.async.PUT_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.QUERY_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.header
import com.nosfabrica.vespa.eventstore.engine.metrics.Activity
import com.nosfabrica.vespa.eventstore.engine.metrics.CostLedger
import com.nosfabrica.vespa.eventstore.engine.metrics.DegradedReads
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.metrics.currentActivity
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventSelection
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import com.nosfabrica.vespa.eventstore.engine.query.SelectForm
import com.nosfabrica.vespa.eventstore.engine.query.VespaQuery
import com.nosfabrica.vespa.eventstore.engine.removalStub
import com.nosfabrica.vespa.eventstore.engine.requireHeaderWalk
import com.nosfabrica.vespa.eventstore.engine.requirePlainReplaceable
import com.nosfabrica.vespa.eventstore.engine.withDeadline
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.builtins.ListSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import okhttp3.HttpUrl
import okhttp3.HttpUrl.Companion.toHttpUrl
import okhttp3.MediaType.Companion.toMediaType
import okhttp3.RequestBody
import okio.BufferedSink
import java.io.IOException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.math.ceil
import kotlin.time.toJavaDuration
import kotlin.time.toKotlinDuration

/**
 * The real [EventIndex]: Vespa over HTTP. Writes go through Vespa's official
 * feed client (HTTP/2 multiplexed, per-doc ordering, retries built in) and are
 * AWAITED before returning — the store's read-your-writes contract needs the
 * ack, and proton makes an acked write visible to search. Reads use the plain
 * document API (get) and `/search/` (query).
 *
 * The collaborators each own one concern: [VespaFeed] builds and tunes the
 * feed client, [VespaHttp] owns the read connections' protocol and retry
 * behavior, [VespaVisits] walks full-corpus visits, [SchemaFallbacks] demotes
 * queries a legacy serving schema would 400, and [RecencyPlanner] windows bare
 * recency scans via count probes.
 *
 * There is no hit ceiling here: a query with a `limit` gets exactly that, and
 * one without gets every match — bounding cost is the caller's job, per query.
 * Counts use a grouping `count()` over the full match set (see
 * [EventYql.buildCount]) — NOT `root.totalCount`, which the recency
 * `order by`'s match-phase caps on a large corpus (a 10x+ undercount).
 */
class VespaEventIndex(
    baseUrl: String = System.getenv("VESPA_URL") ?: "http://localhost:8080",
    /**
     * All container endpoints of the cluster; empty = just [baseUrl]. On a
     * multi-container deployment, naming every endpoint here beats a load
     * balancer for the WRITE path: the feed client natively spreads its HTTP/2
     * connections across all of them. Reads round-robin per request.
     *
     * The default for both [feedEndpoints] and [queryEndpoints], so a cluster
     * whose containers all serve both roles names them once, here.
     */
    endpoints: List<String> = emptyList(),
    /**
     * The containers serving the DOCUMENT API (`<document-api/>` and the
     * bundled batch handler); empty = just [baseUrl]. Everything under
     * `/document/v1` goes here — the feed client's puts, updates and removes,
     * the batch feed, but also the get by id and every full-corpus visit,
     * which are reads in Vespa's feed-side API. Keeping the visits here is a
     * feature: a sweep's walk stays off the containers serving queries.
     */
    feedEndpoints: List<String> = endpoints,
    /**
     * The containers serving `<search/>`; empty = just [baseUrl]. Every
     * `/search/` request goes here — client queries, counts, and the writer's
     * own admission probes — plus the `/metrics/v2/values` headroom read.
     * Splitting them from [feedEndpoints] keeps a feed burst's parsing and
     * buffers (and a container that dies of them) out of query serving. The
     * contract is unchanged across the split: containers hold no state, so an
     * acked put through a feed container is visible to the next search through
     * a query container (visibility is decided on the content nodes).
     */
    queryEndpoints: List<String> = endpoints,
    /**
     * The per-instance settings below, as values ([ClientTuning]). Each
     * parameter after this one DEFAULTS from it, so a caller sets a knob
     * either way; a field left null reads its environment variable exactly as
     * this client always did. `VespaEventStore.open(tuning = …)` passes the
     * strictly-parsed one.
     */
    tuning: ClientTuning = ClientTuning(),
    // Ids per cursor page of a snapshot walk (visitIds). Exposed so a test can
    // drive the multi-page and tie-group paths without seeding tens of
    // thousands of docs; production has no reason to change it.
    private val idPageSize: Int = PAGE_IDS,
    // What a walk's page of unknown width may sort per node (EventYql.WALK_SORT_MAX_HITS).
    // Exposed for the same reason: a test can be cut without half a million docs.
    private val walkSortMaxHits: Int = EventYql.WALK_SORT_MAX_HITS,
    /**
     * Independent STREAMED slices a full-corpus visit is split into, each
     * walked concurrently as its own JSON-Lines stream. Each slice is roughly
     * one visitor thread on the content node, so the walk scales near-linearly
     * until slices cover the node's cores, then ~15% more from 2x
     * oversubscription, then nothing (measured). The default is 2 x this
     * host's cores — right when the store runs beside its content node; set
     * `VESPA_VISIT_SLICES` to 2 x the CONTENT NODE's cores when they differ.
     */
    private val visitSlices: Int = tuning.visitSlicesOrEnv(),
    /**
     * Backend bucket parallelism WITHIN each paged visit request, used only by
     * the paged fallback. `VESPA_VISIT_CONCURRENCY` overrides (Vespa accepts
     * 1..100). See [VespaVisits] for the measured rationale.
     */
    private val visitConcurrency: Int = tuning.visitConcurrencyOrEnv(),
    /** Stream visit slices as JSON-Lines instead of paging; `VESPA_VISIT_STREAM=0` forces the paged fallback. See [VespaVisits]. */
    private val visitStreaming: Boolean = tuning.visitStreamingOrEnv(),
    /** Window-plan bare recency scans via count probes; `VESPA_QUERY_PLANNER=0` disables. See [RecencyPlanner]. */
    private val queryPlanning: Boolean = tuning.queryPlanningOrEnv(),
    /**
     * How limit'd newest-first reads avoid walking their whole match set — see
     * [RecencyStrategy]. `VESPA_RECENCY_STRATEGY` overrides; the default is
     * [RecencyStrategy.SPECULATIVE] (`match_phase` restores the one this store
     * shipped with before it).
     */
    private val recencyStrategy: RecencyStrategy = tuning.recencyStrategyOrEnv(),
    /**
     * Whether a limit'd newest-first read resolves its page from the
     * attribute-only `idtime` summary first and reads full documents only for
     * the ids that made it — see [recallSummaries]. `VESPA_ID_FIRST=0` turns it
     * off, which is also how the probes measure what it buys.
     */
    private val idFirst: Boolean = tuning.idFirstOrEnv(),
    /**
     * Whether a text-free read is sent in Vespa's JSON `select` form instead of YQL, which the
     * query container parses at a fixed cost per request ([SelectForm], measured there).
     * `VESPA_SELECT_QUERIES=0` sends YQL; an engine that refuses `select` parks it for a while
     * ([SchemaFallbacks.selectAvailable]).
     */
    private val selectQueries: Boolean = tuning.selectQueriesOrEnv(),
    /**
     * Whether a `select` read on a deployment of one content cluster names the package's lean search
     * chain ([VespaApp.LEAN_CHAIN]), which skips federation and the searchers that only text
     * queries need. `VESPA_LEAN_CHAIN=0` sends it on the default chain; a package without the chain
     * parks it for a while ([SchemaFallbacks.leanChainAvailable]).
     */
    private val leanChain: Boolean = tuning.leanChainOrEnv(),
    /**
     * Whether a termless recency REQ is handed on as it is read ([rawStream]) rather than as one
     * list at the end; `VESPA_STREAM_READS=0` turns it off.
     */
    private val streamReads: Boolean = tuning.streamReadsOrEnv(),
    /**
     * Whether [RecencyStrategy.SPECULATIVE] starts a read where the last read
     * of its shape found its page ([RecencyWindowMemory]); `VESPA_RECENCY_MEMORY=0`
     * turns it off, which is also how the probe measures what it buys.
     */
    recencyMemory: Boolean = tuning.recencyMemoryOrEnv(),
    /**
     * Whether speculative reads are planned by where the stored DATA lies: anchored where it
     * ends ([dataEndHint]) once the clock has been seen to sit past it, and read straight below
     * where it starts ([dataStartHint]) once a scroll has been seen to pass it. On by default;
     * off plans every read from the request alone, which is what the clock-anchored tests of the
     * window mechanics describe.
     */
    private val dataBounds: Boolean = true,
    /** How long a data-bound answer is used before it is asked again; tests set 0 to see every refresh. */
    private val dataBoundsTtlMillis: Long = DATA_END_TTL_MS,
    /**
     * PROTOTYPE (#161), OFF by default: whether puts feed the body's edge
     * n-grams (`search_text_edge`, [com.nosfabrica.vespa.eventstore.engine.text.EdgeText]).
     * `VESPA_BODY_EDGE=1` turns it on. Its own switch, not the near tier's: no
     * production query reads the column ([EventQuery.bodyEdgeMatching] is off),
     * so feeding it by default would make every write pay for an index nothing
     * reads, and a schema predating the column would refuse every body document.
     */
    private val bodyEdgeFeed: Boolean = tuning.bodyEdgeFeedOrEnv(),
    /**
     * Documents per request through the bundled batch handler ([VespaBatchFeed]),
     * `VESPA_FEED_BATCH`, default [DEFAULT_FEED_BATCH] when unset or blank; 0 or 1 writes every
     * put through `/document/v1`, and so does a value that is not a number, as it always has: an
     * operator's `off` must not turn batching on. A document the handler does not confirm is
     * re-put through the feed client.
     */
    feedBatch: Int = tuning.feedBatchOrEnv(),
    /**
     * WHERE ENGINE-LEVEL COST IS PUBLISHED, or null to publish none.
     *
     * The rank profile, the documents matched and Vespa's own timing split are
     * knowable only here: a port decorator sees an `EventQuery`, not the
     * profile `EventYql` compiled it into, and `totalCount` and coverage live
     * in the response. That is the correct split rather than a compromise —
     * port-level metering stays engine-agnostic and works for
     * `InMemoryEventIndex`, which has no rank profiles at all.
     */
    private val ledger: CostLedger? = null,
    /**
     * Build the feed client with the index (true), so a feed setting it refuses fails here, or on
     * the first write (false). Building it is a Jetty pool and a handshake with Vespa, ~0.5 s of a
     * boot: a read-only store, which never writes, skips it.
     */
    eagerFeed: Boolean = true,
    // Bucket reads one dense second's id-prefix split may spend before the rest
    // is scanned (visitTieByIdPrefix). Exposed, like [idPageSize], so a test
    // can reach the budget's edge with hundreds of docs — and LAST, so no
    // positional argument after it shifts.
    private val tiePrefixQueries: Int = MAX_TIE_PREFIX_QUERIES,
    // The two knobs no test ever set by name, read from [tuning] like the rest.
    // Last, after [tiePrefixQueries], for the same reason it is.
    /** Address-keyed storage (`VESPA_ADDRESS_KEYED`); see [keying]. */
    addressKeyed: Boolean = tuning.addressKeyedOrEnv(),
    /** The hit ceiling for a query with no limit (`VESPA_UNBOUNDED_HITS`); see [hitsFor]. */
    private val unboundedHits: Int = tuning.unboundedHitsOrEnv(),
    /**
     * ONE QUERY OR ID-FIRST (`VESPA_ID_FIRST_MAX_DIRECT_HITS`, default
     * [ClientTuning.DEFAULT_ID_FIRST_MAX_DIRECT_HITS]): the most hits a recency read
     * eligible for id-first reads as whole documents in one query. A read whose first query
     * plans more (`limit` plus the tie slack it overfetches), or whose shape was cut before, is
     * id-first throughout; any other is served in ONE query ([recallSummaries]), and inside it every query past this many
     * hits, and every `[T,T]` tie read, asks for ids only, whose kept members one `id in (…)`
     * query then reads. 0 keeps every eligible read id-first, as before this knob;
     * `VESPA_ID_FIRST=0` still turns id-first off whatever this says. Last, like the two knobs
     * above, so no positional argument shifts.
     *
     * Measured (benchmark/README.md, "One query or id-first, per read"): every query costs
     * about 800 µs of container CPU whatever its size, so a sparse page in one query instead
     * of two ran +56% (limit 10) and +60% (limit 100) hot through vespa-relay, +21% with the
     * page cache dropped. What one query used to risk is a crowded boundary second read whole
     * as documents; its tie read is ids, so that cost is gone. A shape cut before stays
     * id-first ([ReadStart.cutBefore]): it pays the tie read either way, and one query would
     * only read its overfetch as documents.
     *
     * The `recency.fetch.direct` / `.idfirst` counters show the split.
     */
    private val idFirstMaxDirectHits: Int = tuning.idFirstMaxDirectHitsOrEnv(),
    /**
     * The most `hits` one `/search/` request is sent as asked ([searchSized]); above it the
     * request is first sent at [firstAskHits] and asked again at the size the engine counted.
     * Exposed, like [tiePrefixQueries], so a test can cross it with a few dozen documents. Last.
     */
    private val directHitsMax: Int = DIRECT_HITS_MAX,
    /** The first ask of a request past [directHitsMax] ([searchSized]). Last, beside it. */
    private val firstAskHits: Int = FIRST_ASK_HITS,
    /**
     * How long after a node rejoins a complete-looking answer is still settling
     * (`VESPA_RECOVERY_SETTLE_SECS`, [RecoverySettle]). Last, and carrying its own clock, so a
     * test crosses the window without sleeping through it.
     */
    recoverySettleMillis: Long = tuning.recoverySettleSecsOrEnv() * 1000L,
    recoveryClock: () -> Long = System::nanoTime,
    /** Holds reads and writes off an engine that is not ready ([EngineGate]); null, the default, holds nothing. Last. */
    gateSettings: EngineGateSettings? = null,
    /** How long a request waits for the engine's answer before it counts as lost ([VespaHttp.ANSWER_WAIT]). Last. */
    answerWait: Duration = VespaHttp.ANSWER_WAIT.toJavaDuration(),
    /** [answerWait] under a writer lock ([VespaHttp.LOCKED_ANSWER_WAIT]). Last, beside it. */
    lockedAnswerWait: Duration = VespaHttp.LOCKED_ANSWER_WAIT.toJavaDuration(),
    /**
     * How many documents of kinds this client has not read before one query asks for
     * ([DocumentBytes.PROBE]). Exposed, like [tiePrefixQueries], so a test of a read's shape need
     * not first teach the client how large its documents are.
     */
    answerProbe: Int = DocumentBytes.PROBE,
    /** Where replaceables are stored, for a store whose processes agree on it by a marker; else what [addressKeyed] says. Last. */
    private val keying: DocumentKeying = DocumentKeying.fixed(addressKeyed),
) : EventIndex {
    /** What this client's document reads are sized by, and bounded by together. */
    private val documentBytes = DocumentBytes(probe = answerProbe)

    private val recovery = RecoverySettle(recoverySettleMillis * 1_000_000L, recoveryClock)

    private val documentApi = EndpointRotation(feedEndpoints, baseUrl)

    private val searchApi = EndpointRotation(queryEndpoints, baseUrl)

    /** The endpoint for one document-API request (get, visit, batch feed) — round-robin across [feedEndpoints]. */
    private fun documentEndpoint(): String = documentApi.next()

    /**
     * Each query endpoint's `/search/` url, PARSED ONCE. Built as a string and
     * parsed by OkHttp on every query, the url cost a host normalization
     * (`idnToAscii`) per call: 1.8% of a relay's CPU in a JFR profile. Lazy, so
     * a bad url still fails at the first query, as it did.
     */
    private val searchUrls: List<HttpUrl> by lazy { searchApi.urls.map { "$it/search/".toHttpUrl() } }

    /** The `/search/` url for one query — round-robin across [queryEndpoints]. */
    private fun searchUrl(): HttpUrl = searchUrls[searchApi.nextIndex()]

    /** The endpoint for one other query-container request (the headroom probe) — the same rotation. */
    private fun queryEndpoint(): String = searchApi.next()

    private val feed = VespaFeed(documentApi.urls, eager = eagerFeed, tuning = tuning)

    private val http = VespaHttp(answerWait = answerWait.toKotlinDuration(), lockedAnswerWait = lockedAnswerWait.toKotlinDuration())

    /**
     * The headroom probe, on the endpoint this client already uses:
     * `/metrics/v2/values` reports EVERY content node, so one endpoint answers
     * for the cluster. Built here because this is where `http` and the
     * endpoint rotation live.
     */
    private val resources = EngineResources(http, ::queryEndpoint)

    /** The author clusters, checked against the deployment before a visit or a cluster-scoped query relies on them. */
    private val authorClusters = AuthorClusters(tuning.bucketMap(), http, ::documentEndpoint)

    /** The clusters a visit walks; `[null]` on the bundled single cluster. */
    private val clusters: List<String?> = authorClusters.visitClusters

    /** The gate's own transport: every stream of [http] may be held by queries a dying node never answers. */
    private val gateHttp: VespaHttp? = gateSettings?.let { VespaHttp() }

    /** Null unless this index was opened with one. */
    val gate: EngineGate? =
        gateSettings?.let {
            // Its own readings too, or queries held by a dying node would hide that node's memory.
            val memory = EngineResources(gateHttp!!, EndpointRotation(queryEndpoints, baseUrl)::next)
            EngineGate(it, ::probeEngine, memory::usage, recovery, endpoints = searchApi.urls.size, compacting = ::probeCompaction)
        }

    private val visits =
        VespaVisits(http, ::documentEndpoint, visitSlices, visitConcurrency, visitStreaming, clusters, authorClusters::verify, gate)

    private val fallbacks = SchemaFallbacks()

    /** Null unless batching is on ([feedBatch]). */
    internal val batchFeed: VespaBatchFeed? =
        feedBatch.takeIf { it > 1 }?.let { VespaBatchFeed(http, ::documentEndpoint, it, BATCH_CONCURRENCY) }

    /** Batches the bundled batch handler has stored since this index opened; 0 while batching is off. */
    val feedBatchesSent: Long get() = batchFeed?.batchesSent ?: 0

    private val planner = RecencyPlanner(queryPlanning, recencyStrategy, fallbacks) { count(it) }

    private val windowMemory: RecencyWindowMemory? = if (recencyMemory) RecencyWindowMemory() else null

    /**
     * How wide a page of each walk SHAPE was last time, so the next walk of it
     * starts on a slice instead of matching its whole window ([visitIdsByCursor]).
     * The same table [windowMemory] is — a shape is keyed by what sets its event
     * rate, with an age term, a TTL and an LRU bound — but its OWN instance: a
     * walk remembers a tight one-page span, and a speculative read handed that
     * as its first window would come back short about half the time and pay a
     * widening for it. Switched by the same `VESPA_RECENCY_MEMORY`.
     */
    private val walkMemory: RecencyWindowMemory? = if (recencyMemory) RecencyWindowMemory() else null

    /**
     * The tie slack each windowable read shape needs, learned from its last pages
     * ([TieSlackMemory]); null (every read at the flat [TIE_SLACK]) under the same
     * `VESPA_RECENCY_MEMORY=0`.
     */
    private val slackMemory: TieSlackMemory? = windowMemory?.let(::TieSlackMemory)

    /**
     * What a read's FAMILY usually is ([NarrowPrior]), for the cold read [windowMemory] has
     * never seen: a family whose cold reads all ended narrow skips the speculative attempt.
     * Switched by the same `VESPA_RECENCY_MEMORY`.
     */
    private val narrowPrior: NarrowPrior? = if (recencyMemory) NarrowPrior() else null

    /** Where a stale data bound is re-read without holding up a read; cancelled by [close]. */
    private val hintScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    /**
     * Where the DATA ends: the newest `created_at` at or before the clock ([dataEnd],
     * [EventYql.buildNewestAtOrBefore]). A speculative read anchors at it rather than at the
     * clock, because the clock is only a guess at where a page lies — on a quiet, archived or
     * restored store every window back from the clock is empty, the read is learned NARROW, and
     * every later read of its shape pays the unwindowed match (measured on the 300k bench corpus,
     * 42 days behind the clock: kinds 1/7/30023 limit 100, 9.0ms recalled-narrow against
     * 4.6-6.0ms at a window from the data's end). Any anchor is exact — a window bounds only the
     * old side, so everything newer, a write that landed after the hint included, is inside it.
     * Wanted once a read anchored at the clock has found EVERY window empty: a live store, whose
     * first window is never empty, never sends the query.
     */
    private val dataEndHint =
        DataBoundHint(dataBoundsTtlMillis, hintScope) { now ->
            searchRoot(EventYql.buildNewestAtOrBefore(now), hits = 1)
                .children
                .firstOrNull()
                ?.fields
                ?.createdAt
        }

    /**
     * Where the DATA starts: the oldest `created_at` stored ([EventYql.buildOldest]). A read whose
     * `until` lies below it has nothing to find, and its one unwindowed query proves that at the
     * cost of what lies below (nothing, or what was written there since): no window attempts and
     * no count ladder before it — measured on the bench corpus, an empty 20-day scroll-back was
     * six queries, 13-17ms, two attempts and the three-rung ladder before the read. Wanted once
     * a read below an `until` an hour or more past found nothing; a client that never scrolls
     * past the data never sends the query.
     */
    private val dataStartHint =
        DataBoundHint(dataBoundsTtlMillis, hintScope) {
            searchRoot(EventYql.buildOldest(), hits = 1)
                .children
                .firstOrNull()
                ?.fields
                ?.createdAt
        }

    /**
     * The content nodes the last answer covered (its `coverage.nodes`), 0 before the first.
     * A recency read sends its limit-sized match-phase depth ([EventYql.P_MATCH_PHASE_MAX_HITS])
     * only while this is 1. [recallRoot] reruns every cut answer; on one node the small depth and its
     * rerun together cost what the profile's depth alone does, which at scale is cut as well.
     */
    private val servingNodes = AtomicInteger(0)

    // ADDRESS-KEYED ([DocumentKeying.Stage.ADDRESS]): a replaceable or addressable
    // event is stored under its NIP-01 address as the document id, so the engine
    // enforces newest-wins with a conditional put (see [putIfNewer]) instead of
    // the client's read-then-supersede, and the bulk path skips its version reads.
    // Regular events stay at their event id. An id lookup tries the document
    // there, and asks the `id` attribute, which finds both, only for what is not.
    // A store being moved from one to the other is [DocumentKeying.dual].

    override val supersedesViaPut: Boolean get() = keying.stage == DocumentKeying.Stage.ADDRESS

    /** Whether every event is at its event id, so that a document GET answers for an id. */
    private val idKeyed: Boolean get() = keying.stage == DocumentKeying.Stage.EVENT_ID

    /** The document id [doc] is WRITTEN under: its address when replaceables are stored there, else its event id. */
    private fun docIdOf(doc: EventDoc): String = if (keying.writesAddresses) doc.addressDocId() ?: doc.id else doc.id

    /**
     * [DocumentKeying.refresh] for what depends on the answer. A closed gate is waited out, or refused, HERE, as the
     * operation itself would be, and not by the one asking the marker for everybody.
     */
    private suspend fun askKeying(writing: Boolean = false) {
        if (keying.isCurrent(writing)) return
        gate?.admitRead(whole = false)
        keying.refresh(strict = true, writing)
    }

    // ---- get / put / remove -------------------------------------------------

    init {
        gate?.start()
    }

    /** One of the gate's queries, over the serving clusters: a pending one is being filled, and may not be up. */
    private suspend fun askOnce(
        endpoint: Int,
        yql: String,
    ): VespaHttp.HttpResp {
        val scoped = authorClusters.clustersFor(authors = null)?.let { scopedYql(yql, it) }
        val body =
            buildJsonObject {
                put("yql", scoped?.first ?: yql)
                scoped?.let { put("model.restrict", it.second) }
                put("hits", 0)
                put("timeout", EngineGate.PROBE_TIMEOUT)
            }
        return gateHttp!!.postJsonOnce("${searchApi.urls[endpoint]}/search/", body.toString())
    }

    /** The gate's question, over the serving clusters; asked once, since the gate asks again by itself. */
    private suspend fun probeEngine(endpoint: Int): SearchRoot {
        val resp = askOnce(endpoint, EngineGate.PROBE_YQL)
        // A 503 or 504 can carry the coverage block too, and that is the answer. Without one it is a container
        // shedding load, which says nothing of the content nodes.
        check(resp.statusCode() < 400 || "\"coverage\"" in resp.body()) { "vespa probe ${resp.statusCode()}: ${resp.body().take(200)}" }
        return resp.decodeSearch().root
    }

    /** Whether the compaction marker is stored; throws when the answer does not say. */
    private suspend fun probeCompaction(endpoint: Int): Boolean {
        val resp = askOnce(endpoint, EngineGate.COMPACTION_YQL)
        // A package without this store's `reputation` type refuses the query, and holds no marker.
        if (resp.statusCode() == 400) return false
        check(resp.statusCode() < 400) { "vespa compaction probe ${resp.statusCode()}: ${resp.body().take(200)}" }
        val root = resp.decodeSearch().root
        if (root.fields.totalCount > 0) return true
        check(root.errors.isEmpty() && !root.coverage.missingDocuments) { "vespa compaction probe was not whole" }
        return false
    }

    override suspend fun get(id: String): EventDoc? {
        // A stored event's id is 64 hex, so anything else is absent, and it
        // never reaches a url: kind-5 targets arrive here having passed only
        // quartz's length check.
        if (!Hex.isHexKey(id)) return null
        askKeying()
        // Not at its event id: a replaceable is at its address, and the id attribute says which.
        return getAt(id) ?: if (idKeyed) null else searchById(id)
    }

    /** The document whose id is the event id [id], or null when there is none there. */
    private suspend fun getAt(
        id: String,
        onBytes: (Long) -> Unit = {},
    ): EventDoc? {
        gate?.admitRead(whole = false)
        val resp = http.get("${documentEndpoint()}/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid/${docIdSegment(id)}")
        if (resp.statusCode() == 404 && isAbsentDocument(resp.body())) return null
        require(resp.statusCode() < 400) { "vespa get ${resp.statusCode()}: ${resp.body().take(300)}" }
        onBytes(resp.size)
        return resp.decode(VESPA_JSON, DocEnvelope.serializer()).fields?.toDoc(withNearState = true)
    }

    /**
     * [get] for a client that asked by id: the event's own fields alone. A whole document is its
     * search columns and a second copy of its tags as well, which doubled a follow list's answer
     * for a read that drops them. Counted against [documentBytes], like any document read.
     */
    private suspend fun getEvent(id: String): EventDoc? {
        askKeying()
        return getEventAt(id) ?: if (idKeyed) null else searchById(id)
    }

    /** [getEvent] of the document whose id is the event id [id], or null when there is none there. */
    private suspend fun getEventAt(id: String): EventDoc? {
        gate?.admitRead(whole = false)
        val resp =
            documentBytes.inFlight(EVENT_GET_KEY, 1) {
                http.get("${documentEndpoint()}/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid/${docIdSegment(id)}?fieldSet=$EVENT_FIELDS")
            }
        if (resp.statusCode() == 404 && isAbsentDocument(resp.body())) return null
        require(resp.statusCode() < 400) { "vespa get ${resp.statusCode()}: ${resp.body().take(300)}" }
        documentBytes.learn(EVENT_GET_KEY, 1, resp.size)
        return resp.decode(VESPA_JSON, DocEnvelope.serializer()).fields?.toDoc()
    }

    /**
     * Whether [get] would answer a document for [id], asked of the document API with
     * `fieldSet=event:id`: the same GET, the same answers (a real 404 is absent, a 200 whose id
     * field is set is stored, anything else is refused), but only the id comes back. A whole
     * document is its search columns, stems and near arrays as well, and its tags parsed into a
     * tree (a stored kind 3 is 50-500 KB of them), all to answer one bit. Alone it does not
     * answer for a replaceable stored at its address.
     *
     * Proton skips the document-store read for it: `pubkey` is an attribute (`id` no longer is,
     * [IdWords]; the measurement below was taken on it when it was), and a field set held
     * wholly in attributes is filled from them (`DocumentRetriever::need_fetch_from_doc_store`,
     * Vespa 8.788.13). So does the built-in `[id]` set (a 200 with no fields), and the two measured
     * alike: `BENCH_INSERT_PROBE`, five interleaved rounds per arm on a 62k-document single node,
     * the writer lock's hold per duplicate re-insert of a 3000-tag kind 3 was a median 2.08 ms
     * here, 2.07 ms on `[id]`, 2.40 ms on a one-id `dedup` search and 16.5 ms on the whole-document
     * GET; per small duplicate 2.29, 2.27, 2.46 and 2.27 ms (benchmark/README.md §2bc). `[none]`
     * is no alternative: Vespa answers it 404 for a stored document.
     */
    private suspend fun stored(id: String): Boolean = Hex.isHexKey(id) && storedAt(id)

    /** [stored], of any document id: an address too. */
    private suspend fun storedAt(docId: String): Boolean {
        gate?.admitRead(whole = false)
        val resp = http.get("${documentEndpoint()}/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid/${docIdSegment(docId)}?fieldSet=$EVENT_DOCTYPE:pubkey")
        if (resp.statusCode() == 404 && isAbsentDocument(resp.body())) return false
        require(resp.statusCode() < 400) { "vespa get ${resp.statusCode()}: ${resp.body().take(300)}" }
        // [get]'s null for a 200 with no document in it: every stored event has an author.
        return !resp
            .decode(VESPA_JSON, DocEnvelope.serializer())
            .fields
            ?.pubkey
            .isNullOrEmpty()
    }

    /**
     * Each stored id as a [removalStub], read with a document GET of exactly the fields it holds
     * ([STUB_FIELDS]), bounded-concurrent. Every one of them is an attribute, and proton answers
     * a field set it holds all of in attributes from memory without reading the document store
     * (`DocumentRetriever::need_fetch_from_doc_store`, Vespa 8.788), so a stored kind 3's
     * thousands of tags are neither read, sent nor parsed. The answers are [get]'s: a real 404 is
     * absent, a 200 is stored, anything else is refused.
     *
     * Address-keyed, a replaceable is not at its event id: those not found there are read together by
     * the id attribute, without their bodies, and stripped: no attribute-only summary carries kind and author.
     */
    override suspend fun stubs(ids: List<String>): List<EventDoc> {
        val hexes = ids.distinct().filter(Hex::isHexKey)
        askKeying()
        val at = hexes.mapBounded(STUB_GET_FANOUT) { stub(it) }.filterNotNull()
        if (idKeyed) return at
        // One found at its event id with a `d` tag to it is being moved: read again below, since a removal needs the tag.
        val whole = at.filterNot { it.kind.isAddressable() }
        val found = whole.mapTo(HashSet()) { it.id }
        val elsewhere = hexes.filter { it !in found }.chunked(HYDRATE_CHUNK)
        return whole + elsewhere.mapBounded(QUERY_FANOUT) { hydrateChunk(it, acceptsPartial = false, headersOnly = true) }.flatten().mapNotNull { it.toDoc()?.removalStub(withDTag = true) }
    }

    /** One id's [removalStub] off the document API, or null when it is not stored. */
    private suspend fun stub(id: String): EventDoc? {
        gate?.admitRead(whole = false)
        val resp = http.get("${documentEndpoint()}/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid/${docIdSegment(id)}?fieldSet=$STUB_FIELDS")
        if (resp.statusCode() == 404 && isAbsentDocument(resp.body())) return null
        require(resp.statusCode() < 400) { "vespa get ${resp.statusCode()}: ${resp.body().take(300)}" }
        return resp
            .decode(VESPA_JSON, DocEnvelope.serializer())
            .fields
            ?.takeIf { it.pubkey.isNotEmpty() }
            // Keyed by its id here, so the docid asked for is the id: no field of the answer says it.
            ?.toDoc(id = id)
            ?.removalStub(withDTag = false)
    }

    /** One doc by its `id` attribute via the search stack — the id-lookup path under address-keying. */
    private suspend fun searchById(id: String): EventDoc? {
        val vq = EventYql.build(EventQuery(ids = listOf(id))) ?: return null
        return searchRoot(vq, hits = 1)
            .children
            .firstOrNull()
            ?.fields
            ?.toDoc()
    }

    private fun putOp(
        doc: EventDoc,
        params: OperationParameters = feedParams(),
    ) = feed.client.put(
        DocumentId.of(EVENT_NAMESPACE, EVENT_DOCTYPE, docIdOf(doc)),
        doc.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable),
        params,
    )

    /**
     * The feed parameters for [inFlight] documents a LIVE batch path handed back ([putAll],
     * [putAllIfStored]), sent together as one chunk. Decided AFTER the batch call: a batch path
     * that was parked, or that this very call 404'd and parked, leaves the feed client as the
     * write path itself, which keeps [feedParams] under the lock too. Unlocked, [feedParams].
     * Under a writer lock ([WriterLockHeld]), [lockedFallbackTimeout] instead of [FEED_TIMEOUT]:
     * the feed client retries an operation until its deadline, so 30 s there was a retry loop of
     * 30 s with every other writer queued behind it, after a batch that had already failed. Still
     * a fallback and not a refusal: the handler hands back what a healthy feed client stores in
     * milliseconds (a body the schema refuses, a 503 from one container), and the feed client is
     * where the schema-fallback net lives. Past the deadline the put throws like any refused feed
     * operation, the commit fails whole (every event in it answered as the store's failure, which
     * the relay answers `error:` and the client re-offers), and a put the engine did apply after
     * all is a duplicate on that re-offer.
     */
    private suspend fun fallbackParams(inFlight: Int): OperationParameters = if (currentCoroutineContext()[WriterLockHeld.Key] != null) OperationParameters.empty().timeout(lockedFallbackTimeout(inFlight)) else feedParams()

    /** Whether a put feeds `search_text_edge` now: asked for, and not refused by the serving schema. */
    private fun feedsEdge(): Boolean = bodyEdgeFeed && fallbacks.bodyEdgeAvailable

    /**
     * The write-side twin of [SchemaFallbacks.withNearFallback]: read the answers of
     * [ops] (all in by now, [VespaFeed.sendAll]), and if the engine refused a document for naming a near column it does not
     * have, drop those columns and feed again.
     *
     * Without this net, upgrading the library against an already-serving cluster
     * (where `deployIfAbsent` deliberately does NOT redeploy — the operator owns
     * services.xml) made every insert of a searchable event throw `Field
     * 'name_near' is not defined in document type 'event'`, stopping ingest dead
     * on a jar upgrade. Pinned by VespaEventIndexTest.
     *
     * FAIL OPEN, like every other demotion here: the document lands without its
     * prefix/fuzzy columns — the state a pre-near corpus is already in, which
     * reindexFullTextSearch repairs once the schema catches up.
     *
     * The retry re-feeds EVERY document, not just the refused ones: puts are
     * idempotent overwrites, the flag is now flipped, and this happens at most
     * once per process — tracking which futures failed would cost more than the
     * duplicate pass.
     */
    private suspend fun awaitPuts(
        docs: List<EventDoc>,
        ops: List<CompletableFuture<Result>>,
        params: OperationParameters = feedParams(),
    ) {
        var refused: Throwable? = null
        for (op in ops) {
            try {
                op.await()
            } catch (e: Throwable) {
                if (!fallbacks.isMissingFedColumn(e.message)) throw refusalOf(e)
                refused = e
            }
        }
        if (refused == null) return
        // A refusal names ONE unknown field, so a schema missing the near tier,
        // the edge column and the stemmed columns takes three rounds; each flips
        // one flag for good.
        var attempt = 0
        while (true) {
            val retry = feed.sendAll(docs) { putOp(it, params) }
            try {
                retry.forEach { it.await() }
                return
            } catch (e: Throwable) {
                if (++attempt > FED_COLUMN_GENERATIONS || !fallbacks.isMissingFedColumn(e.message)) throw refusalOf(e)
            }
        }
    }

    private fun removeOp(id: String) = feed.client.remove(DocumentId.of(EVENT_NAMESPACE, EVENT_DOCTYPE, id), feedParams())

    /** [doc] removed from its address, only while the address still holds it: by now a newer version may be there. */
    private fun removeAtAddressOp(doc: EventDoc) =
        feed.client.remove(
            DocumentId.of(EVENT_NAMESPACE, EVENT_DOCTYPE, checkNotNull(doc.addressDocId())),
            feedParams().testAndSetCondition(storedCondition(doc)),
        )

    /** Whether a [put] of [doc] is a newest-wins one: at an address a newer version may be there, from a writer this one never read. */
    private fun putsConditionally(doc: EventDoc) = keying.writesAddresses && doc.addressOrNull() != null && Hex.isHexKey(doc.id)

    override suspend fun put(doc: EventDoc) {
        askKeying(writing = true)
        if (putsConditionally(doc)) return putAll(listOf(doc))
        if (putDirect(doc)) return
        awaitPuts(listOf(doc), listOf(feed.send { putOp(doc) }))
    }

    /**
     * A lone put sent straight to `/document/v1` over the query client, when nothing could be
     * overtaken by it; true when the engine stored it. The feed client hands every operation to
     * a dispatcher thread that drains its queue and then sleeps a millisecond, so a lone write
     * waited up to that long before it left, plus a thread hop each way: measured at about 2 ms
     * of a 7 ms publish (benchmark/README.md, "The lone write").
     *
     * ORDER is what the feed client guarantees and this path does not, so it only runs while the
     * feed client holds no unanswered operation ([VespaFeed.idle]), no batch-endpoint write is
     * running ([batchWrites]) and no other direct put is in flight: nothing pending can be
     * overtaken. A write issued after it is behind it, since [put] returns only once it is
     * stored. A 507 is a feed block and throws [EngineRefusesWrites] at once; anything else but
     * a 2xx with a body — a refused column, pushback, a transport failure, and the bodiless 200
     * an overloaded container can shed a request with ([VespaHttp]) — goes the feed client's way
     * instead, which owns the retries and the schema-fallback net. A transport failure after the
     * request left may still have been applied, so the feed client then puts the same document
     * again: the same as its own retry of a put on a reset connection, and harmless, since a put
     * repeats the same document.
     *
     * A CANCELLED caller (a client gone, a `withTimeout`) does not end the put: the request may
     * already be at the engine, which applies it whether or not anyone still waits. Cancelled
     * mid-flight, it used to clear [directPutBusy] and return while the engine could still apply
     * it, so a write to the same docid issued after [put] returned — the store's next write
     * under its lock — could land first and be undone by it (DirectPutTest). The feed client
     * keeps a cancelled caller's operation and orders the next one on its docid behind it; this
     * path does the same by waiting for the engine's answer under [NonCancellable], bounded by
     * the server-side [FEED_TIMEOUT] (plus [DIRECT_PUT_MARGIN] for the answer to arrive), and
     * then throws the cancellation.
     */
    private suspend fun putDirect(doc: EventDoc): Boolean {
        if (!directWriteIdle() || !directPutBusy.compareAndSet(false, true)) return false
        try {
            if (!directWriteIdle()) return false
            // A docid that cannot be one url segment (a non-hex id, or an address whose d tag holds
            // a space, a `/` or non-ASCII) is the feed client's: interpolated, the null segment
            // stored the document under the docid `null` and reported it stored.
            val segment = docIdSegment(docIdOf(doc)) ?: return false
            val url = "${documentEndpoint()}/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid/$segment?timeout=${FEED_TIMEOUT.seconds}s"
            val body = doc.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable)
            val resp =
                withContext(NonCancellable) {
                    try {
                        // Null past the bound: the engine did not answer, so whether it applied the
                        // put is unknown, and the feed client puts it again, as on an IOException.
                        withTimeoutOrNull(FEED_TIMEOUT.toMillis() + DIRECT_PUT_MARGIN.toMillis()) { http.postJsonOnce(url, body) }
                    } catch (e: IOException) {
                        null
                    }
                }
            val stored = resp != null && resp.statusCode() in 200..299 && !resp.isEmpty()
            if (stored) directPutsSent.incrementAndGet()
            // The engine has answered (or the bound passed): a cancelled caller stops here, with
            // nothing of this put left in flight.
            currentCoroutineContext().ensureActive()
            if (resp == null) return false
            // A feed block refuses every write, so the feed client's retries of it could only fail
            // after seconds: said at once, as the batch path says it (EngineRefusesWrites).
            if (resp.statusCode() == 507) throw EngineRefusesWrites("the engine is refusing writes (507): its feed is blocked for disk or memory")
            return stored
        } finally {
            directPutBusy.set(false)
        }
    }

    private fun directWriteIdle(): Boolean = feed.idle() && batchWrites.get() == 0

    /** A [putDirect] in flight: two at once could not be ordered against each other. */
    private val directPutBusy = AtomicBoolean(false)

    /** Batch-endpoint writes running now — the one write channel [VespaFeed.idle] cannot see. */
    private val batchWrites = AtomicInteger()

    private val directPutsSent = AtomicLong()

    /** Lone puts [putDirect] stored without the feed client, since this index opened. */
    val directPuts: Long get() = directPutsSent.get()

    private suspend fun <T> batchWrite(write: suspend () -> T): T {
        batchWrites.incrementAndGet()
        try {
            return write()
        } finally {
            batchWrites.decrementAndGet()
        }
    }

    /**
     * Puts stay in flight together — the feed client multiplexes them over
     * HTTP/2 — in chunks of [FEED_CHUNK]: the per-operation deadline
     * ([feedParams]) is measured from ENQUEUE, not from dispatch, so a single
     * call that enqueued far more than the client keeps in flight had its tail
     * expire before its first dispatch — most of the batch landed and the call
     * still threw. What the client keeps in flight is its throttler's window
     * (`targetInflight`), not `connections x streams`: see [FEED_CHUNK]. Past
     * that window an enqueue WAITS for a slot, on the enqueuing thread, which
     * is why every operation here is handed over through [VespaFeed.sendAll].
     */
    override suspend fun putAll(docs: List<EventDoc>) {
        askKeying(writing = true)
        val (contested, plain) = docs.partition(::putsConditionally)
        // While a store is moved the caller decided by a read, which misses documents, and does not say so, for seconds after
        // a node is back: an older version was then answered as stored. No node was missing after that read, or it is refused.
        if (contested.isNotEmpty() && keying.dual) gate?.proveAbsent()
        // One version of each address: what the newest-wins puts of them all would leave.
        contested
            .groupBy { it.addressDocId() }
            .values
            .map { versions -> versions.minWith(EventDoc.NEWEST_FIRST) }
            .let { putAtAddresses(it) }
        if (plain.isNotEmpty()) putAllAt(plain)
    }

    private suspend fun putAllAt(docs: List<EventDoc>) {
        // Batched first when it is on: whatever it does not confirm stored goes the feed client's
        // way below, which keeps that path's retries and schema-fallback net for those documents.
        // A lone document too: the batch handler answers a feed block at once (EngineRefusesWrites),
        // where the feed client retries each 507 before failing, which held a single publish for
        // seconds and then answered it as an event the store could not take.
        val rest =
            batchFeed?.let { batches ->
                batchWrite {
                    batches.putAll(
                        docs,
                        docId = ::docIdOf,
                        body = { it.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable) },
                    )
                }
            } ?: docs
        // What a LIVE batch path handed back goes under [fallbackParams]: under a writer lock its
        // deadline is short, so a failed batch fails the commit fast instead of waiting out the
        // feed client's retries. Asked after the call, not before: with batching off, parked, or
        // parked by this call's own 404 (no handler deployed), the feed client is the write path
        // itself, and keeps [FEED_TIMEOUT].
        val handedBack = batchFeed?.available == true
        feedChunks(rest).forEach { chunk ->
            val params = if (handedBack) fallbackParams(chunk.size) else feedParams()
            awaitPuts(chunk, feed.sendAll(chunk) { putOp(it, params) }, params)
        }
    }

    /**
     * [docs] as the feed client is handed them, a chunk awaited before the next: [FEED_CHUNK] of
     * them, or what a container can index at once ([VespaBatchFeed.IN_FLIGHT_BYTES]). A batch of
     * large notes that killed it was handed back here, and all of them together killed it again.
     */
    private fun feedChunks(docs: List<EventDoc>): List<List<EventDoc>> = VespaBatchFeed.byBytes(docs, FEED_CHUNK, VespaBatchFeed.IN_FLIGHT_BYTES, VespaBatchFeed::weightOf).map { it.first }

    /**
     * Address-keyed newest-wins as a single server-side conditional put: create
     * if absent, else overwrite only when the incoming version beats the stored
     * one (higher created_at, or same created_at and a LOWER id — NIP-01).
     * Stale versions come back `conditionNotMet` — rejected by the engine, no
     * client read. Falls back to the search-then-supersede default when
     * address-keying is off or the doc is not replaceable.
     */
    override suspend fun putIfNewer(doc: EventDoc): Boolean {
        askKeying(writing = true)
        val address = doc.addressDocId()
        if (!supersedesViaPut || address == null) return super.putIfNewer(doc)
        // The id is interpolated into the engine condition, so it obeys the
        // module's injection rule (64-hex before it reaches an expression).
        // A non-hex id from a direct caller falls back to the default, which
        // builds no expression from it.
        if (!Hex.isHexKey(doc.id)) return super.putIfNewer(doc)
        return putAtAddress(doc, address)
    }

    /**
     * The newest-wins put of [doc] at [address], alone; true when it was written.
     *
     * Under a gate it first asks to REPLACE only: that has to see the stored version, so it is safe whatever node is gone,
     * and it is all an ordinary replacement costs, or a version that loses: Vespa says when it met another document. Refused
     * otherwise, there is none, or one that cannot be seen, and it is told to create only where there is none ([absentAt]). Not merely while every node is there: Vespa sends an
     * operation again when its node dies under it, and that one then finds nothing.
     */
    private suspend fun putAtAddress(
        doc: EventDoc,
        address: String,
    ): Boolean {
        val gate = gate ?: return putAtAddress(doc, address, create = true)
        var beaten = false
        if (putAtAddress(doc, address, create = false) { beaten = true }) return true
        return !beaten && gate.absentAt(listOf(doc)).isNotEmpty() && putAtAddress(doc, address, create = true)
    }

    /** Which of [docs] have no document at their address, for certain: looked up, and no node was missing after that. */
    private suspend fun EngineGate.absentAt(docs: List<EventDoc>): List<EventDoc> {
        val found =
            try {
                if (keying.dual) emptyMap() else newestAt(docs)
            } catch (e: PartialAnswer) {
                // A GET each, then: a node that is gone is for [EngineGate.proveAbsent] to say, as a refusal a caller knows.
                emptyMap()
            }
        val absent =
            docs
                .mapBounded(ID_GET_FANOUT) { doc ->
                    val newest = found[doc.id]
                    val there =
                        when {
                            // Looked for, and nothing: as good as the GET's 404.
                            newest == null && doc.id in found -> false

                            newest != null && DocRef.NEWEST_FIRST.compare(newest, DocRef(doc.id, doc.createdAt)) <= 0 -> true

                            else -> storedAt(checkNotNull(doc.addressDocId()))
                        }
                    doc.takeIf { !there }
                }.filterNotNull()
        if (absent.isNotEmpty()) proveAbsent()
        return absent
    }

    /**
     * The newest version stored at the address of each of [docs], by the doc's id, null where there is none, off one
     * attribute-only read for many: a GET each cost a batch of 10,000 two seconds more than its puts. Only what is worth a
     * query of its own is in the answer. Not while a store is moved, when it would find what is still at an event id.
     */
    private suspend fun newestAt(docs: List<EventDoc>): Map<String, DocRef?> {
        val out = HashMap<String, DocRef?>()
        val (addressable, replaceable) = docs.partition { it.kind.isAddressable() }
        for ((kind, some) in replaceable.groupBy { it.kind }) {
            if (some.size < SHARED_LOOKUP) continue
            val held = versionCensus(kind, some.map { it.pubkey }.distinct())
            some.associateTo(out) { it.id to held[it.pubkey]?.newest }
        }
        // An empty `d` is no term to ask by.
        val byAuthor = addressable.filter { it.dTagOrEmpty().isNotEmpty() }.groupBy { it.kind to it.pubkey }.filterValues { it.size >= SHARED_LOOKUP }
        byAuthor.entries
            .toList()
            .mapBounded(QUERY_FANOUT) { (address, some) ->
                val held = HashMap<String, DocRef>()
                visitIds(EventQuery(kinds = listOf(address.first), authors = listOf(address.second), tags = mapOf("d" to some.map { it.dTagOrEmpty() }), complete = true), withDTag = true) { page ->
                    for (ref in page) held.merge(ref.dTag.orEmpty(), ref) { x, y -> minOf(x, y, DocRef.NEWEST_FIRST) }
                    true
                }
                some.map { it.id to held[it.dTagOrEmpty()] }
            }.forEach { out.putAll(it) }
        return out
    }

    private suspend fun putAtAddress(
        doc: EventDoc,
        address: String,
        create: Boolean,
        /** Told when a document is there and wins ([VespaBatchFeed.metAnother]). */
        onBeaten: () -> Unit = {},
    ): Boolean {
        // Same write-side near-column net as [awaitPuts]; this path builds its
        // own operation (the test-and-set condition), so it carries its own.
        suspend fun attempt(): Result =
            feed
                .send {
                    feed.client.put(
                        DocumentId.of(EVENT_NAMESPACE, EVENT_DOCTYPE, address),
                        doc.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable),
                        feedParams().createIfNonExistent(create).testAndSetCondition(newerCondition(doc)),
                    )
                }.await()
        var refusals = 0
        var result: Result
        while (true) {
            try {
                result = attempt()
                break
            } catch (e: Throwable) {
                // Each refusal names one unknown column; near, edge and stem are three.
                if (++refusals > FED_COLUMN_GENERATIONS || !fallbacks.isMissingFedColumn(e.message)) throw refusalOf(e)
            }
        }
        // A transport/engine failure completes the future exceptionally (never
        // a Result here), so the else guards only a future enum addition.
        return when (result.type()) {
            Result.Type.success -> true
            Result.Type.conditionNotMet -> false.also { if (VespaBatchFeed.metAnother(result.resultMessage().orElse(null))) onBeaten() }
            else -> error("vespa conditional put for $address returned ${result.type()}")
        }
    }

    /** [putIfNewer]'s condition: [doc] beats the version stored at its address (NIP-01). Its id is 64 hex by then. */
    private fun newerCondition(doc: EventDoc): String = "event.created_at < ${doc.createdAt} or (event.created_at == ${doc.createdAt} and event.id > \"${doc.id}\")"

    /**
     * [putIfNewer] in batches, address-keyed: one request per [VespaBatchFeed.batchSize] docs, where a call each was a
     * request each. Whatever the batches do not settle is put one by one. Such a doc may have landed with its answer
     * lost, and then the second put finds itself stored and loses: still stored by this call, so it is counted.
     */
    override suspend fun putAllIfNewer(docs: List<EventDoc>): Set<String> {
        askKeying(writing = true)
        if (!supersedesViaPut || batchFeed == null || docs.size < 2) return super.putAllIfNewer(docs)
        val (addressed, others) = docs.partition { it.addressOrNull() != null && Hex.isHexKey(it.id) }
        return putAtAddresses(addressed) + if (others.isEmpty()) emptySet() else super.putAllIfNewer(others)
    }

    /** [docs], replaceables at distinct addresses with hex ids, each put at its address if it wins there: the ids stored. */
    private suspend fun putAtAddresses(docs: List<EventDoc>): Set<String> {
        if (docs.isEmpty()) return emptySet()

        suspend fun oneByOne(some: List<EventDoc>) = some.mapBounded(PUT_FANOUT) { doc -> doc.id.takeIf { putAtAddress(doc, checkNotNull(doc.addressDocId())) } }.filterNotNullTo(HashSet())
        val batches = batchFeed ?: return oneByOne(docs)
        val gate = gate ?: return putBatchAtAddresses(batches, docs, create = true, ::oneByOne)
        // As [putAtAddress], a chunk at a time.
        val stored = HashSet<String>()
        for (chunk in docs.chunked(PROVEN_CHUNK)) {
            // Moving a store, nearly every address is still empty: asked first, or each page is sent twice.
            val empty = if (keying.dual) gate.absentAt(chunk) else emptyList()
            if (empty.isNotEmpty()) stored += putBatchAtAddresses(batches, empty, create = true, ::oneByOne)
            val rest = if (empty.isEmpty()) chunk else chunk - empty.toSet()
            if (rest.isEmpty()) continue
            val beaten = HashSet<String>()
            stored += putBatchAtAddresses(batches, rest, create = false, ::oneByOne) { beaten += it.id }
            val absent = gate.absentAt(rest.filter { it.id !in stored && it.id !in beaten })
            if (absent.isNotEmpty()) stored += putBatchAtAddresses(batches, absent, create = true, ::oneByOne)
        }
        return stored
    }

    private suspend fun putBatchAtAddresses(
        batches: VespaBatchFeed,
        docs: List<EventDoc>,
        create: Boolean,
        oneByOne: suspend (List<EventDoc>) -> Set<String>,
        onBeaten: (EventDoc) -> Unit = {},
    ): Set<String> {
        val answer =
            batchWrite {
                batches.putAllIfNewer(
                    docs,
                    docId = { checkNotNull(it.addressDocId()) },
                    body = { it.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable) },
                    condition = ::newerCondition,
                    create = create,
                )
            }
        val stored = docs.mapTo(HashSet()) { it.id }
        val unconfirmed = answer.unconfirmed
        for (lost in listOf(answer.beaten, answer.refused, unconfirmed)) lost.forEach { stored -= it.id }
        answer.beaten.forEach(onBeaten)
        if (unconfirmed.isNotEmpty()) {
            val put = oneByOne(unconfirmed)
            stored += put
            val refused = unconfirmed.map { it.id }.filter { it !in put }
            refused.chunked(FEED_CHUNK).forEach { stored += existingIds(it) }
        }
        return stored
    }

    /**
     * One test-and-set put per doc, conditioned on the document at its docid
     * still holding THIS event (`event.id == "<id>"`) and never created. A doc
     * deleted since the caller read it has no document, and a superseded one
     * either has none (id-keyed: the old version was removed) or holds the
     * newer event (address-keyed: same docid). Either way the engine answers
     * `conditionNotMet` and writes nothing, so the check and the write are one
     * operation in every process, with no read round trip ([EventIndex.putAllIfStored]).
     *
     * Batched first when it is on, like [putAll]: the bundled handler passes the
     * condition through and answers `CONDITION_FAILED` for a doc it did not
     * write. Measured on a local Vespa with 1,000-doc reindex pages, the
     * per-request path held the reindex's lock ~2.3x as long as batched puts
     * (benchmark/README.md, `reindexLockProbe`). Whatever the batch does not
     * settle goes through the feed client, one conditional put per doc, in
     * flight together per [FEED_CHUNK] with the same write-side net for a
     * schema missing a fed column.
     *
     * One case reads as written without being written: an event already past
     * its NIP-40 expiry, which the routing selection (`expires_at > now()`)
     * drops with a success, as it does for [putAll]. It was about to be swept.
     */
    override suspend fun putAllIfStored(docs: List<EventDoc>): Set<String> {
        askKeying()
        if (!keying.dual) return putAllIfStoredAt(docs, ::docIdOf)
        // Not moved yet, or moved: the address first, then the event id for what is not there.
        val (addressed, others) = docs.partition { it.addressOrNull() != null }
        val moved = if (addressed.isEmpty()) emptySet() else putAllIfStoredAt(addressed) { checkNotNull(it.addressDocId()) }
        val rest = others + addressed.filter { it.id !in moved }
        return if (rest.isEmpty()) moved else moved + putAllIfStoredAt(rest) { it.id }
    }

    private suspend fun putAllIfStoredAt(
        docs: List<EventDoc>,
        docId: (EventDoc) -> String,
    ): Set<String> {
        // The id is interpolated into the engine condition, so it must be 64
        // hex before it reaches an expression; a stored event's id always is,
        // so anything else is simply not stored.
        val eligible = docs.filter { Hex.isHexKey(it.id) }
        val written = HashSet<String>()
        val tried = batchFeed?.takeIf { eligible.size > 1 }
        val rest =
            tried?.let { batches ->
                val (refused, unconfirmed) =
                    batchWrite {
                        batches.putAllIfStored(
                            eligible,
                            docId = docId,
                            body = { it.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable) },
                            condition = ::storedCondition,
                        )
                    }
                val settled = (refused + unconfirmed).mapTo(HashSet()) { it.id }
                eligible.forEach { if (it.id !in settled) written += it.id }
                unconfirmed
            } ?: eligible
        // Handed back by a batch path still live after the call: [fallbackParams], as in [putAll].
        val handedBack = tried?.available == true
        for (chunk in feedChunks(rest)) {
            var pending = chunk
            var refusals = 0
            while (pending.isNotEmpty()) {
                val params = if (handedBack) fallbackParams(pending.size) else feedParams()
                // Handed over through sendAll like every feed operation: past the client's
                // throttle window a hand-over sleeps on its thread, which was the caller's here.
                val ops = feed.sendAll(pending) { ifStoredOp(it, docId(it), params) }
                val refused = ArrayList<EventDoc>()
                var failure: Throwable? = null
                // Every op is awaited before anything is thrown: they are in
                // flight, and an unawaited future surfaces on an unrelated call.
                ops.forEachIndexed { i, op ->
                    try {
                        when (op.await().type()) {
                            Result.Type.success -> written += pending[i].id
                            Result.Type.conditionNotMet -> Unit
                            else -> failure = failure ?: IllegalStateException("vespa conditional re-put of ${pending[i].id} returned an unknown result")
                        }
                    } catch (e: Throwable) {
                        if (fallbacks.isMissingFedColumn(e.message)) refused += pending[i] else failure = failure ?: refusalOf(e)
                    }
                }
                failure?.let { throw it }
                // Each refusal names one unknown column; near, edge and stem are three.
                if (refused.isNotEmpty() && ++refusals > FED_COLUMN_GENERATIONS) {
                    error("vespa refused ${refused.size} conditional re-puts for unknown columns after $FED_COLUMN_GENERATIONS demotions")
                }
                pending = refused
            }
        }
        return written
    }

    private fun ifStoredOp(
        doc: EventDoc,
        docId: String,
        params: OperationParameters,
    ) = feed.client.put(
        DocumentId.of(EVENT_NAMESPACE, EVENT_DOCTYPE, docId),
        doc.feedJson(includeNear = fallbacks.nearFieldsAvailable, includeEdge = feedsEdge(), includeStem = fallbacks.stemFieldsAvailable),
        params.testAndSetCondition(storedCondition(doc)),
    )

    /** [putAllIfStored]'s condition: the document at [doc]'s docid holds THIS event. [doc]'s id is 64 hex by then. */
    private fun storedCondition(doc: EventDoc): String = "event.id == \"${doc.id}\""

    override suspend fun remove(id: String) {
        askKeying()
        // At its address, a document is found by the event it holds.
        if (!idKeyed) return removeAll(listOf(id))
        removeDocIds(listOf(id))
    }

    /** All removes in flight together over HTTP/2, like [putAll]. */
    override suspend fun removeAll(ids: List<String>) {
        // Address-keyed replaceables live at an address docid, not their event
        // id, so a raw removeOp(id) would silently miss them: each docid has to
        // come off its document. ONE `id in (…)` per [HYDRATE_CHUNK] ids reads
        // them — the id attribute finds address-keyed and id-keyed documents
        // alike — where this used to resolve each id the way remove() did,
        // one search per id (the expiry sweep paid 50 for 50 expired notes,
        // inside its writer-lock hold). Headers: no attribute-only
        // summary carries kind, pubkey and the d tag, which an address needs.
        // An id that is no longer stored resolves to nothing, as a removeOp of
        // a missing docid does nothing.
        askKeying()
        if (!idKeyed) {
            val chunks = ids.distinct().chunked(HYDRATE_CHUNK)
            val docs = chunks.mapBounded(QUERY_FANOUT) { hydrateChunk(it, acceptsPartial = false, headersOnly = true) }.flatten().mapNotNull { it.toDoc() }
            if (docs.isNotEmpty()) removeDocs(docs)
            return
        }
        removeDocIds(ids)
    }

    private suspend fun removeDocIds(
        ids: List<String>,
        proves: Boolean = true,
    ) = ids.chunked(FEED_CHUNK).forEach { chunk -> awaitRemoved(feed.sendAll(chunk, ::removeOp), proves) }

    /** Every removal of a document ends here: answered, and then proven to have reached every node ([EngineGate.proveRemoved]), unless more follow that will be. */
    private suspend fun awaitRemoved(
        removals: List<CompletableFuture<Result>>,
        proves: Boolean = true,
    ) {
        removals.forEach { it.await() }
        if (proves && removals.isNotEmpty()) gate?.proveRemoved()
    }

    /**
     * Bulk remove with the docs in hand: the docid comes straight from each doc, so no address-keyed resolve-by-get per id.
     * Chunked like [putAll]. While a store is moved a version may be at its event id, at its address or at both, and the
     * event id goes FIRST: the mover, finding it gone, takes its own copy back ([moveToAddresses]).
     */
    override suspend fun removeDocs(docs: List<EventDoc>) {
        askKeying()
        if (idKeyed) return removeDocIds(docs.map { it.id })
        val (addressed, others) = docs.partition { it.addressOrNull() != null && Hex.isHexKey(it.id) }
        // Proven once for both, after the last of them.
        removeDocIds(if (keying.dual) docs.map { it.id } else others.map { it.addressDocId() ?: it.id }, proves = addressed.isEmpty())
        removeAtAddresses(addressed)
    }

    private suspend fun removeAtAddresses(docs: List<EventDoc>) =
        docs.chunked(FEED_CHUNK).forEach { chunk ->
            // conditionNotMet is an answer, not a failure: the address holds another event, or none.
            awaitRemoved(feed.sendAll(chunk, ::removeAtAddressOp))
        }

    /**
     * Moves every replaceable and addressable event still stored under its event id to its address, once through the
     * corpus: how many it moved, and how many it met. For [AddressKeyMigration], which owns the rules this relies on:
     * every process on this Vespa is at [DocumentKeying.Stage.MOVING], and only one runs this ([proceed] throws when that
     * is no longer known).
     *
     * A page is copied, then given [settleMillis], then removed from the event ids. The wait is for searches already
     * running: one that passed over the copy before it was there would otherwise find neither. A read meets both
     * meanwhile, and serves one ([searchRoot]). An event whose old document is GONE by then was deleted or superseded
     * under the move, so its copy goes too: whoever did it removed the event id before the address ([removeDocs]), so one
     * of the two always sees the other's work. That takes a mover that lives to look, and a page may wait behind others
     * for much longer than [settleMillis]; so [pending] is told of a page before it is copied, and what a dead mover left
     * there is for [takeBackCopies].
     */
    internal suspend fun moveToAddresses(
        settleMillis: Long,
        pending: PendingCopies,
        proceed: () -> Unit,
        onMoved: suspend (met: Long, moved: Long) -> Unit,
    ): Pair<Long, Long> {
        check(keying.stage == DocumentKeying.Stage.MOVING) { "this process is at ${keying.stage}, not MOVING" }
        val met = AtomicLong()
        val moved = AtomicLong()
        coroutineScope {
            val slots = Channel<Int>(MOVE_PAGES).apply { repeat(MOVE_PAGES) { trySend(it) } }
            val working = Semaphore(MOVE_WORKING)

            suspend fun move(ids: List<String>) {
                val slot = slots.receive()
                launch {
                    try {
                        met.addAndGet(ids.size.toLong())
                        moved.addAndGet(movePage(ids, settleMillis, pending, slot, proceed, working).toLong())
                    } finally {
                        slots.trySend(slot)
                    }
                    onMoved(met.get(), moved.get())
                }
            }
            // Full pages: a visit hands over a few dozen at a time, and each page is a wait of [settleMillis] whatever it holds.
            var waiting = ArrayList<String>(MOVE_PAGE)
            visits.pages(ID_KEYED_REPLACEABLES, "$EVENT_DOCTYPE:pubkey") { documents ->
                for (document in documents) {
                    waiting += document.id.substringAfterLast(":")
                    if (waiting.size == MOVE_PAGE) {
                        move(waiting)
                        waiting = ArrayList(MOVE_PAGE)
                    }
                }
                true
            }
            if (waiting.isNotEmpty()) move(waiting)
        }
        return met.get() to moved.get()
    }

    /** [getAt], counted against [documentBytes]: whole follow lists, up to [MOVE_WORKING] times [ID_GET_FANOUT] at once. */
    private suspend fun getToMove(id: String): EventDoc? = documentBytes.inFlight(MOVE_GET_KEY, 1) { getAt(id) { bytes -> documentBytes.learn(MOVE_GET_KEY, 1, bytes) } }

    /** How many of [ids] this took from their event ids. */
    private suspend fun movePage(
        ids: List<String>,
        settleMillis: Long,
        pending: PendingCopies,
        slot: Int,
        proceed: () -> Unit,
        working: Semaphore,
    ): Int {
        // Stubs from here on: the documents are not held through the wait.
        val moving = ArrayList<EventDoc>()
        val copies = ArrayList<EventDoc>()
        gate?.awaitWrites()
        working.withPermit {
            // Read now, not off the visit: what it says is as old as the page, and the event may be gone since.
            val docs = ids.mapBounded(ID_GET_FANOUT) { getToMove(it) }.filterNotNull().filter { it.addressOrNull() != null && Hex.isHexKey(it.id) }
            docs.mapTo(moving) { it.removalStub(withDTag = true) }
            // An older version of an address in the same page has nothing to win: only its old document goes.
            val newest = docs.groupBy { it.addressDocId() }.values.map { versions -> versions.minWith(EventDoc.NEWEST_FIRST) }
            proceed()
            if (newest.isNotEmpty()) pending.begin(slot, newest.map { it.id })
            proceed()
            val copied = putAtAddresses(newest)
            newest.filter { it.id in copied }.mapTo(copies) { it.removalStub(withDTag = true) }
        }
        if (moving.isEmpty()) return 0
        delay(settleMillis)
        return working.withPermit {
            val still = moving.mapBounded(ID_GET_FANOUT) { doc -> doc.id.takeIf { stored(it) } }.filterNotNullTo(HashSet())
            proceed()
            removeAtAddresses(copies.filter { it.id !in still })
            // Before the originals go: from here on, one that is missing says nothing of a deletion.
            pending.end(slot)
            removeDocIds(still.toList())
            still.size
        }
    }

    /**
     * Takes back the copies a mover that died left of [ids], where the original was deleted or superseded since. Only what
     * is at the address, never the event id: with one copy of a document, an original on a node that is down looks
     * deleted, and the next pass copies it again once it is back.
     */
    internal suspend fun takeBackCopies(ids: List<String>) {
        val gone = ids.mapBounded(ID_GET_FANOUT) { id -> id.takeIf { !stored(it) } }.filterNotNull()
        val copies = gone.chunked(HYDRATE_CHUNK).flatMap { hydrateChunk(it, acceptsPartial = false, headersOnly = true) }.mapNotNull { it.toDoc() }
        removeAtAddresses(copies.filter { it.addressOrNull() != null })
    }

    /** The events being copied to their addresses, as a mover that dies leaves them to the next. */
    internal interface PendingCopies {
        /** Stored before the first copy; [slot] is one of [MOVE_PAGES], used by one page at a time. */
        suspend fun begin(
            slot: Int,
            ids: List<String>,
        )

        suspend fun end(slot: Int)
    }

    /**
     * Whether an event is stored at its address, asked of the newest few of the common replaceable kinds; null when there
     * are none to ask. Only a document FOUND there says yes: one missing at its event id may just have been replaced.
     */
    internal suspend fun holdsAddressKeys(): Boolean? {
        val newest = search(EventQuery(kinds = COMMON_REPLACEABLES, limit = KEYING_SAMPLE, headersOnly = true))
        if (newest.isEmpty()) return null
        return newest.any { doc -> doc.addressDocId()?.let { docIdSegment(it) }?.let { http.get("${documentEndpoint()}/document/v1/$EVENT_NAMESPACE/$EVENT_DOCTYPE/docid/$it?fieldSet=$EVENT_DOCTYPE:pubkey").statusCode() == 200 } == true }
    }

    /** Whether nothing is stored: a visit, which stops at the first document, then a complete count, which asks the index too. */
    internal suspend fun isEmpty(): Boolean {
        var empty = true
        visits.pages(EVENT_DOCTYPE, "$EVENT_DOCTYPE:pubkey") { documents ->
            empty = documents.isEmpty()
            empty
        }
        return empty && count(EventQuery()) == 0
    }

    // ---- recall -------------------------------------------------------------

    /**
     * The summary-free existence check: `select id` under the attribute-only
     * `dedup` summary class, so proton answers membership from the id attribute
     * in memory — no disk summary fetch, ~76% less response to transfer; 2.2x
     * the full-summary path end to end (see benchmark/README.md). Works
     * identically under address-keying: the `id` ATTRIBUTE carries the event id
     * whatever the docid is — the reason this stays on the search stack.
     *
     * Except ONE id on an id-keyed index — the per-event insert's dup probe under the writer
     * lock, and every other one-id call alike (a bulk chunk of one, a sweep's survivor check) —
     * which is a document GET routed to the one node holding the docid, asking for the id field
     * alone ([stored]): measured 0.17-0.32 ms less writer-lock hold per duplicate than a one-id
     * search on `dedup` (2.29 vs 2.46 ms on a small document, 2.08 vs 2.40 on a large one, see
     * [stored]).
     */
    override suspend fun existingIds(ids: List<String>): Set<String> {
        // ONE id is a key lookup, whoever asks: the per-event insert's dup probe under the
        // writer lock, a bulk chunk of one, Deletions.sweepWalk's survivor check of one id.
        askKeying()
        if (ids.size == 1 && idKeyed) return ids[0].lowercase().let { if (stored(it)) setOf(it) else emptySet() }
        // Demotion first: a demoted client must not build (and discard) the
        // ~35KB YQL per chunk — super rides search(), which handles the
        // no-valid-ids case itself.
        if (!fallbacks.dedupSummaryAvailable) return super.existingIds(ids)
        val vq = EventYql.buildExistence(ids) ?: return emptySet()
        val root =
            try {
                // The answer cannot exceed the ids asked about, so ask for
                // exactly that many — a bounded `hits` also keeps this hot
                // path legal under an operator-capped maxHits (see hitsFor).
                searchRoot(vq, hits = ids.size)
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.isMissingDedupSummary(e)) throw e
                fallbacks.markDedupSummaryMissing()
                return super.existingIds(ids)
            }
        return root.children.mapNotNullTo(HashSet()) { hit -> hit.fields?.id?.takeIf { it.isNotEmpty() } }
    }

    override suspend fun search(query: EventQuery): List<EventDoc> {
        // Pure-id recall bypasses /search/: each id is a direct document-API
        // key lookup (~35% faster than a search over the id attribute), which
        // is what a REQ-by-id and the bulk dedup preload both do.
        // Not for headers: a key lookup reads the whole document, body and all.
        if (!query.headersOnly && query.isPureIdLookup()) return getByIds(query)
        // demoteGated BEFORE plan: once the gated-profile flag has flipped
        // (legacy schema), the demoted ranking-free query must regain the
        // recency profile / count-probe planner it would have had pre-gate.
        return pagedOverCap(query, { readInPages(query, it) }) {
            fallbacks.withNearFallback(query) { qn ->
                fallbacks.withProfileFallback(planner.plan(fallbacks.demoteGated(qn))) { q ->
                    recallSummaries(q).mapNotNull { it.toDoc() }
                }
            }
        }.let { docs -> if (query.headersOnly) docs.map { it.header() } else docs }
    }

    /**
     * [recall], or, where the deployed hits cap cut its answer, [paged] at the count the engine
     * reported: [search] and [rawSearch] alike. A limit-less read the id walk serves in its own
     * order ([EventYql.walksInOrder]: no terms, an unranked or recency profile) is asked to refuse
     * a cut answer ([PagesOverCap]), and is then read in pages, like a `complete` one. A sample
     * takes the cut: a subset is its answer. A ranked limit-less read that is not `complete` never
     * asks for the refusal: it is served cut, and booked ([recordCut]).
     */
    private suspend fun <T> pagedOverCap(
        query: EventQuery,
        paged: suspend (counted: Long) -> List<T>,
        recall: suspend () -> List<T>,
    ): List<T> {
        val pageable = query.limit == null && !query.sampled && EventYql.walksInOrder(query)
        return try {
            if (pageable) withContext(PagesOverCap.ON) { recall() } else recall()
        } catch (capped: HitsCapExceeded) {
            if (query.limit != null || !(query.complete || pageable)) throw capped
            paged(capped.counted)
        }
    }

    /**
     * Marks a limit-less read ([pagedOverCap]) whose answer, cut by the deployed hits cap, is read again in
     * pages ([readInPages]): [searchSized] refuses the cut answer ([HitsCapExceeded]) instead of
     * serving it. Only the limit-less query itself reads it ([searchSized]'s `limitless`), so the
     * limited queries a read issues inside it are untouched.
     */
    private class PagesOverCap : AbstractCoroutineContextElement(PagesOverCap) {
        companion object Key : CoroutineContext.Key<PagesOverCap> {
            val ON = PagesOverCap()
        }
    }

    /**
     * A limit-less read whose match set is larger than one request may return ([unboundedHits], a
     * deployed `maxHits`), read in pages under it: every id by the exhaustive walk ([visitIds],
     * which pages inside the cap and splits a second too dense for it by id prefix), then every
     * document by id, [hydrateChunk]s no larger than the cap either. Served in NIP-01 order, as the
     * single read would have been. A `complete` read, and one [pagedOverCap] marks [PagesOverCap].
     *
     * The refusal it replaces was right for a `complete` read, and stays right for every read
     * that cannot be paged: a partial card set derives a wrong parent. It was also permanent. The
     * trust drain's derive fetch asked for a chunk's cards whole, a dense chunk held more than the
     * cap (145,562 cards against 100,000 on staging, 2026-12-09), and its ~37k queued subjects
     * failed every round for over a day (#245). A read that was not `complete` was served the cap
     * and nothing said so: the provider pass read while a node is down, among others.
     *
     * THE PAGES ARE NOT ONE SNAPSHOT. For a `complete` read the proof of "everything" is two
     * counts: the walk must meet exactly as many distinct ids as the refused answer counted
     * (skipped under author sharding, where a bucket move can count one document in two
     * clusters, and while a store is moved to address keys, where an event is counted at both), and the id read must find every one of them. A write landing between the pages
     * can still keep both counts while changing the set, a replaced version whose new id the walk
     * passed above and whose old one it reached after the removal, so a caller that writes from
     * what it reads holds the writes of what it reads out for the read: the trust derive runs
     * under the trust gate, which every 30382 write takes. A count that does not add up is
     * refused, and the caller's retry reads again; so is a walk under a cap the client was not
     * told of ([UNBOUNDED_HITS_HINT]), whose every page is trimmed and read as the last. Any other
     * read is served what the pages found, as a single read racing the same writes would be.
     */
    private suspend fun readInPages(
        query: EventQuery,
        counted: Long,
    ): List<EventDoc> {
        IngestStats.tick(if (query.complete) COMPLETE_PAGED_STAGE else PAGED_STAGE)
        val ids = walkedIds(query, counted)
        val docs = ArrayList<EventDoc>(ids.size)
        val sizeKey = EventYql.sizeKeyOf(query)
        inSizedChunks(ids, sizedKey(sizeKey, query.headersOnly), read = { hydrateChunk(it, query.acceptsPartial, query.headersOnly, sizeKey) }) { chunk ->
            for (hit in chunk) hit.toDoc()?.let(docs::add)
        }
        if (query.complete) requireFound(ids.size, docs.size)
        return docs.sortedWith(EventDoc.NEWEST_FIRST)
    }

    /**
     * Every id [query] matches, by the exhaustive walk ([visitIds]). A `complete` query's must be
     * exactly the [counted] the engine reported, or the match set is refused; see [readInPages].
     */
    private suspend fun walkedIds(
        query: EventQuery,
        counted: Long,
    ): List<String> {
        val ids = LinkedHashSet<String>()
        visitIds(query) { page ->
            page.forEach { ids += it.id }
            true
        }
        if (query.complete && !authorClusters.sharded && !keying.dual && ids.size.toLong() != counted) {
            throw MatchSetMoved(
                "a read that must see everything walked ${ids.size} ids in pages where the engine counted $counted: the match set moved " +
                    "between the count and the walk, or $UNBOUNDED_HITS_HINT; refused rather than derived from",
            )
        }
        return ids.toList()
    }

    /** The id read's half of a `complete` paged read: every walked id must have its document. */
    private fun requireFound(
        walked: Int,
        found: Int,
    ) {
        if (found == walked) return
        throw MatchSetMoved(
            "a read that must see everything walked $walked ids in pages and found $found of their documents: " +
                "some were removed between the walk and the read; refused rather than derived from",
        )
    }

    /**
     * One page's worth is asked for first, so a match set that fits costs the one query it always
     * did; its count says whether there is more. Past that the ids are walked (attributes only)
     * and the documents the first page did not hold are read by id, a page a request.
     * [walkedIds] and [requireFound] refuse a set that moved meanwhile, as [readInPages] does.
     *
     * [headerPages] bounds the document reads of EVERY walk together. The derive runs
     * [QUERY_FANOUT] walks at once, and pages fanned out inside each would multiply it; one page at
     * a time per walk instead left a single dense chunk reading its pages one after another, with
     * the trust gate held: 36,999 ordinary cards took ~1.4 s against ~0.95 s this way (and ~0.8 s
     * as one answer), one content node, warm.
     */
    override suspend fun visitHeaders(
        query: EventQuery,
        onPage: suspend (List<EventDoc>) -> Unit,
    ) {
        requireHeaderWalk(query)
        val whole = query.copy(complete = true)
        val built = EventYql.build(whole) ?: return
        val sizeKey = built.sizeKey
        val page = documentBytes.fit(sizedKey(sizeKey, headersOnly = true), minOf(HEADER_PAGE, unboundedHits))
        val answer = headerPages.withPermit { headers(built) { searchRootOnce(it, page, servedWhole = false) } }
        val first = if (authorClusters.sharded || keying.dual) distinctHits(answer) else answer
        val counted = first.fields.totalCount.toLong()
        val firstDocs = first.headerDocs()
        // A hit without its document is a card the fold would miss.
        requireFound(first.children.size, firstDocs.size)
        if (counted <= firstDocs.size) {
            if (firstDocs.isNotEmpty()) onPage(firstDocs)
            return
        }
        IngestStats.tick(HEADERS_PAGED_STAGE)
        val rest = LinkedHashSet(walkedIds(whole, counted))
        for (doc in firstDocs) {
            if (!rest.remove(doc.id)) throw MatchSetMoved("a read that must see everything read ${doc.id} in its first page and did not walk it: the match set moved between them")
        }
        onPage(firstDocs)
        inSizedChunks(
            rest.toList(),
            sizedKey(sizeKey, headersOnly = true),
            permits = headerPages,
            most = HEADER_PAGE,
            read = { ids -> hydrateRoot(ids, acceptsPartial = false, headersOnly = true, sizeKey).headerDocs().also { requireFound(ids.size, it.size) } },
            onChunk = onPage,
        )
    }

    /** What every [visitHeaders] of this client may have in flight together, in pages of documents. Lazy: `open()` may still pin [QUERY_FANOUT]. */
    private val headerPages by lazy { Semaphore(QUERY_FANOUT) }

    /** [ask] on the body-less summary, or on the full one where the schema has none ([SchemaFallbacks.headerSummaryAvailable]). */
    private suspend fun headers(
        vq: VespaQuery,
        ask: suspend (VespaQuery) -> SearchRoot,
    ): SearchRoot {
        if (fallbacks.headerSummaryAvailable) {
            try {
                return ask(EventYql.headersOnly(vq))
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.isMissingHeaderSummary(e)) throw e
                fallbacks.markHeaderSummaryMissing()
            }
        }
        return ask(EventYql.unordered(vq))
    }

    private fun SearchRoot.headerDocs(): List<EventDoc> = children.mapNotNull { it.fields?.toDoc()?.header() }

    /**
     * A termless recency REQ handed on AS IT IS READ: the rows the list read ([rawSearch], merged
     * the way `PageAssembly` merges a termless multi-filter read — the union, deduplicated by id,
     * `created_at desc, id asc`) in the same order, each passed to [onEach] once its page is in
     * hand, instead of one list after the last. A 100,000-row page was silent until its end: its
     * first row reached a client 17–33 s after the REQ on search.brainstorm.world (two runs),
     * past `amy`'s 8 s idle timeout every time.
     *
     * One query streams straight through ([streamOne]). Several stream side by side into bounded
     * lanes ([STREAM_LANE] rows each, so a fast filter waits rather than queueing its whole
     * answer) and are merged as they fill: the next row out is the newest lane head, and an event
     * two filters both serve sits at the head of both at once, so it leaves once and both move on.
     * Every lane's head read and hydration share ONE permit pool of [QUERY_FANOUT], the bound the
     * list read puts on a REQ's fan-out; with a pool per lane, a 20-filter REQ could have ~100
     * queries in flight at once (not measured). The walks' own id pages are outside the pool, one
     * at a time per lane, so N streaming filters have up to N + [QUERY_FANOUT] queries in flight.
     * A walk cannot take a permit for its whole run: a lane holding one while blocked on its full
     * channel would starve the lane the merge is waiting on.
     *
     * False, having handed nothing, when streaming is off or ANY query cannot stream
     * ([streamable]); the caller then reads the whole REQ the ordinary way. What changes for a
     * caller is only WHEN rows arrive, and one consequence of it: an engine error mid-page now
     * reaches it after some rows rather than before any.
     */
    override suspend fun rawStream(
        queries: List<EventQuery>,
        onEach: (RawEvent) -> Unit,
    ): Boolean {
        if (!streamReads || queries.isEmpty() || queries.any { !streamable(it) }) return false
        val permits = Semaphore(QUERY_FANOUT)
        if (queries.size == 1) {
            // Checked per row: a subscription the client closed stops here, not a page later.
            streamOne(queries[0], permits) {
                currentCoroutineContext().ensureActive()
                onEach(it)
            }
            return true
        }
        coroutineScope {
            val lanes =
                queries.indices.map { i ->
                    val lane = Channel<RawEvent>(capacity = STREAM_LANE)
                    launch {
                        try {
                            streamOne(queries[i], permits) { lane.send(it) }
                            lane.close()
                        } catch (e: Throwable) {
                            // Closed WITH the failure, so the merge reads it as one: closed without
                            // a cause, the lane looked finished and the merge went on handing out
                            // the other lanes' buffered rows with this lane's missing from them.
                            lane.close(e)
                            throw e
                        }
                    }
                    lane
                }

            suspend fun next(i: Int): RawEvent? {
                val r = lanes[i].receiveCatching()
                r.exceptionOrNull()?.let { throw it }
                return r.getOrNull()
            }
            val heads = arrayOfNulls<RawEvent>(lanes.size)
            for (i in lanes.indices) heads[i] = next(i)
            // The id check at the heads is what dedups a well-ordered merge; the set is for a lane a
            // concurrent write put out of order, where the heads never meet. The list read held
            // every row of the page anyway.
            val sent = HashSet<String>()
            while (true) {
                var best = -1
                for (i in heads.indices) {
                    val head = heads[i] ?: continue
                    if (best < 0 || RAW_NEWEST_FIRST.compare(head, heads[best]!!) < 0) best = i
                }
                if (best < 0) break
                val out = heads[best]!!
                for (i in heads.indices) {
                    if (heads[i]?.id == out.id) heads[i] = next(i)
                }
                currentCoroutineContext().ensureActive()
                if (sent.add(out.id)) onEach(out)
            }
        }
        return true
    }

    /**
     * Whether [query] can stream, which it cannot with no limit, an id lookup,
     * a ranked or searching read. A signed-in read (the connection's lens or an `observer:` token)
     * is the recency-gated profile: still created_at-ordered, and the walk gates its id queries
     * as the recall does ([EventYql.walksInOrder], [EventYql.buildIdTime]). A schema without the
     * gated profile serves it demoted, as [rawSearch] does.
     */
    private fun streamable(query: EventQuery): Boolean {
        if (query.limit == null || !fallbacks.idTimeSummaryAvailable) return false
        val q = fallbacks.demoteGated(query)
        return !q.isPureIdLookup() && q.isRecencyOrdered() && EventYql.walksInOrder(q)
    }

    /**
     * One recency read handed to [emit] in NIP-01 order, in two parts.
     *
     * THE HEAD is the ordinary read ([rawSearch]) for the first [STREAM_HEAD] rows: its
     * match-phase profiles and learned windows stop the engine once it has the newest few, where
     * the exact walk matches (and gates) the whole set below its cursor to find them. A read that
     * fits in the head is simply that read, so a small REQ costs what it cost before.
     *
     * THE TAIL is the cursor walk ([visitIdsByCursor]) from the head's last second, each page of
     * ids hydrated while the walk reads the next. The head may have ended inside that second, and
     * the walk restarts it, so the walk is asked for the members the head sent too and skips them
     * (NIP-01 puts a second's lowest ids first, and both reads serve exactly those). Its FIRST
     * SLICE is sized from the head's own density to hold about [STREAM_FIRST_SLICE] rows: left to
     * itself the walk asks its first page open at the bottom (and a tail within one page as one
     * open query), which matched, gated and sorted everything below the cursor — more than the
     * head saved on a mid-size signed-in read — and a whole-page first slice arrived as one 20k-id
     * answer that hydration then waited on.
     */
    private suspend fun streamOne(
        query: EventQuery,
        permits: Semaphore,
        emit: suspend (RawEvent) -> Unit,
    ) {
        val limit = checkNotNull(query.limit)
        val head = permits.withPermit { rawSearch(query.copy(limit = minOf(limit, STREAM_HEAD))) }
        for (raw in head) emit(raw)
        if (limit <= STREAM_HEAD || head.isEmpty()) return
        val boundary = head.last().createdAt
        val sentAtBoundary = head.filter { it.createdAt == boundary }.mapTo(HashSet()) { it.id }
        val owed = limit - head.size + sentAtBoundary.size
        if (head.size < STREAM_HEAD) {
            // A SHORT HEAD IS NOT AN EXHAUSTED READ. It counts hydrated rows, and hydration drops an
            // id replaced or deleted since the id read (or left out of a partial answer), so
            // stopping here served 1,999 rows of a 100,000-card page a provider was republishing.
            // The rest is one ordinary read below the head, which on a read that really has run
            // out answers only the head's own boundary members.
            for (raw in permits.withPermit { rawSearch(query.copy(until = boundary, limit = owed)) }) {
                if (raw.createdAt != boundary || raw.id !in sentAtBoundary) emit(raw)
            }
            return
        }
        // Demoted only now: the head may have found the gated profiles missing, and a walk built
        // before it would still ask for them.
        val walk = fallbacks.demoteGated(query)
        val sizeKey = EventYql.sizeKeyOf(walk)
        val headSpan = maxOf(1L, head.first().createdAt - boundary)
        val sliceRows = minOf(owed, idPageSize, STREAM_FIRST_SLICE).toLong()
        val firstSlice = maxOf(1L, (sliceRows * headSpan + head.size - 1) / head.size)
        coroutineScope {
            val pages = Channel<List<DocRef>>(capacity = 2)
            launch {
                try {
                    var budget = owed
                    visitIdsByCursor(walk.copy(until = boundary, limit = null), withDTag = false, remaining = { budget }, startSpan = firstSlice, learns = false) { page ->
                        // The budget rule [visitIds] applies to a limited walk: NIP-01 order within
                        // the page, then the newest the read still owes.
                        val take = page.sortedWith(DOCREF_NEWEST_FIRST).take(budget)
                        budget -= take.size
                        val fresh = if (sentAtBoundary.isEmpty()) take else take.filter { it.createdAt != boundary || it.id !in sentAtBoundary }
                        if (fresh.isNotEmpty()) pages.send(fresh)
                        budget > 0
                    }
                } finally {
                    pages.close()
                }
            }
            for (page in pages) {
                // A few chunks ahead of the reader under the shared permits, each handed on the
                // moment it and every chunk before it are back, and held no longer: launched all
                // at once, a page of 20,000 follow lists stayed in this process whole.
                inSizedChunks(
                    page,
                    sizedKey(sizeKey, headersOnly = false),
                    permits = permits,
                    read = { refs -> hydrateInOrder(refs.map { VespaSummary(storedId = it.id, createdAt = it.createdAt) }, walk.acceptsPartial, sizeKey) },
                ) { chunk -> for (doc in chunk) emit(doc.toRaw() ?: continue) }
            }
        }
    }

    /**
     * Raw recall: decode each hit straight to a [RawEvent], keeping `tags` as
     * the stored JSON string — the relay read path splices that string straight
     * onto the wire, so parsing then re-serializing it is pure waste.
     */
    override suspend fun rawSearch(query: EventQuery): List<RawEvent> {
        if (query.isPureIdLookup()) return getByIds(query).map { it.toRawEvent() }
        return pagedOverCap(query, { counted -> readInPages(query, counted).map { it.toRawEvent() } }) {
            fallbacks.withNearFallback(query) { qn ->
                fallbacks.withProfileFallback(planner.plan(fallbacks.demoteGated(qn))) { q ->
                    recallSummaries(q).mapNotNull { it.toRaw() }
                }
            }
        }
    }

    /** [search]'s recall off the attribute-only `idtime` summary: the same profile, so the same hits, and no document read. */
    override suspend fun searchIds(query: EventQuery): List<DocRef> {
        if (query.isPureIdLookup() || !fallbacks.idTimeSummaryAvailable) return super.searchIds(query)
        // A limit over the deployed cap is refused by the engine. Asked for without one, the read
        // is served up to the cap, as it was before its caller could name a limit.
        val limit = query.limit
        val asked = if (limit != null && limit > unboundedHits) query.copy(limit = null) else query
        val found =
            try {
                pagedOverCap(asked, { _ -> buildList { visitIds(asked) { page -> addAll(page) } } }) {
                    fallbacks.withNearFallback(asked) { qn ->
                        fallbacks.withProfileFallback(planner.plan(fallbacks.demoteGated(qn))) { q ->
                            recallPage(q, planned = false, idOnly = true).map { DocRef(it.id, it.createdAt) }
                        }
                    }
                }
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.isMissingIdTimeSummary(e)) throw e
                fallbacks.markIdTimeSummaryMissing()
                return super.searchIds(query)
            }
        return if (limit == null) found else found.take(limit)
    }

    /**
     * Recency-ordered recall with the id tiebreak applied CLIENT-SIDE, restoring
     * the exact `created_at desc, id asc` contract. The engine sorts by
     * `created_at desc` alone — compound-sorting by the id string attribute paid
     * UCA collation over the whole match set (0.22s -> 1.3s on a 2M-match scan).
     *
     * With a single-key sort, every doc STRICTLY newer than the boundary
     * timestamp T (the limit-th hit's created_at) is guaranteed present; only
     * membership among the docs AT T is engine-arbitrary. So the query
     * overfetches a tie slack — [TIE_SLACK] for a shape seen first, then what
     * the shape's own pages showed it needs ([TieSlackMemory]) — and if anything
     * older than T arrived, or the engine ran out of matches, the whole T tie
     * group is in hand and an in-memory sort resolves the boundary. Only a wider
     * tie group pays one extra `[T,T]` window query — as does a limit within its
     * slack of a deployed hits cap, where the slack is clamped to the cap
     * ([recallPage]).
     *
     * Ranked queries keep the engine's score order untouched. The gated profiles
     * are recency-ordered too (score IS created_at), so they take this path.
     *
     * ONE QUERY OR ID-FIRST, decided once per read. A read eligible for id-first
     * ([hydrate]) whose first query will ask for at most [idFirstMaxDirectHits] hits —
     * its limit plus the slack that query overfetches, which [readStart] leases here
     * and hands down, so the decision and the fetch are the same number — is served
     * DIRECT: its page queries ask for documents, so a page that fits its slack costs
     * one query. Inside it ([DirectRead]) a query planned past [idFirstMaxDirectHits]
     * (a fallback at a measured slack) and every `[T,T]` tie read ask for ids only,
     * and [completeDocuments] reads the kept members of those by id: a crowded second
     * costs ids, never its documents. Anything planned larger, and a shape whose pages
     * were cut before ([ReadStart.cutBefore]), is id-first throughout.
     * Every mode is exact, so the page is the same either way: the rule moves cost,
     * never answers.
     */
    private suspend fun recallSummaries(
        q: EventQuery,
        planned: Boolean = false,
    ): List<VespaSummary> {
        val eligible = idFirst && q.limit != null && q.isRecencyOrdered() && fallbacks.idTimeSummaryAvailable
        if (!planned && q.limit != null && recencyStrategy == RecencyStrategy.SPECULATIVE && q.isWindowable()) {
            dataEndHint.refresh()
            if (q.until != null) dataStartHint.refresh()
        }
        if (!eligible) return recallPage(q, planned, idOnly = false)
        // A threshold of 0 never reads the start: today's id-first path, untouched.
        val start = if (idFirstMaxDirectHits > 0) readStart(q, planned) else null
        // A read whose ANSWER is provably small is direct whatever its limit: a profile or a
        // contact list asked with no limit (the relay's 500) would otherwise read 500 ids and then
        // hydrate the one document there is — two queries for one event. Its first query asks for
        // documents at its own planned hits, which costs nothing past the matches there are.
        val matches = if (start == null) null else answerBound(q)
        val bounded = matches != null && matches <= idFirstMaxDirectHits
        if (start != null && (start.hits <= idFirstMaxDirectHits || bounded) && !start.cutBefore) {
            IngestStats.tick(FETCH_DIRECT_STAGE)
            val page =
                try {
                    withContext(DirectRead(if (bounded) maxOf(idFirstMaxDirectHits, start.hits) else idFirstMaxDirectHits, matches)) { recallPage(q, planned, idOnly = false, start = start) }
                } catch (e: IllegalArgumentException) {
                    if (!fallbacks.isMissingIdTimeSummary(e)) throw e
                    fallbacks.markIdTimeSummaryMissing()
                    // No `idtime` summary to read ties by: documents all the way, as id-first off.
                    return recallPage(q, planned, idOnly = false)
                }
            return completeDocuments(page, q.acceptsPartial, q.headersOnly, EventYql.sizeKeyOf(q))
        }
        IngestStats.tick(FETCH_IDFIRST_STAGE)
        val page =
            try {
                // ONE BAND ONLY: a read past [EventYql.MATCH_PHASE_BAND] is paged ([pagedRecency]),
                // its bands read in sequence and hydrated together, concurrently, at the end.
                // Documents in each band's rerun would move that transfer into the sequence. And
                // not a shape whose pages were cut before: its boundary second is read whole by
                // id, and the rerun's documents at it would be thrown away ([ReadStart.cutBefore];
                // known only when the read planned a start, so not with the direct cap at 0).
                val limit = checkNotNull(q.limit)
                if (limit <= EventYql.MATCH_PHASE_BAND && start?.cutBefore != true) {
                    withContext(ExactRerunDocuments(RERUN_DOCUMENTS_MAX_HITS, limit)) { recallPage(q, planned, idOnly = true, start = start) }
                } else {
                    recallPage(q, planned, idOnly = true, start = start)
                }
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.isMissingIdTimeSummary(e)) throw e
                fallbacks.markIdTimeSummaryMissing()
                // Refused at the read's first query, before anything was learned: the
                // same start serves the document read.
                return recallPage(q, planned, idOnly = false, start = start)
            }
        // A page whose exact rerun read documents ([ExactRerunDocuments]) is whole but for
        // its tie reads' members; every other page is ids, and this hydrates it all.
        return completeDocuments(page, q.acceptsPartial, q.headersOnly, EventYql.sizeKeyOf(q))
    }

    /**
     * Marks an ID-FIRST read ([recallSummaries]) whose match-phase page, if [recallRoot] must
     * rerun it exact, may have that rerun ask for DOCUMENTS when it asks for at most [maxHits].
     *
     * The rerun is the page: it asks for exactly the window the first answer proved, so the
     * documents it brings are the ones the hydration would have read by id next. Reading them in
     * the rerun takes that hydration's round trip off the read, which on a provider's cards was
     * one of three sequential queries before a streamed REQ's first row (a tied boundary second
     * reruns every such page). Only a read of one match-phase band takes it: a paged read keeps
     * its bands' reruns ids and hydrates them together. Past [maxHits] the rerun stays ids too.
     *
     * NOT WHERE THE PAGE WILL BE CUT, AS FAR AS THE FIRST ANSWER SHOWS. A page whose boundary
     * second holds more members than its slack carries is completed by a `[T,T]` tie read of
     * ids, and its documents at T are then thrown away and hydrated by id regardless: the
     * documents rerun would cost a page of document reads and save nothing. [recallRoot] asks
     * for documents only when the first answer was FULL and its [limit]-th hit is newer than its
     * oldest second, which is a HEURISTIC, not a proof: it is exact when the first answer missed
     * nothing newer than its oldest second. Where a node's cut missed members (the case the
     * multi-node rerun exists for), the exact page can still end in a crowded second, and then
     * the rerun's documents are wasted (correct, one document read more in sequence). A shape
     * that was cut before ([ReadStart.cutBefore], known when the read planned a start) skips it.
     * A head that lies inside one bulk second (all its hits on one `created_at`) always keeps
     * ids: the rule cannot pass there, and the read gains nothing.
     */
    private class ExactRerunDocuments(
        val maxHits: Int,
        /** The read's own limit, without the tie slack its page queries add. */
        val limit: Int,
    ) : AbstractCoroutineContextElement(ExactRerunDocuments) {
        companion object Key : CoroutineContext.Key<ExactRerunDocuments> {
            /** In force where no rerun may read documents: its cap admits none. */
            val OFF = ExactRerunDocuments(maxHits = 0, limit = 0)
        }
    }

    /** Set when a page query under it was cut and read again exact ([recallRoot]). */
    private class CutPage : AbstractCoroutineContextElement(CutPage) {
        @Volatile var seen = false

        companion object Key : CoroutineContext.Key<CutPage>
    }

    /**
     * [block] with no documents rerun once a speculative read has [carried] rows from a short
     * attempt. Those rows are ids, hydrated whatever the next page reads, so a documents rerun
     * there saves no query; and the page asks for less than the read's limit, which the
     * boundary rule in [recallRoot] reads by.
     */
    private suspend fun <T> withoutRerunDocumentsOnceCarried(
        carried: List<VespaSummary>,
        block: suspend () -> T,
    ): T = if (carried.isEmpty() || currentCoroutineContext()[ExactRerunDocuments] == null) block() else withContext(ExactRerunDocuments.OFF) { block() }

    /**
     * Marks a DIRECT read ([recallSummaries]) for every query under it: a page query
     * planned past [maxHits] and every `[T,T]` tie read ask for ids only ([recallPage]),
     * and [completeDocuments] reads what the page keeps of them.
     */
    private class DirectRead(
        val maxHits: Int,
        /**
         * The most documents the read can match, where its filter says ([answerBound]). A contact
         * list asked with the relay's limit of 500 is one document, and is sized as one.
         */
        val matches: Int? = null,
    ) : AbstractCoroutineContextElement(DirectRead) {
        companion object Key : CoroutineContext.Key<DirectRead>
    }

    /**
     * A direct read's page, whole: the members a ids-only query brought in ([isIdOnly])
     * read by id, in place, by the same [hydrate] id-first uses. A page that needed none,
     * the common case, costs nothing here.
     */
    private suspend fun completeDocuments(
        page: List<VespaSummary>,
        acceptsPartial: Boolean,
        headersOnly: Boolean,
        sizeKey: Int,
    ): List<VespaSummary> {
        val missing = page.filter { it.isIdOnly() }
        if (missing.isEmpty()) return page
        val full = HashMap<String, VespaSummary>(missing.size * 2)
        for (hit in hydrate(missing, acceptsPartial, headersOnly, sizeKey)) full[hit.id] = hit
        return page.mapNotNull { if (!it.isIdOnly()) it else full[it.id] }
    }

    /**
     * Whether [this] is an id-only hit (the attribute-only `idtime` summary: id and
     * created_at) rather than a document. Told by its empty `pubkey`, which `idtime` never
     * carries and every stored event has. NOT by an empty `sig`: the store keeps unsigned
     * rumors, which decode with one, and a direct page holding a rumor read it again by id.
     */
    private fun VespaSummary.isIdOnly(): Boolean = pubkey.isEmpty()

    /**
     * What a recency read's FIRST query will ask for, taken once per read so the
     * one-query-or-id-first decision ([recallSummaries]) and the fetch agree:
     * [hits] (the limit plus the overfetch, clamped as [recallPage] clamps it) and
     * whatever [recallPage] would otherwise have keyed and leased for that query —
     * the read's [shape], its window [recalled] and slack [lease], and for a
     * speculative read the [anchor] it keys them at. Null fields are what
     * the read would have had too: no memory, or a read the slack memory does not key.
     */
    private class ReadStart(
        val hits: Int,
        /**
         * Whether the shape's pages have been CUT before: a learned slack of [TIE_SLACK] or more
         * ([TieSlackMemory.Lease.epoch] not 0), the slack a boundary second wider than the page's
         * overfetch teaches. Such a read takes its `[T,T]` query again whichever mode it runs in,
         * so one query saves nothing and its page query reads documents it throws away: it is
         * id-first. Learned, never presumed: a shape with nothing learned starts direct.
         * Measured (benchmark/README.md): an author whose every second held 300 notes ran
         * 320-335 REQ/s direct against 402-409 id-first.
         */
        val cutBefore: Boolean = false,
        val shape: RecencyWindowMemory.Shape? = null,
        val lease: TieSlackMemory.Lease? = null,
        val recalled: RecencyWindowMemory.Recall? = null,
        val anchor: Long = 0,
        /** A cold speculative read's family ([NarrowPrior]), keyed once for the vote it casts after. */
        val family: RecencyWindowMemory.Shape? = null,
        /** Whether that family's cold reads vote narrow: the read skips its attempts, as a recalled-narrow one. */
        val priorNarrow: Boolean = false,
        /**
         * [anchor] is the request's CLOCK: no `until` before it, and no [dataEndHint] either. Only
         * such a read's empty windows say the clock has passed the data.
         */
        val clockAnchored: Boolean = true,
        /** The request's clock, read once for the whole read. */
        val now: Long = 0,
    )

    /**
     * [ReadStart] for [q], mirroring [recallPage]'s branches exactly: the full-scan
     * twin, the speculative read's first attempt ([speculativeStart]), the band pager
     * (whose pages key their own slack; a band page asks for at least its limit), and
     * the plain page's shape and lease.
     */
    private fun readStart(
        q: EventQuery,
        planned: Boolean,
    ): ReadStart {
        val limit = q.limit ?: return ReadStart(hits = 0)
        if (limit <= 0) return ReadStart(hits = 0)
        if (!planned && q.isWindowable()) {
            when (recencyStrategy) {
                RecencyStrategy.FULL_SCAN -> return readStart(q.fullScan(), planned = true)
                RecencyStrategy.SPECULATIVE -> return speculativeStart(q, limit)
                RecencyStrategy.MATCH_PHASE, RecencyStrategy.COUNT_PROBE -> Unit
            }
        }
        if (limit > EventYql.MATCH_PHASE_BAND && q.ranking == null) return ReadStart(hits = limit)
        val shape = if (slackMemory == null) null else q.takeIf { it.isWindowable() }?.let(::shapeOfRead)
        val lease = shape?.let { slackMemory?.slackFor(it, TieSlackMemory.coldSlack(q, limit)) }
        return ReadStart(fetchLimitOf(limit, lease?.value ?: TIE_SLACK), cutBefore = cutBefore(lease), shape = shape, lease = lease)
    }

    /**
     * A speculative read's [ReadStart]: its shape, keyed once at its anchor, the window
     * and first slack under one lock ([RecencyWindowMemory.recallWith]), and the hits
     * its first query asks for — the first attempt's, or a recalled-narrow shape's
     * unwindowed read at [narrowLease].
     */
    private fun speculativeStart(
        q: EventQuery,
        limit: Int,
    ): ReadStart {
        // Anchored at the NEWEST END OF THE DATA, not merely of the request: an
        // `until` in the future (clients send far-future sentinels) would put
        // every window over empty time and spend the attempts on nothing. Any
        // anchor is exact — `since` bounds only the old side, so whatever lies
        // between the anchor and `until` (future-dated notes included) is
        // inside every window — so the anchor is free to be the request clock.
        val now = q.nowSecs ?: (System.currentTimeMillis() / 1000)
        val clockAnchor = q.until?.let { minOf(it, now) } ?: now
        val anchor = minOf(clockAnchor, dataEnd(now))
        // The shape is keyed ONCE per read: the recall here and the
        // learn/forget after share it (the digest walks the author list).
        val shape = if (windowMemory != null || slackMemory != null) RecencyWindowMemory.shapeOf(q, anchor, now) else null
        // The window and the first page's tie slack, under one lock.
        val (recalled, lease) = shape?.let { windowMemory?.recallWith(it, TieSlackMemory.coldSlack(q, limit)) } ?: (null to null)
        // A COLD read (nothing remembered for its exact shape) asks its family's prior, once.
        val family = if (recalled == null && narrowPrior != null) RecencyWindowMemory.familyOf(q, anchor, now) else null
        val priorNarrow = family != null && narrowPrior!!.isNarrow(family)
        val narrow = recalled is RecencyWindowMemory.Recall.Narrow || priorNarrow || boundedRead(q, limit)
        val first = if (narrow) narrowLease(lease) else lease
        return ReadStart(
            fetchLimitOf(limit, first?.value ?: TIE_SLACK),
            cutBefore = !narrow && cutBefore(first),
            shape = shape,
            lease = lease,
            recalled = recalled,
            anchor = anchor,
            family = family,
            priorNarrow = priorNarrow,
            clockAnchored = clockAnchor == now && anchor == now,
            now = now,
        )
    }

    /**
     * The most documents [q] can match, when its filter says so: one live version per author and
     * kind for replaceable kinds, per author, kind and `d` value for addressable ones (NIP-01's
     * newest-wins, which the write path enforces). Null when nothing bounds it. Used only to pick
     * how a read is FETCHED, never to cap one: a second version that slipped past a racing write
     * would cost a larger page, not a missing one.
     */
    private fun answerBound(q: EventQuery): Int? {
        if (q.authors.isEmpty() || q.kinds.isEmpty() || q.ids.isNotEmpty()) return null
        val perAuthorKind =
            when {
                q.kinds.all { it.isReplaceable() } -> {
                    1L
                }

                q.kinds.all { it.isAddressable() } -> {
                    q.tags["d"]
                        ?.size
                        ?.toLong()
                        ?.takeIf { it > 0 } ?: return null
                }

                else -> {
                    return null
                }
            }
        return (q.authors.size.toLong() * q.kinds.size * perAuthorKind).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()
    }

    /** [q]'s answer is bounded at or under [limit] by its filter ([answerBound]). */
    private fun boundedRead(
        q: EventQuery,
        limit: Int,
    ): Boolean = answerBound(q)?.let { it <= limit } == true

    /** The anchor a speculative read may start from: [dataEndHint], else the clock [now]. Never past [now]. */
    private fun dataEnd(now: Long): Long = dataEndHint.get()?.let { minOf(it, now) } ?: now

    /** [ReadStart.cutBefore] for a read about to fetch at [lease]: a slack the shape LEARNED at [TIE_SLACK] or more. */
    private fun cutBefore(lease: TieSlackMemory.Lease?): Boolean = lease != null && lease.epoch != 0L && lease.value >= TIE_SLACK

    /**
     * Too thin to window is too thin for a wide tie slack: a recalled-narrow shape
     * with no slack learned starts from the least, and a cut widens it at once.
     */
    private fun narrowLease(lease: TieSlackMemory.Lease?): TieSlackMemory.Lease? = lease?.let { if (it.epoch == 0L) TieSlackMemory.Lease(MIN_TIE_SLACK, 0) else it }

    /**
     * The hits a page of [limit] asks the engine for at [slack]: the overfetch, stopped
     * at the deployed cap (VESPA_UNBOUNDED_HITS) — see [recallPage].
     */
    private fun fetchLimitOf(
        limit: Int,
        slack: Int,
    ): Int = minOf(plusSaturated(limit, slack), maxOf(limit, unboundedHits))

    /**
     * ID-FIRST, second half: the full documents for [page] — an id-only page
     * resolved by [recallPage] — in [page]'s order, by one `id in (…)` query per
     * [HYDRATE_CHUNK] ids.
     *
     * Why a page is resolved from ids first. A recency read asks the engine for
     * `limit` plus a tie slack of hits so the boundary tie resolves client-side, and a
     * speculative read may try several windows — and every one of those hits
     * used to arrive as a FULL document read off the document store. On a
     * corpus larger than memory those reads are cold and scattered: measured on
     * the 44M-doc relay corpus (2026-09-28), a notification feed's 164 hits cost
     * 3 ms from the attribute-only summary and ~40–50 ms as documents, and under
     * load those reads were ~97% of the slowest 1% of REQs. Resolving from
     * attributes makes the overfetch, the tie window and every speculative
     * attempt memory-only; the document store is read exactly `limit` times (more where a
     * one-band page's exact rerun reads documents: its tie slack, and in the rare page it
     * misjudges, the members a tie read then hydrates again: [ExactRerunDocuments]).
     *
     * The price is one more round trip — the same trade the existence check
     * made (EventIndex.existingIds). A document deleted between the two queries
     * drops out of the page: one short page on a rare interleaving, the race
     * [RecencyPlanner.window] already accepts.
     *
     * CHUNKS SIZED BY BYTES ([inSizedChunks]), and no more than [HYDRATE_CHUNK]
     * documents: a page past one (a 5,000-limit REQ is three) reads them
     * CONCURRENTLY, at most [QUERY_FANOUT] in flight — the bound that keeps
     * document reads from timing out proton's summary stage. A failed chunk cancels the rest
     * and fails the read, as the loop did; the page keeps its own order, since
     * it is rebuilt from [page], not from the order chunks answered in.
     */
    private suspend fun hydrate(
        page: List<VespaSummary>,
        /** The recall's [EventQuery.acceptsPartial]: a page served off part of the corpus hydrates under the same allowance. */
        acceptsPartial: Boolean,
        /** The recall's [EventQuery.headersOnly]: no hydration of it reads a body either. */
        headersOnly: Boolean = false,
        /** The recall's [EventYql.sizeKeyOf]: the ids alone say nothing of how large their documents are. */
        sizeKey: Int = 0,
    ): List<VespaSummary> {
        if (page.isEmpty()) return page
        val full = HashMap<String, VespaSummary>(page.size * 2)
        inSizedChunks(page.map { it.id }, sizedKey(sizeKey, headersOnly), read = { hydrateChunk(it, acceptsPartial, headersOnly, sizeKey) }) { hits ->
            for (hit in hits) full[hit.id] = hit
        }
        return page.mapNotNull { full[it.id] }
    }

    /** One chunk of a streamed page, whole and in [refs]' own order: [hydrate] without a fan-out of its own. */
    private suspend fun hydrateInOrder(
        refs: List<VespaSummary>,
        acceptsPartial: Boolean,
        sizeKey: Int,
    ): List<VespaSummary> {
        val full = hydrateChunk(refs.map { it.id }, acceptsPartial, headersOnly = false, sizeKey).associateBy { it.id }
        return refs.mapNotNull { full[it.id] }
    }

    /** What [documentBytes] knows the documents of [sizeKey] by, off the summary they are read from ([EventYql.largeSummaryOf]). */
    private fun sizedKey(
        sizeKey: Int,
        headersOnly: Boolean,
    ): Int = sizeKey * 31 + if (headersOnly) 2 else 1

    private fun sizedKeyOf(vq: VespaQuery): Int? = EventYql.largeSummaryOf(vq)?.let { vq.sizeKey * 31 + it }

    /**
     * [items] read in chunks sized by BYTES ([DocumentBytes.fit]), never more than [most] at once:
     * [read] up to [QUERY_FANOUT] chunks side by side under [permits], [onChunk] one at a time in
     * [items]' order. Each chunk is sized when it is asked for, from what those before it showed,
     * and while a key's documents are still unknown each waits for the last. No more chunks are
     * held than are in flight. A failed chunk cancels the rest and fails the read.
     */
    private suspend fun <T, R> inSizedChunks(
        items: List<T>,
        key: Int,
        permits: Semaphore? = null,
        most: Int = HYDRATE_CHUNK,
        read: suspend (List<T>) -> R,
        onChunk: suspend (R) -> Unit,
    ) {
        val cap = minOf(most, unboundedHits)

        suspend fun one(chunk: List<T>): R = if (permits == null) read(chunk) else permits.withPermit { read(chunk) }
        // The common page is one chunk: no fan-out machinery for it.
        if (items.size <= documentBytes.fit(key, cap)) {
            if (items.isNotEmpty()) onChunk(one(items))
            return
        }
        coroutineScope {
            // One chunk with the consumer, one waiting to be handed over, the rest buffered.
            val ahead = Channel<Deferred<R>>(capacity = maxOf(0, QUERY_FANOUT - 2))
            launch {
                var at = 0
                while (at < items.size) {
                    val end = minOf(items.size, at + documentBytes.fit(key, cap))
                    val chunk = items.subList(at, end)
                    val answer = async { one(chunk) }
                    ahead.send(answer)
                    if (!documentBytes.settled(key, cap)) answer.join()
                    at = end
                }
                ahead.close()
            }
            for (answer in ahead) onChunk(answer.await())
        }
    }

    /** One [hydrate] lookup: the documents for [ids], by `id in (…)`. */
    private suspend fun hydrateChunk(
        ids: List<String>,
        acceptsPartial: Boolean,
        headersOnly: Boolean = false,
        sizeKey: Int = 0,
    ): List<VespaSummary> = hydrateRoot(ids, acceptsPartial, headersOnly, sizeKey).children.mapNotNull { hit -> hit.fields?.takeIf { it.id.isNotEmpty() } }

    /** [hydrateChunk]'s answer as the engine gave it; [headersOnly] reads the documents without their bodies ([headers]). */
    private suspend fun hydrateRoot(
        ids: List<String>,
        acceptsPartial: Boolean,
        headersOnly: Boolean = false,
        /** See [hydrate]. The chunk is already sized, so nothing below splits it again. */
        sizeKey: Int = 0,
    ): SearchRoot {
        // COMPLETENESS IS COUNTED HERE, not read off the coverage flag: this
        // is a lookup of named ids, so an answer holding every one of them is
        // whole whatever the engine reports — and one that is short AND
        // degraded is a partial answer, refused like any other. (Short and
        // undegraded is the deletion race above.)
        val vq = EventYql.build(EventQuery(ids = ids, ranking = EventYql.RANK_UNRANKED, limit = ids.size, acceptsPartial = acceptsPartial))?.copy(sampled = true, sizeKey = sizeKey) ?: return SearchRoot()
        val root = if (headersOnly) headers(vq) { searchRoot(it, hits = ids.size, sized = true) } else searchRoot(vq, hits = ids.size, sized = true)
        if (root.children.count { !it.fields?.id.isNullOrEmpty() } < ids.size) root.coverage.requireComplete(allowMatchPhase = false, acceptsPartial = acceptsPartial)
        return root
    }

    /**
     * The recency page itself: [recallSummaries] without the hydration, and —
     * with [idOnly] — as (id, created_at) summaries off the attribute-only
     * `idtime` summary rather than documents. Every path under it (the
     * speculative attempts, the band paging, the tie windows, the match-phase
     * rerun) threads [idOnly] through, so nothing below reads a document, but for
     * the exact rerun of a one-band id-first page, which IS the page ([ExactRerunDocuments]).
     */
    private suspend fun recallPage(
        q: EventQuery,
        // True once a [RecencyStrategy] has shaped [q] — the strategy's own
        // windowed attempts and fallbacks come back through here and must not
        // be planned a second time.
        planned: Boolean,
        idOnly: Boolean,
        // The read's shape when its caller already keyed it (a speculative
        // read's attempts share one); otherwise keyed here, for the tie slack.
        shape: RecencyWindowMemory.Shape? = null,
        // The slack to start a shape with nothing learned from, when the caller
        // has evidence ([TieSlackMemory.measuredSlack], a recalled narrow shape);
        // else [TieSlackMemory.coldSlack] decides by the shape's selectivity.
        coldSlack: Int? = null,
        // The slack already leased for this page, when its caller read it with
        // the window ([RecencyWindowMemory.recallWith], one lock for both).
        leased: TieSlackMemory.Lease? = null,
        // The READ's first query, when [recallSummaries] took it to choose the
        // mode ([readStart]): its shape and lease are this page's, so the fetch
        // asks for exactly the hits the decision weighed.
        start: ReadStart? = null,
    ): List<VespaSummary> {
        if (!q.isRecencyOrdered()) return rankedHits(q, idOnly).mapNotNull { it.fields }
        val limit = q.limit
        // Under a direct read ([DirectRead]) a tie read and an over-cap query ask for ids only.
        val direct = if (idOnly) null else currentCoroutineContext()[DirectRead]
        if (limit == null) {
            val all = recallRoot(q, idOnly || direct != null)?.children?.mapNotNull { it.fields }?.filter { it.id.isNotEmpty() } ?: emptyList()
            return all.sortedWith(SUMMARY_NEWEST_FIRST)
        }
        // A non-positive limit matches nothing (EventYql.build's contract) —
        // the overfetch must not resurrect it into a real query.
        if (limit <= 0) return emptyList()
        if (!planned && q.isWindowable()) {
            when (recencyStrategy) {
                RecencyStrategy.FULL_SCAN -> return recallPage(q.fullScan(), planned = true, idOnly = idOnly, start = start)
                RecencyStrategy.SPECULATIVE -> return speculative(q, limit, idOnly, start)
                RecencyStrategy.MATCH_PHASE, RecencyStrategy.COUNT_PROBE -> Unit
            }
        }
        // Past the match-phase band one query is the wrong shape: the profiles
        // that tolerate a cut cannot serve it, and the unranked alternative is a
        // profile whose degradation this client refuses. Page the band instead —
        // the caller's limit is honoured either way, which is the contract.
        if (limit > EventYql.MATCH_PHASE_BAND && q.ranking == null) return pagedRecency(q, limit, idOnly)
        // The slack stops at the deployed cap (VESPA_UNBOUNDED_HITS), as the id
        // walk's does: an operator who capped the query profile's `maxHits` has
        // the engine refuse any request past it, and the overfetch is this
        // client's choice, not the caller's — asked for whole, a REQ the cap
        // admits was refused for it. A limit past the cap itself still fails
        // at the engine, which is the operator's cap working ([hitsFor]).
        // The slack is the SHAPE's ([TieSlackMemory]): only a windowable read —
        // a client's feed, its speculative attempts and fallbacks — is keyed;
        // internal probes (RANK_UNRANKED), id lookups and complete reads keep
        // the flat [TIE_SLACK] and never take a slot in the table.
        val slackShape =
            if (start != null) {
                start.shape
            } else if (slackMemory == null) {
                null
            } else {
                shape ?: q.takeIf { it.isWindowable() }?.let(::shapeOfRead)
            }
        val lease = if (start != null) start.lease else slackShape?.let { leased ?: slackMemory?.slackFor(it, coldSlack ?: TieSlackMemory.coldSlack(q, limit)) }
        val slack = lease?.value ?: TIE_SLACK
        val fetchLimit = fetchLimitOf(limit, slack)
        val fetch = q.copy(limit = fetchLimit).keepingProfileOf(q)
        var hits =
            recallRoot(fetch, idOnly || (direct != null && fetchLimit > direct.maxHits))?.children?.mapNotNull { it.fields }?.filter { it.id.isNotEmpty() }
                ?: return emptyList()
        // `>=`, not `>`: with the slack clamped away a FULL answer is exactly
        // `limit` long, and its boundary group may still have been cut.
        if (hits.size >= limit) {
            val t = hits[limit - 1].createdAt
            // The tie group at T arrived complete if the engine either ran out
            // of matches before the overfetch limit or already emitted a doc
            // strictly older than T — which a slack-less full answer, ending AT
            // T, never has, so it reads the group by its window.
            val complete = hits.size < fetchLimit || hits.last().createdAt < t
            // What the page teaches its shape: the boundary members past the
            // last slot — exact here, the group is whole; on a cut, exact once
            // the `[T,T]` read below has counted it. A short page (the `if`
            // above) says nothing about ties, and neither does a page served
            // off part of the corpus ([ServedDegraded]), whose boundary second
            // is thinner than the shape's — the window memory skips those too.
            // A read that may be served partial with no tracker to say so (a
            // speculative read installs its own) cannot tell, and learns nothing.
            val tracker = currentCoroutineContext()[ServedDegraded]
            val teaches = lease != null && slackShape != null && (if (q.acceptsPartial) tracker != null && !tracker.seen else tracker?.seen != true)
            if (complete && teaches) slackMemory?.learn(slackShape, lease, hits.count { it.createdAt >= t } - limit, cut = false)
            if (!complete) {
                // A gated query's tie window must stay gated (the exact variant
                // — a [t,t] window is tiny) or the rerun would resurrect
                // below-floor authors into the boundary group.
                val tieRanking = if (q.usesGatedProfile()) EventYql.RANK_RECENCY_GATED_EXACT else EventYql.RANK_UNRANKED
                val newer = hits.filter { it.createdAt > t }
                // Under a direct read the group is read as ids: a crowded second costs
                // its ids, and only the members the page keeps are read whole.
                val group = tieGroup(q.copy(since = t, until = t, limit = null, ranking = tieRanking), limit - newer.size, idOnly || direct != null)
                val ties = group.members
                // Members already in hand whole stay whole: nothing to read for them again.
                val whole = if (direct == null) null else hits.filter { it.createdAt == t && !it.isIdOnly() }.associateBy { it.id }
                hits = newer + (if (whole.isNullOrEmpty()) ties else ties.map { whole[it.id] ?: it })
                if (teaches && tracker?.seen != true) slackMemory?.learn(slackShape, lease, newer.size + group.size - limit, cut = true)
            }
        }
        return hits.sortedWith(SUMMARY_NEWEST_FIRST).take(limit)
    }

    /** A boundary second as [tieGroup] read it: the [members] a page may keep, and how many the second holds ([size], at least that many). */
    private class TieGroup(
        val members: List<VespaSummary>,
        val size: Int,
    )

    /**
     * The members of ONE boundary second — [second] is a `[T,T]` read with no limit — that a
     * page still needing [need] of them can keep: the whole group when the engine served it
     * whole, else its [need] lowest ids. [idsOnly]: the read is projected to ids (id-first, or a
     * direct read's tie read), and so are the members.
     *
     * An unlimited read asks for VESPA_UNBOUNDED_HITS ([unboundedHits]), the deployed cap a
     * multi-node cluster sets, and a provider's bulk second is far wider than any cap: the
     * engine answers with the cap's worth of ITS members, and a page that kept the lowest ids
     * of that subset served the wrong events. So an answer AT the cap, or one the engine says
     * is short of the group (`totalCount` past what came back), is CUT, and the group is read
     * by id prefix ([visitTieByIdPrefix]) lowest ids first, until [need] have arrived — the id
     * walk's resolution of a dense second ([newestExact]), with its one inexact corner: a
     * second the prefix budget cannot split goes to a scan whose pages come in document order.
     * A cut group read for documents ([idsOnly] false) has its kept members read by id.
     */
    private suspend fun tieGroup(
        second: EventQuery,
        need: Int,
        idsOnly: Boolean,
    ): TieGroup {
        val root = recallRoot(second, idsOnly) ?: return TieGroup(emptyList(), 0)
        val ties = root.children.mapNotNull { it.fields }.filter { it.id.isNotEmpty() }
        val total = root.fields.totalCount
        // At the cap with no count saying it is whole, or a count saying it is not.
        val cut = total > ties.size || (ties.size >= unboundedHits && total < ties.size)
        if (!cut || need <= 0) return TieGroup(ties, maxOf(ties.size, total))
        IngestStats.timed("recency.ties.dense") { }
        val cap = minOf(denseCap(idPageSize), unboundedHits)
        val lowest = ArrayList<DocRef>()
        visitTieByIdPrefix(second, withDTag = false, cap = cap) { page ->
            lowest += page
            lowest.size < need
        }
        val kept = lowest.sortedWith(DOCREF_NEWEST_FIRST).take(need).map { VespaSummary(storedId = it.id, createdAt = it.createdAt) }
        val members = if (idsOnly) kept else hydrate(kept, second.acceptsPartial, second.headersOnly, EventYql.sizeKeyOf(second))
        return TieGroup(members, maxOf(ties.size, total, lowest.size))
    }

    /** [q]'s [RecencyWindowMemory.Shape], anchored as [speculativeAttempts] anchors it. */
    private fun shapeOfRead(q: EventQuery): RecencyWindowMemory.Shape {
        val now = q.nowSecs ?: (System.currentTimeMillis() / 1000)
        return RecencyWindowMemory.shapeOf(q, q.until?.let { minOf(it, now) } ?: now, now)
    }

    /**
     * [RecencyStrategy.FULL_SCAN]'s shape: the same read on the profile that
     * walks and orders EVERY match — the gated full-scan twin for a gated read,
     * plain `unranked` otherwise (whose sorting degrader [recallRoot] turns off
     * under this strategy, or a large match set would come back cut).
     */
    private fun EventQuery.fullScan(): EventQuery = copy(ranking = if (usesGatedProfile()) EventYql.RANK_RECENCY_GATED_EXACT else EventYql.RANK_UNRANKED)

    /**
     * [RecencyStrategy.SPECULATIVE]: the windowed query is its own probe.
     *
     * Each attempt is the caller's read with `since = anchor - window`, served
     * by the ordinary recency path (profile choice, tie resolution, the
     * match-phase rerun — all unchanged). A FULL page is the answer: the
     * window is anchored at the newest end, so nothing outside it can outrank
     * anything in it ([isWindowable] has the argument, gate included). A short
     * page proves nothing and the window widens by the rate it observed
     * ([RecencyPlanner.widen]). The unwindowed read — planned exactly as the
     * shipped strategy plans it ([RecencyPlanner.shipped]) — runs instead once
     * the rate projects past [RecencyPlanner.NARROW_HORIZON] (a narrow read,
     * already cheap unwindowed), after [RecencyPlanner.MAX_ATTEMPTS], past
     * [RecencyPlanner.MAX_WINDOW], or once the caller's own `since` is already
     * tighter.
     *
     * An attempt the engine answers only partially (a large window tripping a
     * degrader this client refuses) is not an error of the READ, only of that
     * guess — it falls through to the unwindowed query rather than failing.
     *
     * Same accepted race as [RecencyPlanner.window]: a deletion committing
     * between a short attempt and the next can shift which page the next one
     * proves — never serve a wrong page, only a different correct one.
     */
    private suspend fun speculative(
        q: EventQuery,
        limit: Int,
        idOnly: Boolean,
        // The read's start, when [recallSummaries] already took it ([readStart]).
        start: ReadStart? = null,
    ): List<VespaSummary> =
        // A read that may be SERVED partial watches for it ([ServedDegraded]): a page off part of
        // the corpus is thinner than the shape's real rate, and [learn] must not remember it. Its
        // own tracker, so an earlier read's mark cannot reach [learn]; passed on to the caller's.
        if (q.acceptsPartial && windowMemory != null) {
            val outer = currentCoroutineContext()[ServedDegraded]
            val own = ServedDegraded()
            withContext(own) { speculativeAttempts(q, limit, idOnly, start) }.also { if (own.seen) outer?.mark() }
        } else {
            speculativeAttempts(q, limit, idOnly, start)
        }

    /** [speculative]'s body. */
    private suspend fun speculativeAttempts(
        q: EventQuery,
        limit: Int,
        idOnly: Boolean,
        start: ReadStart?,
    ): List<VespaSummary> =
        IngestStats.timed(SPECULATIVE_STAGE) {
            // The anchor, the shape and its first slack: taken by the caller when it
            // chose the read's mode, else here — the same computation either way.
            val s = start ?: speculativeStart(q, limit)
            val anchor = s.anchor
            val shape = s.shape
            // What the last read of this shape learned (RecencyWindowMemory):
            // a NARROW shape skips straight to the unwindowed read, nothing
            // speculated. The planner still ships it: a read the recency profile takes
            // goes as it is, one query; a deep `until` goes through the count ladder,
            // whose rungs bound what an unranked read would otherwise sort (everything
            // below the `until`, on a large corpus millions). A remembered WINDOW,
            // scaled to this limit, replaces the cold first guess.
            val recalled = s.recalled
            val firstLease = s.lease
            // An answer its filter bounds at `limit` or under ([answerBound]: a profile, a contact
            // list) has a match set no bigger: the read the engine answers cheapest unwindowed, and
            // one a window cannot prove early, since a short page is all a bounded read ever gets.
            if (boundedRead(q, limit)) {
                outcome("bounded")
                return@timed recallPage(q, planned = true, idOnly = idOnly, shape = shape, coldSlack = MIN_TIE_SLACK, leased = narrowLease(firstLease))
            }
            // Below where the data STARTS ([dataStartHint]) there is nothing to window: the
            // unwindowed read alone proves the page (empty, or what was written below since).
            if (q.until != null && dataStartHint.get()?.let { q.until < it } == true) {
                outcome("before.data")
                return@timed recallPage(q, planned = true, idOnly = idOnly, shape = shape, coldSlack = MIN_TIE_SLACK, leased = narrowLease(firstLease))
            }
            if (recalled is RecencyWindowMemory.Recall.Narrow) {
                outcome("recalled.narrow")
                val cut = CutPage()
                val page = withContext(cut) { recallPage(planner.shipped(q), planned = true, idOnly = idOnly, shape = shape, coldSlack = MIN_TIE_SLACK, leased = narrowLease(firstLease)) }
                // A page the engine cut cost two queries, and would each time. One that a window
                // inside the narrow horizon proves is read from that window next time.
                val span = if (cut.seen && page.size >= limit) minusSaturated(anchor, page[limit - 1].createdAt) else null
                if (span != null && span <= RecencyPlanner.NARROW_HORIZON) {
                    outcome("recalled.busy")
                    learn(shape, RecencyWindowMemory.Recall.Window(RecencyPlanner.learnedWindow(span), limit))
                }
                return@timed page
            }
            // A COLD read (nothing remembered for its exact shape) of a family whose
            // cold reads vote narrow: the unwindowed read alone, as a remembered
            // narrow shape gets, and its page says what the shape really is.
            // Keyed and asked once, in [speculativeStart], so the read's mode was chosen by
            // the fetch this branch makes.
            val family = s.family
            if (family != null && s.priorNarrow) {
                outcome("prior.narrow")
                val page = recallPage(planner.shipped(q), planned = true, idOnly = idOnly, shape = shape, coldSlack = MIN_TIE_SLACK, leased = narrowLease(firstLease))
                // A full page whose oldest hit lies inside the narrow horizon would
                // have been proven by a window: the shape is NOT narrow. Its exact
                // shape remembers that window (its next read speculates from it) and
                // the family hears a busy vote. Anything else was narrow after all.
                val span = if (page.size >= limit) minusSaturated(anchor, page[limit - 1].createdAt) else null
                if (span != null && span <= RecencyPlanner.NARROW_HORIZON) {
                    outcome("prior.busy")
                    learn(shape, RecencyWindowMemory.Recall.Window(RecencyPlanner.learnedWindow(span), limit))
                    vote(family, narrow = false)
                } else {
                    learn(shape, RecencyWindowMemory.Recall.Narrow)
                    vote(family, narrow = true)
                }
                return@timed page
            }
            var window =
                (recalled as? RecencyWindowMemory.Recall.Window)
                    ?.let { RecencyPlanner.recalledWindow(it.window, it.limit, limit) }
                    ?.also { outcome("recalled.window") }
                    ?: RecencyPlanner.FIRST_WINDOW
            var attempts = 0
            // PAGE REUSE. A SHORT attempt proves nothing about the answer's END
            // but everything about its START: it returned every match in
            // [boundary, anchor] — the recency path hands back a short page only
            // when the engine ran out inside the window (a match-phase cut is
            // rerun exact first) — so it IS the newest slice of the answer. It
            // is kept, and every later query asks only for what is strictly
            // older (`until = boundary - 1`) with the remaining limit. Exact:
            // everything kept is at or after the boundary, everything fetched
            // later strictly before it, and a tie cannot straddle it, because a
            // short page holds every match AT the boundary second too.
            // What it saves is the re-fetch: the widened attempt used to match
            // and return — full summaries — every document the short one had
            // already delivered, and the fallback the same again.
            var carried: List<VespaSummary> = emptyList()
            var boundary: Long? = null
            // Why the loop stopped without a proven page — booked as a counter
            // below, so an operator can tell a narrow corpus from a mistuned rule.
            var fallback = "window"
            // The window the last attempt actually read: with [carried], the
            // shape's measured rate, which seeds the fallback's tie slack.
            var measuredWindow = 0L
            while (window <= RecencyPlanner.MAX_WINDOW) {
                if (attempts >= RecencyPlanner.MAX_ATTEMPTS) {
                    fallback = "attempts"
                    break
                }
                // Saturated: an anchor near Long.MIN_VALUE (a caller's `until`) wrapped
                // `anchor - window` to the far future, the empty attempt made THAT the
                // boundary, and the fallback served the newest page. A window that reaches
                // the bottom of Long cannot sit below the anchor: the unwindowed read is it.
                val since = minusSaturated(anchor, window)
                if (since == Long.MIN_VALUE) {
                    fallback = "floor"
                    break
                }
                if (q.since != null && since <= q.since) {
                    fallback = "since"
                    break
                }
                val remaining = limit - carried.size
                val page =
                    try {
                        IngestStats.timed("$SPECULATIVE_STAGE.attempt") {
                            withoutRerunDocumentsOnceCarried(carried) {
                                recallPage(q.olderThan(boundary, remaining).copy(since = since), planned = true, idOnly = idOnly, shape = shape, leased = firstLease.takeIf { attempts == 0 })
                            }
                        }
                    } catch (_: PartialAnswer) {
                        fallback = "partial"
                        break
                    }
                attempts++
                measuredWindow = window
                if (page.size >= remaining) {
                    outcome(if (attempts == 1) "first" else "widened")
                    // Learn the span the page NEEDED — anchor back to its limit-th
                    // newest — not the window this attempt happened to try: a cold
                    // hour that held 860 matches for a limit of 1 would otherwise
                    // recall as 100 hours for a limit of 100.
                    val answer = carried + page
                    learn(shape, RecencyWindowMemory.Recall.Window(RecencyPlanner.learnedWindow(minusSaturated(anchor, answer[limit - 1].createdAt)), limit))
                    family?.let { vote(it, narrow = false) }
                    return@timed carried + page
                }
                carried = carried + page
                boundary = since
                // The rate is the WHOLE window's — everything in [since, anchor],
                // carried pages included — exactly what the re-fetching loop saw.
                // A window under the cold hour is a REMEMBERED one that missed, not a measurement
                // of the shape's rate: its count says the memory overshot (a span learned at another
                // anchor of the same age bucket), so it widens to at least the hour instead of
                // projecting narrow off a minute's empty window — which, remembered, served every
                // read of the shape unwindowed (a 60s window 281s past a filter's newest note).
                if (window >= RecencyPlanner.FIRST_WINDOW && RecencyPlanner.projected(window, carried.size, limit) > RecencyPlanner.NARROW_HORIZON) {
                    fallback = "narrow"
                    break
                }
                window = maxOf(RecencyPlanner.widen(window, carried.size, limit), RecencyPlanner.FIRST_WINDOW)
            }
            outcome("fallback.$fallback")
            // The unwindowed read, for what the carried pages do not already hold.
            // A shape that came back short has MEASURED its rate: the fallback
            // starts its tie slack there, not at the wide default.
            val measured = if (attempts > 0) TieSlackMemory.measuredSlack(carried.size, measuredWindow) else null
            // With no attempt run (the caller's `since`, a refused first attempt) the
            // fallback IS the read's first page: it takes the slack the read started
            // with, the one its mode was chosen by ([recallSummaries]).
            // The planner ships a read the recency profile takes as it is (one query, the
            // match-phase bounding the sort); a deep `until` gets the count ladder, whose rungs
            // bound what an unranked read would otherwise sort: everything below the `until`.
            // Below where the data starts there is nothing to bound, and the read goes alone.
            val rest = q.olderThan(boundary, limit - carried.size)
            val belowData = rest.until?.let { until -> dataStartHint.get()?.let { until < it } } == true
            val answer = carried + withoutRerunDocumentsOnceCarried(carried) { recallPage(if (belowData) rest else planner.shipped(rest), planned = true, idOnly = idOnly, shape = shape, coldSlack = measured, leased = firstLease.takeIf { attempts == 0 }) }
            // What the read teaches its shape, now that its whole answer is known.
            when (fallback) {
                // Too thin to window: the next read of this shape skips the attempts,
                // and a cold one votes its family narrow — unless the answer is EMPTY below a
                // caller's `until` an hour or more in the past (a client stamping `until` with its
                // own clock is reading the present, and its empty shape IS narrow): that is where
                // the data ends, not a rate, and the next read of the shape pages at another
                // `until`. Remembered narrow, a scroll past the oldest note taught the dense reads
                // sharing its shape (same filter, same age bucket) to sort their whole match set
                // (through the relay: a 1-day scroll-back, 4ms to 17ms).
                "narrow", "attempts", "window" -> {
                    if (answer.isEmpty() && q.until != null && q.until < minusSaturated(s.now, RecencyPlanner.FIRST_WINDOW)) {
                        // Perhaps below where the data starts: from now on reads with an `until`
                        // ask where that is ([dataStartHint]), and skip straight to their read below it.
                        if (dataBounds) dataStartHint.want()
                    } else {
                        learn(shape, RecencyWindowMemory.Recall.Narrow)
                        family?.let { vote(it, narrow = true) }
                        // Every window back from the CLOCK was empty: on a store whose data ends
                        // before the clock that is the data's age, not the shape's rate. From now on
                        // reads anchor where the data ends ([dataEndHint]); on a live store, whose
                        // first window is never empty, this never fires and no hint is ever asked.
                        if (dataBounds && carried.isEmpty() && s.clockAnchored) dataEndHint.want()
                    }
                }

                // An attempt the engine cut says nothing about the shape's rate.
                "partial" -> {
                    shape?.let { windowMemory?.forget(it) }
                }

                // The caller's own `since` decided it; the shape learned nothing.
                else -> {}
            }
            answer
        }

    /**
     * What a speculative read of [shape] teaches [windowMemory]: [recall], unless an answer it was
     * served came off part of the corpus ([ServedDegraded]), which says nothing about the shape's
     * rate and is forgotten like a refused attempt.
     */
    private suspend fun learn(
        shape: RecencyWindowMemory.Shape?,
        recall: RecencyWindowMemory.Recall,
    ) {
        val memory = windowMemory ?: return
        if (shape == null) return
        if (currentCoroutineContext()[ServedDegraded]?.seen == true) memory.forget(shape) else memory.remember(shape, recall)
    }

    /**
     * One cold read's vote for its [family] ([NarrowPrior]), unless an answer it was served came
     * off part of the corpus ([ServedDegraded]): a thinned page would vote narrow for a busy family.
     */
    private suspend fun vote(
        family: RecencyWindowMemory.Shape,
        narrow: Boolean,
    ) {
        val prior = narrowPrior ?: return
        if (currentCoroutineContext()[ServedDegraded]?.seen == true) return
        prior.record(family, narrow)
    }

    /**
     * [this] restricted to what is strictly older than [boundary] (null: no
     * restriction), asking for [remaining] results — the rest of a speculative
     * read whose newer part short attempts already delivered. `until` only
     * ever TIGHTENS: a boundary is at or below the anchor, itself at or below
     * the caller's `until`. `boundary - 1` cannot wrap: a boundary is an
     * attempt's `since`, and no attempt runs with its `since` at Long.MIN_VALUE.
     */
    private fun EventQuery.olderThan(
        boundary: Long?,
        remaining: Int,
    ): EventQuery = if (boundary == null) this else copy(until = boundary - 1, limit = remaining)

    /**
     * One [RecencyStrategy.SPECULATIVE] outcome, as a zero-time [IngestStats]
     * counter under [SPECULATIVE_STAGE] (the `walk.refused.*` idiom): `first`
     * and `widened` are pages the windows proved, `fallback.<why>` reads that
     * ran unwindowed — `narrow` (the rate projected past the horizon),
     * `attempts` (the cap), `since` (the caller's own window was tighter),
     * `partial` (an attempt the engine cut), `window` (past MAX_WINDOW) — and
     * `recalled.window` / `recalled.narrow` when [RecencyWindowMemory] supplied
     * the start (a remembered window) or skipped the attempts (a narrow shape),
     * `recalled.busy` when such a skipped read was cut and its page proved a window,
     * `prior.narrow` when a cold read skipped them on its family's vote
     * ([NarrowPrior]), and `prior.busy` when that read's page proved a window.
     * With `recency.speculative` (every read, timed) and `.attempt` (every
     * windowed query, timed), the ratios answer what the local benchmark could
     * only estimate: how often a real cluster's reads prove out in one query.
     */
    private suspend fun outcome(name: String) = IngestStats.timed("$SPECULATIVE_STAGE.$name") { }

    /**
     * The overfetch must not change WHICH PROFILE serves the query. [TIE_SLACK]
     * is this client's own tie-resolution detail; letting it push a query over
     * [EventYql.MATCH_PHASE_BAND] silently moved the real ceiling to
     * `band - TIE_SLACK` and — far worse — moved the query onto a profile whose
     * match-phase degradation this client REFUSES rather than reconciles, so one
     * extra unit of `limit` turned a served page into an outright error.
     * MEASURED against a production cluster (2026-08-18): limit 1936 served,
     * limit 1937 refused.
     *
     * Only ever stamps the profile [EventYql.build] would have chosen for the
     * CALLER's limit, so the band still means what it says; the slack rides
     * above it on the engine's own headroom, which is an order of magnitude.
     */
    private fun EventQuery.keepingProfileOf(caller: EventQuery): EventQuery =
        when {
            ranking == null && EventYql.usesRecencyProfile(caller) && !EventYql.usesRecencyProfile(this) -> copy(ranking = EventYql.RANK_RECENCY)

            // The gated twin has the same cliff: a caller's limit inside the
            // band plus the slack demoted the overfetch to the full-scan
            // variant (14.5 s against 1.4 s, per EventYql) for the last
            // TIE_SLACK units of the band, invisibly — recallRoot reads the
            // ranking field, which still said "gated".
            ranking == EventYql.RANK_RECENCY_GATED && EventYql.usesGatedMatchPhase(caller) && !EventYql.usesGatedMatchPhase(this) -> copy(keepMatchPhase = true)

            else -> this
        }

    /**
     * Serve a limit past [EventYql.MATCH_PHASE_BAND] by PAGING the band on a
     * `created_at` cursor, rather than asking the engine for one oversized page
     * it may answer partially.
     *
     * The contract is "a query with a limit gets exactly that", and one query
     * cannot keep it here: inside the band the match-phase profile serves the
     * page and its cut is reconciled ([recallRoot]); outside it the only
     * remaining shape is unranked, where any degradation is refused. Paging
     * keeps every page inside the band, so every page is one the engine and this
     * client already agree how to serve.
     *
     * TIES are why each round pays a second query. A page boundary can land
     * mid-second, and the corpora that reach these limits are exactly the ones
     * that bulk-publish on ONE timestamp (a real 30382 provider puts 242k cards
     * at a single `created_at`), so the boundary group is taken WHOLE through an
     * unbounded `[T, T]` window — the same resolution [visitIds] and
     * [recallSummaries] already use, and the reason a single-timestamp corpus
     * pages correctly instead of looping. That window is skipped whenever the
     * strictly-newer docs already fill the limit; the residual cost — a page
     * that lands INSIDE a group far wider than the limit reads the whole group —
     * is inherited from [recallSummaries] and is the price of never truncating
     * a tie silently. A group wider than the deployed hits cap cannot come back
     * whole at all, and is read lowest ids first instead ([tieGroup]).
     */
    private suspend fun pagedRecency(
        q: EventQuery,
        limit: Int,
        idOnly: Boolean,
    ): List<VespaSummary> {
        val page = EventYql.MATCH_PHASE_BAND
        // Keyed by id: the boundary window re-reads docs the page already
        // carried, and a caller's limit counts DISTINCT events.
        val out = LinkedHashMap<String, VespaSummary>()
        var until = q.until
        while (out.size < limit) {
            val hits = recallPage(q.copy(until = until, limit = page), planned = false, idOnly = idOnly)
            if (hits.isEmpty()) break
            // Short of a page: the engine ran out, so this is the whole tail.
            if (hits.size < page) {
                hits.forEach { out[it.id] = it }
                break
            }
            val boundary = hits.last().createdAt
            hits.forEach { if (it.createdAt > boundary) out[it.id] = it }
            // Everything in the boundary second is OLDER than every doc already
            // held, so once the strictly-newer docs alone fill the limit the
            // group cannot contain a hit and is not worth reading — which is
            // what keeps the unbounded window below off the common path.
            if (out.size >= limit) break
            // The group whole, or — wider than the deployed hits cap — the lowest ids the
            // limit still needs ([tieGroup]); recallPage's unlimited read kept the cap's worth
            // of the engine's members. Projected as recallPage projects an unlimited read.
            val ids = idOnly || currentCoroutineContext()[DirectRead] != null
            tieGroup(q.copy(since = boundary, until = boundary, limit = null), limit - out.size, ids).members.forEach { out[it.id] = it }
            // Strictly past the group just taken in full — `boundary - 1` is what
            // makes the cursor terminate on a corpus that shares one timestamp.
            if (boundary <= (q.since ?: Long.MIN_VALUE)) break
            until = boundary - 1
        }
        return out.values.sortedWith(SUMMARY_NEWEST_FIRST).take(limit)
    }

    /**
     * Whether the engine's hit order for [this] is recency rather than a rank
     * score — which is also whether there IS a score worth carrying. The gated
     * profiles rank BY created_at, so they count as recency here.
     */
    private fun EventQuery.isRecencyOrdered(): Boolean =
        (ranking == null && search.isNullOrBlank() && phrases.isEmpty()) ||
            ranking == EventYql.RANK_UNRANKED ||
            ranking == EventYql.RANK_RECENCY ||
            usesGatedProfile()

    /** The engine's hits for a query it ORDERS — no recency machinery, and the relevance still attached. */
    private suspend fun rankedHits(
        q: EventQuery,
        idOnly: Boolean = false,
    ): List<SearchHit> = recallRoot(q, idOnly)?.children?.filter { !it.fields?.id.isNullOrEmpty() } ?: emptyList()

    /**
     * [searchRanked]/[rawSearchRanked]: the same recall as [search], with each
     * hit's relevance kept so the caller can merge across queries.
     *
     * A recency-ordered query has no score to give and takes the ordinary path
     * — including its tie-slack overfetch, which the ranked branch does not
     * need and must not lose.
     */
    private suspend fun <R : Any> rankedRecall(
        query: EventQuery,
        project: (VespaSummary) -> R?,
    ): List<Ranked<R>> =
        fallbacks.withNearFallback(query) { qn ->
            fallbacks.withProfileFallback(planner.plan(fallbacks.demoteGated(qn))) { q ->
                if (q.isRecencyOrdered()) {
                    recallSummaries(q).mapNotNull { project(it) }.map { Ranked(it, null) }
                } else {
                    rankedHits(q).mapNotNull { hit ->
                        hit.fields?.let { fields -> project(fields)?.let { Ranked(it, hit.relevance, textScoreOf(fields.matchfeatures), followersOf(fields.matchfeatures)) } }
                    }
                }
            }
        }

    // A pure-id lookup never reaches the search endpoint (it is a document-API
    // key fetch) and has no relevance to report; the plain paths answer it.
    override suspend fun searchRanked(query: EventQuery): List<Ranked<EventDoc>> = if (query.isPureIdLookup()) search(query).map { Ranked(it, null) } else rankedRecall(query) { it.toDoc() }

    override suspend fun rawSearchRanked(query: EventQuery): List<Ranked<RawEvent>> = if (query.isPureIdLookup()) rawSearch(query).map { Ranked(it, null) } else rankedRecall(query) { it.toRaw() }

    /**
     * The recall query, never trusted when the match phase CUT it: a cut answer is rerun exact
     * (unranked, or the full-scan gated variant for gated recall: the gate must survive the rerun
     * or the cut would serve spam), full page or short, one content node or many.
     *
     * A FULL PAGE PROVES NOTHING, not even from one node. The node matches until it has a sample,
     * guesses from it how many more there are, and from then on takes only the newest documents of
     * the WHOLE corpus; the sample stays in the answer however old it is. An author, or a kind, that
     * holds a good share of the corpus and went quiet has nothing among those newest, so its page is
     * the sample: every row wrong, no error, at any depth (200,000 notes ending three days before
     * 166,000 others: 10 of 10 to 600 of 600 rows, 2026-12-29). The rerun is [EventYql.RANK_UNRANKED] and never the
     * cutting profile again, which cut that window a second time.
     */
    private suspend fun recallRoot(
        q: EventQuery,
        // Project every query this issues — the recall AND its exact rerun — to
        // (id, created_at) off the attribute-only summary; see [recallPage]. The rerun
        // reads documents instead under [ExactRerunDocuments].
        idOnly: Boolean = false,
    ): SearchRoot? {
        fun withoutSortDegraderIfScanning(vq: VespaQuery): VespaQuery = if (recencyStrategy == RecencyStrategy.FULL_SCAN) vq.withoutSortDegrader() else vq

        fun shaped(vq: VespaQuery): VespaQuery = withoutSortDegraderIfScanning(vq).let { if (idOnly) EventYql.idTimeOnly(it) else it }
        val vq = EventYql.build(q)?.let(::shaped) ?: return null
        val root = searchRoot(vq, hits = hitsFor(q), limitless = q.limit == null)
        val matchPhased = vq.ranking == EventYql.RANK_RECENCY || vq.ranking == EventYql.RANK_RECENCY_GATED
        if (matchPhased && root.coverage.matchPhaseDegraded) {
            currentCoroutineContext()[CutPage]?.seen = true
            val timestamps = root.children.mapNotNull { it.fields?.createdAt }
            val oldest = timestamps.minOrNull()
            val exactRanking = if (vq.ranking == EventYql.RANK_RECENCY_GATED) EventYql.RANK_RECENCY_GATED_EXACT else EventYql.RANK_UNRANKED
            val exact = q.copy(ranking = exactRanking)
            // The rerun must be exact but need not be UNBOUNDED:
            //  - FULL page: any true top-`limit` doc the cut excluded is
            //    newer than at least one returned doc, so `since = oldest
            //    returned created_at` (ties included) bounds the rerun to a
            //    page-sized window, provably lossless — gated too.
            //  - SHORT page: nothing returned bounds the miss. Plain
            //    recency routes through the count-probe ladder; a gated
            //    short page cannot (the probes count the UNGATED match
            //    set) and pays the full-scan gated rerun.
            val rerun =
                when {
                    root.children.size >= (q.limit ?: 0) && oldest != null -> {
                        exact.copy(since = maxOf(q.since ?: Long.MIN_VALUE, oldest))
                    }

                    // The shape test must lift the exactness stamp first:
                    // isBareRecencyScan reads `ranking == null` as the
                    // planner opt-out, and `exact` always carries
                    // RANK_UNRANKED here.
                    planner.enabled && exactRanking == EventYql.RANK_UNRANKED && exact.copy(ranking = null).isBareRecencyScan() -> {
                        planner.window(exact)
                    }

                    else -> {
                        exact
                    }
                }
            // An id-first page the rerun can carry whole reads its documents here
            // ([ExactRerunDocuments]); [completeDocuments] then hydrates only its tie reads.
            // Only a FULL first page bounds the rerun, and one whose limit-th hit is newer
            // than its oldest second is expected to end short of a cut (a heuristic: see
            // [ExactRerunDocuments]).
            val documents =
                idOnly &&
                    currentCoroutineContext()[ExactRerunDocuments]?.let { asked ->
                        val full = root.children.size >= (q.limit ?: 0) && oldest != null
                        val boundary = timestamps.sortedDescending().getOrNull(asked.limit - 1)
                        hitsFor(q) <= asked.maxHits && full && boundary != null && boundary > checkNotNull(oldest)
                    } == true
            val rerunVq = EventYql.build(rerun)?.let { if (documents) withoutSortDegraderIfScanning(it) else shaped(it) } ?: return root
            if (documents) IngestStats.tick(RERUN_DOCUMENTS_STAGE)
            return searchRoot(rerunVq, hits = hitsFor(q), limitless = q.limit == null)
        }
        return root
    }

    /**
     * [RecencyStrategy.FULL_SCAN] means the WHOLE match set: `unranked`'s
     * `order by created_at` otherwise invites Vespa's sorting degrader, whose
     * cut this client refuses (EventYql.SORT_DEGRADING). No-op on every other
     * profile, where the parameter changes nothing.
     */
    private fun VespaQuery.withoutSortDegrader(): VespaQuery = if (ranking == EventYql.RANK_UNRANKED) copy(params = params + (EventYql.SORT_DEGRADING to EventYql.SORT_DEGRADING_OFF)) else this

    /**
     * [search] plus the WHY: each hit carries the engine's relevance score and
     * the match TIER it arrived through (exact name > near > weak > identity >
     * affiliation > gram), derived from the rank profile's declared
     * match-features. This is the inspector/harness surface — "which band did
     * this hit come from" is the first question of every ranking
     * investigation. Tier is null when the profile declares no match-features
     * (unranked/recency) or the serving schema predates them.
     */
    suspend fun searchScored(query: EventQuery): List<ScoredHit> =
        fallbacks.withNearFallback(query) { qn ->
            // A term-less scored query auto-selects the recency profile, which
            // an old serving schema 400s — same net as search().
            fallbacks.withProfileFallback(qn) { q ->
                val vq = EventYql.build(q) ?: return@withProfileFallback emptyList()
                // A recency page may be cut, and [recallRoot] serves no cut one.
                val root = if (q.limit != null && q.isRecencyOrdered()) recallRoot(q) else searchRoot(vq, hits = q.limit ?: DEFAULT_SCORED_HITS)
                root
                    ?.children
                    .orEmpty()
                    .mapNotNull { hit -> hit.fields?.let { f -> f.toDoc()?.let { ScoredHit(it, hit.relevance, tierOf(f.matchfeatures)) } } }
            }
        }

    /**
     * The TEXT band behind a hit's relevance — `text_score`, straight off the
     * match-features the trust profiles already serialize. Null on a profile
     * that declares none (every termless/recency shape), which is exactly where
     * a caller must fall back rather than invent a number.
     */
    private fun textScoreOf(mf: JsonObject?): Double? = (mf?.get("text_score") as? JsonPrimitive)?.content?.toDoubleOrNull()

    /** The verified_followers match-feature ([Ranked.followers]), when the serving profile reports one. */
    private fun followersOf(mf: JsonObject?): Double? = (mf?.get("verified_followers") as? JsonPrimitive)?.content?.toDoubleOrNull()

    /** The rank band a hit arrived through, from the profile's match-features; null when none were served. */
    private fun tierOf(mf: JsonObject?): String? {
        if (mf == null) return null

        fun on(feature: String): Boolean = ((mf[feature] as? JsonPrimitive)?.content?.toDoubleOrNull() ?: 0.0) > 0.0
        return when {
            // BEFORE name: a scattered match (event.sd §12.2 — no naming field
            // answered the query on its own, another kind of column carried the
            // rest) is still a token match, so name_match/any_token_match are 1
            // for it too and testing them first would swallow the more specific
            // route. It is a RUNG of its own, though — w_split_tier, one below
            // the token band — so "why is this here" deserves its own answer.
            // Reads 0, hence "name", on a serving schema that predates the rung.
            on("scattered_match") -> "split"

            on("any_token_match") || on("name_match") -> "name"

            on("any_near_match") || on("near_name_match") -> "near"

            // BEFORE weak: identity (nip05/lud16) is one of the weak band's own
            // signals, so weak_match is 1 for these docs too and testing it
            // first would swallow the more specific route. The doc scores in
            // the weak band either way; this only names how it got there.
            on("identity_match") -> "identity"

            on("weak_match") -> "weak"

            on("affiliation_match") -> "affiliation"

            // Same RUNG as affiliation (event.sd max()es the two into one
            // weight), a different route: the profile group's bio/website vs the
            // generic group's body/location. Ordered after it so a doc filling
            // both reports the profile-side label, as the tiers above do.
            on("tier_body_match") -> "body"

            // Matched a real column but NO rung claimed it — the floor band
            // (event.sd floored_text_score). Last, because real_match is 1 for
            // every branch above too, so it only means "unclaimed" once they
            // have all failed. A hit landing here is a ranking gap worth
            // reporting, unlike "gram" — a doc no column matched at all.
            on("real_match") -> "floor"

            else -> "gram"
        }
    }

    /**
     * The `hits` to ask Vespa for: the query's own limit, else "everything".
     *
     * "Everything" is Int.MAX_VALUE by default — Vespa's `hits` defaults to
     * TEN when omitted, and the bundled query profile raises `maxHits` to let
     * the big value through. It is a CEILING, never what a request asks for:
     * multi-node dispatch allocates by the REQUESTED hits, and Int.MAX_VALUE
     * killed the jdisc container outright with "Requested array size exceeds
     * VM limit" (2026-08-17 and 2026-12-09, two content nodes). [searchSized]
     * asks a read past [DIRECT_HITS_MAX] at [FIRST_ASK_HITS] first, then at
     * the size the engine counted.
     *
     * Operators who cap `maxHits` in their deployed query profile must set
     * VESPA_UNBOUNDED_HITS to the same value: no-limit queries then stay
     * inside the engine's ceiling, and a caller's explicit limit above it
     * still fails loudly at the engine — that rejection is the operator's cap
     * working, not a bug here. The ceiling itself is the [unboundedHits]
     * constructor parameter.
     */
    private fun hitsFor(query: EventQuery): Int = query.limit ?: unboundedHits

    // ---- pure-id fast path --------------------------------------------------

    /**
     * Only ids constrain the query (an expiry guard may still ride along), and
     * few enough to resolve in a single concurrent get wave. The size cap
     * matters: above it, ONE `id in (…)` search is a single round trip while N
     * gets are N, so the bulk-insert dedup preload must stay on the search path.
     */
    private fun EventQuery.isPureIdLookup(): Boolean =
        // A present limit <= 0 is the "matches nothing" sentinel; only the
        // search path implements it, so it must not take this shortcut.
        (limit == null || limit > 0) &&
            ids.isNotEmpty() && ids.size <= ID_GET_FANOUT &&
            idPrefix == null &&
            kinds.isEmpty() && authors.isEmpty() && owners.isEmpty() &&
            tags.isEmpty() && tagsAll.isEmpty() &&
            // The WEIGHTED key sets are recall constraints too (a dotProduct
            // over `id` / `pubkey`), and a document-API get sees neither them
            // nor the rawScore the member profile ranks on — so a query
            // carrying one must take the search path even when its `ids` alone
            // would have qualified.
            idWeights.isEmpty() && authorWeights.isEmpty() &&
            since == null && until == null && expiresBefore == null &&
            // Text constraints of EVERY polarity: a doc-API get never sees the
            // search fields, so an id lookup riding a phrase requirement or a
            // notSearch exclusion must take the search path to honor it.
            search == null && phrases.isEmpty() && notSearch.isEmpty() && ranking == null

    /**
     * Resolve [EventQuery.ids] through parallel document-API gets, then filter expiry, order, and cap like the search path.
     * What is not at its event id may be a replaceable at its address: ONE search over the id attribute asks for all of those.
     */
    private suspend fun getByIds(query: EventQuery): List<EventDoc> {
        val hexes =
            query.ids
                .map { it.lowercase() }
                .filter(Hex::isHexKey)
                .distinct()
        val docs =
            when {
                hexes.isEmpty() -> {
                    return emptyList()
                }

                // The overwhelmingly common REQ-by-id is a SINGLE id: skip the
                // fan-out machinery (its allocations matter at thousands of id
                // lookups a second) and just get it.
                hexes.size == 1 -> {
                    listOfNotNull(getEvent(hexes[0]))
                }

                else -> {
                    askKeying()
                    val at = hexes.mapBounded(ID_GET_FANOUT) { getEventAt(it) }.filterNotNull()
                    val found = at.mapTo(HashSet()) { it.id }
                    val elsewhere = if (idKeyed) emptyList() else hexes.filter { it !in found }
                    if (elsewhere.isEmpty()) at else at + hydrate(elsewhere.map { VespaSummary(storedId = it) }, query.acceptsPartial).mapNotNull { it.toDoc() }
                }
            }
        // NIP-40: never serve an event already expired at the query's cutoff —
        // the same guard EventYql emits as `expires_at > notExpiredAt`.
        val live = query.notExpiredAt?.let { cut -> docs.filter { (it.expiresAt() ?: EventDoc.NO_EXPIRATION) > cut } } ?: docs
        val ordered = live.sortedWith(EventDoc.NEWEST_FIRST)
        return query.limit?.let(ordered::take) ?: ordered
    }

    // ---- visits (full-corpus walks) -----------------------------------------

    /**
     * Every match's (id, created_at[, d tag]), paged on a created_at CURSOR
     * through the attribute index.
     *
     * The alternative, a document-API scan ([visitIdsByScan]), evaluates a
     * selection per document with no index behind it, so its cost grows as the
     * filter gets NARROWER: on a 42.5M-doc corpus a one-author filter (0.35% of
     * the corpus) took 11.5s to fill a 1000-doc page against 1.3s for an
     * all-authors filter (47%). That whole one-author set costs 9.1s through the
     * index, against ~28 minutes by scan.
     *
     * TIES ARE THE WHOLE DIFFICULTY, and they are not rare — one second in that
     * corpus holds 41,329 events by a single author. A cursor of `created_at <=
     * T` re-reads the same page forever when a tie group is wider than the page,
     * and `< T` silently drops the rest of the group; both were observed. So
     * this borrows [recallSummaries]'s resolution: overfetch by [TIE_SLACK], and
     * pay one exact `[T, T]` window query only when the boundary group might be
     * cut short. The engine sorts on created_at alone — a compound id sort pays
     * UCA collation over the whole match set (0.22s -> 1.3s on 2M matches).
     */
    override suspend fun visitIds(
        query: EventQuery,
        withDTag: Boolean,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) {
        // A limit'd walk is the caller asking for the newest N — a relay
        // stamps `limit: 100000` on every COUNT and NIP-77 filter — and a
        // ranked one has to be served by the search path (the ids are ranked
        // there). A PLAIN limited walk takes one ordered id query when it fits
        // in a page, and pages the cursor with a budget when it does not.
        if (query.limit != null) {
            if (query.limit <= 0) return
            // A LIMIT IS AN ORDER, not just a count: "the newest N". The ids of
            // a ranked walk ARE its ranking, so only the search path can
            // produce them — except the recency-gated pair, whose score is
            // created_at: its newest N are what the ordered id query already
            // returns, and [EventYql.buildIdTime] gates it (a search would stop
            // at one page). A trust sort's first N are not its newest: search.
            if (query.isRankedShape() && !EventYql.walksInOrder(query)) return super.visitIds(query, withDTag, onPage)
            // A LIMIT THAT FITS IN ONE PAGE IS ONE QUERY, plus the tie slack.
            // `buildIdTime` orders by `created_at desc` ALONE, so a tie group
            // straddling the Nth position would come back as whichever members
            // the engine sorted first — while the read it mirrors serves the
            // group's LOWEST ids (NIP-01's `created_at desc, id asc`, which
            // recallSummaries restores). A NIP-77 snapshot of the filter then
            // disagreed with its own REQ at exactly that seam. Overfetch, and
            // read the straddling group whole, as recallSummaries does.
            // INSIDE THE CAP as well as the page: a limit past a deployed
            // `maxHits` cannot be one query, and the cursor serves the same
            // newest N a page at a time.
            if (query.limit <= minOf(idPageSize, unboundedHits)) {
                val hits = newestExact(query, withDTag, query.limit)
                if (hits.isNotEmpty()) {
                    val _ = onPage(hits)
                }
                return
            }
            // Past one page, the cursor: it hands every tie group over whole
            // (see its boundary read), so ordering each page by NIP-01's rule
            // before taking the budget takes the same lowest ids the read does.
            var budget: Int = query.limit
            return visitIdsByCursor(query.copy(limit = null), withDTag, remaining = { budget }) { page ->
                val take = page.sortedWith(DOCREF_NEWEST_FIRST).take(budget)
                budget -= take.size
                (take.isEmpty() || onPage(take)) && budget > 0
            }
        }
        visitIdsByCursor(query, withDTag, remaining = null, onPage = onPage)
    }

    /**
     * ONE ID-TIME READ, RETRIED WHILE THE ENGINE SAYS IT IS NOT READY.
     *
     * A degraded answer is refused ([SearchCoverage.requireComplete]) because a
     * partial answer is a wrong answer, not a small one. The question is what
     * to do about it, and the answer measured out much smaller than the ladder
     * that used to be here.
     *
     * WHAT THIS WALK CAN ACTUALLY BE REFUSED FOR is a node redistributing or
     * still opening its buckets — `non-ideal-state`, a bare coverage shortfall.
     * It WAS also refused for size, and this comment said it could not be:
     * [EventYql.buildIdTime] ranks `unranked` and `event.sd` declares
     * `match-phase` on `recency` and `recency_gated` alone, so the reasoning
     * went that no cut could reach it — and 120,000 matches on `unranked` did
     * come back at 100% coverage, six times the 20,000 max-hits that cut
     * `recency` to 19% on the identical window. What that sample did not
     * show is Vespa's query-time sorting degrader, which the `order by
     * created_at desc` activates on any profile and which cut the same walk
     * to 3% on a 30-day window on staging (2026-09-12). A narrow page now
     * sends `sorting.degrading=false` ([EventYql.SORT_DEGRADING]), so a
     * `match-phase` refusal of one means a serving query profile turned the
     * degrader back on, or a Vespa release changed it — and the scan is the
     * net. A page of unknown width ([sortMaxHits]) ASKS to be refused
     * when it is too big to sort, and the walk asks a narrower one.
     *
     * SO WAITING IS THE REMEDY for the cluster states, and it is the right
     * one: those clear on their own, in wall-clock time. Four asks over 4.2 s.
     *
     * AND THEN IT THROWS, rather than falling back to a whole-corpus scan.
     * That fallback was the shape of this code for a long time and it is
     * backwards: it issues the single most expensive operation this client has
     * — ~17.9 minutes of reading every document — against a cluster that just
     * said it is unwell. Every caller already has the retry loop that belongs
     * here instead: the projection drain leaves a failed unit queued and backs
     * off 5 s ([ProjectionLedger.drain]), a NIP-77 peer re-syncs, a COUNT's
     * client re-asks. Refusing in 4.2 s and letting them wait for a healthy
     * engine is strictly better than spending a corpus read to paper over it.
     */
    private suspend fun idTimeRetrying(
        q: EventQuery,
        withDTag: Boolean,
        stage: String,
        /** The clause shape to book the query under on the cost ledger, when not [q]'s own; see [idTimeHits]. */
        shape: String? = null,
        /** What the engine may sort per node before it cuts, or null for no bound; see [EventYql.buildIdTime]. */
        sortMaxHits: Int? = null,
    ): List<DocRef> {
        var refusal: PartialAnswer? = null
        // UNDER A WRITER LOCK, ONE ASK ([WriterLockHeld]): the backoff would hold
        // every other writer for its 4.2 s, and the write's caller retries anyway.
        val pauses = if (currentCoroutineContext()[WriterLockHeld.Key] != null) WRITE_PATH_PAUSES_MILLIS else RETRY_PAUSES_MILLIS
        for (pause in pauses) {
            // TIMED, because an untimed wait is the blindness `walk.scan` was
            // added to end: 4.2 s of a walk sitting still would otherwise look
            // exactly like a walk with nothing to do, on every instrument this
            // process has.
            if (pause > 0) IngestStats.timed("walk.retry.wait") { delay(pause) }
            try {
                return IngestStats.timed(stage) { idTimeHits(q, withDTag, shape, sortMaxHits) }
            } catch (refused: PartialAnswer) {
                // Booked BY DEGRADATION: the label is what says whether waiting
                // is the remedy, and it is the number that tells an operator
                // which state keeps reaching this walk.
                IngestStats.timed("walk.refused.${refused.degradation ?: "unspecified"}") { }
                refusal = refused
                // WAITING IS THE REMEDY FOR A CLUSTER, NOT FOR A CUT. A node
                // redistributing clears on its own; `match-phase` is the engine
                // saying it truncated this match set and it will say the same
                // thing in four seconds. Spending the budget on it buys 4.2 s of
                // nothing and delays the caller's real fallback by that much.
                if (refused.cutByMatchPhase) throw refused
            }
        }
        throw refusal ?: IllegalStateException("walk retry budget is empty")
    }

    /**
     * The cursor walk: `created_at desc` a page at a time, resolving the tie
     * group at each boundary, every page after the first bounded below to a
     * slice of about one page (see the loop).
     *
     * NO PROBE DECIDES THIS ANY MORE. There used to be a sampling query on
     * every id walk whose job was to PREDICT whether the walk's boundary groups
     * would be too wide for the cursor, and to route it to the document-API
     * scan when it thought so. The prediction is unnecessary: this loop already
     * MEETS the group it was guessing about, and asking the engine for it with
     * a bound turns a guess into a measurement for free. On the walks this
     * matters for — the mirror's `Snapshot` walks were 79.3% of all engine time
     * on staging — that is one whole query per walk saved, plus the exact-count
     * query the probe paid whenever its sample landed on a tie.
     */
    private suspend fun visitIdsByCursor(
        query: EventQuery,
        withDTag: Boolean,
        /**
         * How many more ids the CALLER can still use, for a limited walk, or
         * null for a walk that wants the whole range.
         *
         * It sizes the boundary-group read, and that is the whole difference
         * between the two: a limited walk can never need more of a tied second
         * than its remaining budget (and which rows of a tie it gets is
         * arbitrary by definition), while an unlimited one needs the group
         * WHOLE or not at all — a truncated group would be stepped past
         * silently on the next cursor hop.
         */
        remaining: (() -> Int)?,
        /**
         * The width, in seconds, of this walk's FIRST slice, or null to size
         * it from [walkMemory] (and failing that, to ask the first page open).
         */
        startSpan: Long? = null,
        /**
         * Whether this walk teaches [walkMemory] its page widths. A streamed REQ's tail does not:
         * it sizes its own first slice and never reads the memory back, and its shapes would
         * crowd the snapshot walks' out of the LRU.
         */
        learns: Boolean = true,
        /** The caller already asked this range open and the engine cut it: start on a slice. */
        openCut: Boolean = false,
        /** Ids a page: a small limited read's own size, so that it is not answered with a snapshot's page. */
        pageIds: Int = idPageSize,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) {
        var until: Long? = query.until
        // INSIDE THE DEPLOYED CAP, like the tie-group read below. An operator
        // who capped the query profile's `maxHits` (VESPA_UNBOUNDED_HITS) has
        // the engine refuse any request asking past it, and the overfetch is
        // this walk's own choice, not the caller's limit — asked for whole, it
        // made every page of every walk a 400 on a cap under 20,064. So the
        // fetch shrinks to the cap and the PAGE shrinks inside it, keeping the
        // slack (halved when the cap is too small to spare a whole one). The
        // boundary logic below needs only `pageSize <= fetchLimit`: a short
        // slack just reads the boundary group by its window more often.
        val fetchLimit = minOf(plusSaturated(pageIds, TIE_SLACK), unboundedHits)
        val pageSize = minOf(pageIds, fetchLimit - minOf(TIE_SLACK, fetchLimit / 2))
        // EVERY PAGE AFTER THE FIRST READS A SLICE, NOT THE REST OF THE WINDOW.
        // A page is `order by created_at desc limit N`, so the engine matches
        // and sorts everything the query's range admits to return the newest
        // N. With only the TOP edge moving (`until = boundary - 1`), page k of
        // an N-page walk matched the N - k + 1 pages still left, and the walk
        // matched ~N(N+1)/2 pages to serve N. Measured on staging (2026-11-17,
        // store 5bea99939020, the sync's `/pulse.json` `engineByCaller`, row
        // `Snapshot / unranked / kinds,since,until`): 1,130.1B documents
        // matched for 71.47B ids served since boot, 15.8 to 1 (16.8 over the
        // last 300 s), and 91.5% of the sync's engine + summary time (#209).
        //
        // So each page after the first asks for `[sliceSince, until]` only,
        // `span` seconds wide, sized from the density the previous page
        // showed so that it holds about one page. The ids, and their order,
        // are the same: slices are disjoint, consecutive and newest first,
        // each page is NIP-01-ordered by [idTimeHits], and a slice edge is
        // only ever crossed where the open walk would have stepped too —
        // strictly below a group already emitted whole, or below a slice
        // that came back complete.
        //
        // The FIRST page is a slice only when [walkMemory] knows how wide a
        // page of this shape was on its last walk; otherwise it is asked open
        // at the bottom, as every page used to be — a guess that starts narrow
        // would pay a round trip per widening on exactly the small walks that
        // are one query today. An open first page still matches the whole
        // window once, but it does not SORT it whole: see WIDE below. Measured
        // in MockVespaEngine only, matched per hit served: 1.69 to 2.07 with an open first page, against 5.21 to 8.44
        // for the open cursor (VespaEventIndexTest's slice tests). Staging is
        // not measured yet.
        //
        // An EMPTY slice widens the next by [SLICE_GROWTH] and no more, so a
        // walk with no `since` pays ~9 cheap empty queries below its last id
        // to reach the epoch. Two ways of shortening that were measured on
        // the bursty shape in VespaEventIndexTest and rejected, because each
        // traded round trips for MATCHING, the cost this walk exists to cut:
        // an open query after three empty slices fired at every gap between
        // bursts and matched everything below each time (5.60 matched per hit
        // served, against 1.99), and widening 8x, 64x, 512x across a run
        // overshot into the bursts below (3.65), while still spending five
        // empty queries on the uniform shape's tail.
        //
        // `now` is the top a slice is measured down from while the window is
        // still open at the top; the query itself keeps `until` null, so an
        // event dated past the clock is still inside the first slice.
        val now = query.nowSecs ?: (System.currentTimeMillis() / 1000)
        val anchor = query.until ?: now
        // Keyed once for the walk: every page re-learns the same shape.
        val walkShape = walkMemory?.takeIf { learns }?.let { RecencyWindowMemory.shapeOf(query, anchor, now) }
        val recalled = if (startSpan == null) walkShape?.let(::recalledWindow) else null
        var span: Long? = startSpan ?: recalled?.let { spanAt(it, pageSize) } ?: CUT_SLICE_SPAN.takeIf { openCut }
        // Taught with every width, so the next small read of the shape skips the
        // open query that is only cut again ([newestExact]).
        var everCut = openCut || recalled?.cut == true

        fun learn(width: Long) {
            walkShape?.let { walkMemory.remember(it, RecencyWindowMemory.Recall.Window(width, pageSize, everCut)) }
        }
        // A WIDE PAGE IS NEVER SORTED WHOLE (#253). Uncut, the engine holds ~56
        // bytes per match on every node, so one open page over a few hundred
        // million matches is gigabytes, and a few at once kill nodes. Every
        // page wider than ONE SECOND is wide: an open one, a slice grown across
        // empty time, and an hour or a minute too, since a provider dates a
        // whole run of cards inside one. It is asked with a sort bound, and if
        // the engine cuts it, the answer is DISCARDED, `until` stays where it
        // was, and a slice [SLICE_GROWTH] times narrower is asked for the same
        // ids. Nothing is skipped: only a page that came back whole moves the
        // cursor.
        //
        // This replaced a halving with a budget of six, then a scan, from when
        // a cut could only be the engine cutting what it was told not to. 389
        // of the 396 cuts counted in production cleared by narrowing.
        var cutsInARow = 0
        var bounded = true
        // The oldest second of the range last cut, while the walk is still
        // above it. That range holds more than one page's sort, so a slice in
        // it never grows past half of what is left: growing back 8x after each
        // empty slice asked for the width just cut again and again, 31 cuts and
        // 31 empty slices to cross a quiet year in MockVespaEngine.
        var cutFloor: Long? = null
        // A slice whose width was GUESSED (recalled, or the one after an open
        // cut) hangs from the clock even when `until` lies past it (a filter's
        // `until` may be any number, Long.MAX_VALUE included): it still reads
        // everything up to `until`, where walking down from there a slice at a
        // time might never arrive.
        var fromClock = startSpan == null && span != null
        while (true) {
            val top = until?.let { if (fromClock) minOf(it, now) else it } ?: now
            val asked = span
            val sliceSince = if (asked != null) sliceFloor(top, asked, query.since) else query.since
            // One second cannot be narrowed. And past [MAX_CUTS_IN_A_ROW] with
            // no ids between them the engine is cutting whatever it is asked,
            // so the rest of the walk goes without the bound.
            val oneSecond = asked == 1L || (sliceSince != null && until != null && until <= sliceSince)
            val wide = bounded && !oneSecond
            // The page that reaches the window's bottom: a short answer to it
            // ends the walk. Every other page is a slice, bounded at a number.
            val last = sliceSince == query.since
            // Booked under the shape the open cursor's page had, `since` only
            // when the caller sent one (see [idTimeHits]).
            val shape = if (last) null else EventYql.clauseShape(query.copy(until = until))
            val hits =
                try {
                    idTimeRetrying(query.copy(since = sliceSince, until = until, limit = fetchLimit), withDTag, "walk.ids.page", shape, sortMaxHits = if (wide) walkSortMaxHits else null)
                } catch (cut: PartialAnswer) {
                    if (!cut.cutByMatchPhase) throw cut
                    if (wide) {
                        val width = if (sliceSince != null) maxOf(1L, minusSaturated(top, sliceSince)) else asked
                        IngestStats.tick(if (asked == null) "walk.open.cut" else "walk.slice.cut")
                        width?.let { IngestStats.tick("walk.cut.width.${widthBucket(it)}") }
                        if (asked == null) fromClock = true
                        everCut = true
                        span = width?.let { maxOf(1L, it / SLICE_GROWTH) } ?: CUT_SLICE_SPAN
                        if (asked == null) span = minOf(span, CUT_SLICE_SPAN)
                        cutFloor = sliceSince
                        if (++cutsInARow >= MAX_CUTS_IN_A_ROW) {
                            bounded = false
                            cutFloor = null
                        }
                        continue
                    }
                    // CUT WITH THE DEGRADER OFF ([EventYql.SORT_DEGRADING]): a
                    // serving profile or a Vespa release that cuts anyway, at a
                    // second or after a run of cuts, so no narrower range will
                    // clear it. The scan finishes the walk: a visit has no
                    // match phase because it is not a search. The id-prefix
                    // split, which serves a DENSE second, would spend its whole
                    // budget on cut buckets before reaching the same scan.
                    //
                    // `until`, NOT `top`: `until` is null exactly when this
                    // walk is unbounded at the top, and this corpus holds
                    // events dated past the clock.
                    IngestStats.timed("walk.cut.unsplittable") { }
                    return visitIdsByScan(query.copy(until = until), withDTag, onPage)
                }

            fromClock = false
            if (hits.isNotEmpty()) cutsInARow = 0

            // Fewer than asked for: the engine ran out, so this range is
            // complete. When the range reached the window's bottom there is
            // nothing older to cursor to — that used to be every short page,
            // and on a slice it is only the last one: a short or EMPTY slice
            // above `since` says the data there is sparser than the estimate,
            // not that the window is done.
            if (hits.size < fetchLimit) {
                if (last) {
                    if (hits.isNotEmpty()) {
                        val _ = onPage(hits)
                    }
                    return
                }
                // Not the last page, so a slice: `sliceFloor` gave it a number.
                val lo = checkNotNull(sliceSince)
                val width = top - lo + 1
                var next = spanFor(width.toDouble(), hits.size, pageSize, previous = width)
                // Rows enough that their density sized that width, not the 8x
                // ceiling: worth teaching (before the page goes out, since a
                // limited walk stops inside [onPage]), and it says what the
                // cut range holds.
                if (hits.size.toLong() * SLICE_GROWTH >= pageSize) {
                    learn(next)
                    cutFloor = null
                }
                if (hits.isNotEmpty() && !onPage(hits)) return
                IngestStats.timed(if (hits.isEmpty()) "walk.slice.empty" else "walk.slice.short") { }
                cutFloor?.let { floor -> if (lo > floor) next = minOf(next, maxOf(1L, minusSaturated(lo, floor) / 2)) else cutFloor = null }
                span = next
                until = lo - 1
                continue
            }

            val boundary = hits[pageSize - 1].createdAt
            // Before the page goes out: a limited walk stops inside [onPage].
            span = spanOfPage(hits, pageSize, boundary, previous = span).also(::learn)
            cutFloor = null
            // The boundary group arrived complete only if the engine already
            // emitted something strictly older than it.
            if (hits.last().createdAt < boundary) {
                if (!onPage(hits.filter { it.createdAt >= boundary })) return
            } else {
                val budget = remaining?.invoke()
                // BOUNDED, so a group too wide for the cursor is DISCOVERED
                // here rather than predicted by a probe one level up. The cap
                // is the widest group the cursor can carry; one row past it and
                // the answer is "not this way", which costs the same query that
                // was going to be issued anyway.
                // CLAMPED TO WHAT THE DEPLOYMENT WILL SERVE. The widest group
                // the cursor can carry is `idPageSize * TIE_DENSE_FACTOR`, so
                // one row past it is the question — but an operator who capped
                // the query profile's `maxHits` (the multi-node survival move,
                // mirrored here by `VESPA_UNBOUNDED_HITS`) cannot be ASKED for
                // that many, and an explicit limit above the cap is refused by
                // the engine outright. Clamping turns that hard failure into
                // the right answer: a group this client cannot read in one
                // query is, by definition, too wide for the cursor to carry.
                //
                // Default `unboundedHits` is Int.MAX_VALUE, so this is the
                // plain threshold on every uncapped deployment.
                // A limited walk reads the group whole as well (to the same dense
                // cap): which of its members a budget keeps is decided by id,
                // client-side, and that needs them all. Past the cap it splits
                // like any walk: the split hands the second out lowest ids first,
                // so a budget that stops inside it keeps NIP-01's members — where
                // it used to keep whichever the engine's single-key sort reached.
                val cap = minOf(denseCap(idPageSize), unboundedHits)
                val group = idTimeRetrying(query.copy(since = boundary, until = boundary, limit = cap), withDTag, "walk.ids.tiegroup")
                if (group.size >= cap) {
                    // TOO WIDE TO RESOLVE ON THE CURSOR — a service that
                    // bulk-published 148,130 cards on one timestamp cannot be
                    // paged by time at all. It used to go to the document-API
                    // scan from here, bounded at `boundary`, and that scan read
                    // the WHOLE corpus whatever its bounds said: 22 to 51
                    // minutes a time on staging's 516M documents (2026-10-28),
                    // 19 of them in under two hours, with no NIP-77 audit of a
                    // provider's run ever completing. The second is split by id
                    // prefix instead, still on the attribute index.
                    //
                    // Everything strictly newer than the boundary is complete
                    // and goes out now; the split reads the boundary second
                    // alone, and the cursor resumes strictly below it — so
                    // nothing already emitted can arrive twice.
                    IngestStats.timed("walk.ties.dense") { }
                    val newer = hits.filter { it.createdAt > boundary }
                    if (newer.isNotEmpty() && !onPage(newer)) return
                    if (!visitTieByIdPrefix(query.copy(since = boundary, until = boundary), withDTag, cap, onPage)) return
                } else if (!onPage(hits.filter { it.createdAt > boundary } + group)) {
                    return
                }
            }
            // Strictly past the group just emitted in full.
            if (boundary <= (query.since ?: Long.MIN_VALUE)) return
            until = boundary - 1
        }
    }

    /**
     * The bottom of a slice `span` seconds wide whose newest second is [top]:
     * the window's own [since] once the slice would reach it — which is what
     * makes it the walk's LAST slice — and, for a window open at the bottom,
     * null (open) once it would reach the epoch, so an event dated before 1970
     * is still read by the walk that asked for no `since`.
     */
    private fun sliceFloor(
        top: Long,
        span: Long,
        since: Long?,
    ): Long? {
        // `span` is at most MAX_SLICE_SPAN; only a created_at within that of
        // Long.MIN_VALUE could take the subtraction past it.
        val lo = if (top < Long.MIN_VALUE + span) Long.MIN_VALUE else top - span + 1
        return when {
            since != null -> maxOf(lo, since)
            lo <= 0L -> null
            else -> lo
        }
    }

    /**
     * The next slice's width after a FULL page: one page at the density of the
     * rows ABOVE the boundary second, in their older half.
     *
     * Above the boundary second, because that second was just read whole (its
     * tie group, or a dense second's id-prefix split) and is a point, not a
     * rate: a page whose older half was one tied second used to size the next
     * slice at two seconds, and the walk then paid a run of near-empty
     * widenings to get back to the data's real density. The older half,
     * because it is nearest the next slice, and because the newest rows of a
     * window open at the top can be dated anywhere — this corpus carries notes
     * stamped 2100. A page that is ONE second says nothing about the time
     * below it, and keeps the width it had.
     */
    private fun spanOfPage(
        hits: List<DocRef>,
        pageSize: Int,
        boundary: Long,
        previous: Long?,
    ): Long {
        val firstTie = hits.indexOfFirst { it.createdAt == boundary }
        if (firstTie <= 0) return previous ?: 1L
        val from = firstTie / 2
        // Rows [from, firstTie) lie in (boundary, hits[from]]. Doubles: two
        // created_at values far enough apart overflow a Long.
        return spanFor(hits[from].createdAt.toDouble() - boundary.toDouble(), firstTie - from, pageSize, previous)
    }

    /**
     * One page's worth of seconds at a density of [rows] in [seconds], and
     * never more than [SLICE_GROWTH] times [previous] — which is also the
     * whole step when [rows] is 0 (an EMPTY slice). So a run of empty time is
     * crossed geometrically, and a sparse stretch cannot launch one slice that
     * spans far past the data it was measured on. Null [previous] (the first
     * page) bounds nothing.
     */
    private fun spanFor(
        seconds: Double,
        rows: Int,
        pageSize: Int,
        previous: Long?,
    ): Long {
        val grown = previous?.let { it.toDouble() * SLICE_GROWTH } ?: Double.MAX_VALUE
        val estimate = if (rows == 0) grown else seconds * pageSize / rows
        return clampSpan(minOf(estimate, grown))
    }

    /** What the last walk of [shape] learned a page's width to be, or null to ask the first page open. */
    private fun recalledWindow(shape: RecencyWindowMemory.Shape): RecencyWindowMemory.Recall.Window? = walkMemory?.recall(shape) as? RecencyWindowMemory.Recall.Window

    /** [window] scaled to a page of [pageSize]. */
    private fun spanAt(
        window: RecencyWindowMemory.Recall.Window,
        pageSize: Int,
    ): Long = clampSpan(window.window.toDouble() * pageSize / window.limit)

    private fun clampSpan(seconds: Double): Long = ceil(seconds).coerceIn(1.0, MAX_SLICE_SPAN.toDouble()).toLong()

    /**
     * ONE `created_at` SECOND TOO DENSE FOR THE CURSOR, read whole through the
     * attribute index by splitting it on id prefix. False when [onPage] asked
     * the walk to stop.
     *
     * Ids are hashes, so one hex digit cuts a tie group into sixteen
     * near-equal buckets, and each bucket is the same bounded id read the
     * boundary already made, narrowed by [EventQuery.idPrefix]. A bucket that
     * comes back short of [cap] is complete and goes out; one that fills it
     * (or is cut) splits again on the next digit. Measured on the live corpus
     * (2026-10-28) against `created_at = 1793074186`, 223,339 cards from one
     * provider: the sixteen prefixes summed to the group EXACTLY, ~13 ms a
     * count and 66 ms to read a 14,012-id bucket — where the scan this replaces
     * took 22 to 51 minutes.
     *
     * [second] pins `created_at` to the one second, and that is what makes a
     * prefix term cheap: `id`'s hash dictionary cannot seek a prefix, so the
     * term filters what the rest of the query left standing, and here that is
     * one second of one shape.
     *
     * BOUNDED BY QUERIES, NOT DEPTH — the lesson an earlier cut ladder
     * paid for: a depth bound lets every branch spend it. Each split costs
     * sixteen reads out of [tiePrefixQueries], shared across the whole
     * second; the default buys two full levels (see [MAX_TIE_PREFIX_QUERIES]).
     * Whatever the budget cannot reach goes to ONE scan of the second, filtered
     * to the unresolved prefixes — still complete, and booked as
     * `walk.ties.prefix.budget` beside the `walk.scan` it buys.
     *
     * Depth-first in hex order, so buckets go out lowest ids first — which is
     * what lets a LIMITED walk stop inside the second and still hold NIP-01's
     * members. Only the budget's scan breaks that order (its pages come in
     * document order, after the buckets the split did serve), and only past
     * ~20M ids a second.
     */
    private suspend fun visitTieByIdPrefix(
        second: EventQuery,
        withDTag: Boolean,
        cap: Int,
        onPage: suspend (List<DocRef>) -> Boolean,
    ): Boolean {
        var queries = tiePrefixQueries
        val unresolved = ArrayList<String>()
        // A read that already carries an id prefix splits below it, never beside it.
        val root = second.idPrefixHex() ?: ""

        suspend fun bucket(prefix: String): Boolean {
            // The root is the group the caller already read past the cap.
            if (prefix != root) {
                val ids =
                    try {
                        idTimeRetrying(second.copy(idPrefix = prefix, limit = cap), withDTag, "walk.ties.prefix")
                    } catch (cut: PartialAnswer) {
                        // A cut is the engine saying this bucket is too big for
                        // it, so it is answered the way a full bucket is.
                        if (!cut.cutByMatchPhase) throw cut
                        IngestStats.timed("walk.ties.prefix.cut") { }
                        null
                    }
                if (ids != null && ids.size < cap) return ids.isEmpty() || onPage(ids)
            }
            if (prefix.length >= ID_HEX_LENGTH || queries < HEX_DIGITS.length) {
                unresolved += prefix
                return true
            }
            queries -= HEX_DIGITS.length
            IngestStats.timed("walk.ties.prefix.split") { }
            for (digit in HEX_DIGITS) if (!bucket(prefix + digit)) return false
            return true
        }

        if (!bucket(root)) return false
        if (unresolved.isEmpty()) return true
        IngestStats.timed("walk.ties.prefix.budget") { }
        var carryOn = true
        // UNLIMITED, whatever [second] carried: a limit is an order a scan
        // cannot serve, so a limited selection falls to a full-document search.
        visitIdsByScan(second.copy(limit = null), withDTag) { page ->
            val keep = page.filter { ref -> unresolved.any { ref.id.startsWith(it) } }
            carryOn = keep.isEmpty() || onPage(keep)
            carryOn
        }
        return carryOn
    }

    /**
     * A window width as a coarse label, for counting which widths get cut.
     * Buckets and not seconds: a stage name per distinct width would be a
     * cardinality bomb, and the question is only ever which order of magnitude.
     */
    private fun widthBucket(seconds: Long): String =
        when {
            seconds < 3_600 -> "1h"
            seconds < 86_400 -> "1d"
            seconds < 604_800 -> "1w"
            seconds < 2_592_000 -> "30d"
            seconds < 31_536_000 -> "1y"
            else -> "1y+"
        }

    /**
     * The newest [limit] matches of [query] in NIP-01 order (`created_at desc,
     * id asc`) from one overfetched id query — plus, only when the tie group at
     * the Nth position may have been cut short, one `[t, t]` read of that group.
     * The same resolution recallSummaries applies to a page, on the id walk.
     * A group wider than the dense cap is read by id prefix
     * ([visitTieByIdPrefix]), lowest ids first, until the members the limit
     * still needs have arrived.
     *
     * The query is open, so it carries the walk's sort bound (#253): a match
     * set the engine cuts is read by the cursor instead, slice by slice from
     * the newest end, until [limit] ids are in hand.
     */
    private suspend fun newestExact(
        query: EventQuery,
        withDTag: Boolean,
        limit: Int,
    ): List<DocRef> {
        // The slack stops at the deployed cap, as the cursor's does — the
        // caller routes only a limit inside the cap here ([visitIds]). A fetch
        // with no slack left is still exact: a full answer then ends AT t, never
        // past it, so the check below reads the group by its window.
        val fetch = minOf(plusSaturated(limit, TIE_SLACK), maxOf(limit, unboundedHits))

        // The cursor's pages at this read's size, padded so that a page holds
        // enough rows to size the next slice from.
        suspend fun bySlices(): List<DocRef> {
            val newest = ArrayList<DocRef>()
            visitIdsByCursor(query.copy(limit = null), withDTag, remaining = { limit - newest.size }, openCut = true, pageIds = maxOf(limit, TIE_SLACK)) { page ->
                newest += page.sortedWith(DOCREF_NEWEST_FIRST).take(limit - newest.size)
                newest.size < limit
            }
            return newest
        }
        val now = query.nowSecs ?: (System.currentTimeMillis() / 1000)
        // Cut last time, so cut again: no open query to find that out.
        if (walkMemory != null && recalledWindow(RecencyWindowMemory.shapeOf(query, query.until ?: now, now))?.cut == true) return bySlices()
        val hits =
            try {
                idTimeRetrying(query.copy(limit = fetch), withDTag, "walk.limited.onepage", sortMaxHits = walkSortMaxHits)
            } catch (cut: PartialAnswer) {
                if (!cut.cutByMatchPhase) throw cut
                IngestStats.tick("walk.open.cut")
                return bySlices()
            }
        // Fewer than asked for: the engine ran out, so every tie is in hand.
        if (hits.size < fetch) return hits.sortedWith(DOCREF_NEWEST_FIRST).take(limit)
        val t = hits[limit - 1].createdAt
        // Complete if the engine already emitted something older than t.
        val complete = hits.last().createdAt < t
        if (complete) return hits.sortedWith(DOCREF_NEWEST_FIRST).take(limit)
        val newer = hits.filter { it.createdAt > t }
        val cap = minOf(denseCap(idPageSize), unboundedHits)
        val second = query.copy(since = t, until = t, limit = null)
        var group = idTimeRetrying(second.copy(limit = cap), withDTag, "walk.limited.tiegroup")
        if (group.size >= cap) {
            // Past the cap these are the engine's members, not the lowest ids.
            // Buckets arrive whole and in hex order, so once the limit's share
            // has arrived the lowest ids of the second are all in hand.
            IngestStats.timed("walk.ties.dense") { }
            val need = limit - newer.size
            val lowest = ArrayList<DocRef>()
            visitTieByIdPrefix(second, withDTag, cap) { page ->
                lowest += page
                lowest.size < need
            }
            group = lowest
        }
        return (newer + group).sortedWith(DOCREF_NEWEST_FIRST).take(limit)
    }

    /** Whether the ids are the ENGINE's ordering to give — terms, phrases or an explicit profile — rather than plain recency. */
    private fun EventQuery.isRankedShape(): Boolean = !search.isNullOrBlank() || phrases.isNotEmpty() || ranking != null

    /**
     * The document-API visit: a streaming scan with a selection expression,
     * evaluated per document with no index behind it.
     *
     * TWO LAST RESORTS REACH THIS, and neither is a routing choice: a
     * match-phase cut the cursor could not clear by narrowing
     * (`walk.cut.unsplittable`), and the part of a dense
     * second the id-prefix split ran out of budget for
     * (`walk.ties.prefix.budget`, [visitTieByIdPrefix]). The dense second
     * itself — a service that bulk-published 148,130 cards on one timestamp —
     * used to come here whole, and that was 22 to 51 minutes a time on a 516M
     * corpus; it is split on the attribute index now.
     *
     * Queries a selection can't express fall back to the search default —
     * every GATED walk among them ([EventYql.walksGated]): a visit has no rank
     * profile to carry the observer gate, so the search, which gates
     * engine-side, finishes it ([EventSelection.build]).
     */
    private suspend fun visitIdsByScan(
        query: EventQuery,
        withDTag: Boolean,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) {
        // Counted apart: this walk never reaches the scan at all, and folding it
        // into `walk.scan` would report search time as scan time.
        val selection =
            EventSelection.build(query)
                ?: return IngestStats.timed("walk.scan.unselectable") { super.visitIds(query, withDTag, onPage) }
        // Vespa fieldSet syntax is "<doctype>:<field>,<field>,…" — the doctype
        // prefixes the list ONCE (else: ILLEGAL_PARAMETERS).
        // `id` is PROJECTED, not parsed off the docid, where the two differ: under address-keying a
        // replaceable's docid is its address (`<kind>:<pubkey>[:<d>]`), and the
        // tail of that is the d-tag or the author — every NIP-77 snapshot of a
        // provider's cards, which all sit on one timestamp and so take this
        // walk, offered a peer ids that exist nowhere. It comes off the
        // document store (`id` is no attribute, [IdWords]), so a store keyed
        // by id, whose docid IS the id, does not ask for it.
        askKeying()
        val fieldSet = "$EVENT_DOCTYPE:" + (if (idKeyed) "" else "id,") + "created_at" + if (withDTag) ",tag_index" else ""
        // THE ONE WALK NOTHING COULD SEE. Every other branch here is timed, and
        // this — the most expensive of them — was not: a document-API visit is
        // not a query, so it books no engine time against any caller on the
        // pulse, and it had no stage of its own either. A walk could evaluate a
        // selection against every document in the corpus and appear, on every
        // instrument this process has, as a walk doing nothing.
        //
        // `walk.scan` calls are the SCAN RATE outright. Every one has a booked
        // reason behind it — `walk.cut.unsplittable` or
        // `walk.ties.prefix.budget` — and a scan with none of those beside it
        // reached here some other way. `walk.ties.dense` is NOT one any more:
        // a dense second is split by id prefix, so on a healthy cluster dense
        // ties climb and scans stay at zero.
        //
        // It matters because the scan cannot narrow. A selection is evaluated
        // per document, so `created_at` bounds shrink what is RETURNED and not
        // what is READ — an age-banded walk costs a banded walk's price on the
        // cursor and the whole corpus's price here.
        IngestStats.timed("walk.scan") {
            visits.pages(selection, fieldSet) { documents ->
                IngestStats.timed("walk.scan.page") {
                    val page =
                        documents.mapNotNull { d ->
                            if (d.id.isEmpty()) return@mapNotNull null
                            val at = d.fields?.createdAt ?: return@mapNotNull null
                            val dTag =
                                if (withDTag) {
                                    d.fields.tagIndex?.firstNotNullOfOrNull { t -> t.takeIf { it.startsWith("d:") }?.substring(2) }
                                } else {
                                    null
                                }
                            DocRef(d.fields.id ?: eventIdOf(d.id), at, dTag)
                        }
                    page.isEmpty() || onPage(page)
                }
            }
        }
    }

    /** The event id [documentId] is, asked of a store that was keyed by it when the walk began: at an address, it is no longer. */
    private fun eventIdOf(documentId: String): String =
        documentId.substringAfter("::").also {
            if (it.contains(':')) throw MatchSetMoved("the store began to move to address keys during this walk, which did not ask for event ids; ask again")
        }

    /** One [EventYql.buildIdTime] recall, decoded to [DocRef] and newest-first. */
    private suspend fun idTimeHits(
        q: EventQuery,
        withDTag: Boolean,
        /**
         * Book the query under this clause shape instead of [q]'s. A cursor
         * slice adds a `since` the caller never asked for, and booked as itself
         * it would move the walk's pages into another `engineByCaller` row
         * (`kinds,until` into `kinds,since,until`) — the row a before/after
         * comparison of the walk reads.
         */
        shape: String? = null,
        sortMaxHits: Int? = null,
    ): List<DocRef> {
        val vq = EventYql.buildIdTime(q, withDTag, sortMaxHits)?.let { if (shape == null) it else it.copy(shape = shape) } ?: return emptyList()
        val hits = q.limit ?: unboundedHits
        // A SCHEMA WITHOUT THE ATTRIBUTE-ONLY SUMMARIES (`idtime`/`idtimetag`)
        // answers the same select off the default summary — every field it
        // projects (id, created_at, tag_index) is a summary field there too —
        // reading documents where the attribute summary read none, as the read
        // path does ([recallSummaries]). The write path reads its supersession
        // versions through this walk, so without the net every replaceable
        // insert against such a schema threw the engine's 400.
        val root =
            if (!fallbacks.idTimeSummaryAvailable) {
                searchRoot(vq.withoutSummaryClass(), hits = hits, limitless = q.limit == null)
            } else {
                try {
                    searchRoot(vq, hits = hits, limitless = q.limit == null)
                } catch (e: IllegalArgumentException) {
                    if (!fallbacks.isMissingIdTimeSummary(e)) throw e
                    fallbacks.markIdTimeSummaryMissing()
                    searchRoot(vq.withoutSummaryClass(), hits = hits, limitless = q.limit == null)
                }
            }
        return root
            .children
            .mapNotNull { hit ->
                hit.ref?.let { ref -> return@mapNotNull ref.takeIf { it.id.isNotEmpty() } }
                val f = hit.fields ?: return@mapNotNull null
                if (f.id.isEmpty()) return@mapNotNull null
                val dTag =
                    if (withDTag) {
                        f.tagIndex?.firstNotNullOfOrNull { t -> t.takeIf { it.startsWith("d:") }?.substring(2) }
                    } else {
                        null
                    }
                DocRef(f.id, f.createdAt, dTag)
            }.sortedWith(DOCREF_NEWEST_FIRST)
    }

    /** [this] read off the default summary: the same select, no `presentation.summary` class. */
    private fun VespaQuery.withoutSummaryClass(): VespaQuery = copy(params = params - "presentation.summary")

    /**
     * The tags projection via the same sliced visit as [visitIds], fieldSet
     * `event:tags`: each match contributes ONLY its stored tag JSON — content,
     * sig, and the search columns never cross the wire.
     */
    override suspend fun visitTags(
        query: EventQuery,
        onPage: suspend (List<List<List<String>>>) -> Boolean,
    ) {
        val selection = EventSelection.build(query) ?: return super.visitTags(query, onPage)
        visits.pages(selection, "$EVENT_DOCTYPE:tags") { documents ->
            val page =
                documents.mapNotNull { d ->
                    d.fields?.tags?.let { raw ->
                        Json.parseToJsonElement(raw).jsonArray.map { tag -> tag.jsonArray.map { it.jsonPrimitive.content } }
                    }
                }
            page.isEmpty() || onPage(page)
        }
    }

    /** One page of FULL docs through the visit — the reindex primitive. See [VespaVisits.docsPage]. */
    override suspend fun visitDocsPage(
        query: EventQuery,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage {
        val selection = EventSelection.build(query) ?: return super.visitDocsPage(query, resumeFrom, maxDocs)
        return visits.docsPage(selection, resumeFrom, maxDocs)
    }

    /**
     * Complete author scan via the visit, projecting only `pubkey`.
     * [countByAuthor]'s grouping is complete too, but it materializes every
     * group in one response; this streams, which is what the corpus-wide
     * guard-owner Bloom preload needs — a missed author would be a false
     * negative. A GATED query has no selection ([EventSelection.build]) and so
     * takes the grouping, which is raw like every aggregation here: no caller
     * lenses an author scan, and its answer is the same set either way.
     */
    override suspend fun scanAuthors(query: EventQuery): Set<String> {
        val selection = EventSelection.build(query) ?: return super.scanAuthors(query)
        val authors = HashSet<String>()
        visits.pages(selection, "$EVENT_DOCTYPE:pubkey") { documents ->
            documents.forEach { d -> d.fields?.pubkey?.let { authors += it } }
            true
        }
        return authors
    }

    /**
     * Every stored event's author, page by page, from a visit projecting only `pubkey`: the corpus
     * as the author shards' buckets see it (`bucketReport`). Read-only, and a full walk — on a
     * production corpus, hours of background visiting, so an operator's tool and never a serving
     * path. A false return from [onPage] stops the walk.
     */
    suspend fun visitAuthors(onPage: suspend (List<String>) -> Boolean) {
        visits.pages(EVENT_DOCTYPE, "$EVENT_DOCTYPE:pubkey") { documents -> onPage(documents.mapNotNull { it.fields?.pubkey }) }
    }

    // ---- counts and groupings -----------------------------------------------

    /**
     * How many documents [query] would SERVE — the match set for a plain filter,
     * and the GATED page for a ranked one, which is smaller whenever the
     * observer's trust floor deletes hits.
     *
     * Two engine shapes, because one number has two exact answers and the cheap
     * one is not always available:
     *
     *  - **Unranked** ([EventYql.countProfileOf] null): the grouping count over
     *    the match set. Exact, and no rank phase runs at all.
     *  - **Ranked**: the query's own profile with ZERO hits, reading the
     *    response's `totalCount` — which the profile's drop-limit has already
     *    subtracted from. The grouping cannot answer this shape: it counts the
     *    UNGATED match set and would over-report every trust-lensed count.
     *
     * The ranked shape used to be answered by materializing the page and taking
     * its size (`rawSearch(q).size` in NostrSemanticsStore.count). It was exact
     * for the same reason this is — the served page IS the gated set — but it
     * paid a full document summary, over the wire and through the JSON decoder,
     * per counted event. MEASURED on the production relay (2026-09-01): a COUNT
     * for "bitcoin" under the relay's injected `limit: 100000` took 76.0s
     * against 4.9s for the same search, and "nostr" 84.7s against 19.2s — the
     * excess IDENTICAL on both terms (~0.7 ms x 100,000 documents) although
     * nostr's match set is three times bitcoin's, because what the extra time
     * bought was documents, not matching. Locally, 39 ms against 4,559 ms.
     *
     * The limit is dropped before building: a positive limit bounds HITS, never
     * a count (the contract [EventYql.grouping] states and
     * [InMemoryEventIndex.count] mirrors), and here it would also decide which
     * profile serves the query — a `sort:recent` count would land on the
     * match-phase variant whose `totalCount` is capped.
     */
    override suspend fun count(query: EventQuery): Int {
        // The "matches nothing" sentinel, checked BEFORE the limit is dropped
        // below — dropping it would turn the sentinel into a real query.
        if ((query.limit ?: 1) <= 0) return 0
        return fallbacks.withNearFallback(query) { qn ->
            // The profile net too: a count is now a ranked query on the paths
            // where the gate applies, so a serving schema that predates the
            // gated profiles must demote it the same way a recall does.
            fallbacks.withProfileFallback(qn.copy(limit = null)) { q ->
                val ranked = EventYql.countProfileOf(q)
                if (ranked == null) {
                    val root = EventYql.buildCount(q)?.let { queryRoot(it, hits = 0) }
                    root?.let { GroupingResults.firstCount(it) } ?: 0
                } else {
                    val vq = EventYql.build(q.copy(ranking = ranked)) ?: return@withProfileFallback 0
                    // ONE hit, never zero: with `hits=0` Vespa answered without
                    // running first-phase ranking at all, so `rank-score-drop-limit`
                    // never fired and `totalCount` came back as the UNGATED match
                    // count — measured on Vespa 8.731 against a 44M-doc relay
                    // corpus (2026-09-26): an observer-gated kind-1 week read
                    // 107,878 at hits=0 and 54,077 at hits=1, the latter equal to
                    // the page the same query serves; the same with a search term
                    // (3,714 vs 2,676). One hit forces the ranking pass the gate
                    // lives in. That one hit is filled from the attribute-only `idtime`
                    // summary, never the document store: fill is the only phase a summary
                    // class reaches, so matching, the gate and `totalCount` are the same,
                    // and a gated count no longer pays a cold document read for a hit it
                    // throws away (perf audit #14).
                    rankedCount(vq)
                }
            }
        }
    }

    /** A ranked count's `totalCount` at one hit, the hit from `idtime`; asked whole on a schema without it, and from then on. */
    private suspend fun rankedCount(vq: VespaQuery): Int {
        if (fallbacks.idTimeSummaryAvailable) {
            try {
                return searchRoot(EventYql.idTimeOnly(vq), hits = 1).fields.totalCount
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.isMissingIdTimeSummary(e)) throw e
                fallbacks.markIdTimeSummaryMissing()
            }
        }
        return searchRoot(vq, hits = 1).fields.totalCount
    }

    /**
     * [EventIndex.distinctTagIndexValues] against the engine: ONE grouping over
     * `tag_index`, then the `"<letter>:"` prefix stripped off each group.
     *
     * The query container holds every group while it answers, so how many there are is what this
     * costs: 1.2 million killed a 1.5 GB one, and 50 relay lists of 20,000 tags make a million.
     * The grouping keeps the asked-for letter alone, and an answer past [MAX_DISTINCT_VALUES] is
     * null, "this index cannot": the caller then walks the tags, slower and a page at a time. A
     * cut answer is never returned, since a set that is short says nothing of what it lacks.
     */
    override suspend fun distinctTagIndexValues(
        query: EventQuery,
        tagName: String,
    ): Set<String>? {
        val letter = tagName.singleOrNull()?.takeIf { it in 'a'..'z' || it in 'A'..'Z' } ?: return null
        val vq = EventYql.buildDistinctTagValues(query, letter, MAX_DISTINCT_VALUES + 1) ?: return emptySet()
        val root = queryRoot(vq, hits = 0) ?: return emptySet()
        val groups = GroupingResults.groupCounts(root).keys
        // Under author sharding each cluster stops at the cap alone, so a list that reached it
        // anywhere has more than the cap merged, and one that did not lost nothing.
        if (groups.size > MAX_DISTINCT_VALUES) return null
        val prefix = "$tagName:"
        return groups
            .asSequence()
            .filter { it.startsWith(prefix) }
            .map { it.removePrefix(prefix) }
            .filter { it.isNotEmpty() }
            .toSet()
    }

    /**
     * `all(group(pubkey) each(output(count())))` — one leaf group per distinct
     * author, each carrying its doc count. So the author set AND the per-author
     * counts cost exactly one query.
     */
    override suspend fun countByAuthor(query: EventQuery): Map<String, Int> =
        fallbacks.withNearFallback(query) { q ->
            val root = EventYql.buildDistinctAuthors(q)?.let { queryRoot(it, hits = 0) } ?: return@withNearFallback emptyMap()
            GroupingResults.groupCounts(root)
        }

    /**
     * A CALLER'S grouping [pipeline] over [query]'s match set
     * ([EventYql.buildGrouping]), answered with Vespa's `root` node as it came:
     * the statistics a dashboard reads, whose chart shapes are the caller's.
     *
     * Deliberately NOT a port member: Vespa's grouping language is this
     * binding's, and the in-memory reference could only refuse it. The
     * transport is every other grouping's — the query endpoint rotation, the
     * engine-level ledger, and [queryRoot]'s coverage check, which throws on a
     * degraded answer rather than hand back a partial statistic that reads as a
     * whole one. A query that provably matches nothing answers an empty root
     * without a round trip.
     *
     * Under author sharding a pipeline with a group LIMIT (`max(10)`, as opposed to the
     * `max(created_at)` aggregator) is refused: each content cluster applies the limit before
     * answering, so the merged root ([GroupingResults.mergeRoots]) would hold up to K times the
     * groups or hits asked for, and could miss one that is n+1st in every cluster. Refusing is
     * honest where a trimmed answer would only look right. Inside an `each(…)` under
     * `group(pubkey)` the limit stands: those groups all come from one cluster. So is a count of distinct values of a
     * field other than the author's, except in the one shape statistics use,
     * `all(group(F) output(count()))`, which is answered exactly from the merged groups instead
     * ([ShardedGrouping]).
     */
    suspend fun group(
        query: EventQuery,
        pipeline: String,
        source: String = EventYql.EVENT_SOURCE,
    ): JsonObject {
        if (!authorClusters.sharded) {
            val vq = EventYql.buildGrouping(query, pipeline, source) ?: return EMPTY_GROUPING_ROOT
            return queryRoot(vq, hits = 0) ?: error("vespa answered a grouping with no root")
        }
        return when (val plan = ShardedGrouping.plan(pipeline)) {
            ShardedGrouping.Plan.AsIs -> {
                val vq = EventYql.buildGrouping(query, pipeline, source) ?: return EMPTY_GROUPING_ROOT
                queryRoot(vq, hits = 0) ?: error("vespa answered a grouping with no root")
            }

            is ShardedGrouping.Plan.Distinct -> {
                val vq = EventYql.buildGrouping(query, plan.pipeline, source) ?: return EMPTY_GROUPING_ROOT
                ShardedGrouping.exactDistinct(queryRoot(vq, hits = 0) ?: error("vespa answered a grouping with no root"))
            }

            is ShardedGrouping.Plan.Refused -> {
                throw IllegalArgumentException(plan.reason)
            }
        }
    }

    /**
     * [EventIndex.newestVersions] as one attribute-only grouping per
     * [VERSION_AUTHOR_CHUNK] authors ([EventYql.buildNewestVersions]): no
     * document is read and no hit is materialized, where the read it replaces
     * (vespa-relay's ingest probe) pulled every stored version of every author
     * as a full document with no limit. Coverage-checked like every grouping
     * ([queryRoot]): a partial answer would claim "nothing to beat" for an
     * author whose version sat on the missing node.
     */
    override suspend fun newestVersions(
        kind: Int,
        authors: List<String>,
    ): Map<String, DocRef> {
        requirePlainReplaceable(kind)
        val out = HashMap<String, DocRef>()
        for (chunk in authors.distinct().chunked(VERSION_AUTHOR_CHUNK)) {
            val vq = EventYql.buildNewestVersions(kind, chunk) ?: continue
            queryRoot(vq, hits = 0)?.let { out.putAll(GroupingResults.newestPerAuthor(it)) }
        }
        return out
    }

    /**
     * [EventIndex.versionCensus] as one attribute-only grouping per
     * [VERSION_AUTHOR_CHUNK] authors ([EventYql.buildVersionCensus]): the
     * [newestVersions] grouping with each author's count beside it.
     * Coverage-checked like every grouping ([queryRoot]).
     */
    override suspend fun versionCensus(
        kind: Int,
        authors: List<String>,
    ): Map<String, VersionCensus> {
        requirePlainReplaceable(kind)
        val out = HashMap<String, VersionCensus>()
        for (chunk in authors.distinct().chunked(VERSION_AUTHOR_CHUNK)) {
            val vq = EventYql.buildVersionCensus(kind, chunk) ?: continue
            queryRoot(vq, hits = 0)?.let { out.putAll(GroupingResults.versionCensus(it)) }
        }
        return out
    }

    /** How many stored documents have no id words yet ([IdWordsBackfill]); refused on a schema that derives none. */
    suspend fun missingIdWords(): Long {
        val root =
            try {
                queryRoot(EventYql.buildWithoutIdWords(), hits = 0)
            } catch (e: IllegalArgumentException) {
                if (e.message?.contains(SchemaFallbacks.missingFieldPhrase(IdWords.FIELDS[0])) != true) throw e
                throw IllegalStateException("the serving schema has no id words: deploy it with ${IdForm.ENV}=both first (docs/upgrading.md)", e)
            }
        return (GroupingResults.firstCount(root ?: error("vespa answered a count with no root")) ?: 0).toLong()
    }

    /**
     * Writes the id words of every document stored before the schema derived them ([IdWordsBackfill]):
     * the step between deploying `VESPA_ID_FORM=both` and `=longs`. Returns how many still have none;
     * 0 is what the deploy guard asks for. Safe beside live writes and on more than one process, and
     * run again it only writes what is left.
     */
    suspend fun backfillIdWords(progress: IdWordsProgress = IdWordsProgress()): Long =
        IdWordsBackfill(
            pages = { each ->
                visits.pages("true", "$EVENT_DOCTYPE:id") { docs -> each(docs.mapNotNull { d -> d.fields?.id?.let { IdWordsBackfill.IdAt(d.id, it) } }) }
            },
            written = { ids ->
                ids
                    .chunked(ID_WORDS_CHUNK)
                    .flatMap { chunk -> EventYql.buildWithIdWords(chunk)?.let { searchRoot(it, hits = chunk.size).children }.orEmpty() }
                    .mapNotNullTo(HashSet()) { it.fields?.id }
            },
            assign = { docs ->
                // The words take memory: held while the engine is short of it, as every other write is.
                gate?.awaitWrites(heavy = true)
                feed
                    .sendAll(docs) { d ->
                        feed.client.update(DocumentId.of(d.docId), """{"fields":{"id":{"assign":"${d.id}"}}}""", feedParams().testAndSetCondition("event.id == \"${d.id}\""))
                    }.forEach { op -> val _ = op.await() }
            },
            missing = ::missingIdWords,
            without = {
                searchRoot(EventYql.buildIdsWithoutWords(), hits = IdWordsBackfill.FEW)
                    .children
                    .mapNotNull { hit -> hit.fields?.let { f -> f.documentid?.let { IdWordsBackfill.IdAt(it, f.id) } } }
            },
        ).run(progress)

    /**
     * [EventIndex.scoreLinks] in three reads, two of them concurrent:
     *
     *  1. PEOPLE ([EventYql.buildLinkPeople]): one grouping, key -> author ->
     *     kind, every kind but zap receipts, gated and trust-summed by the
     *     [EventYql.RANK_LINK_TRUST] profile when [linkers] carries a lens.
     *  2. ZAPS ([EventYql.buildLinkZaps]), beside it: the receipts themselves on
     *     the attribute-only `idtimetag` summary, signer-gated by the same profile.
     *     Their zapper (`P`) is another element of the `tag_index` array the key
     *     lives in, which the grouping cannot reach (see the builder); a document
     *     read has both.
     *  3. ZAPPER TRUST ([EventYql.buildTrustCells]), after 2: the named zappers'
     *     rank cells, one reputation query. A zapper below the floor is dropped
     *     like any other person.
     *
     * Unlensed, nothing ranks: every person is fully trusted (1.0) and nothing is
     * gated, as the in-memory reference answers.
     */
    override suspend fun scoreLinks(
        targets: List<LinkTarget>,
        linkers: EventQuery,
        weights: LinkWeights,
    ): Map<String, LinkScore> =
        coroutineScope {
            val narrowed = weights.narrow(linkers)
            if ((narrowed.limit ?: 1) <= 0 || targets.isEmpty()) return@coroutineScope emptyMap()
            val byKey = HashMap<String, MutableList<LinkTarget>>()
            targets.forEach { t -> t.keys.forEach { byKey.getOrPut(it) { ArrayList() }.add(t) } }
            val lensed = EventYql.isLensed(narrowed)
            val floor = narrowed.minRank ?: 0.0

            val peopleRead = async { EventYql.buildLinkPeople(byKey.keys, narrowed)?.let { queryRoot(it, hits = 0) } }
            val zapRead = async { EventYql.buildLinkZaps(byKey.keys, narrowed)?.let { queryRoot(it, hits = ZAP_RECEIPTS_PER_READ) } }

            // target id -> person -> (trust, kind -> count)
            val people = HashMap<String, HashMap<String, Pair<Double, HashMap<Int, Int>>>>()

            fun add(
                target: String,
                person: String,
                trust: Double,
                kind: Int,
                n: Int,
                merge: (Int, Int) -> Int = Int::plus,
            ) {
                val (_, byKind) = people.getOrPut(target) { HashMap() }.getOrPut(person) { trust to HashMap() }
                byKind.merge(kind, n, merge)
            }
            peopleRead.await()?.let { root ->
                for ((key, persons) in GroupingResults.keyPersonKinds(root)) {
                    for ((person, byKind) in persons) {
                        // One author, one cell: every kind group carries the same per-link
                        // relevance, so any group's sum / count is the person's trust.
                        val (n, sum) = byKind.values.first()
                        val trust = if (lensed) (sum ?: 0.0) / n / LinkScore.TRUST_SCALE else 1.0
                        // MAX across a hit's keys, never the sum: a like on an addressable
                        // names it by `e` AND by `a` (NIP-25), and the grouping puts that one
                        // document in both key groups. Per key, a (person, kind) group is one
                        // count; across keys the max is exact whenever a person linked through
                        // one key — the common case — and a lower bound, never a double count,
                        // when they linked twice through different ones.
                        for (t in byKey[key].orEmpty()) byKind.forEach { (kind, c) -> add(t.id, person, trust, kind, c.first) { a, b -> maxOf(a, b) } }
                    }
                }
            }

            val unattributed = HashMap<String, MutableList<Linker>>()
            val zaps = ArrayList<Triple<String, String, Double>>() // target, zapper, signer trust
            zapRead.await()?.let { root ->
                for (hit in root["children"]?.jsonArray.orEmpty()) {
                    val h = hit.jsonObject
                    val tags =
                        h["fields"]
                            ?.jsonObject
                            ?.get("tag_index")
                            ?.jsonArray
                            ?.map { it.jsonPrimitive.content }
                            .orEmpty()
                    val signer = if (lensed) ((h["relevance"] as? JsonPrimitive)?.content?.toDoubleOrNull() ?: 0.0) / LinkScore.TRUST_SCALE else 1.0
                    val zapper = tags.firstOrNull { it.startsWith("P:") }?.substring(2)?.lowercase()
                    // Per receipt: one link to each hit it names, however many of its keys.
                    for (t in tags.flatMap { byKey[it].orEmpty() }.distinctBy { it.id }) {
                        if (zapper == null) {
                            unattributed.getOrPut(t.id) { ArrayList() }.add(Linker(signer, mapOf(LinkWeights.ZAP_RECEIPT_KIND to 1)))
                        } else {
                            zaps += Triple(t.id, zapper, signer)
                        }
                    }
                }
            }
            if (zaps.isNotEmpty()) {
                val zapperTrust: Map<String, Double> =
                    if (!lensed) {
                        emptyMap()
                    } else {
                        val cells = EventYql.buildTrustCells(zaps.map { it.second }, narrowed.rankKey ?: "")?.let { queryRoot(it.copy(acceptsPartial = narrowed.acceptsPartial), hits = zaps.size) }
                        cells
                            ?.get("children")
                            ?.jsonArray
                            .orEmpty()
                            .mapNotNull { hit ->
                                val h = hit.jsonObject
                                val pubkey =
                                    h["fields"]
                                        ?.jsonObject
                                        ?.get("pubkey")
                                        ?.jsonPrimitive
                                        ?.content
                                        ?.lowercase() ?: return@mapNotNull null
                                val cell = (h["relevance"] as? JsonPrimitive)?.content?.toDoubleOrNull() ?: return@mapNotNull null
                                pubkey to cell
                            }.toMap()
                    }
                for ((target, zapper, _) in zaps) {
                    if (!lensed) {
                        add(target, zapper, 1.0, LinkWeights.ZAP_RECEIPT_KIND, 1)
                        continue
                    }
                    // The zapper is gated like any author: no cell, or one below the floor, and the zap is not theirs to count.
                    val cell = zapperTrust[zapper] ?: continue
                    if (cell < floor) continue
                    add(target, zapper, cell / LinkScore.TRUST_SCALE, LinkWeights.ZAP_RECEIPT_KIND, 1)
                }
            }
            targets
                .associate { t ->
                    t.id to weights.score(t, people[t.id].orEmpty().mapValues { (_, p) -> Linker(p.first, p.second) }, unattributed[t.id].orEmpty())
                }.filterValues { it.people > 0 }
        }

    // ---- transport funnels --------------------------------------------------

    /**
     * POST [vq] to `/search/` and return the response. POSTs because a filter
     * with hundreds of ids or authors builds YQL far past any sane URL length.
     */
    private suspend fun queryBody(
        asked: VespaQuery,
        hits: Int,
        /** Match a list of ids in pairs of words ([IdWords.onWordPairs]): for an answer whose ids nobody can check. */
        exactIds: Boolean = false,
    ): VespaHttp.HttpResp {
        val built = asked.withDeadline(currentCoroutineContext()[EngineDeadline])
        // Ids are matched by their words (IdWords); a schema matching them as strings refuses that by name.
        if (!IdWords.mayName(built)) return queryBodyOnClass(built, hits)
        val ways = fallbacks.idMatches()
        ways.forEachIndexed { i, way ->
            val vq =
                when (way) {
                    SchemaFallbacks.IdMatch.WORDS -> if (exactIds) IdWords.onWordPairs(built) else IdWords.onWords(built)
                    SchemaFallbacks.IdMatch.STRING -> IdWords.onString(built)
                    SchemaFallbacks.IdMatch.BUILT -> built
                } ?: return queryBodyOnClass(built, hits)
            val askedAt = fallbacks.idMatchClock()
            try {
                return queryBodyOnClass(vq, hits).also { fallbacks.markIdMatch(way, i, askedAt) }
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.refusesIdMatch(e, way)) throw e
                IngestStats.timed(ID_WORDS_REFUSED_STAGE) { }
            }
        }
        error("no schema refuses ids asked as built")
    }

    /** [queryBody]'s read on its summary class ([EventYql.onHeaderSummary], [EventYql.onSummaryClass]), and as built on a schema without the class. */
    private suspend fun queryBodyOnClass(
        built: VespaQuery,
        hits: Int,
    ): VespaHttp.HttpResp {
        val headers = if (built.headersOnly && fallbacks.headerSummaryAvailable) EventYql.onHeaderSummary(built) else built
        if (headers !== built) {
            try {
                return queryBodyAsIs(headers, hits)
            } catch (e: IllegalArgumentException) {
                if (!fallbacks.isMissingHeaderSummary(e)) throw e
                fallbacks.markHeaderSummaryMissing()
            }
        }
        val vq = EventYql.onSummaryClass(built, fallbacks.eventSummaryAvailable)
        if (vq === built || vq.params["presentation.summary"] != EventYql.SUMMARY_EVENT) return queryBodyAsIs(vq, hits)
        return try {
            queryBodyAsIs(vq, hits)
        } catch (e: IllegalArgumentException) {
            if (!fallbacks.isMissingEventSummary(e)) throw e
            fallbacks.markEventSummaryMissing()
            queryBodyAsIs(built, hits)
        }
    }

    /**
     * [queryBody]'s request, for [vq] exactly as given: in its JSON `select` form when it has one
     * ([VespaQuery.select]) and the engine takes it, else as YQL. An engine that refuses `select`
     * (400: one predating `select.fields`, Vespa 8.680.18) is asked the same query as YQL at once;
     * if that answers, `select` is parked ([SchemaFallbacks.selectAvailable]), booked once a park. A YQL that
     * fails too is that failure, exactly as it was before `select` existed, so every fallback
     * keyed on an engine's error message still sees its message.
     */
    private suspend fun queryBodyAsIs(
        vq: VespaQuery,
        hits: Int,
    ): VespaHttp.HttpResp {
        // The where is rendered here, last, so a read that goes as YQL never pays for it.
        val form = vq.select?.takeIf { selectQueries && fallbacks.selectAvailable && it.where != null }
        // Author sharding: the clusters this read may touch ([requestBody]), checked against the
        // deployment before the first read that relies on them. Null on one cluster.
        val scoped = authorClusters.clustersFor(vq.authorFilter)
        // A strict read over some clusters may be whole while another cluster's node is down.
        gate?.admitRead(whole = !vq.acceptsPartial && scoped == null)
        if (scoped != null) authorClusters.verify()
        if (form != null) {
            // Only on one content cluster: the chain inherits `content`'s, so it reads that cluster alone.
            val lean = leanChain && scoped == null && authorClusters.all.size == 1 && fallbacks.leanChainAvailable
            var resp = http.post(searchUrl(), requestBody(vq, hits, form, scoped, lean))
            if (lean && resp.statusCode() == 400 && resp.body().contains(SchemaFallbacks.NO_SEARCH_CHAIN)) {
                if (fallbacks.markLeanChainRefused()) IngestStats.timed(LEAN_CHAIN_REFUSED_STAGE) { }
                resp = http.post(searchUrl(), requestBody(vq, hits, form, scoped, false))
            }
            if (resp.statusCode() != 400) {
                require(resp.statusCode() < 400) { "vespa search ${resp.statusCode()}: ${resp.body().take(300)}" }
                return resp
            }
            val viaYql = http.post(searchUrl(), requestBody(vq, hits, null, scoped))
            if (viaYql.statusCode() < 400 && fallbacks.markSelectRefused()) IngestStats.timed(SELECT_REFUSED_STAGE) { }
            require(viaYql.statusCode() < 400) { "vespa search ${viaYql.statusCode()}: ${viaYql.body().take(300)}" }
            return viaYql
        }
        val resp = http.post(searchUrl(), requestBody(vq, hits, null, scoped))
        require(resp.statusCode() < 400) { "vespa search ${resp.statusCode()}: ${resp.body().take(300)}" }
        return resp
    }

    /**
     * One `/search/` request body for [vq]: the [form] when given, else its YQL; sent only to [scoped] clusters when named,
     * and a [form] through the [lean] chain when asked.
     */
    private fun requestBody(
        vq: VespaQuery,
        hits: Int,
        form: SelectForm?,
        scoped: List<String>?,
        lean: Boolean = false,
    ): RequestBody {
        // Written into the socket as it is sent: an id or author recall's yql runs to hundreds of
        // kilobytes, and as a buffer, its string and its bytes it was three copies of that.
        // Repeatable, as VespaHttp's retries need.
        val timing = ledger != null
        // Author sharding: a query every match of which is by a known set of authors is sent only
        // to the clusters those authors live in, and with a move in flight every query names the
        // serving clusters, so the pending one is never read. As YQL, `from sources …` names the
        // clusters and `model.restrict` keeps the schema, since a cluster also holds `reputation`
        // (measured: without it the query reads both types). As `select`, which has no `from`,
        // `model.sources` names them beside the `model.restrict` it always sends.
        val rewritten = if (form == null) scoped?.let { scopedYql(vq.yql, it) } else null
        val yql = rewritten?.first ?: vq.yql
        return object : RequestBody() {
            override fun contentType() = JSON_MEDIA

            override fun writeTo(sink: BufferedSink) {
                if (form == null) {
                    sink.writeUtf8("{\"yql\":").writeJsonString(yql)
                    if (rewritten != null) sink.writeUtf8(",\"model.restrict\":").writeJsonString(rewritten.second)
                    sink.writeUtf8(",\"hits\":").writeJsonString(hits.toString())
                } else {
                    // `from event` is model.restrict, `order by` is sorting, and YQL's `limit`
                    // (which wins over the hits parameter there) is the hits sent here.
                    sink.writeUtf8("{\"select\":{\"where\":").writeUtf8(checkNotNull(form.where))
                    form.fields?.let { fields ->
                        sink.writeUtf8(",\"fields\":[")
                        fields.forEachIndexed { i, f -> (if (i > 0) sink.writeByte(','.code) else sink).writeJsonString(f) }
                        sink.writeByte(']'.code)
                    }
                    sink.writeUtf8("},\"model.restrict\":\"event\"")
                    if (scoped != null) sink.writeUtf8(",\"model.sources\":").writeJsonString(scoped.joinToString(","))
                    if (lean) sink.writeUtf8(",\"searchChain\":").writeJsonString(VespaApp.LEAN_CHAIN)
                    if (form.newestFirst) sink.writeUtf8(",\"sorting\":\"-created_at\"")
                    sink.writeUtf8(",\"hits\":").writeJsonString((form.limit ?: hits).toString())
                }
                if (hits > 0) sink.writeUtf8(WHOLE_TOP_K)
                sink.writeUtf8(",\"ranking\":").writeJsonString(vq.ranking)
                // Vespa's own split of the time it spent. Asked for only when
                // somebody is listening, so a store with no ledger sends the
                // byte-identical request it always did.
                if (timing) sink.writeUtf8(",\"presentation.timing\":\"true\"")
                vq.params.forEach { (k, v) ->
                    sink
                        .writeByte(','.code)
                        .writeJsonString(k)
                        .writeByte(':'.code)
                        .writeJsonString(v)
                }
                sink.writeByte('}'.code)
            }
        }
        // A busy engine sheds load transiently (504 under heavy concurrent
        // summary fills); one failed page must not kill a multi-hour sync, so
        // 5xx gets brief retries inside VespaHttp.
    }

    /**
     * [searchRootOnce], and, under author sharding or while a store is moved to address keys, with a document met twice served once
     * ([distinctHits]). Vespa applies `hits` before the client can see the repeats, so a page that
     * came back FULL but shrank when deduplicated is asked again for more, until it holds [hits]
     * distinct documents or the engine runs out: a reader that stops on a short page would
     * otherwise stop early. Repeats exist only while a bucket move's old owner still holds copies
     * ([BucketMove]), or an event is on its way to its address ([moveToAddresses]); outside those, no page shrinks and nothing is asked twice.
     */
    private suspend fun searchRoot(
        vq: VespaQuery,
        hits: Int,
        /** Whether [hits] is [unboundedHits] standing for NO limit, not a caller's own: see [searchSized]. */
        limitless: Boolean = false,
        /** Whether [hits] was already sized by bytes ([inSizedChunks]): sent as asked. */
        sized: Boolean = false,
    ): SearchRoot {
        keying.refresh(strict = false)
        // Asked before and after: the stage may start while this read runs.
        val repeats = authorClusters.sharded || keying.dual
        val first = if (sized) searchSized(vq, hits, limitless) else searchInBytes(vq, hits, limitless)
        if (!repeats && !keying.dual) return first
        // Never past what the engine serves one request: an operator capping maxHits caps
        // [unboundedHits] with it, and a refetch over it would turn a short page into a 400.
        val ceiling = maxOf(hits, unboundedHits)
        var asked = hits
        var root = first
        repeat(MAX_REPEAT_REFETCHES) {
            val kept = distinctHits(root)
            if (kept.children.size >= hits || root.children.size < asked || asked >= ceiling) return kept.trimmedTo(hits)
            asked = minOf(asked.toLong() * 2, ceiling.toLong()).toInt()
            // The page size is the yql's own `limit` where it has one, which wins over `hits`:
            // raising `hits` alone answers the same page again (the first cut did).
            // A `select` read's page size is its form's limit, sent as `hits`: raised with it.
            root = if (sized) searchSized(pagedAt(vq, asked), asked) else searchInBytes(pagedAt(vq, asked), asked, limitless = false)
        }
        return distinctHits(root).trimmedTo(hits)
    }

    /**
     * [searchSized], for an answer no larger than the query container can build. EVERY document
     * read of this client comes through here, whoever asks: a REQ, a ranked search, a guard read
     * under a lock, the pass over every provider list.
     *
     * A read whose documents fit one answer ([DocumentBytes.fit]) is that one query, as before. A
     * larger one is asked for its hits as ids first, with the relevance and the match features the
     * ranking gave them, and its documents are then read by id in sized chunks: the same hits in
     * the same order, for one more round trip. A limit-less read does not know which it is, so it
     * asks for what fits and is done if that was everything, which a guard read nearly always is.
     *
     * A schema without the `idtime` summary has no way to ask for ids alone, and reads as before.
     */
    private suspend fun searchInBytes(
        vq: VespaQuery,
        hits: Int,
        limitless: Boolean,
    ): SearchRoot {
        val key = sizedKeyOf(vq)
        if (key == null || !fallbacks.idTimeSummaryAvailable) return searchSized(vq, hits, limitless)
        val most = if (EventYql.largeSummaryOf(vq) == TAG_INDEX_SUMMARY) MAX_TAG_HITS else HYDRATE_CHUNK
        val fit = documentBytes.fit(key, most)
        val matches = currentCoroutineContext()[DirectRead]?.matches ?: hits
        if (minOf(hits, matches) <= fit) return searchSized(vq, hits, limitless)
        if (limitless) {
            // What fits, and then all that was counted, if what the first answer showed of the
            // documents' size says that fits too.
            var ask = minOf(fit, firstAskHits)
            for (first in listOf(true, false)) {
                val root = searchRootOnce(pagedAt(vq, ask), ask, servedWhole = false)
                val counted = root.fields.totalCount
                if (counted <= root.children.size) {
                    if (vq.complete) root.requireEverything()
                    return root
                }
                val whole = counted + counted.toLong() / SIZED_HEADROOM_DIVISOR + 1
                if (!first || whole > minOf(documentBytes.fit(key, most), hits)) break
                ask = whole.toInt()
            }
        }
        IngestStats.tick(SPLIT_STAGE)
        repeat(WHOLE_READ_TRIES) {
            val ids =
                try {
                    searchSized(EventYql.idTimeOnly(vq), hits, limitless)
                } catch (e: IllegalArgumentException) {
                    if (!fallbacks.isMissingIdTimeSummary(e)) throw e
                    fallbacks.markIdTimeSummaryMissing()
                    return searchSized(vq, hits, limitless)
                }
            val wanted = ids.children.mapNotNullTo(LinkedHashSet()) { hit -> hit.fields?.id?.takeIf { it.isNotEmpty() } }.toList()
            val full = HashMap<String, VespaSummary>(wanted.size * 2)
            inSizedChunks(wanted, key, read = { largeHits(vq, it) }) { chunk -> for (hit in chunk) full[hit.id] = hit }
            // One gone since the ids were read no longer matches: left out, except of a read that
            // must see everything, which asks again.
            if (!vq.complete || full.size == wanted.size) {
                return SearchRoot(
                    ids.children.mapNotNull { hit -> full[hit.fields?.id]?.let { SearchHit(it.rankedAs(hit.fields?.matchfeatures), hit.relevance) } },
                    ids.coverage,
                    ids.fields,
                    ids.errors,
                )
            }
        }
        throw MatchSetMoved("a read that must see everything lost documents between their ids and their read, $WHOLE_READ_TRIES times; refused rather than derived from")
    }

    /** The hits [ids] name, off the same large summary [vq] reads. */
    private suspend fun largeHits(
        vq: VespaQuery,
        ids: List<String>,
    ): List<VespaSummary> {
        val summary = EventYql.largeSummaryOf(vq)
        if (summary != TAG_INDEX_SUMMARY) return hydrateChunk(ids, vq.acceptsPartial, headersOnly = summary == HEADER_SUMMARY, vq.sizeKey)
        val asked = EventYql.buildIdTime(EventQuery(ids = ids, limit = ids.size, acceptsPartial = vq.acceptsPartial), withDTag = true) ?: return emptyList()
        val root = searchRoot(asked.copy(sizeKey = vq.sizeKey), hits = ids.size, sized = true)
        if (root.children.size < ids.size) root.coverage.requireComplete(allowMatchPhase = false, acceptsPartial = vq.acceptsPartial)
        return root.children.mapNotNull { hit -> hit.fields?.takeIf { it.id.isNotEmpty() } }
    }

    /** One search answer, counted against [documentBytes] while it is read, and its size learned, where its hits can be large. */
    private suspend fun searchAnswer(
        vq: VespaQuery,
        hits: Int,
        exactIds: Boolean,
    ): SearchEnvelope {
        val key = sizedKeyOf(vq) ?: return queryBody(vq, hits, exactIds).let { if (vq.idRefs) it.decodeIds() else it.decodeSearch() }
        val resp = documentBytes.inFlight(key, minOf(hits, currentCoroutineContext()[DirectRead]?.matches ?: hits)) { queryBody(vq, hits, exactIds) }
        val bytes = resp.size
        return resp.decodeSearch().also { documentBytes.learn(key, it.root.children.size, bytes) }
    }

    /**
     * [vq] with its page size set to [n] wherever it carries one: the yql's own `limit`, which
     * wins over `hits` (raising `hits` alone answers the same page again), and a `select` read's
     * form limit, which is sent AS `hits`. A query with neither is [vq] itself: `hits` is its page.
     */
    private fun pagedAt(
        vq: VespaQuery,
        n: Int,
    ): VespaQuery {
        val limited = withYqlLimit(vq.yql, n)?.let { vq.copy(yql = it) } ?: vq
        return limited.select?.let { limited.copy(select = it.withLimit(n)) } ?: limited
    }

    /**
     * [searchRootOnce], never ASKING for more hits than the engine has counted. A query with no
     * limit asks for "everything" ([unboundedHits], Int.MAX_VALUE by default), which one content
     * node takes for free: its hit collector sizes from what matches. Dispatch over MORE than one
     * content node does not. Vespa's `InterleavedSearchInvoker` (8.763) allocates by what was
     * REQUESTED: `new ArrayList<>(query.getHits())` for every node's answer and
     * `new ArrayList<>(offset + hits)` for the merge, so `hits=2147483647` throws "Requested
     * array size exceeds VM limit", and the container exits under `-XX:+ExitOnOutOfMemoryError`.
     * Reproduced on a two-node cluster 2026-12-09 (8.763.13 and 8.797.12) by any limit-less
     * read; first seen 2026-08-17, a crash loop re-triggered by whichever fetch-all caller
     * retried first.
     *
     * So a request for at most [directHitsMax] hits (a caller's own limit, a walk's page, an
     * operator's capped [unboundedHits]) is sent as asked: its cost is the caller's, and bounded.
     * One past it is first sent at [firstAskHits]. An answer that came back short of that, or
     * whose `totalCount` it already holds, IS the whole answer: one query, as before, for the
     * guard reads of the write path that match a handful. Otherwise it is asked again at the
     * count, with headroom for writes landing in between, never past [hits]; each re-ask is
     * sized from the newest count, at most [MAX_SIZED_REASKS] times. What the engine allocates
     * is then the size of the answer, which a read of everything pays to hold anyway.
     *
     * A `complete` read (a write decision's guard) is held to [SearchRoot.requireEverything] on
     * the answer it is SERVED, never on the first ask, which may be short by design. It is sized
     * whenever it asks past [firstAskHits], under [directHitsMax] too, and refused
     * ([HitsCapExceeded]) as soon as the first ask counts more than [hits] (a deployed cap): asked
     * as sent, a capped deployment served it the cap's worth of documents (100,000 on staging,
     * 2026-12-09) only to have every one thrown away, on every retry. [search] then pages it.
     */
    private suspend fun searchSized(
        vq: VespaQuery,
        hits: Int,
        /**
         * Whether [hits] stands for NO limit ([unboundedHits]). Only such a read can be served
         * short of what it asked for, so only it is refused when cut and [search] can page it
         * ([PagesOverCap], or a `complete` read), and otherwise booked as cut ([recordCut]).
         */
        limitless: Boolean = false,
    ): SearchRoot {
        val pages = limitless && (vq.complete || currentCoroutineContext()[PagesOverCap] != null)
        val root =
            if (hits <= directHitsMax && !(pages && hits > firstAskHits)) {
                // A `complete` read cut here is refused by [searchRootOnce] itself.
                searchRootOnce(vq, hits)
            } else {
                var asked = minOf(firstAskHits, hits)
                var root = searchRootOnce(pagedAt(vq, asked), asked, servedWhole = false)
                // No re-ask can serve what the cap will not: refuse on the first ask's count.
                if (pages && root.fields.totalCount > hits) throw HitsCapExceeded(root.children.size, root.fields.totalCount.toLong())
                var reasks = 0
                while (root.children.size >= asked && root.fields.totalCount > asked && asked < hits && reasks < MAX_SIZED_REASKS) {
                    val counted = root.fields.totalCount.toLong()
                    asked = minOf(hits.toLong(), counted + counted / SIZED_HEADROOM_DIVISOR + 1).toInt()
                    root = searchRootOnce(pagedAt(vq, asked), asked, servedWhole = false)
                    reasks++
                }
                if (reasks > 0) IngestStats.timed(SIZED_REASK_STAGE) { }
                if (vq.complete) root.requireEverything()
                root
            }
        if (limitless && root.fields.totalCount > root.children.size) {
            if (pages) throw HitsCapExceeded(root.children.size, root.fields.totalCount.toLong())
            recordCut(vq, root, hits)
        }
        return root
    }

    /**
     * BOOK A LIMIT-LESS ANSWER SERVED SHORT, which nothing else sees: it searched every document,
     * so no coverage flag is set and [DegradedReads] heard nothing, while `totalCount` said there
     * was more. Served at the cap ([PartialAnswer.HITS_CAP]: the deployment's `maxHits`) or short
     * of it ([PartialAnswer.SIZED_SHORT]: [searchSized] stopped re-asking). A read [search] can
     * page never gets here; what does is a ranked or searching read with no limit (a NIP-77
     * snapshot of a NIP-50 filter, a COUNT union's ranked branch). A sample's subset is its answer,
     * and a match-phase cut is booked by [searchRootOnce] already: neither is booked here.
     */
    private fun recordCut(
        vq: VespaQuery,
        root: SearchRoot,
        hits: Int,
    ) {
        if (vq.sampled || root.coverage.matchPhaseDegraded) return
        val counted = root.fields.totalCount.toLong()
        IngestStats.tick(CUT_STAGE)
        DegradedReads.record(
            profile = vq.ranking,
            flags = setOf(if (root.children.size >= hits) PartialAnswer.HITS_CAP else PartialAnswer.SIZED_SHORT),
            shape = shapeOf(vq),
            refused = false,
            coverage = (root.children.size * 100L / counted).toInt(),
            documents = counted,
        )
    }

    private fun SearchRoot.trimmedTo(hits: Int): SearchRoot = if (children.size <= hits) this else SearchRoot(children.take(hits), coverage, fields, errors)

    /**
     * The recall paths' `/search/` funnel, streamed straight into DTOs.
     * Together with [queryRoot] (the grouping/count paths, which need the tree)
     * it is the only way a response reaches a caller, and both refuse reported
     * errors and verify coverage — so nothing can accidentally accept a degraded answer.
     * The one answer served past its errors is a node dying under a read that accepts
     * partial ([nodeDyingOnly]); and an answer with no node missing is still refused to a
     * strict read while a rejoined node settles ([RecoverySettle]).
     */
    private suspend fun searchRootOnce(
        vq: VespaQuery,
        hits: Int,
        /**
         * False on [searchSized]'s asks: a `complete` read is then checked for coverage here and
         * for its whole match set by [searchSized], on the answer it serves.
         */
        servedWhole: Boolean = true,
    ): SearchRoot {
        val t0 = if (ledger?.slowQueryThresholdNanos != null) System.nanoTime() else 0L
        // A recency page's depth only: an id walk's ([EventYql.WALK_SORT_MAX_HITS]) bounds memory on every node.
        val sent = if (vq.ranking == EventYql.RANK_RECENCY && EventYql.P_MATCH_PHASE_MAX_HITS in vq.params && servingNodes.get() != 1) vq.copy(params = vq.params - EventYql.P_MATCH_PHASE_MAX_HITS) else vq
        val askedAt = recovery.now()
        // One hit or none is asked for its count, which no id in the answer can vouch for.
        var exactIds = hits <= 1

        suspend fun ask(): SearchEnvelope {
            val answer = searchAnswer(sent, hits, exactIds)
            if (exactIds || answer.root.children.isEmpty()) return answer
            val lists = IdWords.asked(sent)
            if (answer.root.children.all { hit -> lists.all { hit.id in it } }) return answer
            publish(vq, answer.root, answer.timing, currentActivity())
            IngestStats.tick(ID_WORDS_CROSSED_STAGE)
            exactIds = true
            return searchAnswer(sent, hits, exactIds = true).let { again ->
                // Only a list too long to ask in pairs still answers one nobody asked for.
                val named = again.root.children.filter { hit -> lists.all { hit.id in it } }
                if (named.size == again.root.children.size) again else SearchEnvelope(SearchRoot(named, again.root.coverage, again.root.fields, again.root.errors), again.timing)
            }
        }
        var envelope = ask()
        // A HIT REMOVED WHILE IT WAS READ: matched, then deleted or replaced before its summary was
        // fetched, which Vespa answers as an error beside every other hit ([SearchError.emptySummary]).
        // Asked again, since the document that is gone no longer matches. Refused outright, about
        // one read in ten of an author whose articles were being replaced failed.
        var reasks = 0
        while (reasks < REMOVED_HIT_WAITS_MS.size && envelope.root.errors.isNotEmpty() && envelope.root.errors.all { it.emptySummary }) {
            publish(vq, envelope.root, envelope.timing, currentActivity())
            IngestStats.tick(REMOVED_HIT_STAGE)
            delay(REMOVED_HIT_WAITS_MS[reasks++])
            envelope = ask()
        }
        val root = envelope.root
        root.coverage.nodes
            .takeIf { it > 0 }
            ?.let(servingNodes::set)
        // Published BEFORE the coverage check, deliberately: a degraded answer
        // is the one an operator most wants to see in the numbers, and
        // requireComplete throws.
        // WHO ASKED. `currentActivity()` is a suspend read of the coroutine
        // context, so it can only be taken here — `publish` is not suspend and
        // the ambient activity is gone by the time the ledger sees the numbers.
        // Without it the engine table says what the engine did and nothing says
        // who made it do that, which on 2026-09-06 cost an ablation (scale the
        // mirror to zero and watch) to answer.
        publish(vq, root, envelope.timing, currentActivity())
        captureSlow(vq, t0, envelope.timing, root.children.size.toLong(), root.fields.totalCount.toLong())
        // `sampled` joins the recency profiles here rather than bypassing the
        // check: a truncated page is still RECORDED below, so a cluster
        // degrading every read shows up in the numbers either way — it just
        // stops killing the reads that a subset already answers.
        val allowMatchPhase = vq.sampled || vq.ranking == EventYql.RANK_RECENCY || vq.ranking == EventYql.RANK_RECENCY_GATED
        // `acceptsPartial` (a page served to a client, see EventQuery) may also
        // take a cluster MISSING documents; [SearchCoverage.refusal] is the
        // whole verdict, decided once so the tally books what is thrown.
        val refusal = root.coverage.refusal(allowMatchPhase = allowMatchPhase, acceptsPartial = vq.acceptsPartial)
        // Every answer, before anything refuses it: a hole and the node that ends it are both seen here.
        val scope = authorClusters.clustersFor(vq.authorFilter)
        recovery.observe(root.coverage, root.errors, scope, askedAt)
        // Before the coverage check, which counts only the nodes that answered and so cannot see one that did not.
        // A node dying under the query is the one exception, for a read that may be served partial
        // ([nodeDyingOnly]) and whose coverage the check below then serves: its block already names the hole.
        if (root.errors.isNotEmpty()) {
            val dying = refusal == null && nodeDyingOnly(root.errors, root.coverage, vq.acceptsPartial)
            DegradedReads.record(
                profile = vq.ranking,
                flags = setOf(PartialAnswer.ERRORS),
                shape = shapeOf(vq),
                refused = !dying,
                coverage = root.coverage.coverage,
                documents = root.coverage.documents,
            )
            if (!dying) refuseErrors(root.errors)
        }
        // RECORDED WHETHER OR NOT IT THROWS. A match-phase cut on a recency
        // profile is ALLOWED and returned silently, and so is a client page
        // over a cluster missing a node, so a cluster degrading every read
        // shows up here before anything refuses and long before anyone
        // notices pages getting shorter.
        if (!root.coverage.undegraded) {
            DegradedReads.record(
                profile = vq.ranking,
                flags = root.coverage.setFlags,
                shape = shapeOf(vq),
                refused = refusal != null,
                coverage = root.coverage.coverage,
                documents = root.coverage.documents,
            )
        }
        refusal?.let { throw it }
        // A match-phase cut is as whole as an undegraded answer here: both say no node is missing, so both may be settling.
        if (root.coverage.missingDocuments) ServedDegraded.markCurrent() else settled(vq, root.coverage, scope)
        if (vq.complete && servedWhole) {
            root.requireEverything()
        } else if (vq.complete || vq.completeCoverage) {
            root.requireFull()
        }
        return root
    }

    /**
     * [root] with a document met twice served once: the cut-over of a bucket move ([BucketMove])
     * leaves the old owner a copy until its cleanup, and a read naming both clusters meets it in
     * each. Keyed by the event id, or the pubkey on a reputation hit; a hit carrying neither is
     * kept. Never runs on one cluster, where no document can be stored twice.
     */
    private fun distinctHits(root: SearchRoot): SearchRoot {
        if (root.children.size < 2) return root
        val seen = HashSet<String>(root.children.size * 2)
        val kept =
            root.children.filter { h ->
                (h.id ?: h.fields?.pubkey)
                    ?.takeIf { it.isNotEmpty() }
                    ?.let(seen::add) ?: true
            }
        return if (kept.size == root.children.size) root else SearchRoot(kept, root.coverage, root.fields, root.errors)
    }

    /**
     * The query's SHAPE for a degraded-read tally: which clause kinds it
     * carried, never their values. A yql holds what somebody searched for, and
     * this is read from places a search term must not reach.
     *
     * A FIELD READ now, where it used to be nine substring searches of the yql
     * per query and eighteen on a degraded one — on a string that runs to
     * hundreds of kilobytes when the clause is an id list. It is also finally
     * RIGHT: see [VespaQuery.shape] for the three markers that matched nothing
     * the builder has ever emitted.
     */
    private fun shapeOf(vq: VespaQuery): String = if (vq.complete) "complete,${vq.shape}" else vq.shape

    /** Book one engine query against the ledger, keyed by the rank profile that priced it. */
    private fun publish(
        vq: VespaQuery,
        root: SearchRoot,
        timing: VespaTiming?,
        activity: Activity? = null,
    ) {
        val l = ledger ?: return
        l.engineQuery(
            activity = activity,
            // The clause SHAPE, never the values — same rule as DegradedReads.
            shape = activity?.let { shapeOf(vq) },
            profile = vq.ranking,
            engineNanos = timing?.totalNanos() ?: 0L,
            summaryNanos = timing?.summaryNanos() ?: 0L,
            docsMatched = root.fields.totalCount.toLong(),
            hitsServed = root.children.size.toLong(),
            degraded = !root.coverage.undegraded,
        )
    }

    /** The grouping/count paths need the full tree; [searchRoot] does not (it decodes hits directly). */
    private suspend fun queryRoot(
        vq: VespaQuery,
        hits: Int,
    ): JsonObject? {
        val t0 = if (ledger?.slowQueryThresholdNanos != null) System.nanoTime() else 0L
        val askedAt = recovery.now()
        val envelope = queryBody(vq, hits, exactIds = true).decode(Json, JsonObject.serializer())
        // Published here too, not just in [searchRoot]. COUNT and the
        // distinct-author grouping come through this path, so without it a
        // NIP-45 count was invisible in the engine altitude while still paying
        // for the `presentation.timing` it asked for and threw away.
        publishGrouping(vq, envelope)
        captureSlow(
            vq,
            t0,
            envelope["timing"]?.let { runCatching { VESPA_JSON.decodeFromJsonElement(VespaTiming.serializer(), it) }.getOrNull() },
            hitsServed = 0L,
            docsMatched =
                (
                    envelope["root"]
                        ?.jsonObject
                        ?.get("fields")
                        ?.jsonObject
                        ?.get("totalCount") as? JsonPrimitive
                )?.content?.toLongOrNull() ?: 0L,
        )
        return envelope["root"]
            ?.jsonObject
            // One grouping root per content cluster under author sharding: merged before anything reads it.
            ?.let(GroupingResults::mergeRoots)
            // And any hits in the answer served once, as [searchRoot]'s are ([GroupingResults.distinctHits]).
            ?.let { if (authorClusters.sharded || keying.dual) GroupingResults.distinctHits(it) else it }
            ?.also { root ->
                // Before the coverage check, as in [searchRoot]: a node that did not answer is outside what coverage counts.
                val errors = root["errors"]?.let { VESPA_JSON.decodeFromJsonElement(ListSerializer(SearchError.serializer()), it) }.orEmpty()
                val coverage = root["coverage"]?.let { VESPA_JSON.decodeFromJsonElement(SearchCoverage.serializer(), it) }
                val scope = authorClusters.clustersFor(vq.authorFilter)
                coverage?.let { recovery.observe(it, errors, scope, askedAt) }
                if (errors.isNotEmpty()) {
                    // Served past its errors only as [searchRootOnce] serves one: a dying node, beside a hole the read may take.
                    val dying = coverage != null && coverage.refusal(acceptsPartial = vq.acceptsPartial) == null && nodeDyingOnly(errors, coverage, vq.acceptsPartial)
                    DegradedReads.record(
                        profile = vq.ranking,
                        flags = setOf(PartialAnswer.ERRORS),
                        shape = shapeOf(vq),
                        refused = !dying,
                        coverage = coverage?.coverage ?: 0,
                        documents = coverage?.documents ?: 0,
                    )
                    if (!dying) refuseErrors(errors)
                }
                coverage?.let { checkGrouping(vq, it, scope) }
            }
    }

    /**
     * An answer with no node missing (undegraded, or cut by match-phase alone) while a rejoined node
     * may still be settling, or while one is gone unreported ([RecoverySettle]): booked, then
     * served marked partial to a read that accepts it, and refused to every other, as the missing node it may be hiding would have been.
     * A no-op outside the window.
     */
    private suspend fun settled(
        vq: VespaQuery,
        coverage: SearchCoverage,
        scope: List<String>?,
    ) {
        val lost = recovery.lost(coverage, scope)
        if (!lost && !recovery.settling()) return
        val label = if (recovery.compacting) PartialAnswer.COMPACTING else PartialAnswer.SETTLING
        DegradedReads.record(
            profile = vq.ranking,
            flags = setOf(label),
            shape = shapeOf(vq),
            refused = !vq.acceptsPartial,
            coverage = coverage.coverage,
            documents = coverage.documents,
        )
        if (!vq.acceptsPartial) {
            throw PartialAnswer(
                degradation = label,
                message =
                    if (recovery.compacting) {
                        "vespa answered complete over ${coverage.documents} document(s) while it compacts its lid space, and searches " +
                            "miss the documents being moved; refused rather than derived from until the compaction is released."
                    } else {
                        "vespa answered with no node missing over ${coverage.documents} document(s), but " +
                            (if (lost) "only ${coverage.nodes} content node(s) answered, fewer than before, " else "a content node rejoined moments ago, ") +
                            "and a node's documents can stay unsearchable while every search calls itself complete " +
                            "(VESPA_RECOVERY_SETTLE_SECS); refused rather than derived from until the cluster has settled."
                    },
            )
        }
        ServedDegraded.markCurrent()
    }

    /**
     * [queryRoot]'s coverage verdict, booked in [DegradedReads] as [searchRoot] books its own:
     * a grouping served partial (a count probe, a link read) is as worth seeing as a page.
     */
    private suspend fun checkGrouping(
        vq: VespaQuery,
        coverage: SearchCoverage,
        scope: List<String>?,
    ) {
        if (coverage.undegraded) return settled(vq, coverage, scope)
        val refusal = coverage.refusal(acceptsPartial = vq.acceptsPartial)
        DegradedReads.record(
            profile = vq.ranking,
            flags = coverage.setFlags,
            shape = shapeOf(vq),
            refused = refusal != null,
            coverage = coverage.coverage,
            documents = coverage.documents,
        )
        refusal?.let { throw it }
        if (coverage.missingDocuments) ServedDegraded.markCurrent() else settled(vq, coverage, scope)
    }

    /** [publish] for the grouping/count shape, whose tree is walked generically rather than decoded into [SearchRoot]. */
    private fun publishGrouping(
        vq: VespaQuery,
        envelope: JsonObject,
    ) {
        val l = ledger ?: return
        val timing = envelope["timing"]?.let { runCatching { VESPA_JSON.decodeFromJsonElement(VespaTiming.serializer(), it) }.getOrNull() }
        val fields = envelope["root"]?.jsonObject?.get("fields")?.jsonObject
        val matched = (fields?.get("totalCount") as? JsonPrimitive)?.content?.toLongOrNull() ?: 0L
        l.engineQuery(
            profile = vq.ranking,
            engineNanos = timing?.totalNanos() ?: 0L,
            summaryNanos = timing?.summaryNanos() ?: 0L,
            docsMatched = matched,
            hitsServed = 0L,
            degraded = false,
        )
    }

    /**
     * Capture this engine call in the slow-read ring, if it beat the store's
     * threshold.
     *
     * AT THIS ALTITUDE because this is where the fields exist: the rank profile
     * that priced the query, Vespa's own split of its time, and how much it
     * matched against how much it served. The store above knows the wall clock
     * of the whole read and nothing about which of its engine calls was the
     * slow one; the histograms already carry that whole-read distribution.
     *
     * A SLOW READ IS THEREFORE A SLOW ENGINE CALL, not a slow `query()` — the
     * page says so, and it is the more actionable of the two: one REQ fans out
     * into companion queries and admission probes, and "which one" is the
     * question a 4-second search leaves you with.
     *
     * [t0] of 0 means the store keeps no ring; this then costs one comparison.
     */
    private suspend fun captureSlow(
        vq: VespaQuery,
        t0: Long,
        timing: VespaTiming?,
        hitsServed: Long,
        docsMatched: Long,
    ) {
        if (t0 == 0L) return
        val l = ledger ?: return
        val wall = System.nanoTime() - t0
        // Checked here as well as inside `slowRead`, so a fast query does not
        // pay the coroutine-context read that names the activity.
        if (wall < (l.slowQueryThresholdNanos ?: return)) return
        l.slowRead(
            activity = currentActivity(),
            profile = vq.ranking,
            wallNanos = wall,
            engineNanos = timing?.totalNanos() ?: 0L,
            summaryNanos = timing?.summaryNanos() ?: 0L,
            hits = hitsServed,
            docsMatched = docsMatched,
            // The YQL, bounded. It is the query, which is what makes this row
            // worth keeping and also what makes the whole ring client data —
            // the store keeps none of it unless an operator sets a threshold.
            detail = vq.yql.take(SLOW_DETAIL_CHARS),
        )
    }

    /** One-line feed health for status lines: the feed client's ([VespaFeed.statusLine]), then the batch path's when it is on. */
    fun feedStatus(): String = feed.statusLine() + " direct $directPuts" + (batchFeed?.let { " " + it.statusLine() } ?: "")

    /** Whether a 404 has the batch path parked right now ([VespaBatchFeed]); false while batching is off by configuration. */
    val feedBatchParked: Boolean get() = batchFeed?.available == false

    /**
     * WHAT THE ENGINE HAS LEFT — proton's memory and disk against the limits
     * that block feed, per content node. Null until the first probe succeeds.
     *
     * Suspend, and deliberately not folded into [CostLedger.snapshot]: the
     * snapshot is synchronous and must stay that way, so a page that wants
     * headroom asks for it rather than making every counter read do I/O.
     * [EngineResources] caches, so calling this per page render is one request
     * per [EngineResources.TTL_MILLIS] and no more: concurrent renders share
     * the one refresh, which gives up after [EngineResources.DEADLINE_MILLIS].
     */
    suspend fun engineHeadroom(): EngineResources.Usage? = resources.usage()

    /** Feed operations in flight right now — the gauge behind a backpressure tile. */
    fun feedInflight(): Long = feed.inflight()

    /**
     * Graceful: the feed first (it waits for its writes in flight), then the read transport,
     * whose OkHttp dispatcher and connection pool nothing else would ever release
     * ([VespaHttp.close]) — even when the feed's close throws.
     */
    override fun close() {
        hintScope.cancel()
        gate?.close()
        gateHttp?.close()
        try {
            feed.close()
        } finally {
            http.close()
        }
    }

    internal companion object {
        /**
         * [yql] reading `from sources` [clusters] instead of `from event` or `from reputation`,
         * paired with the schema it read, which the request must then name in `model.restrict`
         * (a cluster holds both types); null when it reads from neither.
         */
        internal fun scopedYql(
            yql: String,
            clusters: List<String>,
        ): Pair<String, String>? {
            for (schema in SCOPABLE) {
                val from = " from $schema where "
                val at = yql.indexOf(from)
                if (at >= 0) return (yql.substring(0, at) + " from sources ${clusters.joinToString(", ")} where " + yql.substring(at + from.length)) to schema
            }
            return null
        }

        private val SCOPABLE = listOf(EVENT_DOCTYPE, "reputation")

        /**
         * [yql] with its LAST `limit N` (the page size, which Vespa takes over the `hits`
         * parameter) set to [n]; null when it has none outside a quoted literal (a search term may
         * spell "limit 5"), when the page is `hits` alone.
         */
        internal fun withYqlLimit(
            yql: String,
            n: Int,
        ): String? {
            val m = YQL_LIMIT.findAll(yql).lastOrNull { !insideQuotes(yql, it.range.first) } ?: return null
            return yql.replaceRange(m.range, " limit $n")
        }

        private val YQL_LIMIT = Regex(""" limit \d+\b""")

        /** Whether [at] sits inside a double-quoted yql literal (backslash escapes honored). */
        private fun insideQuotes(
            yql: String,
            at: Int,
        ): Boolean {
            var quoted = false
            var i = 0
            while (i < at) {
                when (yql[i]) {
                    '\\' -> i++
                    '"' -> quoted = !quoted
                }
                i++
            }
            return quoted
        }

        /** How many times a sharded page that lost repeats is asked again, each for twice the hits ([searchRoot]). */
        private const val MAX_REPEAT_REFETCHES = 4

        /**
         * The most `hits` one request is sent as asked ([searchSized]). A million is 4 MB per
         * array Vespa's multi-node dispatch allocates for it, one per node and one for the merge:
         * an explicit limit's size, never "everything".
         */
        internal const val DIRECT_HITS_MAX = 1_000_000

        /**
         * The first ask of a request past [DIRECT_HITS_MAX] ([searchSized]): a limit-less read's.
         * Big enough that the guard reads of the write path, which match a handful, are one
         * query; small enough (40 KB an array) to send on every one of them.
         */
        internal const val FIRST_ASK_HITS = 10_000

        /**
         * The wait before each time [searchRootOnce] asks again when a hit was removed between its match and its summary:
         * the first goes at once. A node busy removing goes on matching what it no longer has: under bulk removals on
         * 8.763.13 a read of ONE event was answered so for 128 ms (p50) and up to 227, of an author's page for up to 893.
         * 100 ms in all, as it was, refused both.
         */
        private val REMOVED_HIT_WAITS_MS = longArrayOf(0, 10, 20, 40, 80, 160, 320, 640)

        /** How many times a read that must see everything reads its ids and then all their documents ([searchInBytes]). */
        private const val WHOLE_READ_TRIES = 5

        /**
         * EVERY NODE IS ASKED FOR THE WHOLE PAGE. By default Vespa asks each content node only for
         * the share of the hits it expects there if documents are spread evenly, and a node holding
         * more than its share is cut WITHOUT A SIGN: full coverage, no error, fewer hits. Measured
         * on two nodes: of 100 ids all on one, 75 came back. A small store is spread that unevenly
         * by itself. What it costs is the merge of each node's page of ids, not of documents.
         */
        private const val WHOLE_TOP_K = ",\"dispatch.topKProbability\":\"1.0\""

        /** The most values [distinctTagIndexValues] answers with; a relay's lists name tens of thousands of relays. */
        internal const val MAX_DISTINCT_VALUES = 200_000

        /** Ticked once per read whose documents were too many bytes for one answer ([searchInBytes]). */
        internal const val SPLIT_STAGE = "search.split"

        /** [EventYql.largeSummaryOf]'s `eventheader` and `idtimetag`. */
        private const val HEADER_SUMMARY = 2
        private const val TAG_INDEX_SUMMARY = 3

        /** The most `tag_index` rows one answer is asked for: a walk's page is ~20,000, and only their bytes are the risk. */
        private const val MAX_TAG_HITS = 100_000

        /** Ticked per such ask. */
        internal const val REMOVED_HIT_STAGE = "search.removed.reask"

        /** How many times [searchSized] asks again when writes outgrew its last count. */
        private const val MAX_SIZED_REASKS = 4

        /** The headroom [searchSized] adds to a count: an eighth of it (past [FIRST_ASK_HITS], over a thousand). */
        private const val SIZED_HEADROOM_DIVISOR = 8

        /** Ticked once per read [searchSized] asked again: a limit-less read that matched more than its first ask. */
        internal const val SIZED_REASK_STAGE = "search.sized.reask"

        /**
         * The other cause of a short paged walk ([readInPages]): a cap this client was not told
         * of trims every page, and a trimmed page reads as the walk's last.
         */
        internal const val UNBOUNDED_HITS_HINT = "the query profile caps maxHits below VESPA_UNBOUNDED_HITS (set it to the cap)"

        /** Ticked once per `complete` read too large for one request, read in pages under the cap instead ([readInPages]). */
        internal const val COMPLETE_PAGED_STAGE = "search.complete.paged"

        /** Ticked once per [visitHeaders] whose match set was more than one page. */
        internal const val HEADERS_PAGED_STAGE = "search.headers.paged"

        /** Ticked once per limit-less read, not `complete`, too large for one request and read in pages instead ([readInPages]). */
        internal const val PAGED_STAGE = "search.paged"

        /** Ticked once per limit-less answer served short of its count ([recordCut]); [DegradedReads] says which shape. */
        internal const val CUT_STAGE = "search.cut"

        /**
         * The FED column generations a schema can predate — the near tier, the
         * edge column, the stemmed columns — each refused on its own feed round.
         */
        const val FED_COLUMN_GENERATIONS = 3

        /**
         * The receipts one [scoreLinks] read may return — a bound, not an expected
         * size: the 1,262 captured search hits drew 1,678 receipts in all, the
         * busiest note a few hundred. Past it a page's zaps are undercounted,
         * never mis-attributed.
         */
        const val ZAP_RECEIPTS_PER_READ = 100_000

        /** Concurrent document-API gets for a pure-id lookup. Gets are light (no summary stage to overrun), so this floats above QUERY_FANOUT. */
        const val ID_GET_FANOUT = 32

        /** What [holdsAddressKeys] asks about: profiles, follow, relay and mute lists, trust cards, articles. */
        private val COMMON_REPLACEABLES = listOf(0, 3, 10_000, 10_002, 30_023, 30_382)
        private const val KEYING_SAMPLE = 5

        /** Addresses of one author, or authors of one kind, worth a query of their own over a GET each ([newestAt]). */
        private const val SHARED_LOOKUP = 8

        /** Addresses put by one batch call, looked up and proven together ([EngineGate.proveAbsent]). */
        private const val PROVEN_CHUNK = 1_000

        /** What [documentBytes] knows [getToMove]'s documents by, beside [EVENT_GET_KEY]. */
        private const val MOVE_GET_KEY = 5

        /** Documents [moveToAddresses] copies, waits for and removes as one step. */
        private const val MOVE_PAGE = 500

        /** Of those steps, how many at once: most of one is its wait. */
        internal const val MOVE_PAGES = 32

        /** Of those, how many may be asking Vespa for something. */
        private const val MOVE_WORKING = 4

        /** The replaceable and addressable kinds (NIP-01) whose document id is an event id: what [moveToAddresses] has left to do. */
        private const val ID_KEYED_REPLACEABLES =
            "(event.kind == 0 or event.kind == 3 or (event.kind >= 10000 and event.kind < 20000) or (event.kind >= 30000 and event.kind < 40000)) " +
                "and id.specific =~ \"^[0-9a-f]{64}$\""

        /** Concurrent GETs for [stubs]: the fan-out a kind 5's targets were resolved at when they were whole-document gets. */
        const val STUB_GET_FANOUT = 16

        /** The fields a REQ by id is answered from ([getEvent]). */
        const val EVENT_FIELDS = "$EVENT_DOCTYPE:id,pubkey,created_at,kind,tags,content,sig,owner"

        /** What [documentBytes] knows [getEvent]'s documents by; no search summary's key ends here. */
        private const val EVENT_GET_KEY = 4

        /** The fields a [stubs] GET asks for: what a [removalStub] holds, every one an attribute (`event.sd`). */
        const val STUB_FIELDS = "$EVENT_DOCTYPE:pubkey,kind,created_at,owner"

        /**
         * Authors per [newestVersions] grouping. The width the store's own
         * version and guard reads are built at (BulkRecordInsert's CHECK_CHUNK)
         * and the one vespa-relay's ingest already chunked to, so a relay batch
         * stays one round trip; it bounds the YQL's length, not the answer.
         */
        const val VERSION_AUTHOR_CHUNK = 500

        /** [group]'s answer to a query that matches nothing: Vespa's own shape for an empty match set. */
        private val EMPTY_GROUPING_ROOT: JsonObject =
            VESPA_JSON.parseToJsonElement("""{"id":"toplevel","relevance":1.0,"fields":{"totalCount":0},"children":[]}""").jsonObject

        /**
         * How much of a slow read's YQL is kept. Bounded because the ring is
         * bounded in ROWS and a YQL with a thousand ids in it would make the
         * ring's memory a function of the query rather than of the ring.
         */
        const val SLOW_DETAIL_CHARS = 400

        /**
         * The WIDEST tie slack: extra hits a limit'd recency recall asks for beyond its limit, so
         * the boundary second's tie group usually arrives complete and the id tiebreak resolves in
         * memory (see [recallSummaries]). What every walk ([visitIdsByCursor], [newestExact]) and
         * every read the slack memory does not key overfetches, what a windowable shape seen for
         * the first time starts at, and where a shape whose boundary group the slack cut goes
         * back to ([TieSlackMemory]).
         */
        const val TIE_SLACK = 64

        /**
         * The NARROWEST slack a shape learns ([TieSlackMemory]): a page that showed no boundary
         * ties still keeps this much, as headroom for the next one's. A direct read fetches its
         * slack as whole documents, so on a store larger than memory each one is a cold read
         * (~8 KB): at 8 a limit-3 page read 88 KB, at 3 it reads 48 KB and serves 15-25% more
         * cold reads per second, with hot reads and dense boundaries level (benchmark/README.md,
         * "The least tie slack, on disk"). Not 1: the simulation there puts a 1-5 event/s feed
         * at 25-70% more container CPU, its every boundary tie a cut back to the wide slack.
         */
        const val MIN_TIE_SLACK = 3

        /**
         * `a + b` for a non-negative [b], stopping at [Int.MAX_VALUE] instead of wrapping. Every
         * overfetch is a caller's limit plus this client's slack, and a client may send any limit:
         * `2147483647 + 64` wrapped negative, and a non-positive limit matches nothing, so the
         * whole page came back empty (and a speculative read learned its shape Narrow).
         */
        internal fun plusSaturated(
            a: Int,
            b: Int,
        ): Int = (a.toLong() + b).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()

        /**
         * `a - b`, stopping at [Long.MIN_VALUE] / [Long.MAX_VALUE] instead of wrapping. A recency
         * window's floor is `anchor - window` and the anchor is a caller's `until`, which may be
         * any Long: near Long.MIN_VALUE the floor wrapped to the far future.
         */
        internal fun minusSaturated(
            a: Long,
            b: Long,
        ): Long {
            val r = a - b
            // Overflow exactly when the operands' signs differ and the result's sign is not a's.
            return if (((a xor b) and (a xor r)) < 0) (if (a < 0) Long.MIN_VALUE else Long.MAX_VALUE) else r
        }

        /** The dense tie-group threshold for a page of [pageSize]: `pageSize * TIE_DENSE_FACTOR + 1`, saturated like [plusSaturated]. */
        internal fun denseCap(pageSize: Int): Int = (pageSize.toLong() * TIE_DENSE_FACTOR + 1).coerceAtMost(Int.MAX_VALUE.toLong()).toInt()

        /** Ids per hydration query (see [hydrate]): one query up to the match-phase band's width. */
        const val HYDRATE_CHUNK = 2_000

        /**
         * The most hits an id-first read's exact rerun may ask for as documents
         * ([ExactRerunDocuments]): one [HYDRATE_CHUNK] and a quarter. At the defaults it never
         * binds: a one-band read asks at most the band (2,000) and [TieSlackMemory.MAX_LEARNED_SLACK]
         * (180). It does once an operator widens the band (`VESPA_MATCH_PHASE_MAX_HITS` past about
         * 23,000), and keeps any rerun past it ids, hydrated in chunks.
         */
        const val RERUN_DOCUMENTS_MAX_HITS = HYDRATE_CHUNK + HYDRATE_CHUNK / 4

        /** Booked once per exact rerun that read documents instead of ids ([ExactRerunDocuments]). */
        const val RERUN_DOCUMENTS_STAGE = "recency.fetch.rerun"

        /**
         * The rows of a streamed read ([rawStream]) served by the ordinary read before the walk
         * takes over. Measured on one local 4.16M-document store holding one provider's 157,632
         * cards, medians of 10 REQs per cell: with a 500-row head, 1,000–2,000-row reads finished
         * in 130–200 ms against 90–110 for the list read (their tail paid the walk); with this
         * head, in 80–110 ms against 115–150 for the list read in the same session. The price is
         * the first row: 80–125 ms instead of 45–60.
         */
        const val STREAM_HEAD = 2_000

        /**
         * The rows the tail's first walk slice is sized to hold ([streamOne]). Same store and
         * sample: 2,000 finished a signed-in 5,000-row read in 515 ms, 4,000 in 325, 8,000 in 320,
         * and 8,000 was the best of the three at 100,000 rows (1,790 ms signed in, 1,735 not).
         */
        const val STREAM_FIRST_SLICE = 8_000

        /** The rows one filter of a streamed multi-filter read may run ahead of the merge. */
        const val STREAM_LANE = 4_096

        /** NIP-01 serving order over raw rows, `created_at desc, id asc`, without boxing a Long per compare. */
        val RAW_NEWEST_FIRST: Comparator<RawEvent> =
            Comparator { a, b ->
                val byTime = b.createdAt.compareTo(a.createdAt)
                if (byTime != 0) byTime else a.id.compareTo(b.id)
            }

        /** The [IngestStats] stage every [RecencyStrategy.SPECULATIVE] read books under; see [outcome]. */
        const val SPECULATIVE_STAGE = "recency.speculative"

        /** How long a data-bound answer ([dataEndHint], [dataStartHint]) is used before it is asked again. */
        const val DATA_END_TTL_MS = 5_000L

        /** Booked once each time a refused `select` query parks it and reads go as YQL for a while. */
        const val SELECT_REFUSED_STAGE = "query.select.refused"

        /** Booked once each time a package without the lean chain parks it ([SchemaFallbacks.leanChainAvailable]). */
        const val LEAN_CHAIN_REFUSED_STAGE = "query.leanchain.refused"

        /** Ids per "which have their words" lookup of [backfillIdWords]. */
        const val ID_WORDS_CHUNK = 1_000

        /** Booked each time a schema still matching ids as strings refuses their words ([SchemaFallbacks.idMatches]): about once a minute until its ids are moved. */
        const val ID_WORDS_REFUSED_STAGE = "query.idwords.refused"

        /** Booked when a list of ids matched one nobody asked for, and was asked again exactly ([IdWords.asked]): never, on ids that are hashes. */
        const val ID_WORDS_CROSSED_STAGE = "query.idwords.crossed"

        /** The [IngestStats] stage under which each read eligible for id-first books the mode it took ([recallSummaries]). */
        const val FETCH_STAGE = "recency.fetch"

        /** [FETCH_STAGE] for a read served direct: its page queries ask for documents. */
        private const val FETCH_DIRECT_STAGE = "$FETCH_STAGE.direct"

        /** [FETCH_STAGE] for a read resolved off ids and hydrated. */
        private const val FETCH_IDFIRST_STAGE = "$FETCH_STAGE.idfirst"

        /**
         * Ids per cursor page of a snapshot walk — see [visitIds].
         *
         * THE ENGINE CHARGES FOR THE RANGE, NOT THE ROWS. A page is `order by
         * created_at desc` with a limit: proton matches every document in the
         * range the page asks for, sorts, and returns the top N. The limit
         * never touches the matching, which is nearly all of the cost.
         *
         * When this was chosen the range was the cursor's whole remaining
         * window, so this constant divided the cost of every id walk in the
         * process, and the table below is that cursor. Since #209 only a walk's
         * first page asks for the window; every later one asks for a slice of
         * about one page ([visitIdsByCursor]), so a wider page now saves round
         * trips far more than it saves matching.
         *
         * Measured on staging (2026-09-10), one unranked walk shape, kind 1
         * over a week — `totalCount` 2,809,568 and `coverage.full` at every
         * size, so these differ only in rows returned:
         *
         *     limit    per page   pages    total work   vs 2,000
         *      2,000     0.122s    N/2k       1.00
         *     20,000     0.227s    N/20k      0.186        5.4x less
         *     50,000     0.363s    N/50k      0.119        8.4x less
         *    100,000     0.643s    N/100k     0.105        9.5x less
         *
         * Ten times the rows for 1.86x the time. What that was costing: the
         * mirror's `Snapshot` walks were 79.3% of ALL engine time on staging
         * (10.9 of 13.7 core-hours in 14.5h) across 653,476 pages that matched
         * 148,493,275,456 documents between them — 227,196 matched per page to
         * return 2,000 ids. With no users on the cluster at all.
         *
         * 20,000 and not further: the gain past it is small and the costs are
         * not. [TIE_DENSE_FACTOR] multiplies this into the tie-group threshold,
         * and a group accepted there is fetched by an UNBOUNDED window query.
         * The hard ceiling is the query profile's `maxHits` (100,000): the
         * fetch is `PAGE_IDS + TIE_SLACK`, and a page over that cap is refused
         * outright rather than trimmed, so 100,000 is not a value this may take.
         */
        const val PAGE_IDS = 20_000

        /**
         * The slice an id walk falls to when the engine cuts its open page, in
         * seconds (#253). Not tuned: a guess at a page's width, narrowed 8x
         * ([SLICE_GROWTH]) while it is cut and widened 8x while it is empty.
         */
        const val CUT_SLICE_SPAN = 3_600L

        /**
         * Cuts a walk takes with no ids between them before it stops sending
         * the sort bound for good. More than an engine that cuts by size can
         * cause: each cut at least halves the range that has to hold the ids,
         * and [MAX_SLICE_SPAN] halves 40 times. Past it the engine is cutting
         * small match sets too, and second-wide steps would never end.
         */
        const val MAX_CUTS_IN_A_ROW = 48

        /**
         * How much wider a cursor slice may be than the slice before it — the
         * whole step after an EMPTY slice, and the ceiling on any estimate
         * after a short one (see [visitIdsByCursor]).
         *
         * Not measured as a tuning: it trades two costs against each other. A
         * run of empty time takes log base [SLICE_GROWTH] of its length in
         * queries to cross (a year of nothing from a one-second slice: about
         * nine), and the larger the step, the further a slice sized on sparse
         * data can reach into whatever lies below it. It bounds the WIDTH, not
         * the documents: a slice that lands on data denser than it was sized
         * for matches more than a page — at worst the rest of the window, which
         * is what every page matched before slices — and the full page it
         * returns sizes the next slice from the dense data.
         */
        const val SLICE_GROWTH = 8

        /**
         * The widest slice the cursor computes, 2^40 seconds (~35,000 years):
         * wider than any real window, and small enough that subtracting it
         * from a created_at cannot overflow.
         */
        const val MAX_SLICE_SPAN = 1L shl 40

        /**
         * Pause before each rung-1 retry — the ladder's first and, on this
         * schema, usually only remedy.
         *
         * Four asks over 4.2 s. `non-ideal-state` and a bare coverage shortfall
         * are a node redistributing or still opening its buckets, which takes
         * WALL-CLOCK TIME to finish: retrying with no pause at all asks the
         * same question of the same unsettled cluster and learns nothing. The
         * budget is set against what failure costs — a whole-corpus scan, ~17.9
         * minutes on the staging corpus — so 4.2 s of waiting is 0.4% of the
         * thing it is trying to avoid.
         *
         * A match-phase cut never spends this: it breaks out on the first ask,
         * because the label already says waiting cannot help.
         */
        val RETRY_PAUSES_MILLIS = longArrayOf(0, 200, 1_000, 3_000)

        /** [RETRY_PAUSES_MILLIS] for a caller holding a writer lock ([WriterLockHeld]): one ask, no wait. */
        val WRITE_PATH_PAUSES_MILLIS = longArrayOf(0)

        // Pages' worth of one tied second past which the cursor stops carrying
        // the group in one read and splits it by id prefix — see visitIds.
        const val TIE_DENSE_FACTOR = 4

        /**
         * Bucket reads one dense second may spend on its id-prefix split
         * ([visitTieByIdPrefix]) before the rest goes to a scan. Sixteen a
         * split, so this is TWO FULL LEVELS — the root split and a split of
         * every bucket under it, 256 buckets of up to 80,000 ids at the shipped
         * cap: a second of ~20M ids, 90 times the densest staging has held
         * (223,339 cards). One level less (256 reads) would leave the 16th
         * bucket of any second past ~1.28M to the scan. A deployment that caps
         * `maxHits` (`VESPA_UNBOUNDED_HITS`) caps the bucket with it, so two
         * levels serve 256 x that cap.
         */
        const val MAX_TIE_PREFIX_QUERIES = 16 + 16 * 16

        /** One id-prefix split: a bucket per next hex digit. */
        private const val HEX_DIGITS = "0123456789abcdef"

        /** A whole event id in hex — a prefix this long names one id and cannot split. */
        private const val ID_HEX_LENGTH = 64

        /** Hits a [searchScored] call fetches when the query names no limit — an inspection surface, not a recall path. */
        const val DEFAULT_SCORED_HITS = 100

        /**
         * Per-operation feed deadline. A silently half-dead HTTP/2 connection
         * (e.g. severed by an engine restart) makes `await()` hang FOREVER,
         * which deadlocks the single-writer store behind it; a timeout turns
         * that hang into a retryable failure.
         */
        fun feedParams(): OperationParameters = OperationParameters.empty().timeout(FEED_TIMEOUT)

        /** Every document write's deadline at the engine, the feed client's and [putDirect]'s alike. */
        val FEED_TIMEOUT: Duration = Duration.ofSeconds(30)

        /**
         * The base of [lockedFallbackTimeout], the deadline of the feed client's re-put of what the
         * batch path handed back, under a writer lock ([fallbackParams]). The batch's own deadline
         * ([VespaBatchFeed.TIMEOUT]), on the same reasoning: a healthy feed-client put takes
         * milliseconds (~56 ms on average inside a 1,000-event burst, benchmark/README.md's ingest
         * stage profile), so five seconds without an answer is an engine the caller's re-offer
         * should wait out, not the lock. A [putAll] under the lock now waits about
         * [VespaBatchFeed.CALL_BOUND] at most per wave of concurrent batches, then
         * [lockedFallbackTimeout] per [FEED_CHUNK] of the re-put (measured on the mock with every
         * put held: 5,050 ms for two documents, VespaBatchFeedTest), where each batch could take
         * four tries of up to the handler's 35 s with three back-offs, and the re-put 30 s more.
         */
        val LOCKED_FALLBACK_TIMEOUT: Duration = Duration.ofSeconds(5)

        /**
         * The write rate [lockedFallbackTimeout] grants the documents of one re-put chunk on top
         * of [LOCKED_FALLBACK_TIMEOUT]: 500 puts a second.
         *
         * Why it needs one: the feed client starts an operation's deadline when it is HANDED the
         * operation, which [VespaFeed.sendAll] does just before the operation waits for a slot
         * in the throttle window (vespa-feed-client 8.781.11: the `HttpRequest`, and its
         * deadline, are built before `HttpRequestStrategy.acquireSlot`). So a put waits out every
         * put of its chunk the window let ahead of it, up to the whole chunk once the window
         * reaches [FEED_CHUNK] (it climbs to 256 x its 64 floor, and `VESPA_FEED_INFLIGHT_FACTOR`
         * starts it higher). A flat 5 s then failed a full chunk on an engine merely writing
         * under ~820 puts/s (4,096 / 5 s), and the slowest healthy rate measured here is ~860
         * events/s (benchmark/README.md, concurrent-writer ingest at one writer; the write stage
         * alone ran ~2,000 puts/s, 20k events in 10.2 s on the 400k ingest profile): measured on
         * the mock (VespaBatchFeedTest, one run each), a 4,096-document hand-back on an engine writing
         * ~650 puts/s with the window started at the chunk failed at 5,127 ms under the flat
         * deadline, and was stored in 7,517 ms under this one. At the default window's floor (64)
         * a put waits ~64 puts' time, tens of milliseconds, so the flat deadline bound only a
         * window that had grown.
         *
         * 500 is under 60% of the slowest healthy rate, so a healthy chunk drains inside its
         * deadline with room, and a full chunk's deadline is 5 + 8.2 = 13.2 s, under the
         * [FEED_TIMEOUT] it replaces. The lock stays bounded: a re-put throws at its first failing
         * chunk, and a chunk stops being handed over at the first put the engine leaves unanswered
         * ([VespaFeed.sendAll]), so a commit waits one deadline, at most about two, past the work
         * an engine writing faster than this did. Before that stop it was a deadline for every
         * window (64 puts by default) of the chunk.
         */
        const val LOCKED_FALLBACK_PUTS_PER_SECOND = 500L

        /**
         * The deadline of a locked re-put chunk of [inFlight] documents: [LOCKED_FALLBACK_TIMEOUT]
         * plus [inFlight] at [LOCKED_FALLBACK_PUTS_PER_SECOND], never past [FEED_TIMEOUT].
         */
        internal fun lockedFallbackTimeout(inFlight: Int): Duration = minOf(FEED_TIMEOUT, LOCKED_FALLBACK_TIMEOUT + Duration.ofMillis(inFlight.toLong() * 1_000 / LOCKED_FALLBACK_PUTS_PER_SECOND))

        /**
         * How long past [FEED_TIMEOUT] a [putDirect] waits for the engine's answer before it
         * gives up on it: the engine answers a timed-out put itself, so this only covers the
         * answer's way back (and a connection that died with nothing to say so).
         */
        val DIRECT_PUT_MARGIN: Duration = Duration.ofSeconds(5)

        /**
         * Operations enqueued per awaited chunk on every pipelined feed call.
         *
         * The admission window is the feed client's throttler, not the
         * transport: `targetInflight` starts at 2 x connections per endpoint x
         * endpoints (64 with the default 32 connections), is held there by
         * pushback, and may climb to 256x that (vespa-feed-client 8.781.11,
         * `StaticThrottler` / `DynamicThrottler`). An enqueue past it waits on
         * the enqueuing thread for a slot ([VespaFeed.sendAll]). What the
         * transport can carry at once is connections x streams (32 x 128 =
         * 4096 by default), which is this chunk: a window that has climbed
         * past it would leave the excess queued inside Jetty with its deadline
         * running, so a chunk no larger than that keeps every enqueued
         * operation on the wire while it is awaited (see [putAll]), and at the
         * floor a chunk is ~64 windows, so nothing is serialised that would
         * have overlapped.
         */
        const val FEED_CHUNK = ClientTuning.MAX_FEED_BATCH

        /**
         * [feedBatch] unless `VESPA_FEED_BATCH` says otherwise: past 100 a request the gain
         * flattens, and a batch of 100 took a quarter off a production ingest's wall clock and 44%
         * off the relay's CPU against one put per request (benchmark/README.md).
         */
        const val DEFAULT_FEED_BATCH = ClientTuning.DEFAULT_FEED_BATCH

        /** `VESPA_FEED_BATCH` as [feedBatch] reads it. */
        internal fun feedBatchOf(value: String?): Int = value?.trim()?.takeIf { it.isNotEmpty() }?.let { it.toIntOrNull() ?: 0 } ?: DEFAULT_FEED_BATCH

        private val JSON_MEDIA = "application/json; charset=utf-8".toMediaType()

        /** Batches in flight at once on the batched path ([VespaBatchFeed]). */
        const val BATCH_CONCURRENCY = 8
    }
}

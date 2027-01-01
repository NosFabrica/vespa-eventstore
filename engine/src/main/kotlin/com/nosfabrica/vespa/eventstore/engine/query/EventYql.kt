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
package com.nosfabrica.vespa.eventstore.engine.query
import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.text.IndexableChars
import com.nosfabrica.vespa.eventstore.engine.text.WHITESPACE
import com.nosfabrica.vespa.eventstore.engine.tuning.ProcessKnobs
import com.vitorpamplona.quartz.nip01Core.metadata.MetadataEvent
import com.vitorpamplona.quartz.nip01Core.tags.isIndexableTagName
import com.vitorpamplona.quartz.utils.Hex

/**
 * Builds YQL over the `event` schema from an [EventQuery]. Returns null when
 * the query provably matches nothing (no valid 64-hex id/author, a
 * non-single-letter tag name, limit 0), so the caller answers empty (EOSE)
 * without asking Vespa.
 *
 * Injection safety: ids and authors reach the YQL only after 64-hex
 * validation; every other caller-supplied string is escaped ([quote]) or
 * passed out-of-band as a query parameter; trigram literals are filtered to
 * alphanumeric characters only.
 */
object EventYql {
    /**
     * Kinds whose documents NEVER carry `search_text`, so `search_text_gram`
     * ([FuzzyWordGroup.PHRASE_GRAM_FIELDS], derived from it) is empty on every one of them and a body phrase
     * restricted to them is provably no match.
     *
     * Provably no match is not free. MEASURED on production (#161, 445M docs,
     * 2026-10-08): `kind = 0 and search_text_gram contains phrase(…7 grams…)`
     * took 1.77 s to match 0 documents. Vespa drives an AND from its smallest
     * estimate, and the phrase's (its rarest trigram, ~10^6) undercuts kind 0's
     * 60M, so every position check runs BEFORE the kind is consulted; the kind
     * filter can only lead for kinds holding fewer documents than that. A
     * `kinds:[0]` search paid 1.4-1.9 s for this clause alone, against ~40 ms
     * for every other clause of the word group together.
     *
     * Kind 0 alone, deliberately, and pinned rather than mirrored: which kinds
     * fill which column is Quartz's call (`SearchFieldExtractor` dispatches on
     * the event CLASS, so there is no per-kind table to derive from), and
     * benchmark/README.md rejects copying that table for the profile columns.
     * This is narrower on both counts. A kind 0 extracts to the PROFILE shape,
     * which has no body slot at all — `SearchExtractorsTest` asserts every kind
     * here still comes out with `text == null`, through the factory, so the day
     * Quartz gives one a body the build fails. And a stale entry would cost only
     * partial-word body reach: the exact `search_text` clause still runs.
     */
    val BODYLESS_KINDS: Set<Int> = setOf(MetadataEvent.KIND)

    /** Vespa's built-in no-scoring profile — filters without a search term. */
    const val RANK_UNRANKED = "unranked"

    /** The DEFAULT search profile in event.sd: text relevance combined with concave trust. */
    const val RANK_SEARCH = "search"

    /** Pure text relevance, no trust (`sort:text`). */
    const val RANK_TEXT = "text"

    /** The ranking harness's two-phase text profile: [RANK_TEXT] with the tuned relevance reapplied in a second phase. */
    const val RANK_TEXT2 = "text2"

    /**
     * WHERE A SPLICED MEMBER IS SCORED — the profile that places a Trusted
     * List's member on the affiliation rung rather than deriving its score from
     * the list's.
     *
     * ONE profile, for [RANK_SEARCH] only, and the reason is the trust gate
     * rather than the ranking: a Trusted List and a NIP-85 assertion unpack
     * only for a reader whose own kind-10040 named their signer, so a read with
     * no `observer:` expands no declaration at all — and an `observer:` is
     * exactly what sends a query to [RANK_SEARCH]. A scored member therefore
     * cannot reach the [RANK_TEXT] ladder. The only thing an observerless read
     * expands is a NIP-32 label, which is ungated and carries no confidence, so
     * its subject wants no rung: it keeps its pointer's own score.
     */
    const val RANK_SPLICED_MEMBER = "spliced_member"

    /**
     * The rank feature carrying a member's 0..1 confidence to those profiles —
     * ONE number for the whole lookup, which is all a recall keyed by
     * (kind, author, d) can carry. The keyed shapes send [F_DOC_CONF] instead
     * and let each member's own weight ride in with its key.
     */
    const val F_MEMBER_CONF = "member_conf"

    /** Read the confidence per DOCUMENT (`rawScore`) rather than from [F_MEMBER_CONF]. */
    const val F_DOC_CONF = "doc_conf"

    /**
     * The reader's own trust floor as a HARD GATE on a spliced subject — see
     * [EventQuery.memberFloor] for why it cannot ride `min_rank` here. Sent only
     * on [RANK_SPLICED_MEMBER], the one profile that declares it.
     */
    const val F_MEMBER_FLOOR = "member_floor"

    /** The finding pointer's own relevance — the floor a subject is placed at a share of. 0 = no floor. */
    const val F_POINTER_REL = "pointer_rel"

    /**
     * The finding pointer's TEXT band — its relevance with the signer's trust
     * and the recency multiplier left out (`event.sd`'s text_score).
     *
     * Sent beside [F_POINTER_REL] because they answer different questions: the
     * relevance says where the POINTER belongs on the page, this says how much
     * the pointer's own words earned, and only the second may be handed to a
     * member. A member's trust is its own — the list's score for it, else its
     * own rank — never the trust of the key that signed the list.
     */
    const val F_POINTER_TEXT = "pointer_text"

    /** How far below its pointer a doubted subject may fall, as a fraction of the pointer's relevance. */
    const val F_SUBJECT_FLOOR_SPAN = "w_subject_floor_span"

    /**
     * The member profile matching what [q] itself ranked on — trust-multiplied
     * when the finding query carried a usable observer, plain text otherwise.
     *
     * Null when [q] ranks on neither ladder (a recency read, a plain recall):
     * those pages have no relevance to be comparable WITH, and the splice falls
     * back to the pointer's own order.
     */
    fun memberProfileOf(q: EventQuery): String? = if (profileOf(q) == RANK_SEARCH) RANK_SPLICED_MEMBER else null

    /**
     * NIP-01 recency order with the trust floor: score IS created_at,
     * below-floor authors dropped — the always-on spam gate for feeds, the
     * no-terms `filter:rank:` match-all, and the store's `sort:recent` search
     * (a search's own match set, ordered chronologically).
     *
     * MATCH-PHASE variant, keeping only the
     * newest ~[MATCH_PHASE_MAX_HITS] candidates per node before gating; [build]
     * demotes shapes the cut can't serve exactly to [RANK_RECENCY_GATED_EXACT],
     * and a degraded-and-unproven page reruns exact (VespaEventIndex.recallRoot).
     * The count-probe planner excludes both variants — its windows are proven
     * against the UNGATED match set, which the gate breaks.
     */
    const val RANK_RECENCY_GATED = "recency_gated"

    /** The full-scan variant of [RANK_RECENCY_GATED]: exact for every shape, but ranks every match — the fallback and the unlimited/deep shape, not the hot path. */
    const val RANK_RECENCY_GATED_EXACT = "recency_gated_exact"

    /** [buildLinkPeople]' lensed profile: the observer gate, scoring each link by its author's trust. */
    const val RANK_LINK_TRUST = "link_trust"

    /** `reputation.sd`'s profile scoring a pubkey by its rank cell under the lens ([buildTrustCells]). */
    const val RANK_TRUST_CELL = "trust_cell"

    /** Trust-sorted within each match tier, descending (`sort:rank`). */
    const val RANK_DESC = "rank_desc"

    /** Ascending trust within each (still-descending) match tier (`sort:rank:asc`). */
    const val RANK_ASC = "rank_asc"

    /** Verified-follower-count order within match tiers (`sort:followers`). */
    const val RANK_FOLLOWERS = "sort_followers"

    /**
     * Match-phase profile for LIMIT'D unranked recall: keeps only the
     * ~[MATCH_PHASE_MAX_HITS] newest candidates during matching. Selected only
     * when the limit sits [MATCH_PHASE_HEADROOM]x or more under max-hits, so
     * the true top-`limit` always survives the cut; the client accepts a
     * match-phase-degraded response only for this profile and [RANK_RECENCY_GATED].
     */
    const val RANK_RECENCY = "recency"

    /**
     * `max-hits` in event.sd's `recency` / `recency_gated` match-phase — the
     * per-CONTENT-NODE candidate depth, and the one number here an operator may
     * need to move: it is what decides [MATCH_PHASE_BAND], and a deployment
     * whose engine cuts harder than this build assumes can raise both.
     *
     * `VESPA_MATCH_PHASE_MAX_HITS` overrides it, and MUST be set to whatever the
     * SERVING schema says — the two are mirrors, not independent knobs, and a
     * value above the schema's would claim a depth the engine does not have.
     * `EngineTuning.matchPhaseMaxHits` on `open()` sets it strictly, for the
     * process (it is read by this `object`, which no store instance owns).
     */
    val MATCH_PHASE_MAX_HITS: Int get() = ProcessKnobs.matchPhaseMaxHits.value

    /**
     * A limit may use [RANK_RECENCY] only with this safety factor under
     * [MATCH_PHASE_MAX_HITS]. Vespa treats max-hits as a TARGET, not a
     * guarantee — a node may cut somewhat short of it — so the band leaves an
     * order of magnitude rather than riding the nominal depth.
     */
    const val MATCH_PHASE_HEADROOM = 10

    /**
     * The largest `limit` the match-phase profiles may serve. Past it a recall
     * is PAGED at this width (VespaEventIndex.pagedRecency) rather than asked
     * for in one oversized query — the caller's limit is never capped by it.
     *
     * It is stated once, here, because it is the number the client's overfetch
     * must respect: letting [VespaEventIndex]'s TIE_SLACK push a query over the
     * band silently moved the real ceiling to `band - TIE_SLACK` AND moved the
     * query onto a profile whose degradation the client refuses instead of
     * reconciling. MEASURED against a production cluster (2026-08-18): limit
     * 1936 served, limit 1937 refused outright.
     */
    val MATCH_PHASE_BAND: Int get() = MATCH_PHASE_MAX_HITS / MATCH_PHASE_HEADROOM

    /** The two-phase profiles in event.sd, each reranking its top [PROFILE_RERANK_COUNT] hits per content node. */
    val TWO_PHASE_PROFILES: Set<String> = setOf(RANK_SEARCH, RANK_TEXT2)

    /** event.sd's `rerank-count` on every profile in [TWO_PHASE_PROFILES]. */
    const val PROFILE_RERANK_COUNT = 1_000

    /**
     * The rerank window [q] is sent under [ranking]: the caller's own [EventQuery.rerankCount], else, for a page
     * deeper than the profile's window on a two-phase profile, the page's depth, so every hit it returns is
     * ordered by the same score. Per content node, which is what makes the page's depth enough on any cluster.
     */
    fun rerankCountOf(
        q: EventQuery,
        ranking: String,
    ): Int? = q.rerankCount ?: q.limit?.takeIf { it > PROFILE_RERANK_COUNT && ranking in TWO_PHASE_PROFILES }

    /** The query parameter that overrides the rank profile's match-phase `max-hits` for one request. */
    const val P_MATCH_PHASE_MAX_HITS = "ranking.matchPhase.maxHits"

    /** The fewest candidates a [RANK_RECENCY] query keeps per node, however small its limit. */
    const val MATCH_PHASE_MIN_HITS = 100

    /**
     * The match-phase depth a [RANK_RECENCY] read of [limit] asks for: [MATCH_PHASE_HEADROOM]
     * candidates per wanted hit, at least [MATCH_PHASE_MIN_HITS], at most the profile's
     * [MATCH_PHASE_MAX_HITS].
     *
     * The profile's depth is a CEILING, not a cost a small read should pay: the engine matches
     * and ranks every candidate it keeps, so a newest-1 read at the profile's 20,000 cost 5ms of
     * search where it costs 2ms at 100 (kinds 1/7/30023 over the 300k bench corpus, 2026-11-26),
     * and a limit-1 page needs one. The headroom is the same factor the band leaves under the
     * profile depth, for the same reason: max-hits is a target the engine may undershoot, and a
     * cut that comes back short costs an exact rerun. Exactness does not rest on it: [VespaEventIndex]
     * serves no answer the cut touched, and reads it again exact.
     */
    fun matchPhaseMaxHitsFor(limit: Int): Int = (limit.toLong() * MATCH_PHASE_HEADROOM).coerceIn(MATCH_PHASE_MIN_HITS.toLong(), MATCH_PHASE_MAX_HITS.toLong()).toInt()

    /**
     * Vespa's per-query match-thread override. The cluster config
     * (`numthreadspersearch` in services.xml) is the CEILING; this parameter
     * can only select a value at or below it, never above — which is what makes
     * it safe to send from a client that cannot see the serving config.
     *
     * WHY THE PARALLELISM IS OPT-OUT RATHER THAN OPT-IN. A relevance search for
     * a common word matches millions of postings and pays for every one of them
     * TWICE — once to match it, once to score it — so its latency is a straight
     * function of the match set and nothing about the request can shrink it
     * (measured on the production relay 2026-09-01: "nostr", kind 1, the limit
     * makes NO difference — 19.2s at limit 50, 19.4s at limit 1, 23.0s at limit
     * 500). Splitting that work across match threads is the one lever that cuts
     * it without cutting recall. The cheap shapes — plain recall, the
     * match-phase profiles, counts, the snapshot walk — are the opposite case:
     * they are already fast, they are what a relay serves thousands of per
     * second, and services.xml's own reasoning (one thread per query keeps the
     * cores saturated with INDEPENDENT queries) is about exactly them. So they
     * ask for one thread and the ranked search takes the ceiling.
     *
     * The match-phase profiles have a second, harder reason: their `max-hits`
     * cut is a PER-NODE depth this client mirrors ([MATCH_PHASE_MAX_HITS]) to
     * decide which limits it may serve. Whether Vespa applies that cut per node
     * or per thread is not something a query may be uncertain about, so these
     * profiles stay on the one thread the mirrored number was measured against.
     */
    const val MATCH_THREADS = "ranking.matching.numThreadsPerSearch"

    /** What [MATCH_THREADS] carries on every shape that is not a relevance search. */
    const val SINGLE_MATCH_THREAD = "1"

    /**
     * The query's language, named so the container does not DETECT it. With no language set, the
     * query container runs OpenNLP language detection over the query's terms on every request,
     * and for a read with no free text those terms are pubkeys, ids and tag values: measured on
     * replayed `#t` reads (32 clients, the same 1,000 reads, identical answers), naming it cut the
     * container's CPU 5% per YQL query. Sent only by [isTextFree] reads, whose every term is on a
     * `cased` attribute (id, pubkey, kind, created_at, tag_index, owner, expires_at, event.sd),
     * where no language processing applies, so the value cannot change what matches. A read with
     * search terms, phrases or exclusions keeps detection: there the language picks the stemming.
     */
    const val LANGUAGE = "model.language"

    /** [LANGUAGE]'s value for a text-free read. Any code would do; none reaches an attribute. */
    const val TEXT_FREE_LANGUAGE = "en"

    /** Whether [q] carries no free text: no search terms, phrases or exclusions ([LANGUAGE]). */
    fun isTextFree(q: EventQuery): Boolean = q.search.isNullOrBlank() && q.phrases.isEmpty() && q.notSearch.isEmpty()

    /**
     * Vespa's query-time SORTING DEGRADER. When a query's primary sort key is a
     * single-value numeric fast-search attribute — `created_at` here — Vespa
     * activates match-phase degradation BY DEFAULT, on EVERY rank profile
     * (docs.vespa.ai/en/reference/sorting.html; query parameter
     * `sorting.degrading`, default true). `unranked` is not exempt, which
     * [buildIdTime] assumed: a profile with no schema match phase still gets
     * one from the sort.
     *
     * MEASURED on staging 2026-09-12, the walk's exact shape (kind 1, unranked,
     * summary idtime, hits 20064, one match thread), only the window varied:
     *
     *     1d / 7d                           coverage 100%            0.07 to 0.21 s
     *     30d                               coverage   3%, cut       0.38 s  (refused)
     *     30d,  sorting.degrading=false     coverage 100%, 12.8M     0.93 to 1.0 s
     *     365d, sorting.degrading=false     coverage 100%, 104.9M    6.6 s
     *
     * The same flag on `recency` / `recency_gated`: identical degraded output,
     * coverage and latency — their schema `match-phase max-hits` governs, so
     * the parameter changes nothing there and is not sent there.
     *
     * What the refusal cost before this, per hour on the sync pod: 121 to 150
     * `walk.refused.match-phase`, 131 `walk.cut.narrowed`, 15 to 19
     * `walk.scan` at a mean of 17.9 minutes, 5 to 7 running at any moment,
     * 140 to 245 MB/s of document-store reads and 5 to 8 proton cores per
     * content node.
     *
     * NOT ON A PAGE OF UNKNOWN WIDTH (#253). Uncut, a sorted query holds every
     * match in memory on every node: 45 to 63 bytes a match, measured on a
     * six-node Vespa 8.733 cluster, where four concurrent uncut walks
     * OOM-killed all six nodes (60 MiB of headroom each) within 0.11 s and 229
     * bounded ones killed none. So a walk's page wider than one second
     * carries [WALK_SORT_MAX_HITS] instead of this flag, and the walk throws a cut answer away and asks a narrower
     * range (VespaEventIndex.visitIdsByCursor).
     *
     * SENT BY THE ID WALK ONLY. [build]'s unranked recall carries the same
     * sort and is refused the same way (VespaEventIndex.searchRoot), and stays
     * on the degrader by decision, not oversight: a deep-past client REQ over a
     * huge match set fails fast today (all-time kinds 1/6/7 at limit 100:
     * 0.03 s refused) and would instead run to completion (4.05 s, measured)
     * with the flag. Widening the scope is one line at the `order` clause
     * there; it wants its own measurement of what clients then pay.
     */
    const val SORT_DEGRADING = "sorting.degrading"

    /** What [SORT_DEGRADING] carries on the id walk. */
    const val SORT_DEGRADING_OFF = "false"

    /**
     * The match-phase depth ([P_MATCH_PHASE_MAX_HITS]) of an id-walk page that
     * lets the sorting degrader run ([SORT_DEGRADING]): what bounds the memory
     * a node spends sorting it.
     *
     * Sent explicitly because Vespa's own default is the query's `hits`
     * ceiling plus its offset ceiling, and the bundled query profile sets both
     * to Int.MAX, whose sum overflows.
     *
     * A cut is not certain at this depth: proton leaves a query alone while
     * it expects up to about five times as many matches (or under 0.2% of the
     * node's documents). So 100,000 allows a node about 500,000 sorted
     * matches, ~28 MB at 56 bytes each, and a walk of a few pages is still
     * asked open and answered whole. Not tuned past that arithmetic.
     */
    const val WALK_SORT_MAX_HITS = 100_000

    /**
     * The profiles that ask for [SINGLE_MATCH_THREAD]: unranked recall and both
     * match-phase profiles. Everything else here ranks text over a match set the
     * caller cannot bound, which is the shape parallelism exists for.
     *
     * `recency_gated_exact` is deliberately NOT here. It carries no match phase
     * — it gates and scores EVERY match — and it is the shape a `sort:recent`
     * search past the band falls to, measured at 14.5s against the production
     * relay where the match-phase variant of the same query took 1.4s.
     */
    private val SINGLE_THREADED_PROFILES = setOf(RANK_UNRANKED, RANK_RECENCY, RANK_RECENCY_GATED)

    /**
     * Whether [q] asks for one match thread — the profile says so, or the query
     * has already bounded its own match set by NAMING the documents it wants.
     *
     * The keyed shapes are the reference expansion's lookups: a label's subject,
     * a Trusted List's members, fetched by id or by (author, kind, d) with the
     * finding query's TERMS STRIPPED (SearchReferenceExpansion). They land on a
     * relevance profile — `spliced_member` places a member on its own rung — so
     * the profile alone would hand them the ceiling, and there is nothing there
     * to parallelise: a handful of keys is a handful of postings, and the
     * threads would cost more to start than the query costs to run. Several of
     * them run per searching REQ, so that is not a rounding error.
     */
    private fun singleMatchThread(
        q: EventQuery,
        ranking: String,
    ): Boolean = ranking in SINGLE_THREADED_PROFILES || q.ids.isNotEmpty() || q.idWeights.isNotEmpty() || q.authorWeights.isNotEmpty()

    /**
     * The summary fields needed to reconstruct an event
     * ([com.nosfabrica.vespa.eventstore.engine.doc.EventDoc.fromSummary]).
     * Selecting these instead of `*` omits the BM25 index fields — ~35% fewer
     * bytes on a plain 200-hit note scan, far more on long-form. The omitted
     * fields are index/ranking inputs, never part of the served event.
     */
    const val SUMMARY_FIELDS = "id, pubkey, created_at, kind, tags, content, sig, owner"

    /**
     * The document-summary in event.sd holding exactly [SUMMARY_FIELDS]: a query that
     * would name them is sent as `select *` on this class instead ([onSummaryClass]).
     */
    const val SUMMARY_EVENT = "nip01"

    /** [SUMMARY_FIELDS] as a list, the `fields` of a [SelectForm] that names them. */
    val SUMMARY_FIELD_LIST: List<String> = SUMMARY_FIELDS.split(", ")

    /** What an [idTimeOnly] read names. */
    val ID_TIME_FIELDS: List<String> = listOf("id", "created_at")

    /** The `select …` a read built here starts with, naming [SUMMARY_FIELDS]. */
    private const val SELECT_EVENT = "select $SUMMARY_FIELDS from "

    /**
     * [vq] as it goes on the wire: a read naming its fields in YQL becomes `select *` on the
     * summary class holding exactly those fields, which the query container neither parses a
     * field list for nor filters each hit by (event.sd, `nip01`). The answer's fields are the
     * same. [eventSummary] false (a schema predating `nip01`) leaves a full read as built.
     *
     * A read of an ID class ([ID_CLASSES]) goes as `select *` too, whatever the schema: the class
     * holds the id as one string or as its four words ([IdWords]), and a field list would have to
     * know which. Any other query is sent as it is.
     */
    fun onSummaryClass(
        vq: VespaQuery,
        eventSummary: Boolean,
    ): VespaQuery {
        if (vq.params["presentation.summary"] in ID_CLASSES && vq.yql.startsWith("select id")) {
            return vq.copy(yql = "select *" + vq.yql.substring(vq.yql.indexOf(" from ")), select = vq.select?.withFields(null))
        }
        if (!eventSummary || "presentation.summary" in vq.params || !vq.yql.startsWith(SELECT_EVENT)) return vq
        return vq.copy(
            yql = "select * from " + vq.yql.substring(SELECT_EVENT.length),
            params = vq.params + ("presentation.summary" to SUMMARY_EVENT),
            select = vq.select?.withFields(null),
        )
    }

    /**
     * The attribute-only document-summary in event.sd serving the existence
     * check ([buildExistence]) — keep in sync with the schema.
     */
    const val SUMMARY_DEDUP = "dedup"

    /**
     * [vq] projected to (id, created_at) off the attribute-only [SUMMARY_IDTIME]
     * summary: the same match, the same order, the same hits — but served from
     * memory, never the document store. The id-first fetch resolves a page with
     * this and reads full documents only for the ids that made it
     * (VespaEventIndex.recallSummaries).
     */
    fun idTimeOnly(vq: VespaQuery): VespaQuery =
        vq.copy(
            yql = vq.yql.replaceFirst("select $SUMMARY_FIELDS from ", "select id, created_at from ").replaceFirst(SELECT_ID_TIME_TAG, "select id, created_at from "),
            params = vq.params + ("presentation.summary" to SUMMARY_IDTIME),
            idRefs = false,
            select = vq.select?.withFields(ID_TIME_FIELDS),
        )

    /**
     * Which summary [vq]'s hits come off, where a hit is as large as its publisher made it: whole
     * documents, headers (their tags), or the walk's `tag_index`. Null for every other query,
     * whose hits are a few attributes. 1, 2 and 3, so the client can tell their sizes apart.
     */
    internal fun largeSummaryOf(vq: VespaQuery): Int? =
        when (vq.params["presentation.summary"]) {
            null -> {
                if (!vq.yql.startsWith(SELECT_EVENT)) {
                    null
                } else if (vq.headersOnly) {
                    2
                } else {
                    1
                }
            }

            SUMMARY_EVENT -> {
                1
            }

            SUMMARY_HEADER -> {
                2
            }

            SUMMARY_IDTIME_TAG -> {
                3
            }

            else -> {
                null
            }
        }

    private const val SELECT_ID_TIME_TAG = "select id, created_at, tag_index from "

    /**
     * The document-summary in event.sd holding an event without its `content` and `sig`
     * ([headersOnly]) — keep in sync with the schema.
     */
    const val SUMMARY_HEADER = "eventheader"

    /**
     * [vq] projected to [SUMMARY_HEADER], and UNORDERED: the caller ([EventIndex.visitHeaders])
     * promises no order, and `order by created_at` is what lets Vespa's sorting degrader cut an
     * answer ([SORT_DEGRADING]) smaller than its match set.
     */
    fun headersOnly(vq: VespaQuery): VespaQuery = onHeaderSummary(unordered(vq))

    /** [vq] projected to [SUMMARY_HEADER], in the order it asked for ([EventQuery.headersOnly]); one that asks for ids, not documents, as it is. */
    fun onHeaderSummary(vq: VespaQuery): VespaQuery {
        if ("presentation.summary" in vq.params || !vq.yql.startsWith(SELECT_EVENT)) return vq
        return vq.copy(
            yql = "select * from " + vq.yql.substring(SELECT_EVENT.length),
            params = vq.params + ("presentation.summary" to SUMMARY_HEADER),
            select = vq.select?.withFields(null),
        )
    }

    /** [vq] without its `order by created_at desc`, in both of its forms. */
    fun unordered(vq: VespaQuery): VespaQuery = vq.copy(yql = vq.yql.replace(TRAILING_ORDER, "$1"), select = vq.select?.unordered())

    /** The `order by` [build] writes on plain recall. */
    private const val NEWEST_FIRST_ORDER = " order by created_at desc"

    /** [NEWEST_FIRST_ORDER] where [build] puts it, at the end: a tag value may hold the same words. */
    private val TRAILING_ORDER = Regex("$NEWEST_FIRST_ORDER( limit \\d+)?$")

    // Attribute-only projections for snapshot walks — see buildIdTime.
    const val SUMMARY_IDTIME = "idtime"
    const val SUMMARY_IDTIME_TAG = "idtimetag"

    /** The attribute-only classes whose id is the form the schema keeps in memory ([onSummaryClass]). */
    private val ID_CLASSES = setOf(SUMMARY_DEDUP, SUMMARY_IDTIME, SUMMARY_IDTIME_TAG)

    /**
     * The (id, created_at[, tag_index]) projection a snapshot walk pages on:
     * attributes only, newest first, always UNRANKED, and with the engine's
     * sorting degrader turned OFF ([SORT_DEGRADING]) unless [sortMaxHits] is
     * set.
     *
     * With [sortMaxHits] the engine may cut the match set there instead of
     * sorting all of it, and a cut answer is REFUSED like any other cut: the
     * caller must ask again for less. `sampled` is dropped for that reason,
     * since a sample's reads accept a cut and a walk would take the cut page
     * for the end of the data.
     *
     * Unranked is load-bearing: the recency profile's match-phase caps
     * `totalCount` and can drop hits below its cut (see [buildCount]), which on
     * a walk that must be COMPLETE would lose events silently. Unranked
     * declares no match phase in the schema — but the `order by created_at
     * desc` alone activates Vespa's query-time degrader, and that is what cut
     * this walk to 3% coverage on staging. This comment used to say the
     * opposite ("unranked has no match phase, so the sort keeps full
     * coverage"), on the strength of a 6.0M-match filter over 42.8M docs that
     * answered whole. Both observations are real; what separates a 6.0M match
     * set that answered whole from a 12.8M one that was cut was not measured,
     * which is why the walk sends the flag rather than relying on a theory of
     * when the degrader engages.
     */
    fun buildIdTime(
        q: EventQuery,
        withDTag: Boolean = false,
        sortMaxHits: Int? = null,
    ): VespaQuery? {
        val params = LinkedHashMap<String, String>()
        val clauses = filterClauses(q, params) ?: return null
        val limit = q.limit?.let { if (it <= 0) return null else " limit $it" } ?: ""
        params["presentation.summary"] = if (withDTag) SUMMARY_IDTIME_TAG else SUMMARY_IDTIME
        params[MATCH_THREADS] = SINGLE_MATCH_THREAD
        if (sortMaxHits == null) params[SORT_DEGRADING] = SORT_DEGRADING_OFF else params[P_MATCH_PHASE_MAX_HITS] = sortMaxHits.toString()
        // A GATED WALK GATES. The walk is how a query's whole id set leaves the
        // engine (NIP-77 snapshots above all), and on `unranked` a lensed read
        // walked every author the lens drops: a reconcile declared through an
        // observer handed over exactly the corpus the observer gate exists to
        // withhold. `recency_gated_exact` drops below-floor authors engine-side
        // — the same `user_score >= min_rank` every trust profile gates on — and
        // scores by created_at alone, so the `order by` the cursor pages on is
        // unchanged; it declares no match-phase, so only the sort can cut the
        // walk, on the same terms as `unranked`. A walk is
        // termless (walksGated), so no text feature was emitted to strip.
        val gated = walksGated(q)
        if (gated) lensParams(q, params)
        return VespaQuery(
            yql = "select ${if (withDTag) "id, created_at, tag_index" else "id, created_at"} from event where ${whereOf(clauses)} order by created_at desc$limit",
            params = params,
            idRefs = !withDTag,
            ranking = if (gated) RANK_RECENCY_GATED_EXACT else RANK_UNRANKED,
            // A WALK'S PAGE, never the whole match set: `complete` here can only
            // mean "the engine searched every document". The served-every-match
            // half refused every page of any walk past its first, because real
            // Vespa's totalCount is the whole match set, not the page.
            completeCoverage = q.complete,
            sampled = q.sampled && sortMaxHits == null,
            // A client page streamed off the walk (VespaEventIndex.rawStream) takes the partial
            // answer its list read would take; a snapshot never sets it and stays strict.
            acceptsPartial = q.acceptsPartial,
            shape = clauseShape(q),
            authorFilter = authorFilterOf(q),
            sizeKey = sizeKeyOf(q),
        )
    }

    /**
     * The newest document at or before [now], as (id, created_at): where a store's DATA ends
     * (VespaEventIndex's data-end hint). A `hitLimit` range on the fast-search `created_at`
     * attribute, read from its sorted dictionary from [now] down — each node matches its one
     * newest document in range and nothing else, so the sort and the sorting degrader see one
     * hit. Not the `recency` match-phase: its cut keeps the newest `max-hits` documents by
     * `created_at` before the range filters them, so on a node holding that many future-dated
     * events every kept candidate is past [now] and the read comes back empty (the reason
     * [RECENT_UNTIL_HORIZON] exists). The floor is 0: a hint, which events before 1970 need not move.
     */
    fun buildNewestAtOrBefore(now: Long): VespaQuery =
        VespaQuery(
            yql = "select id, created_at from event where {hitLimit:1,descending:true}range(created_at, 0, $now) order by created_at desc limit 1",
            params = mapOf("presentation.summary" to SUMMARY_IDTIME, SORT_DEGRADING to SORT_DEGRADING_OFF, LANGUAGE to TEXT_FREE_LANGUAGE),
            ranking = RANK_UNRANKED,
            shape = "dataEnd",
        )

    /**
     * The oldest document stored, as (id, created_at): where a store's DATA starts
     * (VespaEventIndex's data-start hint). The same `hitLimit` range as
     * [buildNewestAtOrBefore], read from the other end of the `created_at` dictionary.
     */
    fun buildOldest(): VespaQuery =
        VespaQuery(
            yql = "select id, created_at from event where {hitLimit:1,descending:false}range(created_at, 0, ${Long.MAX_VALUE}) order by created_at asc limit 1",
            params = mapOf("presentation.summary" to SUMMARY_IDTIME, SORT_DEGRADING to SORT_DEGRADING_OFF, LANGUAGE to TEXT_FREE_LANGUAGE),
            ranking = RANK_UNRANKED,
            shape = "dataStart",
        )

    /**
     * Existence-only recall for the bulk-dedup preload: `select id` under
     * [SUMMARY_DEDUP], answered from the id ATTRIBUTES in memory — the disk
     * summary store never runs. No `order by` (membership is unordered), no
     * `limit` (an existence answer must be complete: a short page would be a
     * wrong write upstream). Null when no valid 64-hex id remains — the
     * constraint is unsatisfiable, so nothing exists (same contract as [build]).
     */
    fun buildExistence(ids: List<String>): VespaQuery? {
        val clause = hexIn("id", ids) ?: return null
        return VespaQuery(
            yql = "select id from event where $clause",
            params = mapOf("presentation.summary" to SUMMARY_DEDUP, MATCH_THREADS to SINGLE_MATCH_THREAD, LANGUAGE to TEXT_FREE_LANGUAGE),
            ranking = RANK_UNRANKED,
            shape = "ids",
        )
    }

    /**
     * How many documents have no id words ([IdWords]): the ones written before the schema derived
     * them. By `id_hi` itself, since the schema this is asked of has no [IdWords.KEY] yet; one
     * without the words at all answers 400. The deploy guard asks the same (`SchemaDeployer`).
     */
    fun buildWithoutIdWords(): VespaQuery =
        VespaQuery(
            yql = "select * from event where ${IdForm.WITHOUT_WORDS} limit 0 | all(output(count()))",
            params = mapOf(MATCH_THREADS to SINGLE_MATCH_THREAD, LANGUAGE to TEXT_FREE_LANGUAGE),
            ranking = RANK_UNRANKED,
            shape = "idWordsMissing",
        )

    /** The first of [buildWithoutIdWords]'s documents, with their docids: only Vespa's own `default` class carries those. */
    fun buildIdsWithoutWords(): VespaQuery =
        VespaQuery(
            yql = "select * from event where ${IdForm.WITHOUT_WORDS}",
            params = mapOf("presentation.summary" to "default", MATCH_THREADS to SINGLE_MATCH_THREAD, LANGUAGE to TEXT_FREE_LANGUAGE),
            ranking = RANK_UNRANKED,
            shape = "idWordsMissing",
        )

    /** Which of [ids] are stored WITH their words, on a schema carrying both forms: matched by the words, answered as `id`. Null when none is hex. */
    fun buildWithIdWords(ids: List<String>): VespaQuery? {
        val hexes = ids.filter(Hex::isHexKey)
        if (hexes.isEmpty()) return null

        fun word(i: Int) = hexes.joinToString(", ", "${IdWords.FIELDS[i]} in (", ")") { "${IdWords.word(it, i)}L" }
        return VespaQuery(
            yql = "select id from event where ${word(0)} and ${word(IdWords.FIELDS.lastIndex)}",
            params = mapOf("presentation.summary" to SUMMARY_DEDUP, MATCH_THREADS to SINGLE_MATCH_THREAD, LANGUAGE to TEXT_FREE_LANGUAGE),
            ranking = RANK_UNRANKED,
            shape = "ids",
        )
    }

    /**
     * True when [build] would auto-select [RANK_RECENCY] for [q]. The index
     * keys two behaviors on this: skipping the count-probe planner and
     * demoting to [RANK_UNRANKED] against a serving schema that predates the
     * profile. A deep-past `until` is EXCLUDED: the newest-first match-phase
     * cut lands above the wanted window and forces the full-scan rerun; those
     * shapes fall to the count-probe planner, whose windows anchor at `until`.
     */
    fun usesRecencyProfile(q: EventQuery): Boolean =
        q.ranking == null &&
            q.search.isNullOrBlank() &&
            q.phrases.isEmpty() &&
            (q.limit ?: 0) in 1..MATCH_PHASE_BAND &&
            (q.until == null || q.until >= nowOf(q) - RECENT_UNTIL_HORIZON)

    /**
     * The request's clock: [EventQuery.nowSecs] when the caller stamped one
     * (the store stamps one per REQ), else the wall clock.
     *
     * One clock per query, for the same reason the store stamps one per
     * request: profile SELECTION here and the recency RANKING in the schema
     * both ask "how old is this", and a query whose two answers disagree is a
     * query whose plan does not match its score. It also makes selection a
     * function of the request, so a test can pin a deep-past `until` without
     * pinning the machine's clock.
     */
    private fun nowOf(q: EventQuery): Long = q.nowSecs ?: (System.currentTimeMillis() / 1000)

    /** How far back an `until` may sit and still ride [RANK_RECENCY] — beyond it, pagination anchors take the planner path. */
    const val RECENT_UNTIL_HORIZON = 2_592_000L

    /**
     * True when [build] keeps a [RANK_RECENCY_GATED] query on the match-phase
     * variant instead of demoting it to [RANK_RECENCY_GATED_EXACT]. Same shape
     * gate as [usesRecencyProfile], but the headroom must also absorb the
     * gate's drops: a qualifying shape can still come back degraded-and-short
     * when too few of the newest candidates are trusted — that case reruns
     * exact (VespaEventIndex.recallRoot), paid only on heavily-spammed corpora
     * or near-empty trust graphs.
     *
     * SEARCH TERMS are admitted here (unlike [usesRecencyProfile], where a term
     * means a relevance profile owns the order): a `sort:recent` search ranks
     * by created_at like any other gated query, so the cut keeps exactly the
     * newest candidates it wants. In practice a term-bearing match set rarely
     * reaches max-hits, so the phase never engages.
     */
    fun usesGatedMatchPhase(q: EventQuery): Boolean =
        q.ranking == RANK_RECENCY_GATED &&
            (q.limit ?: 0) in 1..MATCH_PHASE_BAND &&
            (q.until == null || q.until >= nowOf(q) - RECENT_UNTIL_HORIZON)

    /**
     * The rank profile [build] will run [q] on. Stated separately because
     * `EventQuery.ranking` is NOT that answer: it is null for every ordinary
     * search, and the profile is then chosen from the query's SHAPE — above all
     * from whether an observer resolved, which picks [RANK_SEARCH] over
     * [RANK_TEXT]. A caller comparing the field instead of this reads two
     * different profiles as one, and the only thing that turns on that question
     * is whether two queries' scores share a scale
     * (NostrSemanticsStore.recallOrdered) — where being wrong interleaves them.
     */
    fun profileOf(q: EventQuery): String {
        // Trust ranking needs an observer: without one, an unguarded min_rank
        // would gate every hit against a zero score and return nothing — so a
        // search with no observer defaults to pure text and emits neither
        // feature. An explicit sort:/filter: keeps its profile but loses trust.
        val requested =
            q.ranking ?: when {
                usesRecencyProfile(q) -> RANK_RECENCY

                // Phrases are search text: a phrase-only query ranks like any
                // search. Only notSearch-free-and-text-free recall is plain.
                q.search.isNullOrBlank() && q.phrases.isEmpty() -> RANK_UNRANKED

                q.observer?.lowercase()?.takeIf(Hex::isHexKey) != null -> RANK_SEARCH

                else -> RANK_TEXT
            }
        // The match-phase cut is only sound for shapes [usesGatedMatchPhase]
        // admits — others would silently lose every hit older than the newest
        // ~max-hits candidates, so they demote to the full-scan variant.
        return if (requested == RANK_RECENCY_GATED && !q.keepMatchPhase && !usesGatedMatchPhase(q)) RANK_RECENCY_GATED_EXACT else requested
    }

    /**
     * THE FLOOR [q]'s LENS ENFORCES, or null when its reads gate nobody — the
     * one answer to "who is gated" that the stored page, the id walk, a NIP-77
     * snapshot and a relay's live gate all read, so they cannot disagree.
     *
     * Gated: a hex observer to read the lens through, a floor above 0, and a
     * profile whose first phase drops `user_score < min_rank` — the recency-gated
     * pair, the three trust sorts, and the default `search` profile (whose
     * `wot_mult()` is 0 below the floor). Not gated: no observer ([build] sends
     * no lens), `sort:text` (the `text` profile reads none), plain recall, and a
     * floor of 0 or less — every rank cell is 0..100, so `include:spam`'s 0 admits
     * every author and a gate there could only cost reads.
     */
    fun gateFloor(q: EventQuery): Double? {
        if (q.observer?.lowercase()?.takeIf(Hex::isHexKey) == null) return null
        val floor = q.minRank?.takeIf { it > 0.0 } ?: return null
        return when (profileOf(q)) {
            RANK_RECENCY_GATED, RANK_RECENCY_GATED_EXACT, RANK_DESC, RANK_ASC, RANK_FOLLOWERS, RANK_SEARCH -> floor
            else -> null
        }
    }

    /**
     * Whether [buildIdTime] walks [q] through the observer gate: a query that
     * gates ([gateFloor]) with no search text — the walk's where clause has no
     * text ranking to offer, and a searching read is a relevance question the
     * walk does not answer. A trust SORT walks gated too: the walk's order is
     * created_at whatever the profile, but its SET is the sort's, whose gate is
     * the same floor — so an unlimited walk of it is exactly its gated set.
     */
    fun walksGated(q: EventQuery): Boolean = q.search.isNullOrBlank() && q.phrases.isEmpty() && gateFloor(q) != null

    /**
     * WHETHER ANYTHING [q] COMPILES TO CAN READ ITS LENS — its observer, [EventQuery.rankKey] or
     * [EventQuery.followersKey]. False means every builder here sends the same request whoever the
     * observer is and whatever lens it resolved to (`EventYqlTest` holds every builder to that), so a
     * store need not resolve a lens for it at all — and must not, when the lookup can fail: a read
     * that cannot use the lens would then fail for a signed-in caller and answer an anonymous one.
     *
     * The readers it covers: a trust or text profile in [build] (a `sort:`, or text making it
     * [RANK_SEARCH]); the gated walk ([walksGated], [gateFloor]); the link builders ([isLensed], a
     * gated `ranking`); and, in the store, everything keyed on a ranked or searching read — the
     * `sort:links` rerank and the reference expansion. A SUPERSET, deliberately cheap to state: a
     * `sort:text` or `include:spam sort:recent` read sends lens features nothing scores by, and is
     * counted as reading them.
     */
    fun readsLens(q: EventQuery): Boolean = q.ranking != null || q.search != null || q.phrases.isNotEmpty() || gateFloor(q) != null

    /**
     * Whether a LIMIT'D walk of [q] is the page its read serves: plain recall,
     * or the recency-gated pair, whose score IS created_at — the newest N either
     * way. A trust sort's first N are its most trusted, not its newest, so a
     * limit'd one is a search, never a walk.
     */
    fun walksInOrder(q: EventQuery): Boolean = q.search.isNullOrBlank() && q.phrases.isEmpty() && (q.ranking == null || q.ranking == RANK_UNRANKED || q.ranking == RANK_RECENCY || q.ranking == RANK_RECENCY_GATED || q.ranking == RANK_RECENCY_GATED_EXACT)

    /**
     * The lens a trust profile reads, as query features. The tensors are keyed
     * by SERVICE: the lens is the observer's resolved provider per dimension,
     * and an unresolved one is the empty tensor — "trusts nobody", score 0 —
     * never the observer's own key, which no card is keyed under.
     */
    private fun lensParams(
        q: EventQuery,
        params: MutableMap<String, String>,
    ) {
        params["ranking.features.query(user_q)"] = q.rankKey?.takeIf(Hex::isHexKey)?.let { "{$it:1.0}" } ?: "{}"
        params["ranking.features.query(followers_q)"] = q.followersKey?.takeIf(Hex::isHexKey)?.let { "{$it:1.0}" } ?: "{}"
        q.minRank?.let { params["ranking.features.query(min_rank)"] = it.toString() }
    }

    /**
     * THE PROFILE A COUNT MUST RUN ON, or null when the query needs no profile
     * at all and the unranked grouping counts it exactly ([buildCount]).
     *
     * A count is "how many documents would this query serve", and for a ranked
     * query that is NOT the size of the match set: the trust profiles map a
     * below-floor author to the sentinel and `rank-score-drop-limit` deletes the
     * hit, so the served count is strictly smaller. Vespa reports the served
     * number as the response's own `totalCount` ([SearchRootFields]) — once
     * the ranking pass has run, which a `hits=0` query may skip (it does on
     * Vespa 8.731, see VespaEventIndex.count) — which is why a count on those
     * profiles is one ONE-hit query rather than a page the caller has to
     * materialize and measure.
     *
     * The two MATCH-PHASE profiles are the exception, and they split:
     *
     *  - [RANK_RECENCY] gates nothing — its score IS `created_at` and it drops
     *    no hit — so the served count equals the match count and the unranked
     *    grouping already answers it exactly, for less. It maps to null rather
     *    than to itself because its match phase would CAP `totalCount`
     *    (10x+ undercount; the same trap [buildCount]'s missing `order by`
     *    avoids).
     *  - [RANK_RECENCY_GATED] does gate, so it cannot fall back to the grouping
     *    — but its own `totalCount` is capped by the same match phase. It counts
     *    on the full-scan twin ([RANK_RECENCY_GATED_EXACT]), which applies the
     *    identical gate and carries no cut.
     */
    fun countProfileOf(q: EventQuery): String? =
        when (val profile = profileOf(q)) {
            RANK_UNRANKED, RANK_RECENCY -> null
            RANK_RECENCY_GATED -> RANK_RECENCY_GATED_EXACT
            else -> profile
        }

    fun build(q: EventQuery): VespaQuery? {
        val params = LinkedHashMap<String, String>()
        val ranking = profileOf(q)
        val clauses = filterClauses(q, params, bodyPhrase = ranking == RANK_SEARCH) ?: return null

        val observer = q.observer?.lowercase()?.takeIf(Hex::isHexKey)
        if (ranking != RANK_UNRANKED && ranking != RANK_RECENCY && observer != null) lensParams(q, params)
        // A MEMBER PROFILE WITHOUT AN OBSERVER WOULD SATURATE, not degrade.
        // wot_mult() reads `min_rank`, which defaults to -1e9 so the gate in
        // the rank_* profiles is a no-op; with no user_q the member's
        // user_score() is 0, and `0 - (-1e9)` clamps to 100 — the TOP of the
        // trust curve, for every member equally. Pinning the floor to 0 makes
        // an unlensed member score its rung times 1.0, which is what "no trust
        // signal" should mean.
        if (ranking == RANK_SPLICED_MEMBER && observer == null) {
            params["ranking.features.query(min_rank)"] = "0.0"
        }
        // The query instant for recency ranking (docs/recency-ranking.md).
        // Stamped by the CLIENT rather than read from Vespa's own `now` so a
        // score is a function of the request and not of the second it arrived
        // in: positions stay pinnable as the corpus ages, every content node
        // scores one query against one instant, and a reported ranking can be
        // replayed later. Sent on everything that ranks text; the two profiles
        // excluded here rank by created_at ALONE, where an instant means
        // nothing (and the gated pair strips it below with the text features).
        if (ranking != RANK_UNRANKED && ranking != RANK_RECENCY) {
            params[F_NOW_SECS] = nowOf(q).toString()
        }
        // A recency read's match-phase depth follows its limit (see [matchPhaseMaxHitsFor]).
        // Only the ungated profile: the gated one drops untrusted candidates AFTER the cut, so a
        // tighter cut there would come back short, and rerun exact, far more often.
        if (ranking == RANK_RECENCY) q.limit?.let { params[P_MATCH_PHASE_MAX_HITS] = matchPhaseMaxHitsFor(it).toString() }
        // The gated profiles are STANDALONE (see event.sd): they declare the two
        // trust inputs, score by created_at, and read no text signal at all. The
        // term-weighting features [filterClauses] emits alongside a search term
        // therefore have nothing to weigh here — `sort:recent` is the one shape
        // that brings terms to this profile — so they are dropped rather than
        // shipped to a profile that never declares them.
        if (ranking == RANK_RECENCY_GATED || ranking == RANK_RECENCY_GATED_EXACT) {
            params.keys.removeAll(TEXT_RANK_FEATURES)
        }
        // The store's per-shape recency weight (EventQuery.recencyWeight) — on the
        // one profile whose recency_mult() reads it, so no other profile is sent
        // an input it does not declare.
        if (ranking == RANK_SEARCH) q.recencyWeight?.let { params[F_W_RECENCY] = it.toString() }
        // The store's topical intent (EventQuery.topical), on the one profile
        // that reads it, and only when it moves anything: 0 is the default.
        if (ranking == RANK_SEARCH) q.topical?.takeIf { it > 0.0 }?.let { params[F_TOPICAL] = it.toString() }
        // Two-phase profiles only; the engine ignores it elsewhere.
        rerankCountOf(q, ranking)?.let { params["ranking.rerankCount"] = it.toString() }
        // Harness overrides last, so a sweep can also move a feature the
        // builder just set (min_rank, now_secs) — that is what a sweep is for.
        // The NAME is validated here, not trusted: every other caller-supplied
        // string in this builder is escaped or travels out-of-band, and a
        // parameter name must not be the one hole in that.
        q.rankFeatures.forEach { (name, value) ->
            require(RANK_FEATURE_NAME.matches(name)) { "illegal rank feature name: $name" }
            params["ranking.features.query($name)"] = value.toString()
        }

        // Only the member profile declares it, and only a reader who asked for a
        // floor sends one (EventQuery.memberFloor).
        if (ranking == RANK_SPLICED_MEMBER) {
            q.memberFloor?.let { params["ranking.features.query($F_MEMBER_FLOOR)"] = it.toString() }
        }

        if (singleMatchThread(q, ranking)) params[MATCH_THREADS] = SINGLE_MATCH_THREAD

        val where = whereOf(clauses)
        // Plain recall orders newest first; anything ranked keeps Vespa's
        // score order. created_at ONLY — an engine-side id tiebreak (compound
        // sort on the id STRING attribute) paid UCA collation over the whole
        // match set (measured 0.22s -> 1.3s on 2M matches). The client
        // restores the exact `created_at desc, id asc` contract from the
        // RETURNED page instead — see VespaEventIndex.recallSummaries.
        // This sort also invites Vespa's own match-phase cut on `unranked`,
        // which the client refuses; only the id walk opts out — see
        // [SORT_DEGRADING] for the measurement and why the scope stops there.
        val newestFirst = ranking == RANK_UNRANKED || ranking == RANK_RECENCY
        val order = if (newestFirst) NEWEST_FIRST_ORDER else ""
        val limit = q.limit?.let { if (it <= 0) return null else " limit $it" } ?: ""
        return VespaQuery(
            yql = "select $SUMMARY_FIELDS from event where $where$order$limit",
            params = params,
            ranking = ranking,
            complete = q.complete,
            sampled = q.sampled,
            acceptsPartial = q.acceptsPartial,
            headersOnly = q.headersOnly,
            shape = clauseShape(q),
            authorFilter = authorFilterOf(q),
            select = if (selectable(q)) SelectForm(q, SUMMARY_FIELD_LIST, newestFirst, q.limit) else null,
            sizeKey = sizeKeyOf(q),
        )
    }

    /**
     * [VespaQuery.sizeKey] for [q]: its kinds, in any order. A filter naming many kinds, or none,
     * is 0, "any kind": the sets a client may spell are endless, and a mixed one has no size of its own.
     */
    fun sizeKeyOf(q: EventQuery): Int = if (q.kinds.isEmpty() || q.kinds.size > MAX_SIZED_KINDS) 0 else q.kinds.toSortedSet().hashCode()

    private const val MAX_SIZED_KINDS = 8

    /**
     * An EXACT-count query: same filters, a grouping `count()`, NO `order by` —
     * attribute sorting trips Vespa's match-phase on a large corpus and caps
     * `totalCount` (10x+ undercount; the mechanism is the sorting degrader,
     * [SORT_DEGRADING]). Grouping over the unranked match set is exact.
     */
    fun buildCount(q: EventQuery): VespaQuery? = grouping(q, "all(output(count()))")

    /**
     * DISTINCT authors of the match set, aggregated server-side, each leaf group
     * carrying its doc count. No `max()`: EVERY distinct author comes back;
     * [grouping] and the bundled query profile disable the engine's group
     * ceilings, since a truncated author set would make the orphan-score sweep
     * silently under-delete.
     */
    fun buildDistinctAuthors(q: EventQuery): VespaQuery? = grouping(q, "all(group(pubkey) each(output(count())))")

    /**
     * DISTINCT values of a single-letter tag across the match set, aggregated
     * server-side off `tag_index`, each leaf group carrying its doc count.
     *
     * ONE [letter], kept by the engine: `tag_index` holds derived `"<letter>:<value>"` pairs and
     * a grouping meets every pair of every match, so without the filter a relay list's other tags
     * were groups too, each one held by the query container. The pattern must match a whole value,
     * line breaks and all. It is a LOSSY projection — single-letter names, first values only, and nothing of
     * the tag beyond the value — which is exactly why this is only sound for a
     * one-letter tag read at position 1 with no condition on the rest of the
     * tag. [EventIndex.distinctTagIndexValues] owns those preconditions;
     * anything else must take the tags projection instead and read whole tags.
     *
     * At most [max] groups, in no useful order: the caller asks for one more than it accepts and
     * refuses a full answer, since a truncated url set would silently narrow whatever asked for it.
     */
    fun buildDistinctTagValues(
        q: EventQuery,
        letter: Char,
        max: Int,
    ): VespaQuery? = grouping(q, """all(group(tag_index) filter(regex("(?s)$letter:.*", tag_index)) max($max) each(output(count())))""")

    /**
     * Each of [authors]' newest stored [kind] — `EventIndex.newestVersions` — as
     * ONE grouping read entirely off attributes: author -> its single newest
     * `created_at` -> every id at that second.
     *
     * A grouping, not the `idtime` summary: that summary is (id, created_at),
     * so a hit there cannot say whose version it is, and adding `pubkey` to it
     * would make every snapshot walk pay for a field none of them reads. Here
     * no hit and no summary is produced at all.
     *
     * `max(1)` with `order(-max(created_at))` keeps one second per author, and
     * the merge across content nodes is exact for it (each node's newest second
     * is a candidate; the global newest is the max of the candidates). The ids
     * at that second come back WHOLE — no `max()` — because the tiebreak is the
     * lowest id and the grouping cannot order groups by a string; the reader
     * takes the minimum (GroupingResults.newestPerAuthor). A tie inside one
     * author's replaceable second is drift, so that list is almost always one.
     *
     * The author list caps nothing: one group per author that HAS a version,
     * which the caller sized. Null when no author is a usable key.
     */
    fun buildNewestVersions(
        kind: Int,
        authors: List<String>,
    ): VespaQuery? {
        if (authors.isEmpty()) return null
        return grouping(
            EventQuery(kinds = listOf(kind), authors = authors),
            NEWEST_VERSIONS,
        )
    }

    private const val NEWEST_VERSIONS = "all(group(pubkey) each(all(group(created_at) max(1) order(-max(created_at)) each(${IdWords.GROUP_ID}))))"

    private const val VERSION_CENSUS = "all(group(pubkey) each(output(count()) all(group(created_at) max(1) order(-max(created_at)) each(${IdWords.GROUP_ID}))))"

    /** The two groupings whose ids [IdWords.onWords] groups by word. */
    internal val VERSION_PIPELINES = listOf(NEWEST_VERSIONS, VERSION_CENSUS)

    /**
     * [buildNewestVersions] and each author's version COUNT in the same
     * grouping — `EventIndex.versionCensus`: one round trip, and one snapshot,
     * where the newest-version and count-by-author groupings were two queries
     * that a write landing between them could set at odds. `output(count())`
     * on the author group counts every version that author holds; the nested
     * groups are [buildNewestVersions]' own.
     */
    fun buildVersionCensus(
        kind: Int,
        authors: List<String>,
    ): VespaQuery? {
        if (authors.isEmpty()) return null
        return grouping(
            EventQuery(kinds = listOf(kind), authors = authors),
            VERSION_CENSUS,
        )
    }

    /**
     * The PEOPLE half of [EventIndex.scoreLinks]: the documents [linkers] would
     * serve that carry any of [keys] in `tag_index`, grouped key -> author ->
     * kind, each kind group carrying its count and `sum(relevance())` — under the
     * lens, the author's summed trust. Zap receipts are left out
     * ([buildLinkZaps] reads them): their author is the recipient's LNURL server,
     * not a person who engaged.
     *
     * The key clause is an OR over every letter at once (`tag_index in ("e:…",
     * "a:…")`), which no [EventQuery] can say — its `tags` AND across names, as
     * NIP-01 does — so it is written here rather than smuggled through [linkers].
     *
     * The grouping carries a `filter(regex())` naming exactly [keys]. Without it
     * `group(tag_index)` builds a group for EVERY element of every matched
     * document's array — a reply's whole `p` list, its thread root, its client
     * tag — and that is where the time goes: measured on real search pages
     * (benchmark/README.md, "Trusted links per search hit"), 6,137 groups for
     * the 26 that mattered, 117 ms against 17 ms with the filter. (Inside a key's
     * group, `tag_index` is that key alone — Vespa binds a grouped multivalue
     * attribute to the group's value — which is why the zapper, another element
     * of the same array, cannot be grouped here and has a query of its own.)
     *
     * GATED AND TRUST-SCORED: a lensed [linkers] ([isLensed]) runs on
     * [RANK_LINK_TRUST] — the exact gate of [RANK_RECENCY_GATED_EXACT], whose
     * `rank-score-drop-limit` removes a below-floor author before the grouping
     * sees it, with the author's rank cell as the score. Anything else runs
     * unranked, where the sum is 0 and means nothing. That the drop happens
     * before grouping even at `hits=0` is the engine's behavior, not a promise of
     * this builder — `TrustedLinksIT` pins it.
     *
     * Null when nothing can match: no key a document could hold, or [linkers]
     * provably empty.
     */
    fun buildLinkPeople(
        keys: Collection<String>,
        linkers: EventQuery,
    ): VespaQuery? {
        val usable = keys.filter(::isLinkKey).distinct()
        if (usable.isEmpty()) return null
        val pattern = usable.joinToString("|", prefix = "^(?:", postfix = ")$") { regexLiteral(it) }
        val pipeline =
            "all(group(tag_index) filter(regex(${quote(pattern)}, tag_index)) " +
                "each(all(group(pubkey) each(all(group(kind) each(output(count(), $LINK_TRUST_SUM)))))))"
        val q = linkers.copy(limit = null)
        val clause = "${keyClause(usable)} and !(kind = $ZAP_RECEIPT_KIND)"
        return grouping(q, pipeline, extra = clause, ranking = if (isLensed(q)) RANK_LINK_TRUST else RANK_UNRANKED)
    }

    /**
     * The ZAP half of [EventIndex.scoreLinks]: the zap receipts [linkers] would
     * serve that carry any of [keys], as hits on the attribute-only `idtimetag`
     * summary — `tag_index` is where the receipt's `P` (the zapper) and the keys
     * it links to both live, and only a document read has both at once. Under
     * the lens the same [RANK_LINK_TRUST] gate applies to the receipt's SIGNER
     * (an LNURL server the observer does not trust is a receipt anyone could
     * have forged), and the hit's relevance is that signer's cell. No `order by`
     * and no limit: every receipt, one round trip.
     */
    fun buildLinkZaps(
        keys: Collection<String>,
        linkers: EventQuery,
    ): VespaQuery? {
        val usable = keys.filter(::isLinkKey).distinct()
        if (usable.isEmpty()) return null
        val q = linkers.copy(limit = null)
        if (q.kinds.isNotEmpty() && ZAP_RECEIPT_KIND !in q.kinds) return null
        val params = LinkedHashMap<String, String>()
        val clauses = filterClauses(q, params) ?: return null
        val ranking = if (isLensed(q)) RANK_LINK_TRUST else RANK_UNRANKED
        if (ranking != RANK_UNRANKED) {
            lensParams(q, params)
            params.keys.removeAll(TEXT_RANK_FEATURES)
        }
        params["presentation.summary"] = SUMMARY_IDTIME_TAG
        params[MATCH_THREADS] = SINGLE_MATCH_THREAD
        return VespaQuery(
            yql = "select id, tag_index from event where ${whereOf(clauses + keyClause(usable) + "kind = $ZAP_RECEIPT_KIND")}",
            params = params,
            ranking = ranking,
            acceptsPartial = q.acceptsPartial,
            shape = clauseShape(q),
            authorFilter = authorFilterOf(q),
        )
    }

    /**
     * [pubkeys]' rank cells under [rankKey], as the hits' relevance — the
     * `trust_cell` profile of `reputation.sd`, one query for a whole page's
     * zappers. An author with no reputation document is simply not a hit.
     */
    fun buildTrustCells(
        pubkeys: Collection<String>,
        rankKey: String,
    ): VespaQuery? {
        val hexes = pubkeys.map { it.lowercase() }.filter(Hex::isHexKey).distinct()
        if (hexes.isEmpty() || !Hex.isHexKey(rankKey)) return null
        return VespaQuery(
            yql = "select pubkey from reputation where pubkey in (${hexes.joinToString(", ") { "\"$it\"" }})",
            params = mapOf("ranking.features.query(user_q)" to "{${rankKey.lowercase()}:1.0}", MATCH_THREADS to SINGLE_MATCH_THREAD),
            ranking = RANK_TRUST_CELL,
        )
    }

    /** Whether a link query reads trust: a hex observer, through the observer gate's ranking. */
    fun isLensed(q: EventQuery): Boolean = q.observer?.lowercase()?.takeIf(Hex::isHexKey) != null && (q.ranking == RANK_RECENCY_GATED || q.ranking == RANK_RECENCY_GATED_EXACT)

    private fun keyClause(keys: List<String>): String = keys.joinToString(", ", prefix = "tag_index in (", postfix = ")") { quote(it) }

    /** NIP-57's zap receipt — the link kind whose person is not its author ([buildLinkZaps]). */
    const val ZAP_RECEIPT_KIND = 9735

    /** The grouping output [buildLinkPeople] sums each kind's linker trust with — also its key in the response's `fields`. */
    const val LINK_TRUST_SUM = "sum(relevance())"

    /** A `"<letter>:<value>"` key `tag_index` could hold: an indexable one-letter name, a value, nothing [quote] cannot render. */
    private fun isLinkKey(key: String): Boolean = key.length > 2 && key[1] == ':' && isIndexableTagName(key.substring(0, 1)) && isQuotable(key)

    /**
     * [s] as a regex matching only itself. ASCII punctuation is escaped and
     * nothing else: a hex id needs no escape at all, an address only its
     * colons' neighbours (`kind:pubkey:d`, where `d` is caller text), and
     * escaping a letter or a non-ASCII character would turn it INTO a regex
     * escape sequence rather than out of one.
     */
    private fun regexLiteral(s: String): String =
        buildString(s.length) {
            for (c in s) {
                if (c.code < 128 && !c.isLetterOrDigit() && c != ' ') append('\\')
                append(c)
            }
        }

    /**
     * The shared shape of every aggregation query: the filter WHERE clause,
     * `limit 0`, the [pipeline] grouping, NO `order by` (attribute sorting
     * trips match-phase and caps totals), unranked. Null when the filter
     * provably matches nothing.
     *
     * The per-request group ceilings are disabled ([UNLIMITED_GROUPS]) so an
     * aggregation answers over the WHOLE match set — a `max()`-less pipeline
     * otherwise returns `grouping.defaultMaxGroups` groups (TEN). The third
     * ceiling, `grouping.globalMaxGroups`, must be disabled too but CANNOT be
     * sent per-request (Vespa 400s any request carrying it): it lives in the
     * bundled query profile (`engine/app/search/query-profiles/default.xml`),
     * and a deployment that replaces that profile must carry the field over.
     */
    private fun grouping(
        q: EventQuery,
        pipeline: String,
        /** One more WHERE clause the [EventQuery] cannot express ([buildLinkPeople]' cross-letter key OR). */
        extra: String? = null,
        /**
         * The profile the grouping runs under — [RANK_UNRANKED] for every
         * aggregation but a gated one ([buildLinkPeople]), whose drop-limit is
         * what removes below-floor documents before they are grouped.
         */
        ranking: String = RANK_UNRANKED,
        /** The document type grouped: `event`, or `reputation` for [buildGrouping]'s trust counts. */
        source: String = EVENT_SOURCE,
    ): VespaQuery? {
        // A present limit <= 0 is the "matches nothing" sentinel (as in [build]);
        // a positive limit is about hits, not the grouping, so it is ignored.
        if (q.limit != null && q.limit <= 0) return null
        val params = LinkedHashMap<String, String>()
        val clauses = filterClauses(q, params) ?: return null
        val where = whereOf(if (extra == null) clauses else clauses + extra)
        if (ranking != RANK_UNRANKED && q.observer?.lowercase()?.takeIf(Hex::isHexKey) != null) {
            lensParams(q, params)
            // The gated profiles read no text signal (see [build]).
            params.keys.removeAll(TEXT_RANK_FEATURES)
        }
        params["grouping.defaultMaxGroups"] = UNLIMITED_GROUPS
        params["grouping.defaultMaxHits"] = UNLIMITED_GROUPS
        params[MATCH_THREADS] = SINGLE_MATCH_THREAD
        return VespaQuery(
            yql = "select * from $source where $where limit 0 | $pipeline",
            params = params,
            ranking = ranking,
            acceptsPartial = q.acceptsPartial,
            shape = clauseShape(q),
            authorFilter = if (source == EVENT_SOURCE) authorFilterOf(q) else null,
        )
    }

    /** The event document type — every query here but [buildGrouping]'s reputation counts. */
    const val EVENT_SOURCE = "event"

    /** The trust projection's parent documents, one per scored pubkey (`reputation.sd`). */
    const val REPUTATION_SOURCE = "reputation"

    /**
     * A CALLER'S OWN grouping [pipeline] over [q]'s match set — the generic
     * aggregation behind `EngineReads.group`, for statistics whose shape is
     * the caller's (a dashboard's charts) and whose plumbing must not be: the
     * same [grouping] every aggregation here rides, so the group ceilings are
     * off, no `order by` trips the match phase, the profile is unranked, and
     * the WHERE clause is compiled from an [EventQuery] rather than written
     * against the schema's field names by a consumer.
     *
     * [pipeline] is Vespa grouping language, `all(...)` or `each(...)`, and is
     * sent as written: what it names (`created_at`, `pubkey`, `kind`,
     * `tag_index`, `time.date(created_at)`) is the schema's vocabulary, which
     * is the caller's to keep in step — the field names are part of this
     * store's public surface the day a pipeline reads them. A second `|` would
     * chain another grouping into the same response, so it is refused: one
     * read, one tree.
     *
     * [REPUTATION_SOURCE] takes no filter: the event fields an [EventQuery]
     * compiles to do not exist on that document type, so a filtered reputation
     * grouping is refused rather than sent to fail. Null when [q] provably
     * matches nothing.
     */
    fun buildGrouping(
        q: EventQuery,
        pipeline: String,
        source: String = EVENT_SOURCE,
    ): VespaQuery? {
        val p = pipeline.trim()
        require(p.startsWith("all(") || p.startsWith("each(")) { "a grouping pipeline starts with all( or each(, was: ${p.take(80)}" }
        require(!chainsAnother(p)) { "one grouping per read: the pipeline may not chain another with '|'" }
        require(source == EVENT_SOURCE || source == REPUTATION_SOURCE) { "unknown document type '$source'" }
        require(source == EVENT_SOURCE || q == EventQuery()) { "a reputation grouping takes no filter: the event fields do not exist on reputation documents" }
        return grouping(q, p, source = source)
    }

    /** Whether [pipeline] has a `|` outside a quoted string — a regex `filter` may carry one inside its quotes. */
    private fun chainsAnother(pipeline: String): Boolean {
        var quoted = false
        var i = 0
        while (i < pipeline.length) {
            when (pipeline[i]) {
                '\\' -> i++
                '"' -> quoted = !quoted
                '|' -> if (!quoted) return true
            }
            i++
        }
        return false
    }

    /** The trigram-net weight for the query's words (text_relevance's `w_gram`). */
    private const val F_W_GRAM = "ranking.features.query(w_gram)"

    /** The typed words as one body phrase, for the rank-only item behind event.sd's body_phrase(). */
    private const val P_BODY_PHRASE = "bp"

    /** The typed words joined ("pico8"), set by [FuzzyWordGroup.clause]; also the rank-only joined_phrase term. */
    private const val P_JOINED = "wj"

    /** Prefix of the pair-joined phrases' per-word parameters: `wv<pair>_<word>`. */
    private const val P_PAIR = "wv"

    /** event.sd's fieldset of a profile's naming columns (name, display_name), for the rank-only name_phrase item. */
    const val NAME_SURFACE = "name_surface"

    /** event.sd's fieldset of the columns a phrase counts in for phrase_match(): title, hashtags/summary, body. */
    const val PHRASE_SURFACE = "phrase_surface"

    /**
     * The rank-only joined term's weight — a FLAG, not a score: event.sd's
     * joined_phrase() reads fieldMatch(f).weight, the matched share of the
     * query's total term weight, and only this term can push it past one half.
     * Vespa's default term weight is 100 and a word group runs to dozens of
     * terms, so 10^7 is that share at > 0.99 whenever the term matched.
     */
    const val JOINED_PHRASE_WEIGHT = 10_000_000

    /**
     * The weight of each PAIR-JOINED phrase ("bitcoin whitepaper" for `bitcoin
     * white paper`) — a flag like [JOINED_PHRASE_WEIGHT], one hundredth of it, so
     * every pair item together stays far under the joined term's half (whose
     * test is unchanged) while one matched pair still outweighs a word group's
     * dozens of default-weight terms many times over. event.sd's pair_phrase_in()
     * reads it against query(pair_share), which [filterClauses] sets to half of
     * one pair's share of the heavy weight sent.
     */
    const val PAIR_PHRASE_WEIGHT = 100_000

    /** Pair-joined phrases are sent up to this many words: n-1 positional items each. */
    private const val MAX_PAIR_WORDS = 5

    /** How many TOKENS that phrase is to Vespa — body_phrase()'s threshold; see [phraseTokens]. */
    private const val F_PHRASE_TERMS = "ranking.features.query(phrase_terms)"

    /** One pair-joined phrase's half share of the heavy term weight — event.sd pair_phrase_in()'s threshold. */
    private const val F_PAIR_SHARE = "ranking.features.query(pair_share)"

    /** How many things the user asked for — words plus quoted phrases (text_relevance's `n_words`). */
    private const val F_N_WORDS = "ranking.features.query(n_words)"

    /** The query instant recency ranking reads (text_relevance's `now_secs`). */
    private const val F_NOW_SECS = "ranking.features.query(now_secs)"

    /** [EventQuery.recencyWeight]'s parameter: the `search` profile's `query(w_recency)`. */
    private const val F_W_RECENCY = "ranking.features.query(w_recency)"

    /** event.sd `search`: the topical intent ([EventQuery.topical]). */
    private const val F_TOPICAL = "ranking.features.query(topical)"

    /** The text-weighting features a search term brings — meaningless on the recency profiles, which read no text signal. */
    private val TEXT_RANK_FEATURES = setOf(F_W_GRAM, F_N_WORDS, F_NOW_SECS)

    /** What [EventQuery.rankFeatures] may name: the shape every `query()` input in event.sd has. */
    private val RANK_FEATURE_NAME = Regex("[a-z][a-z0-9_]*")

    /** Vespa's "disable this ceiling" sentinel for the `grouping.*Max*` settings. */
    const val UNLIMITED_GROUPS = "-1"

    /**
     * The one grouping ceiling Vespa only accepts from a query profile — NOT
     * in [grouping]'s params. Named here for the guard that keeps it out.
     */
    const val GLOBAL_MAX_GROUPS = "grouping.globalMaxGroups"

    /** A trailing word too short to be anything but the start of one: 1-2 Latin letters. */
    internal fun isTypedFragment(word: String): Boolean = word.length < FuzzyWordGroup.MIN_PREFIX_LEN && word.all { it in 'a'..'z' || it in 'A'..'Z' }

    /**
     * How many tokens Vespa cuts [phrase] into: event.sd body_phrase()'s
     * threshold, which the typed-word count `n_words` is not. Vespa splits a
     * word at punctuation and drops it ("don't" is `don t`, "e-cash" `e cash`,
     * "21.5" `21 5`, "foo_bar" `foo bar`), so against `n_words` a body holding
     * only "don't" read as the whole of `don't trust` — 58 of the 74 matches
     * on the evaluation corpus took the band, and 1 of them held the phrase
     * (2026-10-23). Read off Vespa's own query tokenization that day: a run of
     * letters, digits and combining marks is ONE token whatever its scripts
     * ("web3", "比特币", "bitcoin比特币", "नमस्ते", "café"), and an emoji is one
     * of its own. Counted to err only HIGH — every symbol code point is a
     * token, so "❤️" counts 2 — because the errors are not symmetric: an
     * over-count withholds a tie-breaker band, an under-count hands it to a
     * body that lacks the phrase.
     */
    internal fun phraseTokens(phrase: String): Int {
        var tokens = 0
        var inRun = false
        var i = 0
        while (i < phrase.length) {
            val cp = phrase.codePointAt(i)
            when (Character.getType(cp).toByte()) {
                Character.UPPERCASE_LETTER, Character.LOWERCASE_LETTER, Character.TITLECASE_LETTER,
                Character.MODIFIER_LETTER, Character.OTHER_LETTER, Character.DECIMAL_DIGIT_NUMBER,
                Character.LETTER_NUMBER, Character.OTHER_NUMBER, Character.NON_SPACING_MARK,
                Character.ENCLOSING_MARK, Character.COMBINING_SPACING_MARK,
                -> {
                    if (!inRun) tokens++
                    inRun = true
                }

                Character.MATH_SYMBOL, Character.CURRENCY_SYMBOL, Character.MODIFIER_SYMBOL, Character.OTHER_SYMBOL -> {
                    tokens++
                    inRun = false
                }

                else -> {
                    inRun = false
                }
            }
            i += Character.charCount(cp)
        }
        return tokens
    }

    /**
     * WHICH CLAUSE KINDS [q] carries, for [VespaQuery.shape] — read off the
     * QUERY, which is the only place that knows without guessing.
     *
     * MIRRORS [filterClauses] BRANCH FOR BRANCH, and sits beside it so the two
     * are edited together: a clause added there wants a name here, or a
     * degraded-read tally starts under-describing the shape that produced it.
     *
     * DELIBERATELY COARSER than that list, because this is a COUNTER KEY and
     * the key space has to stay small enough to budget (see `Activity`). The
     * weighted forms fold into their plain ones (`idWeights` is still an id
     * recall), `tagsAll` into `tags`, `phrases` into `search`, and the two
     * expiry stamps are dropped outright — the store puts `notExpiredAt` on
     * nearly every read, so it separates nothing and would double the space.
     * Eight clause kinds, so 256 shapes at most, against the 512 the substring
     * table could produce.
     */
    internal fun clauseShape(q: EventQuery): String {
        val parts = ArrayList<String>(4)
        if (q.ids.isNotEmpty() || q.idWeights.isNotEmpty() || q.idPrefix != null) parts += "ids"
        if (q.kinds.isNotEmpty()) parts += "kinds"
        if (q.authors.isNotEmpty() || q.authorWeights.isNotEmpty()) parts += "authors"
        if (q.owners.isNotEmpty()) parts += "owners"
        if (q.tags.isNotEmpty() || q.tagsAll.isNotEmpty()) parts += "tags"
        if (!q.search.isNullOrBlank() || q.phrases.isNotEmpty()) parts += "search"
        if (q.since != null) parts += "since"
        if (q.until != null) parts += "until"
        return if (parts.isEmpty()) SHAPE_PLAIN else parts.joinToString(",")
    }

    /**
     * The author clauses of [q], carried UNPROCESSED to the client ([AuthorFilter]): null, and no
     * allocation, when the query names no author. Normalizing them costs a pass over the list, and
     * only a sharded client reads them, so the work is deferred to [AuthorFilter.scope].
     */
    internal fun authorFilterOf(q: EventQuery): AuthorFilter? = if (q.authors.isEmpty() && q.authorWeights.isEmpty()) null else AuthorFilter(q.authors, q.authorWeights.keys)

    /** [authorFilterOf]'s scope, computed: what a sharded client restricts the query to. */
    internal fun authorScopeOf(q: EventQuery): Set<String>? = authorFilterOf(q)?.scope()

    /**
     * Whether [q] has a `select` form ([SelectForm]): a text-free read with no weighted key set and
     * no id prefix. Cheap, so [build] decides with it and leaves [selectWhere]'s rendering until a
     * read is really sent that way. For a query [build] writes, [selectWhere] then renders.
     */
    internal fun selectable(q: EventQuery): Boolean = isTextFree(q) && q.idWeights.isEmpty() && q.authorWeights.isEmpty() && q.idPrefix == null

    /**
     * [q]'s WHERE as the JSON text of a Vespa `select` where-node ([SelectForm]), or null when it
     * has no such form here: a read that is not [selectable], or one [filterClauses] proves matches
     * nothing.
     *
     * MIRRORS [filterClauses]' text-free branches clause for clause, with the same value rules
     * ([hexIn]'s lowercase-validate-dedupe, [tagClause]'s unquotable-value rule), so the two forms
     * match the same documents: `EventYqlTest` renders this back to YQL and compares it with
     * [build]'s, and `SelectQueryIT` reads every shape both ways against a real Vespa. A clause
     * added there wants its form here, or reads with it silently stay YQL (never a wrong answer).
     *
     * Written straight into one buffer sized up front, as [hexIn] writes its clause: an author
     * recall's node runs to tens of kilobytes, and a tree of JSON elements per key cost an object
     * per key and a second copy of the text.
     */
    internal fun selectWhere(q: EventQuery): String? {
        if (!selectable(q)) return null
        // One clause per constraint present (each either writes one or makes the query null), so the
        // `and` wrapper is known before the first is written.
        var clauses = q.tags.size + q.tagsAll.size
        if (q.ids.isNotEmpty()) clauses++
        if (q.kinds.isNotEmpty()) clauses++
        if (q.authors.isNotEmpty()) clauses++
        if (q.owners.isNotEmpty()) clauses++
        if (q.since != null) clauses++
        if (q.until != null) clauses++
        if (q.expiresBefore != null) clauses++
        if (q.notExpiredAt != null) clauses++
        if (clauses == 0) return "true"
        val out = StringBuilder(64 + 68 * (q.ids.size + q.authors.size + q.owners.size) + 8 * q.kinds.size + 32 * (q.tags.size + q.tagsAll.size))
        var written = 0

        fun next(): StringBuilder = if (written++ > 0) out.append(',') else out

        if (clauses > 1) out.append("{\"and\":[")
        if (q.ids.isNotEmpty() && !appendHexIn(next(), "id", q.ids)) return null
        if (q.kinds.isNotEmpty()) {
            next().append("{\"in\":[\"kind\"")
            q.kinds.forEach { out.append(',').append(it) }
            out.append("]}")
        }
        if (q.authors.isNotEmpty() && !appendHexIn(next(), "pubkey", q.authors)) return null
        if (q.owners.isNotEmpty() && !appendHexIn(next(), "owner", q.owners)) return null
        for ((name, values) in q.tags) {
            if (!isIndexableTagName(name) || values.isEmpty()) return null
            val usable = values.filter(::isQuotable)
            if (usable.isEmpty()) return null
            if (usable.size > 1) {
                next().append("{\"in\":[\"tag_index\"")
                usable.forEach { appendTagTerm(out.append(','), name, it) }
                out.append("]}")
            } else {
                appendContains(next(), name, usable[0])
            }
        }
        for ((name, values) in q.tagsAll) {
            if (!isIndexableTagName(name) || values.isEmpty() || !values.all(::isQuotable)) return null
            if (values.size == 1) {
                appendContains(next(), name, values[0])
            } else {
                next().append("{\"and\":[")
                values.forEachIndexed { i, v -> appendContains(if (i > 0) out.append(',') else out, name, v) }
                out.append("]}")
            }
        }
        q.since?.let { appendRange(next(), "created_at", ">=", it) }
        q.until?.let { appendRange(next(), "created_at", "<=", it) }
        q.expiresBefore?.let { appendRange(next(), "expires_at", "<", it) }
        q.notExpiredAt?.let { appendRange(next(), "expires_at", ">", it) }
        if (clauses > 1) out.append("]}")
        return out.toString()
    }

    /** `{"in":["<field>","<hex>",…]}` over [values] as [hexIn] keeps them; false when none is valid hex (no match). */
    private fun appendHexIn(
        out: StringBuilder,
        field: String,
        values: List<String>,
    ): Boolean {
        val hexes = LinkedHashSet<String>(values.size * 2)
        values.forEach { v -> v.lowercase().let { if (Hex.isHexKey(it)) hexes += it } }
        if (hexes.isEmpty()) return false
        out.append("{\"in\":[\"").append(field).append('"')
        hexes.forEach { out.append(",\"").append(it).append('"') }
        out.append("]}")
        return true
    }

    private fun appendContains(
        out: StringBuilder,
        name: String,
        value: String,
    ) {
        appendTagTerm(out.append("{\"contains\":[\"tag_index\","), name, value).append("]}")
    }

    private fun appendRange(
        out: StringBuilder,
        field: String,
        op: String,
        value: Long,
    ) {
        out
            .append("{\"range\":[\"")
            .append(field)
            .append("\",{\"")
            .append(op)
            .append("\":")
            .append(value)
            .append("}]}")
    }

    /**
     * `"<name>:<value>"` as a JSON string. [isQuotable] already holds every value here to tab, LF, CR
     * and the characters from space up, so those three, the quote and the backslash are all that
     * need escaping.
     */
    private fun appendTagTerm(
        out: StringBuilder,
        name: String,
        value: String,
    ): StringBuilder {
        out.append('"').append(name).append(':')
        for (c in value) {
            when (c) {
                '"' -> out.append("\\\"")
                '\\' -> out.append("\\\\")
                '\t' -> out.append("\\t")
                '\n' -> out.append("\\n")
                '\r' -> out.append("\\r")
                else -> out.append(c)
            }
        }
        return out.append('"')
    }

    /**
     * The shared WHERE clauses (filters + optional search term + exclusions); null when the filter provably matches nothing.
     * [bodyPhrase] adds the rank-only body phrase, which only [RANK_SEARCH]'s second phase reads — see the clause.
     */
    private fun filterClauses(
        q: EventQuery,
        params: MutableMap<String, String>,
        bodyPhrase: Boolean = false,
    ): List<String>? {
        val clauses = ArrayList<String>()
        if (isTextFree(q)) params[LANGUAGE] = TEXT_FREE_LANGUAGE

        if (q.ids.isNotEmpty()) clauses += hexIn("id", q.ids) ?: return null
        if (q.idWeights.isNotEmpty()) clauses += hexDotProduct("id", q.idWeights) ?: return null
        // A PREFIX TERM on `id`. Sent as a range of the first id word ([IdWords]),
        // or, on a schema matching ids as strings, as written: its hash
        // dictionary cannot seek a prefix, so that reads every id the REST of
        // the query left standing, which is why its one caller pins `created_at`
        // to a single second first (measured on the live corpus: ~13 ms a bucket
        // of a 223k-card second, summing exactly to the group). Validated hex, so
        // the literal needs no escaping.
        if (q.idPrefix != null) clauses += "id contains ({prefix:true}\"${q.idPrefixHex() ?: return null}\")"
        if (q.kinds.isNotEmpty()) clauses += "kind in (${q.kinds.joinToString(", ")})"
        if (q.authors.isNotEmpty()) clauses += hexIn("pubkey", q.authors) ?: return null
        if (q.authorWeights.isNotEmpty()) clauses += hexDotProduct("pubkey", q.authorWeights) ?: return null
        if (q.owners.isNotEmpty()) clauses += hexIn("owner", q.owners) ?: return null
        for ((name, values) in q.tags) {
            clauses += tagClause(name, values, "or") ?: return null
        }
        for ((name, values) in q.tagsAll) {
            clauses += tagClause(name, values, "and") ?: return null
        }
        q.since?.let { clauses += "created_at >= $it" }
        q.until?.let { clauses += "created_at <= $it" }
        q.expiresBefore?.let { clauses += "expires_at < $it" }
        q.notExpiredAt?.let { clauses += "expires_at > $it" }

        // Every word the caller typed goes into the query — never silently
        // dropped for speed — up to [IndexableChars.MAX_SEARCH_WORDS] words of
        // [IndexableChars.MAX_WORD_CHARS] characters, the bound that keeps one
        // search from building megabytes of YQL. Exception: a word with nothing an index holds
        // ([IndexableChars]: no letter, digit or emoji — "₿", "∞", "#") is
        // erased by tokenization on the doc side too, and a query of only such
        // terms is an HTTP 400 (NullItem); it is dropped, and a query that is
        // ONLY such words is provably no match. An emoji is NOT such a word:
        // "⚡" is indexed, and searches for itself. (SearchFields.matches
        // applies the same rule.)
        //
        // Default-grammar syntax is cleaned from what is SENT
        // ([IndexableChars.queryText]: quotes, stars and the grammar's
        // operators — `field:`, a term-opening `-`/`+`, `!`, `( ) ; < > [ ]` —
        // become spaces, a lone variation selector and skin tones go), each of
        // which made a typed word a different query or a 400: `kind:1` matched
        // every kind 1, `-bar` every note. Not from [words]: a search that is
        // only syntax must stay "provably no match", never a search for
        // everything.
        val words =
            q.search
                ?.trim()
                .orEmpty()
                .split(WHITESPACE)
                .filter { it.isNotEmpty() }
        val matchable = IndexableChars.searchWords(q.search?.trim().orEmpty())
        if (words.isNotEmpty() && matchable.isEmpty()) return null
        if (matchable.isNotEmpty()) {
            // The body phrase only where a body can exist: on body-less kinds it
            // matches nothing and still costs seconds ([BODYLESS_KINDS]).
            val bodyReachable = FuzzyWordGroup.bodyReachable(q.kinds)
            val bodyGram = q.bodyGramMatching && bodyReachable
            val stem = q.stemLanguage?.takeIf { bodyReachable }
            val words = FuzzyWordGroup.clause(matchable, params, nearFields = q.nearMatching, bodyGram = bodyGram, bodyEdge = q.bodyEdgeMatching, stemLanguage = stem)
            // The body PHRASE, as a RANK-ONLY item: `rank(match, extra)` matches
            // exactly what `match` matches and only adds `extra`'s match data.
            // event.sd's body_phrase() reads fieldMatch(search_text).longestSequence,
            // which counts a run of query terms adjacent in the FIELD and in the
            // QUERY — and in the word groups the synthetic joined pairs
            // ("bookof") sit between the typed words, so without this item no
            // body ever read as holding the phrase (measured 2026-10-23: 0 of
            // the 28 notes saying "book of daniel"; with it, 28 of 28 and no
            // false positive among the 14 that hold the words apart). Only
            // where it can mean something: two or more words, and a kind that
            // can carry a body. Quoted phrases need none — they are required.
            // And only a phrase Vespa ACCEPTS as typed: one word repeated past
            // [PhraseRuns.MAX_RUN] in a row is refused with a 400 that fails the
            // whole REQ (SearchExactTextIT's "x no no no no no no" caught this),
            // so such a query simply gets no phrase band — a tie-breaker it can
            // do without — rather than the cut pieces a REQUIRED phrase needs.
            // And only for the `search` profile ([bodyPhrase]): the item is not
            // ranking-neutral elsewhere — it is a search_text term, so it feeds
            // bm25(search_text) and reordered observer-less `text` pages that no
            // evaluation measured — and every other read (counts, id walks,
            // recency) would pay a positional phrase iterator for nothing.
            //
            // Beside it, the items event.sd's phrase_match() reads (the PHRASE
            // BAND, query(w_phrase_mult)): the same phrase against the TITLE
            // column and against a profile's NAMES (the [NAME_SURFACE]
            // fieldset), read the same way (title_phrase() / name_phrase():
            // fieldMatch(f).longestSequence), and the JOINED spelling — "pico8"
            // for `pico 8` — as one heavily WEIGHTED term over the
            // [PHRASE_SURFACE] fieldset (title, hashtags/summary, body). No other
            // feature in the profile reads a term's weight, so the weight is a
            // flag: joined_phrase() reads fieldMatch(f).weight, the matched share
            // of the query's total term weight, which only this term can push
            // past one half. The joined term is emitted only when it is ONE token
            // to Vespa — a `contains` term is not tokenized, so "don'ttrust"
            // could never match the two tokens a body holds — and the title
            // phrase on every kind, a title existing where a body does not.
            //
            // NOT when the last word is a FRAGMENT still being typed: one or two
            // Latin letters, under [FuzzyWordGroup.MIN_PREFIX_LEN]. "Vitor P" is
            // a name half typed, and as a phrase it is "vitor" then the token
            // "p" — on the production capture (2026-11-03) a note saying "…
            // misbehave, like Vitor P. Issue of …" took the band and led the
            // page, over the profile the query was typing toward. A digit is a
            // whole word ("pico 8"), and so is a short non-Latin word.
            val phrase = matchable.joinToString(" ")
            val phraseOk = bodyPhrase && matchable.size > 1 && PhraseRuns.pieces(phrase) == listOf(phrase) && !isTypedFragment(matchable.last())
            val extras = ArrayList<String>()
            if (phraseOk) {
                params[P_BODY_PHRASE] = phrase
                params[F_PHRASE_TERMS] = phraseTokens(phrase).toString()
                if (bodyReachable) extras += "({label:\"body_phrase\",defaultIndex:\"search_text\",grammar:\"phrase\"}userInput(@$P_BODY_PHRASE))"
                extras += "({label:\"title_phrase\",defaultIndex:\"search_primary\",grammar:\"phrase\"}userInput(@$P_BODY_PHRASE))"
                extras += "({label:\"name_phrase\",defaultIndex:\"$NAME_SURFACE\",grammar:\"phrase\"}userInput(@$P_BODY_PHRASE))"
                // [FuzzyWordGroup.clause] set @wj, the words joined, for 2+ words.
                val joinedWord = params[P_JOINED]
                val joinedSent = joinedWord != null && phraseTokens(joinedWord) == 1
                if (joinedSent) {
                    extras += "($PHRASE_SURFACE contains ({label:\"joined_phrase\",weight:$JOINED_PHRASE_WEIGHT}@$P_JOINED))"
                }
                // And the phrase with ONE adjacent pair joined — `bitcoin white
                // paper` as "bitcoin whitepaper" — for 3+ words. The pages that
                // answer that query spell it so (the `bitcoin-whitepaper` wiki,
                // "Das Bitcoin-Whitepaper für Kinder"), and without these items
                // the band lifted "Bitcoin White Paper Day" meetups over them
                // (the 2026-11-03 graded run, docs/search-evaluation.md §9.1).
                // One positional phrase per pair, each word its own parameter, so
                // nothing is re-tokenized; only where every word and the pair are
                // one token each.
                if (matchable.size in 3..MAX_PAIR_WORDS && matchable.all { phraseTokens(it) == 1 }) {
                    var pairs = 0
                    for (i in 0 until matchable.size - 1) {
                        val pair = matchable[i] + matchable[i + 1]
                        if (phraseTokens(pair) != 1) continue
                        val variant = matchable.take(i) + pair + matchable.drop(i + 2)
                        val names = variant.mapIndexed { j, word -> "$P_PAIR${i}_$j".also { params[it] = word } }
                        extras += "($PHRASE_SURFACE contains ({label:\"pair_phrase\",weight:$PAIR_PHRASE_WEIGHT}phrase(${names.joinToString(", ") { "@$it" }})))"
                        pairs++
                    }
                    if (pairs > 0) {
                        val heavy = (if (joinedSent) JOINED_PHRASE_WEIGHT.toDouble() else 0.0) + pairs * PAIR_PHRASE_WEIGHT.toDouble()
                        params[F_PAIR_SHARE] = (0.5 * PAIR_PHRASE_WEIGHT / heavy).toString()
                    }
                }
            }
            clauses += if (extras.isEmpty()) words else "rank($words, ${extras.joinToString(", ")})"
            // Short queries lean harder on the trigram safety net — judged by
            // the words that HAVE grams: an emoji beside "extraordinary" is no
            // reason to weight its trigrams up.
            val gramWords = matchable.filter(IndexableChars::hasLetterOrDigit)
            params[F_W_GRAM] = if (gramWords.isNotEmpty() && FuzzyWordGroup.leansOnGrams(gramWords)) "8.0" else "2.0"
        }

        // Quoted phrases ([EventQuery.phrases]): one REQUIRED phrase-grammar
        // term per entry against the `default` fieldset, text out-of-band. No
        // fuzzy word group — exact and adjacent is the point of quoting. The
        // phrase rides RAW (the tokenizer drops what indexing dropped), so
        // only an ALL-erased phrase needs the unsatisfiable-requirement rule —
        // and RAW but for [PhraseRuns.pieces]: a phrase repeating one word too
        // often is one Vespa refuses outright, failing the whole REQ, so it
        // rides as the pieces Vespa accepts, every one REQUIRED. Nearly every
        // phrase is one piece, `@p$i`, exactly as typed.
        // The first [PhraseRuns.MAX_PHRASES], each cut to its caps ([PhraseRuns.phrasesOf]).
        var phraseItems = 0
        PhraseRuns.phrasesOf(q.phrases).forEachIndexed { i, phrase ->
            if (!IndexableChars.hasIndexable(phrase)) return null
            PhraseRuns.pieces(phrase).forEachIndexed { j, piece ->
                val name = if (j == 0) "p$i" else "p${i}c$j"
                params[name] = piece
                clauses += "({defaultIndex:\"default\",grammar:\"phrase\"}userInput(@$name))"
                phraseItems++
            }
        }

        // How many things the USER asked for — matchable words PLUS quoted
        // phrases — for the schema's perfect_match() rung, which cannot count
        // them itself. fieldMatch's queryCompleteness divides by every term in
        // the tree, including the SYNTHETIC ones [FuzzyWordGroup] adds (a
        // whole-field match read 2/3 at two words, 1/4 at three). A quoted
        // phrase is ONE matchCount item however many words it spans, so phrases
        // count 1 each; omitting them left the feature unsent on a phrase-only
        // query, where the schema default of 1 is wrong for two phrases.
        // Both measured on a live Vespa, 2026-08-05. A phrase split into
        // pieces (PhraseRuns) is that many matchCount items, so it counts each.
        val queryItems = matchable.size + phraseItems
        if (queryItems > 0) params[F_N_WORDS] = queryItems.toString()

        // Exclusions ([EventQuery.notSearch]): one negated term per word,
        // out-of-band, deliberately NOT the fuzzy word group — exclusion must
        // never out-reach what the user literally typed. grammar:"phrase"
        // keeps a punctuated word ("e-cash") one adjacent unit. A tokenization-
        // erased word ("-₿") is vacuous here (no index holds it, so nothing
        // can be excluded by it) and is simply dropped — the mirror of the
        // positive-side rule; "-🔥" is not erased, and excludes. Phrase grammar is also why [PhraseRuns.pieces]:
        // "-no-no-no-no-no-no" is six "no"s in one phrase, an HTTP 400. A word
        // in pieces drops the documents holding ALL of them.
        // The first [PhraseRuns.MAX_EXCLUSIONS], an over-long one dropped rather than cut
        // ([PhraseRuns.exclusionsOf]).
        PhraseRuns
            .exclusionsOf(q.notSearch)
            .forEachIndexed { i, word ->
                val pieces =
                    PhraseRuns.exclusionPieces(word).mapIndexed { j, piece ->
                        val name = if (j == 0) "n$i" else "n${i}c$j"
                        params[name] = piece
                        "({defaultIndex:\"default\",grammar:\"phrase\"}userInput(@$name))"
                    }
                clauses += "!(${pieces.joinToString(" and ")})"
            }
        return clauses
    }

    /**
     * The WHERE text for [clauses]. A negation-only list gets an explicit
     * `true` companion: YQL's `!` is AND-NOT sugar and needs a positive side
     * to subtract from.
     */
    private fun whereOf(clauses: List<String>): String =
        when {
            clauses.isEmpty() -> "true"
            clauses.all { it.startsWith("!(") } -> joined(listOf("true") + clauses, " and ")
            else -> joined(clauses, " and ")
        }

    /** [parts] joined by [separator] into one buffer sized up front: an id list's clause runs to tens of kilobytes. */
    private fun joined(
        parts: List<String>,
        separator: String,
    ): String {
        if (parts.size == 1) return parts[0]
        var length = separator.length * (parts.size - 1)
        parts.forEach { length += it.length }
        val out = StringBuilder(length)
        parts.forEachIndexed { i, part -> (if (i > 0) out.append(separator) else out).append(part) }
        return out.toString()
    }

    /**
     * One tag constraint: values joined with [op] ("or" = NIP-01 tags, "and" =
     * tagsAll). Null when it can't match: tag_index only holds single-letter
     * names, and a present-but-empty value list matches nothing.
     *
     * The OR case compiles to `in`, not an OR-chain of `contains`: one
     * dictionary-backed iterator vs per-term iterators plus the OR merge — the
     * gap grows with the list, and relay tag lists run to hundreds of values.
     * Semantics on an array attribute are identical. AND has no `in` form.
     */
    private fun tagClause(
        name: String,
        values: List<String>,
        op: String,
    ): String? {
        if (!isIndexableTagName(name)) return null
        if (values.isEmpty()) return null
        // A value [quote] cannot render is also a value no document can hold
        // (see [isQuotable]), so it is unmatchable rather than an escaping
        // problem. OR DROPS them — the same treatment [hexIn] gives invalid
        // hex. AND cannot: every value must be present, so one unmatchable
        // value makes the conjunction unsatisfiable, and dropping it would
        // WIDEN the query into matching documents that lack the term.
        val usable = values.filter(::isQuotable)
        if (op == "and" && usable.size != values.size) return null
        if (usable.isEmpty()) return null
        if (op == "or" && usable.size > 1) {
            var length = 16
            usable.forEach { length += name.length + it.length + 5 }
            val out = StringBuilder(length).append("tag_index in (")
            usable.forEachIndexed { i, v -> appendQuoted(if (i > 0) out.append(", ") else out, name, v) }
            return out.append(')').toString()
        }
        return usable.joinToString(" $op ", prefix = "(", postfix = ")") { v -> "tag_index contains ${quote("$name:$v")}" }
    }

    /**
     * Whether [quote] can render [s] into a YQL literal at all.
     *
     * Of the C0 block only tab, LF and CR have an escape in [quote] — and those
     * are exactly the three the engine will STORE, so a tag value carrying any
     * other C0 character can never sit in `tag_index` (`VespaText`
     * .firstIllegalField refuses the whole event first). Unmatchable either way.
     *
     * DEL and the C1 block are deliberately NOT excluded: Vespa stores them
     * (mojibake'd Latin-1 lands there constantly), documents really do carry
     * them, and they need no escape.
     *
     * A LONE surrogate is excluded: it has no UTF-8 form, so the request
     * writer sent it as `?` and `#t:["\uD83D"]` read the events tagged `?`. No
     * document can hold one (`VespaText.isStorable` refuses it), so like a C0
     * character it is unmatchable. A pair is one character, and quotable.
     */
    private fun isQuotable(s: String): Boolean {
        var i = 0
        while (i < s.length) {
            val c = s[i]
            when {
                c < ' ' && c != '\t' && c != '\n' && c != '\r' -> return false
                Character.isHighSurrogate(c) && i + 1 < s.length && Character.isLowSurrogate(s[i + 1]) -> i++
                Character.isSurrogate(c) -> return false
            }
            i++
        }
        return true
    }

    /**
     * `field in (…)` over the valid 64-hex entries of [values] (normalized to
     * lowercase). Invalid entries can never match and are dropped — but if
     * nothing valid remains the constraint is unsatisfiable: null.
     */
    private fun hexIn(
        field: String,
        values: List<String>,
    ): String? {
        val hexes = LinkedHashSet<String>(values.size * 2)
        values.forEach { v -> v.lowercase().let { if (Hex.isHexKey(it)) hexes += it } }
        if (hexes.isEmpty()) return null
        val out = StringBuilder(field.length + 6 + hexes.size * 68).append(field).append(" in (")
        hexes.forEachIndexed { i, hex -> (if (i > 0) out.append(", ") else out).append('"').append(hex).append('"') }
        return out.append(')').toString()
    }

    /**
     * The same recall as [hexIn], with a NUMBER attached to each key that the
     * ranking reads back as `rawScore(field)` — see [EventQuery.authorWeights].
     *
     * `dotProduct`, not `weightedSet`, and that is a measured distinction rather
     * than a stylistic one: against a real Vespa both recall exactly the keys on
     * a single-value `fast-search` string attribute, but only `dotProduct` sets
     * `rawScore` — with `weightedSet` every matched document reads 0 and the
     * per-key number is simply lost. The weights are INTEGERS by construction
     * (quartz's 0..100 member scale), which is also what the operator takes.
     *
     * Same unsatisfiability rule as [hexIn]: nothing valid left, no constraint
     * that could match, null. A weight of zero is kept — it recalls its document
     * and scores it zero, which is what a publisher who wrote 0 said.
     */
    private fun hexDotProduct(
        field: String,
        weights: Map<String, Int>,
    ): String? {
        val entries =
            weights.entries
                .mapNotNull { (key, weight) -> key.lowercase().takeIf(Hex::isHexKey)?.let { it to weight } }
                .distinctBy { it.first }
        if (entries.isEmpty()) return null
        return "dotProduct($field, {${entries.joinToString(", ") { (key, weight) -> "\"$key\": $weight" }}})"
    }

    /** YQL string literal with backslash/quote/control escaping — for caller-supplied text. */
    private fun quote(s: String): String =
        StringBuilder(s.length + 8)
            .append('"')
            .escapedYql(s)
            .append('"')
            .toString()

    /** `"[prefix]:[value]"` as one YQL literal, without building the joined string first. */
    private fun appendQuoted(
        out: StringBuilder,
        prefix: String,
        value: String,
    ): StringBuilder =
        out
            .append('"')
            .escapedYql(prefix)
            .append(':')
            .escapedYql(value)
            .append('"')

    /** [s] with backslash, quote, LF, CR and tab escaped: [quote]'s body. */
    private fun StringBuilder.escapedYql(s: String): StringBuilder {
        for (c in s) {
            when (c) {
                '\\' -> append("\\\\")
                '"' -> append("\\\"")
                '\n' -> append("\\n")
                '\r' -> append("\\r")
                '\t' -> append("\\t")
                else -> append(c)
            }
        }
        return this
    }
}

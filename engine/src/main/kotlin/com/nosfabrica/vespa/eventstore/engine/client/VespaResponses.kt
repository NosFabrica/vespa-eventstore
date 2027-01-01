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

import com.nosfabrica.vespa.eventstore.engine.DocRef
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import kotlinx.serialization.SerialName
import kotlinx.serialization.Serializable
import kotlinx.serialization.Transient
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive

/**
 * The wire shapes Vespa's document/search/visit APIs answer with, decoded as
 * flat DTOs rather than a JsonElement tree — the recall path is hot, and a
 * typed decode allocates the target objects directly.
 */

internal const val EVENT_NAMESPACE = "event"
internal const val EVENT_DOCTYPE = "event"

/**
 * Lenient decoder: responses carry documentid/sddocname and other fields we don't model.
 *
 * It also ACCEPTS NON-FINITE NUMBERS. Vespa writes a relevance it could not score as the string
 * `"-Infinity"`, and kotlinx refuses one by default, which failed the WHOLE answer: seen on a
 * gated, created_at-ordered id page (`recency_gated_exact`, 20,064 hits asked) where 11 hits past
 * index 19,755 carried it, every one of them a member the same reader's list read serves. A
 * recency read never reads the score, and the ranked paths already drop a non-finite one after
 * decoding (`scoredProfiles`), so accepting it changes no answer that decoded before.
 */
internal val VESPA_JSON =
    Json {
        ignoreUnknownKeys = true
        allowSpecialFloatingPointValues = true
    }

/** Newest first (`created_at` desc, id asc tiebreak) over raw summaries — the client applies the id tiebreak, not the engine. */
internal val SUMMARY_NEWEST_FIRST: Comparator<VespaSummary> =
    // Primitive compares: `compareByDescending(VespaSummary::createdAt)` boxes a Long per side per compare.
    Comparator { a, b ->
        val byTime = b.createdAt.compareTo(a.createdAt)
        if (byTime != 0) byTime else a.id.compareTo(b.id)
    }

/** NIP-01 order for walked ids, the same rule [SUMMARY_NEWEST_FIRST] applies to hits. */
internal val DOCREF_NEWEST_FIRST: Comparator<DocRef> = DocRef.NEWEST_FIRST

/** `/search/` response: the hit children plus [SearchCoverage]; grouping/meta are ignored. */
@Serializable
internal class SearchEnvelope(
    val root: SearchRoot = SearchRoot(),
    /** Present only when the request asked for it (`presentation.timing`); see [VespaTiming]. */
    val timing: VespaTiming? = null,
)

/**
 * VESPA'S OWN ACCOUNTING of a query, in SECONDS — what the engine spent, as
 * opposed to what the client waited.
 *
 * The client's wall clock around a round trip includes the network and its own
 * JSON parse, so it cannot answer "is the engine busy or is this a big page".
 * This splits it: [querytime] is matching and ranking, [summaryfetchtime] is
 * filling the hits that survived. "The match phase is expensive" and "we asked
 * for 2,500 summaries" are different faults with different fixes, and only this
 * tells them apart.
 *
 * Field names are Vespa's and are pinned by `TelemetryIT` against a real
 * engine — the mock will happily return whatever shape a test author imagined.
 */
@Serializable
internal class VespaTiming(
    val querytime: Double = 0.0,
    val summaryfetchtime: Double = 0.0,
    val searchtime: Double = 0.0,
) {
    fun queryNanos(): Long = (querytime * 1e9).toLong()

    fun summaryNanos(): Long = (summaryfetchtime * 1e9).toLong()

    /** Total engine time; falls back to the parts when `searchtime` is absent. */
    fun totalNanos(): Long = if (searchtime > 0) (searchtime * 1e9).toLong() else queryNanos() + summaryNanos()
}

@Serializable
internal class SearchRoot(
    val children: List<SearchHit> = emptyList(),
    val coverage: SearchCoverage = SearchCoverage(),
    val fields: SearchRootFields = SearchRootFields(),
    /** What the engine failed at while answering; any at all refuses the answer ([refuseErrors]). */
    val errors: List<SearchError> = emptyList(),
) {
    /**
     * [EventQuery.complete]'s check, on top of [SearchCoverage.requireComplete]:
     * the engine must call the answer `full` — the exact `docs == active`,
     * which the read path deliberately does NOT key on (see
     * [SearchCoverage.undegraded]) — and must have served every match it
     * counted. Refuses the two shorter-than-it-looks shapes that pass the
     * read path's guard: the not-full-at-a-rounded-100 answer of a node still
     * opening buckets, and the hits-capped answer of a deployment whose query
     * profile caps `maxHits` (`VESPA_UNBOUNDED_HITS`). Loud on purpose: the
     * callers that ask for this derive and delete from what they read, and a
     * retry after the engine settles costs nothing while a wrong write costs
     * a document.
     */
    fun requireEverything() {
        requireFull()
        if (fields.totalCount > children.size) throw HitsCapExceeded(children.size, fields.totalCount.toLong())
    }

    /**
     * [requireEverything]'s coverage half alone: the engine searched every
     * document. For a `complete` read that is limited BY DESIGN — a walk's
     * page — whose `totalCount` is the whole match set (real Vespa: 2,809,568
     * on a limit-2,000 walk page, staging) and so can never be served in one
     * answer; the walk itself is what delivers all of it.
     */
    fun requireFull() {
        require(coverage.full) {
            "vespa answered full: false (${coverage.coverage}% of the corpus, degraded: ${coverage.degraded ?: "unspecified"}) to a read that " +
                "must see everything — a node still opening its buckets, most likely; refused rather than derived from"
        }
    }
}

/**
 * [SearchRoot.requireEverything]'s served-every-match half, refused: the engine counted
 * [counted] matches and served [served]. An [IllegalArgumentException], as the `require` it
 * replaced threw, so every caller that caught that still catches this; typed, so the one
 * reader that can do better than refuse can tell it from the coverage half. A limit-less read
 * whose match set is larger than one request may return is read again in pages under the cap
 * when it is `complete` ([com.nosfabrica.vespa.eventstore.engine.query.EventQuery.complete]) or
 * the id walk serves its order ([VespaEventIndex.search], [VespaEventIndex.rawSearch]); a limited
 * read that meets it fails as before.
 */
internal class HitsCapExceeded(
    val served: Int,
    val counted: Long,
) : IllegalArgumentException(
        "vespa served $served of $counted matches to a read that must see everything — the deployed hits cap " +
            "(the query profile's maxHits / VESPA_UNBOUNDED_HITS) is below this match set; refused rather than derived from",
    )

/**
 * The response's own summary line. [totalCount] is HOW MANY DOCUMENTS THE QUERY
 * WOULD HAVE SERVED — not how many it returned, and, on a profile that drops
 * hits (the trust gate's `rank-score-drop-limit`), not how many merely matched
 * either: a dropped hit is gone from this number too. That is what makes it an
 * answer to NIP-45 rather than a diagnostic, and what lets a count ask for ZERO
 * hits (VespaEventIndex.count).
 *
 * MEASURED against a real Vespa (2026-09-01, 360k real events, a 65k-pubkey web
 * of trust): `totalCount` equalled the number of documents the same query
 * actually served at every `min_rank` from 0 to 95 — 12,215 ungated, 4,950 at
 * floor 20, 530 at floor 95 — while costing 39 ms against 4,559 ms to serve the
 * documents and count them client-side.
 *
 * It is NOT trustworthy under a match phase, which caps it (10x+ undercount);
 * see EventYql.countProfileOf, which is what keeps those profiles away from it.
 */
@Serializable
internal class SearchRootFields(
    val totalCount: Int = 0,
)

/**
 * The engine served a SHORT answer where a complete one was required.
 *
 * Typed, because "the answer was partial" and "the query was wrong" are
 * different facts and callers act on them differently: a caller with no other
 * way to read must fail, while one that can walk the same set another way
 * should take that way. Both were IllegalArgumentException, so neither could
 * tell them apart, and a walk with a perfectly good fallback died instead of
 * using it.
 */
class PartialAnswer(
    message: String,
    /**
     * The degradation Vespa reported, as a short label: the flags it set, or
     * `coverage` where it set none and simply searched less than all of it.
     *
     * Carried because the two mean opposite things to a caller deciding what to
     * do next — `match-phase` is the engine cutting a match set and will not
     * clear itself, `non-ideal-state` is a cluster still settling and will —
     * and the message string was the only place that ever said which.
     */
    val degradation: String? = null,
) : IllegalArgumentException(message) {
    /** Whether the ENGINE cut the match set, which is the one refusal waiting cannot clear. */
    val cutByMatchPhase: Boolean get() = degradation == MATCH_PHASE

    companion object {
        /** Vespa's flag for a match set the engine truncated. Also the label [degradation] carries. */
        const val MATCH_PHASE = "match-phase"

        /** The label of an answer the engine reported errors beside ([refuseErrors]). */
        const val ERRORS = "errors"

        /** The label of a read never sent, because [EngineGate] knew the engine could not answer it. */
        const val NOT_READY = "not-ready"

        /** The label of a read refused because its observer's lens could not be resolved from a degraded cluster. */
        const val LENS = "lens"

        /**
         * The label of a limit-less answer served SHORT of what the engine counted because the
         * deployment caps hits (`maxHits` / `VESPA_UNBOUNDED_HITS`): every document searched, the
         * cap's worth served. Booked by this client, not named by Vespa, like [ERRORS]; on its
         * [com.nosfabrica.vespa.eventstore.engine.metrics.DegradedReads] row the coverage is the
         * share of the match set served and the documents are the matches counted. A read the id
         * walk can serve is paged instead and never booked ([VespaEventIndex.search]).
         */
        const val HITS_CAP = "hits-cap"

        /**
         * [HITS_CAP]'s sibling under no cap: a limit-less answer served short because writes kept
         * outgrowing the count [VespaEventIndex]'s sizing re-asked at, until it stopped asking.
         */
        const val SIZED_SHORT = "sized-short"

        /**
         * The label of an answer with no node missing refused because a content node rejoined
         * moments before ([RecoverySettle]): its buckets may not be active yet.
         */
        const val SETTLING = "settling"

        /** [SETTLING]'s sibling while an operator has Vespa compacting its lid space ([EngineGate.COMPACTION_MARKER]). */
        const val COMPACTING = "compacting"
    }
}

/** One entry of a response's `root.errors`: Vespa's code, its summary, which part of it failed, and its message. */
@Serializable
internal class SearchError(
    val code: Int = 0,
    val summary: String = "",
    val source: String? = null,
    val message: String? = null,
) {
    /**
     * Vespa's `BACKEND_COMMUNICATION_ERROR` (10): the container could not reach a content node.
     * Answered beside the other nodes' results in the instant a node dies, before the cluster
     * controller marks it down ("Connection error", "Server not online"), and beside nothing at
     * all when no node answered ([MockVespaEngine]'s `CONTENT_UNREACHABLE`).
     */
    val backendCommunication: Boolean get() = code == BACKEND_COMMUNICATION_ERROR

    /**
     * Vespa's `EMPTY_DOCUMENTS` (13), "Missing hit summary data": the content node answered, but no
     * longer held a document it had matched. A write that removed it in between, not an outage: a
     * node that does not answer the summary fetch is [backendCommunication].
     */
    val emptySummary: Boolean get() = code == EMPTY_DOCUMENTS

    companion object {
        const val BACKEND_COMMUNICATION_ERROR = 10
        const val EMPTY_DOCUMENTS = 13
    }
}

/**
 * Whether [errors] beside [coverage] are a content node dying under the query and nothing else,
 * served as the partial answer it is to a read that [acceptsPartial]: every error is a backend
 * communication error, the coverage block itself says documents are missing, and the rest of the
 * corpus WAS searched. An answer over zero documents keeps being refused, since there the errors
 * are the only thing saying the empty result is not an empty corpus ([refuseErrors]). The callers
 * also require that the coverage check would serve the answer, so a dying node beside a flag the
 * read does not take (a timeout, or a match-phase cut on a profile that never asked for one) is
 * refused on its errors.
 *
 * Measured on a two-content-node Vespa 8.763.13 (2026-12-10): SIGKILL of one node's proton, and
 * for 70 ms to about a second every search came back HTTP 200 with the live node's hits, coverage
 * 50 with `non-ideal-state`, and one code-10 error; then the same answer without the error.
 */
internal fun nodeDyingOnly(
    errors: List<SearchError>,
    coverage: SearchCoverage,
    acceptsPartial: Boolean,
): Boolean = acceptsPartial && errors.isNotEmpty() && errors.all { it.backendCommunication } && coverage.missingDocuments && coverage.documents > 0

/**
 * Refuses a response that reports [errors], whatever its coverage says. Its callers skip it
 * for one shape only, a node dying under a read that accepts partial ([nodeDyingOnly]), whose
 * coverage they then judge as they would any hole.
 *
 * A container whose content node is down still answers HTTP 200 to a grouping:
 * no groups, `totalCount` 0, a coverage block calling itself `full` at 100%
 * over `nodes: 0`, and one error, `Backend communication error` (Vespa 8.763,
 * its single content node restarting). The coverage block cannot see that
 * hole, since it counts only the nodes that answered, so read as an answer it
 * is an empty corpus: a NIP-45 count of 0, a relay-discovery read with no
 * relays in it. The errors are the only place the response says otherwise.
 * Refused as [PartialAnswer] because that is what it is, and so the callers that
 * wait out a settling cluster ([VespaEventIndex] retries a refused id walk) wait
 * out a restarting node the same way.
 */
internal fun refuseErrors(errors: List<SearchError>) {
    if (errors.isEmpty()) return
    throw PartialAnswer(
        degradation = PartialAnswer.ERRORS,
        message =
            "vespa answered with ${errors.size} error(s) beside its result: " +
                errors.joinToString("; ") { e -> "${e.code} ${e.summary}${e.source?.let { " ($it)" }.orEmpty()}${e.message?.let { ": ${it.take(200)}" }.orEmpty()}" } +
                ". The response is a PARTIAL answer, not a small one (a content node it could not reach answers as an empty corpus), " +
                "so it is refused rather than returned.",
    )
}

/**
 * How much of the corpus the engine actually searched. Vespa degrades rather
 * than failing — a query it gives up on returns HTTP 200 with fewer hits and
 * `full: false` — so this is the only thing separating "everything that
 * matched" from "some of it". Defaults to complete: responses with no coverage
 * block (document gets) have nothing to degrade.
 */
@Serializable
internal class SearchCoverage(
    /**
     * `docs == active` as the engine computes it. Decoded for the failure
     * message — a refused response that calls itself full is exactly the one
     * worth seeing — and deliberately NOT part of the verdict: see [undegraded].
     */
    val full: Boolean = true,
    val coverage: Int = 100,
    val nodes: Int = 1,
    val degraded: JsonObject? = null,
    /**
     * Documents actually searched. Decoded so a degraded read can say how far
     * short it fell in absolute terms: a cluster still opening buckets and one
     * whose engine truncated the match set both report a percentage, and the
     * document count is what separates "settling" from "cut".
     */
    val documents: Long = 0,
) {
    /** The degradation flags Vespa actually SET — it lists the false ones too. */
    val setFlags: Set<String>
        get() = degraded?.filter { (_, v) -> (v as? JsonPrimitive)?.content == "true" }?.keys.orEmpty()

    /** The engine cut the match phase — the one degradation the recall path may act on rather than refuse. */
    val matchPhaseDegraded: Boolean
        get() = (degraded?.get("match-phase") as? JsonPrimitive)?.content == "true"

    /**
     * Degraded by MORE than a match-phase cut: documents the engine did not search at all (a node
     * missing, a bare shortfall). On a served answer that is what a partial allowance let through;
     * the cut alone is a recency profile's own optimization, which the recall verifies or reruns.
     */
    val missingDocuments: Boolean
        get() = !undegraded && setFlags != setOf(PartialAnswer.MATCH_PHASE)

    /**
     * The engine reports complete coverage and names no degradation — the whole
     * question this guard asks, and deliberately NOT [full].
     *
     * `full` and [coverage] come from different denominators: `full` is the
     * exact `docs == active`, the percentage rounds `docs / targetActive`. They
     * disagree in both directions, and keying on `full` got both wrong. A node a
     * hair short of its target (mid-redistribution, or still opening buckets
     * after a restart) is `full: false` at a rounded 100% with no `degraded`
     * block at all — refusing that failed EVERY query, with nothing to act on
     * and a rerun that comes back the same. Conversely `docs == active` while
     * both sit BELOW targetActive is `full: true` at any percentage, with
     * `non-ideal-state` in the block — served silently. Asking Vespa's own
     * question answers both spellings.
     *
     * The residual is bounded by the rounding: at 100% at most 0.5% of the
     * target went unsearched, so a page may under-deliver and a NIP-45 count
     * read that much low. The write-path guards pay it too, since dedup and the
     * NIP-09/62 probes come through here. The alternative is a store that
     * answers nothing while a node finishes settling.
     */
    val undegraded: Boolean
        get() = coverage >= 100 && degraded == null

    /**
     * A degraded response is a WRONG answer, not a slow one: at every call site
     * it is indistinguishable from a filter that genuinely matched that few,
     * and the dedup/NIP-09/62 guards decide by "did the query find it" — a
     * partial answer could resurrect a deleted event. So it fails loudly.
     * One exception: [allowMatchPhase], for the match-phase profiles that ASK
     * for the cut and verify or rerun the page themselves. The question asked is
     * Vespa's own `isDegraded()`, not its `full` — see [undegraded].
     *
     * And one more, [acceptsPartial], for the reads that serve a client and
     * write nothing down (`EventQuery.acceptsPartial`): a cluster MISSING
     * documents (a node offline, replicas not yet ready) is served there,
     * because the reachable part of the corpus is the best answer that exists
     * until the node returns.
     */
    fun requireComplete(
        allowMatchPhase: Boolean = false,
        acceptsPartial: Boolean = false,
    ) {
        refusal(allowMatchPhase, acceptsPartial)?.let { throw it }
    }

    /**
     * [requireComplete]'s verdict without the throw: null when this response
     * may be served under those allowances, else the [PartialAnswer] it is
     * refused with. One decision, so what a caller books as refused and what
     * it actually refuses cannot disagree.
     */
    fun refusal(
        allowMatchPhase: Boolean = false,
        acceptsPartial: Boolean = false,
    ): PartialAnswer? {
        if (undegraded) return null
        // Vespa lists every degradation flag, false ones included — judge by
        // the flags actually SET.
        val set = setFlags
        val tolerated = HashSet<String>(2)
        if (allowMatchPhase) tolerated += PartialAnswer.MATCH_PHASE
        // A cluster missing documents, never one that searched NOTHING: an
        // answer over zero documents is every node gone, not part of the
        // corpus, and served it would read as "nothing matched".
        val missingOnly = acceptsPartial && documents > 0
        if (missingOnly) tolerated += NON_IDEAL_STATE
        val unaccepted = set - tolerated
        // A bare shortfall (no flag named) is the cluster missing documents
        // too, so it rides on that allowance and only on that one: the
        // match-phase carve-out has never covered a shortfall it does not name.
        if (unaccepted.isEmpty() && (set.isNotEmpty() || missingOnly)) return null
        // `full` rides along because a refused response that calls itself
        // full is the confusing one, and naming the contradiction beats
        // making the next reader rediscover the two denominators.
        return PartialAnswer(
            // Labelled by what REFUSED it: on a read that accepts a missing
            // node, a match-phase cut beside `non-ideal-state` is still the
            // cut, and the callers that rerun a cut key on the label.
            degradation =
                (if (missingOnly) unaccepted else set)
                    .sorted()
                    .joinToString("+")
                    .ifEmpty { "coverage" },
            message =
                "vespa searched only $coverage% of the corpus over $documents document(s) (full: $full, degraded: ${degraded ?: "unspecified"}); " +
                    "the response is a PARTIAL answer, not a small one, so it is refused rather than returned. " +
                    "match-phase means the ENGINE cut the match set and will not clear itself; non-ideal-state is a cluster " +
                    "still settling and will. DegradedReads carries which, per profile and query shape.",
        )
    }
}

/** Vespa's flag for documents the ideal state expects that are not active anywhere: a node down, replicas not yet ready. */
private const val NON_IDEAL_STATE = "non-ideal-state"

@Serializable
internal class SearchHit(
    val fields: VespaSummary? = null,
    val relevance: Double = 0.0,
    /** What an id page's hit holds in place of [fields] ([IdPageDecoder]). */
    @Transient val ref: DocRef? = null,
) {
    /** The event id, from whichever of the two the hit carries; null when it carries none. */
    val id: String? get() = (ref?.id ?: fields?.id)?.ifEmpty { null }
}

/** `/document/v1/…` get response. */
@Serializable
internal class DocEnvelope(
    val fields: VespaSummary? = null,
)

/**
 * Whether a 404 from a document-API GET means the DOCUMENT is absent — the only
 * 404 a caller may read as "not stored".
 *
 * Vespa answers two different things with the same status. A missing document
 * is `{"pathId": …, "id": …}`; a container whose cluster declares no
 * `<document-api/>` is `{"error-code": "NOT_FOUND", "message": "Document API is
 * not configured in this cluster…"}` (both verified against Vespa 8 on a split
 * feed/query deployment). Reading the second as the first is silent and wrong
 * everywhere a get decides something: a kind-5 skips the targets it cannot
 * "find" and they stay served, the duplicate check admits a stored id again,
 * and a projection marker that reads as absent re-runs its migration. That is
 * one query container in `feedEndpoints` away. So a 404 counts as absent only
 * as a JSON object carrying no `error-code`; anything else (that body, or a
 * proxy's HTML page) is the caller's failure to throw.
 */
internal fun isAbsentDocument(body: String): Boolean = runCatching { Json.parseToJsonElement(body) as? JsonObject }.getOrNull()?.containsKey("error-code") == false

/**
 * Whether a feed-client failure is Vespa saying the DOCUMENT is absent, the one failure an update
 * or remove that may meet no document is allowed to swallow (a retraction with no parent, a cell
 * removal from a parent that never existed).
 *
 * Vespa 8.763 never sends one: an update or a tensor `remove` against a document that does not
 * exist answers 200, through the feed client and over raw HTTP alike, with `create` or without
 * (measured). The feed client makes every status but 200, 412 and 502/504/507 a `FeedException`
 * reading `(<document id>) Status <code> executing '<request>': <message>`, the message being
 * the body's own, or the raw body when it has none (vespa-feed-client 8.714's
 * `HttpFeedClient.toResult`; the id prefix is `FeedException`'s own). So a
 * Vespa that answered a missing document with 404 would show its `{"pathId","id"}` body there,
 * and [isAbsentDocument] already knows that shape. Anything else is a real failure and is thrown:
 * a bad field, a type the schema lacks, a container serving no document API (the feed client does
 * send there: under put load from a feed list naming a query container, measured), a transport
 * error.
 * The test this replaced matched "404" or "not found" anywhere in the message, which let all of
 * those through as "nothing to remove".
 */
internal fun Throwable.isAbsentDocumentFailure(): Boolean {
    val text = message?.let { if (it.startsWith("(")) it.substringAfter(") ", "") else it } ?: return false
    if (!text.startsWith(FEED_404_PREFIX)) return false
    return isAbsentDocument(text.substringAfter("': ", missingDelimiterValue = ""))
}

/** How the feed client opens a 404's message; see [isAbsentDocumentFailure]. */
private const val FEED_404_PREFIX = "Status 404 executing '"

/** One projected doc off a visit page or stream — the lean carrier the visit walk hands its consumer. */
internal class VisitedDoc(
    val id: String,
    val fields: VisitFields?,
)

/** The projected fields the walks ask for (`created_at[,tag_index]` / `pubkey` / `tags`); everything else is server-trimmed. */
@Serializable
internal class VisitFields(
    /** The event id — projected by the id walks, since the docid is NOT the event id for an address-keyed replaceable. */
    val id: String? = null,
    @SerialName("created_at") val createdAt: Long? = null,
    @SerialName("tag_index") val tagIndex: List<String>? = null,
    val pubkey: String? = null,
    /** The stored tag JSON string (the tags projection), decoded by the caller. */
    val tags: String? = null,
)

/** A paged visit response: projected docs plus the continuation. */
@Serializable
internal class PagedVisitEnvelope(
    val documents: List<PagedVisitDoc> = emptyList(),
    val continuation: String? = null,
)

@Serializable
internal class PagedVisitDoc(
    val id: String = "",
    val fields: VisitFields? = null,
)

/** One JSON-Lines stream line: exactly one of put/continuation/message is set; anything else (sessionStats) decodes all-null. */
@Serializable
internal class StreamLine(
    val put: String? = null,
    val fields: VisitFields? = null,
    val continuation: StreamContinuation? = null,
    val message: StreamMessage? = null,
)

@Serializable
internal class StreamContinuation(
    val token: String? = null,
)

@Serializable
internal class StreamMessage(
    val severity: String? = null,
    val text: String? = null,
)

/** A `[document]` visit page: full summaries plus the continuation. */
@Serializable
internal class DocVisitEnvelope(
    val documents: List<DocVisitDoc> = emptyList(),
    val continuation: String? = null,
)

@Serializable
internal class DocVisitDoc(
    val fields: VespaSummary? = null,
)

/**
 * The summary a hit/doc carries. The recall path's trimmed select returns only
 * the NIP-01 fields, so the search columns decode as null there
 * (-> SearchFields.NONE); a full document get carries them, keeping get() lossless.
 */
@Serializable
internal class VespaSummary(
    /** The `id` field as sent, "" from a class that carries the four words in its place. Read [id]. */
    @SerialName("id") val storedId: String = "",
    @SerialName("id_hi") val idWord0: Long? = null,
    @SerialName("id_1") val idWord1: Long? = null,
    @SerialName("id_2") val idWord2: Long? = null,
    @SerialName("id_3") val idWord3: Long? = null,
    /** The docid, which only Vespa's `default` class carries ([EventYql.buildIdsWithoutWords]). */
    val documentid: String? = null,
    val pubkey: String = "",
    @SerialName("created_at") val createdAt: Long = 0,
    val kind: Int = 0,
    val tags: String = "[]",
    /** Only the `idtimetag` summary projects this — see [EventYql.buildIdTime]. */
    @SerialName("tag_index") val tagIndex: List<String>? = null,
    val content: String = "",
    val sig: String = "",
    val owner: String? = null,
    val name: String? = null,
    @SerialName("display_name") val displayName: String? = null,
    val about: String? = null,
    val nip05: String? = null,
    val lud16: String? = null,
    val website: String? = null,
    @SerialName("search_primary") val primary: String? = null,
    @SerialName("search_secondary") val secondary: String? = null,
    @SerialName("search_text") val text: String? = null,
    @SerialName("search_location") val location: String? = null,
    // The near-tier attribute arrays, present only on document-API reads (no
    // `| summary` in the schema). Decoded solely to stamp
    // EventDoc.storedNearFields — the reindex's evidence of whether this doc
    // predates the near tier.
    @SerialName("name_near") val nameNear: List<String>? = null,
    @SerialName("search_primary_near") val primaryNear: List<String>? = null,
    @SerialName("search_secondary_tokens") val secondaryTokens: List<String>? = null,
    @SerialName("affil_tokens") val affilTokens: List<String>? = null,
    /** The rank profile's declared match-features, when the profile has any (see event.sd). */
    val matchfeatures: JsonObject? = null,
) {
    /** The event id, from whichever form the answer carried ([IdWords]); "" when it carried neither (a reputation hit). */
    @Transient
    val id: String =
        storedId.ifEmpty { IdWords.hexOrEmpty(idWord0, idWord1, idWord2, idWord3) }

    /**
     * Rebuild a doc from the decoded summary. `tags` is the one field still
     * parsed per hit — the store keeps it as a JSON string.
     *
     * [withNearState] stamps [EventDoc.storedNearFields] from the summary's
     * near arrays, and must be passed ONLY on document-API reads, where the
     * response is the complete stored document. Search summaries never carry
     * the near fields, so stamping there would claim every doc predates the
     * near tier.
     */
    fun toDoc(
        withNearState: Boolean = false,
        /** The event id, for an answer that leaves it out because the caller asked by it. */
        id: String = this.id,
    ): EventDoc? {
        if (id.isEmpty()) return null
        return EventDoc(
            id = id,
            pubkey = pubkey,
            createdAt = createdAt,
            kind = kind,
            tags = EventDoc.tagsFromJson(tags),
            content = content,
            sig = sig,
            owner = owner ?: pubkey,
            // normalized(): the feed writes "" for an absent name/display_name
            // sibling, so fold it back to null on decode.
            search = SearchFields(name, displayName, about, nip05, lud16, website, primary, secondary, text, location).normalized(),
        ).also { if (withNearState) it.storedNearFields = nearArrays() }
    }

    /**
     * The summary as a [RawEvent] with NO tag parse: `tags` rides through as
     * the exact JSON string Vespa stored, which is precisely what a relay's
     * serializer splices after `"tags":` — the whole raw-recall win.
     */
    fun toRaw(): RawEvent? {
        if (id.isEmpty()) return null
        return RawEvent(id, pubkey, createdAt, kind, tags, content, sig)
    }

    /** This event as the ranked hit it was read for: with [features], which only the ranking query's own answer carries. */
    fun rankedAs(features: JsonObject?): VespaSummary =
        if (features == null) {
            this
        } else {
            VespaSummary(storedId = id, pubkey = pubkey, createdAt = createdAt, kind = kind, tags = tags, tagIndex = tagIndex, content = content, sig = sig, owner = owner, matchfeatures = features)
        }

    /** The near arrays this summary carries, keyed as fed. Only meaningful on document-API reads (see [toDoc]). */
    fun nearArrays(): Map<String, List<String>> =
        buildMap {
            nameNear?.let { put("name_near", it) }
            primaryNear?.let { put("search_primary_near", it) }
            secondaryTokens?.let { put("search_secondary_tokens", it) }
            affilTokens?.let { put("affil_tokens", it) }
        }
}

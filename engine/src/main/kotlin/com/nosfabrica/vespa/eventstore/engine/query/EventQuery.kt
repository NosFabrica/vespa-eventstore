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

import com.vitorpamplona.quartz.utils.Hex

/**
 * A NIP-01 filter as plain values. The relay module maps a REQ's Filter into
 * this, so the filter itself carries no Nostr-library type; quartz's `Hex` is
 * used only to recognize hex author keys ([AuthorFilter]). Empty lists mean "no
 * constraint". A filter that arrived with a present-but-empty list matches
 * nothing, and the caller must handle that before building.
 */
data class EventQuery(
    /** 64-hex event ids. */
    val ids: List<String> = emptyList(),
    /**
     * A lowercase-hex PREFIX every matching id must start with (1 to 64 hex
     * characters; anything else is unsatisfiable, the same rule [ids] follows).
     *
     * No relay filter carries this — NIP-01 has no prefix ids. It is how the id
     * walk splits ONE `created_at` second too dense for its cursor
     * (`VespaEventIndex.visitTieByIdPrefix`): ids are hashes, so sixteen
     * one-digit prefixes cut a tie group into sixteen near-equal buckets, each
     * read through the attribute index instead of a document-API scan of the
     * whole corpus. Measured on the live corpus (2026-10-28): a 223,339-card
     * second summed exactly across its 16 prefixes at ~13 ms a bucket.
     */
    val idPrefix: String? = null,
    val kinds: List<Int> = emptyList(),
    /** 64-hex pubkeys. */
    val authors: List<String> = emptyList(),
    /**
     * A KEYED RECALL THAT CARRIES A NUMBER PER KEY — the constraint [authors]
     * expresses, plus a 0..100 weight the RANKING reads back per document as
     * `rawScore(pubkey)`.
     *
     * It exists because a rank feature is a property of the QUERY and a
     * publisher's confidence is not: the search expansion knows how sure a
     * Trusted List is about each member it names, and one lookup serves many
     * members. Without this the only way to tell the engine a per-member number
     * was to GROUP members by that number and pay a round trip per group — which
     * is why `spliced_member` quantized confidence to quarters. A weight rides
     * with its key instead, so one query carries a whole list and every member
     * is scored by what its own publisher said about it, unrounded.
     *
     * REPLACES [authors] for that field rather than joining it: a query carries
     * one or the other, and the caller is expected to have intersected its own
     * author constraint into these keys already.
     *
     * MEASURED against a real Vespa (2026-08-31), because the operator choice
     * is not obvious from the docs: `dotProduct` on a single-value `fast-search`
     * string attribute recalls exactly the keys AND sets `rawScore` to the
     * matched key's weight, while `weightedSet` recalls the same rows and leaves
     * `rawScore` at 0 — which is why this is not that operator. A weight of ZERO
     * still recalls its document (recall and score are independent), so a
     * publisher's honest 0 survives without an offset.
     */
    val authorWeights: Map<String, Int> = emptyMap(),
    /** [authorWeights] for [ids] — `rawScore(id)`, the shape a Trusted List of EVENTS names. */
    val idWeights: Map<String, Int> = emptyMap(),
    /** 64-hex owner pubkeys (the semantic owner: gift-wrap recipient or author). */
    val owners: List<String> = emptyList(),
    /** Single-letter tag name -> values. OR within a name, AND across names. */
    val tags: Map<String, List<String>> = emptyMap(),
    /** Like [tags], but EVERY value must be present (Quartz's `tagsAll`). */
    val tagsAll: Map<String, List<String>> = emptyMap(),
    val since: Long? = null,
    val until: Long? = null,
    /** Match docs whose NIP-40 expiration is strictly before this — the expiry sweep. */
    val expiresBefore: Long? = null,
    /** Exclude docs already expired at this time (NIP-40: never serve expired events). */
    val notExpiredAt: Long? = null,
    /** Max hits to return. Null = every match; nothing else caps a query. */
    val limit: Int? = null,
    /** NIP-50 search term; null/blank = plain recall ordered by recency. */
    val search: String? = null,
    /**
     * Quoted-phrase requirements — the engine half of the store's
     * `"exact words"` syntax. Each entry must appear as ADJACENT tokens, in
     * order, matched exactly, with none of [search]'s prefix/fuzzy reach
     * (though NOT of the schema's stemming on prose fields). Phrases are
     * positive search text, so a phrase-only query is relevance-ordered. A
     * phrase no index can hold ("₿" — an emoji IS held) is unsatisfiable — provably no match, same
     * rule as [search] words, the opposite of [notSearch] (where it is vacuous).
     */
    val phrases: List<String> = emptyList(),
    /**
     * Words that must NOT match any search field — the engine half of the
     * store's `-word` syntax. Exclusion is deliberately EXACT: one negated
     * tokenized term per word, none of the positive side's prefix/fuzzy/trigram
     * reach, because a loose matcher can only over-exclude and a wrongly dropped
     * hit is invisible in a way a wrongly kept one is not. The prose fields
     * index STEMMED tokens, so "-runs" also drops "running" there (unavoidable
     * from the query; the in-memory reference does not model it). Docs without
     * search fields are never excluded.
     */
    val notSearch: List<String> = emptyList(),
    /**
     * The ranking lens: the 64-hex pubkey whose web-of-trust weighs and gates
     * hits (NIP-42 auth, the NIP-50 `observer:` token, or the operator's
     * default). Emitted as `user_q` on every trust-reading profile, never on
     * unranked/recency recall. When absent, a search falls back to pure text
     * ([EventYql.RANK_TEXT]) and no trust gate applies — trust features fail
     * open, not closed.
     */
    val observer: String? = null,
    /**
     * THE OBSERVER'S LENS, RESOLVED: the service key the observer's kind 10040
     * names under `30382:rank` ([rankKey]) and `30382:followers`
     * ([followersKey]). The reputation tensors are keyed by service, so these
     * — not [observer] — are what `user_q`/`followers_q` carry. The store
     * resolves them off its cached provider map per query; an observer with
     * no stored 10040 resolves to null and ranks as trusting nobody (an empty
     * query tensor, every trust score 0), exactly as an unmapped observer did
     * when the tensors were keyed by observer.
     */
    val rankKey: String? = null,
    val followersKey: String? = null,
    /**
     * Rank-profile override (the NIP-50 `sort:` extension): one of the
     * schema's profiles (e.g. [EventYql.RANK_DESC], [EventYql.RANK_TEXT]).
     * Null = the default ([EventYql.RANK_SEARCH] with a term, unranked recency
     * without). A non-null ranking with no term is a trust-ordered match-all.
     */
    val ranking: String? = null,
    /**
     * NIP-50 `include:spam`: opt-out from caller-applied default trust gates.
     * The YQL builder ignores it ([minRank] is the actual gate); it exists so
     * a caller resolving an observer AFTER filter mapping can still honor it.
     */
    val includeSpam: Boolean = false,
    /**
     * The per-observer trust floor, emitted as query(min_rank). Every trust
     * profile gates on it; the default profile's wot_mult() zeroes anything
     * below it. `include:spam` LOWERS it to 0 rather than removing it, because
     * min_rank also ANCHORS wot_mult()'s trust curve — a trust-ranked query must
     * always send some floor. Null = the schema's fail-open default (-1e9):
     * gates no-op, but trust stops ordering the hits.
     */
    val minRank: Double? = null,
    /**
     * THE READER'S OWN FLOOR, APPLIED TO A SPLICED SUBJECT — emitted as
     * query(member_floor) on [EventYql.RANK_SPLICED_MEMBER] and read by nothing
     * else. Null (every ordinary query) leaves the profile's fail-open default,
     * where the gate cannot fire.
     *
     * It exists because [minRank] cannot do this job on that profile. minRank is
     * BOTH the gate and the anchor of the trust curve, and `spliced_member`
     * deliberately does not multiply by wot_mult() — a member is placed by what
     * its list said about it, not by the reader's own view of it (event.sd §13)
     * — so the only place minRank still reaches is `wot_of(member_trust())`
     * inside one branch, which `max(member_rung(), …)` then floors back up.
     * Suppression and placement had collapsed into one number, and removing the
     * multiply removed the suppression with it.
     *
     * So the gate travels separately, and only when the reader ASKED for one:
     * a `filter:rank:gte:N` is a constraint on the whole answer, and a spliced
     * row is part of the answer. The DEFAULT floor deliberately does not travel
     * — a member arrives because a provider the reader enrolled vouched for it,
     * which is the entire point of the delegation, and gating that on the
     * reader's own opinion of a stranger would leave the feature serving
     * nothing.
     */
    val memberFloor: Double? = null,
    /**
     * Overrides a two-phase profile's rerank window (`ranking.rerankCount`, PER
     * CONTENT NODE); ignored on single-phase profiles. For the ranking A/B
     * harness. Unset, a page deeper than the profile's window is reranked to
     * its own depth ([EventYql.rerankCountOf]).
     */
    val rerankCount: Int? = null,
    /**
     * The query instant for RECENCY ranking, epoch seconds — emitted as
     * query(now_secs) on every profile that reads it. Null = the wall clock,
     * which is what production sends.
     *
     * It travels on the query rather than being read from Vespa's own `now`
     * so that a score is a pure function of the REQUEST: a rank assertion can
     * pin a position that would otherwise rot as the corpus ages, every
     * content node scores one query against one instant, and a bad ranking can
     * be replayed at the moment it was reported. Same reason the store already
     * stamps [notExpiredAt] instead of letting the engine decide "now".
     */
    val nowSecs: Long? = null,
    /**
     * The default `search` profile's recency weight for THIS query
     * (`query(w_recency)`: recency_mult() in [1, 1 + w]); null = the weight
     * event.sd ships. Sent only when the query ranks on [EventYql.RANK_SEARCH],
     * the one profile that reads it — a trust sort, `sort:recent` or pure text
     * keeps its own order.
     *
     * Not a harness knob like [rankFeatures] (which still overrides it, last):
     * this is POLICY, chosen by the store from the query's SHAPE — a search
     * for notes gets a stronger weight than a profile or mixed-kind one, because
     * the same weight that freshens a page of notes sinks known profiles under
     * fresh non-profiles (store `mapping/FilterMapping`'s NOTE_RECENCY_WEIGHT
     * holds the measurement). Per query, not per kind: every document a query
     * matches still scales by the same continuous factor of its age, so the
     * per-kind split event.sd rejected stays rejected. And per READ in the end:
     * a REQ's searches are merged on their scores, so the store keeps one weight
     * across them (PageAssembly's `oneRecencyScale`).
     */
    val recencyWeight: Double? = null,
    /**
     * THE TOPICAL INTENT, 0..1: how much this search asks ABOUT a subject
     * rather than for one entity, which event.sd's `search` profile reads as
     * query(topical) (`topical_perfect_drop()`). At 1, the perfect-match rung
     * stops paying an entity NAMED the query (an app or event called "Coffee")
     * and keeps paying a reference document TITLED it (a wiki or long-form
     * article). Null or 0 is the ranking as it was.
     *
     * POLICY, like [recencyWeight]: the store decides it before the read
     * (store `search/QueryIntent`, one probe for a trusted entity named the
     * query), and the engine sends it on the `search` profile only.
     * docs/embedding-experiment.md §8.5 holds the measurement.
     */
    val topical: Double? = null,
    /**
     * Extra rank features layered onto the request
     * (`ranking.features.query(<name>)`), overriding the profile's own
     * defaults. HARNESS KNOB, like [rerankCount]: RankAb sweeps w_recency /
     * recency_halflife across a live cluster with no redeploy, and the rank
     * ITs pin both sides of a calibration without one either. Production
     * queries should trust the profile.
     *
     * Names are validated (`[a-z][a-z0-9_]*`) before they reach the request:
     * everything else this builder puts on the wire is escaped or
     * out-of-band, and a caller-shaped parameter NAME must not be the hole in
     * that.
     */
    val rankFeatures: Map<String, Double> = emptyMap(),
    /**
     * Keep the gated match-phase profile even where THIS query's limit sits
     * past [EventYql.MATCH_PHASE_BAND]. Not a caller-facing knob: the client
     * stamps it on its tie-slack overfetch of a query whose OWN limit was
     * inside the band, so its few extra units of `limit` ride on the engine's
     * headroom instead of demoting the query to the full-scan variant (see
     * VespaEventIndex.keepingProfileOf).
     */
    val keepMatchPhase: Boolean = false,
    /**
     * Emit the direct prefix/fuzzy terms against the *_parts / *_tokens
     * attribute fields (the near tier). Not a caller-facing knob: the client
     * flips it off ONLY as a compatibility demotion when the serving schema
     * predates those fields, where any reference is an HTTP 400 (see
     * SchemaFallbacks.withNearFallback).
     */
    val nearMatching: Boolean = true,
    /**
     * Emit the trigram-PHRASE terms against [FuzzyWordGroup.PHRASE_GRAM_FIELDS]
     * (the body's partial-word reach). Not a caller-facing knob either: the
     * client flips it off ONLY as a compatibility demotion when the serving
     * schema predates `search_text_gram`, where any reference is an HTTP 400.
     * Separate from [nearMatching] because the two shipped at different times —
     * every schema carrying the near columns predates this one, so demoting them
     * together would strip name/title prefix reach from a schema that has it.
     * True is permission, not a promise: the compiler still omits the clause
     * where [kinds] can hold no body ([FuzzyWordGroup.bodyReachable]).
     */
    val bodyGramMatching: Boolean = true,
    /**
     * PROTOTYPE (#161), off by default: answer a body partial word with ONE term
     * against `search_text_edge` (fed word prefixes, [com.nosfabrica.vespa.eventstore.engine.text.EdgeText])
     * instead of the trigram phrase on [FuzzyWordGroup.PHRASE_GRAM_FIELDS]. Words
     * the edge field cannot serve (CJK and other unspaced scripts, punctuation
     * inside the word) keep the phrase. Benchmarks flip it; nothing else does.
     */
    val bodyEdgeMatching: Boolean = false,
    /**
     * The language a search says it is written in (NIP-50 `language:pt`), when this
     * store has a stemmed body column for it ([com.nosfabrica.vespa.eventstore.engine.text.StemText.LANGUAGES]);
     * null otherwise. Each search word then also matches its STEM in that column, a
     * body-rung hit, so "notícia" reaches a note saying "notícias". A hint, never a
     * filter: every other clause is unchanged, and a note in another language loses
     * nothing.
     */
    val stemLanguage: String? = null,
    /**
     * THE ANSWER MUST BE PROVABLY EVERYTHING THAT MATCHES, or it is refused:
     * the engine's own `full` (documents searched == documents active) AND
     * every match served (`totalCount` == hits returned). For a reader that
     * WRITES from what it reads — the trust projection derives a subject's
     * parent document from a fetch of its cards and DELETES the parent when
     * the fetch comes back empty — a shorter answer is not a small one, it is
     * a wrong write. Two shapes of shorter answer pass every other guard: a
     * node still opening buckets after a restart answers `full: false` at a
     * percentage that rounds to 100 with no degradation named (which the read
     * path rightly serves, see SearchCoverage.undegraded), and a deployment
     * that caps hits serves the cap with `totalCount` still telling the truth.
     * Staging, 2026-09-04: a boot-time recompute beside a restarting engine
     * removed 17k reputation documents and stripped cells from thousands
     * more. Meaningful with no [limit]; a limited query is short by design.
     */
    val complete: Boolean = false,
    /**
     * THIS READ IS A SAMPLE, so a short answer is a fine answer.
     *
     * [complete]'s opposite, and for the reads that genuinely want it. A
     * match-phase cut returns FEWER documents, never wrong ones — so a read
     * that only needs "some of these, any of them" loses nothing by taking a
     * truncated page, while refusing costs it the whole answer.
     *
     * Staging, 2026-09-06: the reconcile's projected-check samples three cards
     * per service to ask whether any of them carries that service's cell. On a
     * loaded cluster the engine cut that read to 57% of the corpus, the check
     * refused it, and the reconcile retried the same read 42 times over 85
     * minutes — with the drain empty and every service walked, so this one
     * refusal was the only thing left standing between the store and a
     * measured coverage number.
     *
     * Safe by direction, which is the whole reason it is allowed here: fewer
     * sampled cards can only make the check MISS a projection it would
     * otherwise have seen, and a false negative re-walks a service that did
     * not need it. Truncation cannot invent a card, so it cannot produce the
     * false positive — "projected" when it is not — that would matter.
     */
    val sampled: Boolean = false,
    /**
     * THIS READ IS SERVED TO A CLIENT AND DERIVES NOTHING, so the part of the
     * corpus the engine CAN reach is a better answer than none.
     *
     * The case it exists for: a content node goes offline. Its documents have
     * no live searchable replica (redundancy 1, or `searchable-copies` below
     * redundancy while the survivors index theirs), and every response comes
     * back below 100% with `non-ideal-state` set until the node returns or
     * the replicas are ready. Refusing those (the read path's default) turned
     * a quarter of the corpus going dark into every REQ and NIP-50 search
     * failing. Production, 2026-11: 75% over 624M documents, one of four
     * nodes down, and search answering nothing at all.
     *
     * What it accepts is the CLUSTER missing documents, and only that:
     * `non-ideal-state`, or a coverage shortfall with no reason named, over
     * at least one searched document. Never the engine cutting the match set
     * on a profile that did not ask for it (`match-phase`), giving up
     * (`timeout`, `adaptive-timeout`, `anntimeout`), a node that answered
     * with errors, or a response that searched nothing. Those still refuse,
     * and the refusal is labelled by what refused it, so a `match-phase` cut
     * during a node outage still reaches the fallback it takes otherwise.
     *
     * ONLY FOR READS WHOSE ANSWER GOES TO A READER AND NOWHERE ELSE. The store
     * stamps it on the pages it serves (`PageAssembly`'s recall, splices and
     * rerank) when the consumer installed the store's `AcceptPartial` around
     * the read, and on nothing else: not dedup, NIP-09/62, the trust
     * projection or the provider map, which decide by "did the query find it"
     * and would write a wrong answer down, and not NIP-45, whose answer is a
     * number a partial corpus gets wrong rather than short. The engine records every
     * such answer it serves in `DegradedReads` (`served`), so a cluster
     * running partial stays visible. [complete] outranks it.
     */
    val acceptsPartial: Boolean = false,
    /**
     * [com.nosfabrica.vespa.eventstore.engine.EventIndex.search] answers these documents WITHOUT
     * their body and signature (both empty), and the engine never loads either: for a read that
     * derives from tags, over events anyone may publish. The relay admits a body of megabytes, so
     * 150 provider lists carrying 3 MB each, read whole by every pass over them, killed a 512 MB
     * query container ([com.nosfabrica.vespa.eventstore.engine.EventIndex.visitHeaders] is the
     * same bound for a match set too large for one answer). Still one answer, as consistent and
     * as strict as the read without it.
     */
    val headersOnly: Boolean = false,
) {
    /**
     * [idPrefix] as every compiler of this query emits it — lowercased, since
     * the stores hold lowercase hex — or null when it can match NOTHING: empty,
     * longer than an id, or not hex. Null is only meaningful while [idPrefix]
     * is set; one definition, so the YQL and the in-memory spec cannot disagree
     * about which prefixes are satisfiable.
     */
    fun idPrefixHex(): String? = idPrefix?.lowercase()?.takeIf { it.length in 1..64 && it.all { c -> c in '0'..'9' || c in 'a'..'f' } }
}

/** A ready-to-send Vespa query: the YQL, its query parameters, and the rank profile. */
data class VespaQuery(
    val yql: String,
    val params: Map<String, String>,
    val ranking: String,
    /** [EventQuery.complete], carried to the response check: refuse anything short of the whole match set. */
    val complete: Boolean = false,
    /** [EventQuery.sampled], carried to the response check: accept a match-phase cut, because a subset answers this read. */
    val sampled: Boolean = false,
    /** [EventQuery.acceptsPartial], carried to the response check: serve what a cluster missing documents could still search. */
    val acceptsPartial: Boolean = false,
    /** [EventQuery.headersOnly], carried to the request: documents come off the body-less summary where the schema has it. */
    val headersOnly: Boolean = false,
    /**
     * WHICH CLAUSE KINDS this query carried — never their values. The
     * discriminator [DegradedReads] and the cost ledger key a tally by, and the
     * one thing they may keep about a query: a yql holds what somebody searched
     * for, and both are read from places a search term must not reach.
     *
     * CARRIED, not recovered. This was read back off [yql] by substring search,
     * which was wrong twice over. Wrong in COST — nine scans of a string that
     * runs to hundreds of kilobytes on an id-list recall, on every query, and
     * twice on a degraded one. And wrong in FACT: the markers were guesses at
     * the emitted syntax, and three of them ("id contains", "pubkey contains",
     * "kind =") matched nothing [EventYql] has ever emitted — `hexIn` always
     * writes `in (…)` — so an id recall and a single-author recall both
     * recorded as shapeless. A multi-value tag recall did too, since the OR
     * form compiles to `tag_index in (…)` and only the AND/single form says
     * `contains`. The builder knows which clauses it wrote; it says so here.
     */
    val shape: String = SHAPE_PLAIN,
    /**
     * [EventQuery.complete] on a read that is a PAGE by design (a walk's
     * cursor page): refuse an answer that did not search every document, but
     * not one that served fewer hits than matched — that is what a page is.
     * LAST, so no positional argument or componentN shifts.
     */
    val completeCoverage: Boolean = false,
    /**
     * The query's author clauses ([EventYql.authorFilterOf]); null when it names no author and can
     * match anyone. Under author sharding the client sends the query only to the clusters these
     * authors live in. After [completeCoverage].
     */
    val authorFilter: AuthorFilter? = null,
    /**
     * The same query in Vespa's JSON `select` form, when [EventYql] can write it ([SelectForm]):
     * a text-free read, which is nearly every relay REQ. Sent in place of [yql], which the query
     * container parses at a fixed cost per request; [yql] stays the query's description for logs
     * and the fallback for an engine that refuses `select`. After [authorFilter].
     */
    val select: SelectForm? = null,
    /**
     * Which documents this query asks for, as far as their SIZE goes: [EventYql.sizeKeyOf]'s hash
     * of the kinds it names, 0 for any kind. What the client learns their size under.
     */
    val sizeKey: Int = 0,
    /** Whether the answer's hits are wanted as ids and times alone, which decode without a summary each (`IdPageDecoder`). LAST. */
    val idRefs: Boolean = false,
)

/**
 * A query's author clauses as the caller gave them — [authors] and [weighted]'s keys, each an AND-ed
 * clause — held by reference and normalized only when [scope] is asked for, which only a sharded
 * client does. A one-cluster store pays for nothing but this object.
 */
class AuthorFilter(
    private val authors: List<String>,
    private val weighted: Collection<String>,
) {
    /**
     * The authors EVERY match must have, spelled as the clause spells them (lowercase 64-hex, the
     * rest dropped): [authors], intersected with [weighted] when both are set. `pubkey` matches
     * `cased`, so a stored event matching one of these has exactly that pubkey and lives in that
     * pubkey's author shard. Null only when neither clause is set.
     */
    fun scope(): Set<String>? {
        fun hexes(keys: Collection<String>) = keys.mapNotNullTo(HashSet()) { k -> k.lowercase().takeIf(Hex::isHexKey) }
        val a = authors.takeIf { it.isNotEmpty() }?.let(::hexes)
        val w = weighted.takeIf { it.isNotEmpty() }?.let(::hexes)
        return when {
            a != null && w != null -> a intersect w
            else -> a ?: w
        }
    }
}

/**
 * A text-free read as Vespa's JSON `select` query, the equivalent of [VespaQuery.yql]:
 * `select <fields> from event where <where> [order by created_at desc] [limit N]`.
 *
 * WHY. The query container parses YQL with a full grammar on every request, and the store's
 * reads are a handful of templates. Replaying the same reads straight at Vespa (32 clients,
 * Vespa pinned to 2 cores, three rotated rounds, identical answers), the JSON form cost the
 * container 14% less CPU per `#t` read and 20% less per 200-author read, with proton's share
 * unchanged (benchmark/README.md, "The query container's own cost").
 *
 * [where] is the JSON text of the where-node (`true`, one clause, or `{"and":[...]}`), RENDERED
 * WHEN FIRST ASKED, so a read sent as YQL (select off, or parked after a refusal) never pays for
 * it: an author recall's where runs to tens of kilobytes. Null only if [EventYql.selectWhere]
 * cannot write a query [EventYql.build] could, which [EventYql.selectable] rules out; the read
 * then goes as YQL. [fields] is the summary field list, null for every field of the summary class
 * the request names; [newestFirst] is `order by created_at desc` (sent as `sorting=-created_at`);
 * [limit] is the YQL `limit`, sent as `hits`. Equal when all four are.
 */
class SelectForm private constructor(
    private val rendered: Lazy<String?>,
    val fields: List<String>?,
    val newestFirst: Boolean,
    val limit: Int?,
) {
    constructor(
        query: EventQuery,
        fields: List<String>?,
        newestFirst: Boolean,
        limit: Int?,
    ) : this(lazy(LazyThreadSafetyMode.PUBLICATION) { EventYql.selectWhere(query) }, fields, newestFirst, limit)

    /** The where-node's JSON text; see the class KDoc. */
    val where: String? get() = rendered.value

    /** The same query naming [fields] (a summary rewrite), sharing one rendering of [where]. */
    fun withFields(fields: List<String>?): SelectForm = SelectForm(rendered, fields, newestFirst, limit)

    /** The same query with page size [limit], sharing one rendering of [where]: an author-shard refetch of a page that lost repeats. */
    fun withLimit(limit: Int?): SelectForm = SelectForm(rendered, fields, newestFirst, limit)

    /** The same query in whatever order the engine serves it, sharing one rendering of [where]. */
    fun unordered(): SelectForm = SelectForm(rendered, fields, false, limit)

    /** The same query with its where passed through [rewrite] ([IdWords]), rendered when first asked like [where] itself. */
    internal fun rewritten(rewrite: (String) -> String): SelectForm = SelectForm(lazy(LazyThreadSafetyMode.PUBLICATION) { rendered.value?.let(rewrite) }, fields, newestFirst, limit)

    override fun equals(other: Any?): Boolean = other is SelectForm && where == other.where && fields == other.fields && newestFirst == other.newestFirst && limit == other.limit

    override fun hashCode(): Int = ((where.hashCode() * 31 + fields.hashCode()) * 31 + newestFirst.hashCode()) * 31 + (limit ?: 0)

    override fun toString(): String = "SelectForm(where=$where, fields=$fields, newestFirst=$newestFirst, limit=$limit)"
}

/** The shape of a query carrying no clause worth naming. */
const val SHAPE_PLAIN = "plain"

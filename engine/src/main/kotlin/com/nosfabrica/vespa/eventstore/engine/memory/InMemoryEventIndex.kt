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
package com.nosfabrica.vespa.eventstore.engine.memory
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.Ranked
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.header
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.engine.query.FuzzyWordGroup
import com.nosfabrica.vespa.eventstore.engine.query.PhraseRuns
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.utils.Hex
import java.util.concurrent.ConcurrentHashMap

/**
 * The in-memory reference [EventIndex]: a map of docs plus a direct
 * interpretation of [EventQuery]'s matching semantics — the executable spec
 * the real Vespa client must agree with (same fields [EventYql] queries), run
 * by store/relay tests without a Vespa container. Search-term matching is a
 * naive case-insensitive substring over the derived search fields
 * (recall-equivalent; ranking is Vespa's job), and the observer gate
 * ([EventQuery.minRank]/[EventQuery.observer]) is ignored — gated queries
 * recall UNGATED here, so gate tests belong against real Vespa.
 */
class InMemoryEventIndex(
    /**
     * ADDRESS-KEYED, as the real engine is under `VESPA_ADDRESS_KEYED`: a
     * replaceable or addressable doc is stored AT its NIP-01 address, so
     *  - a [put] of any version REPLACES whatever version held the address,
     *  - a removal by document ([removeDocs]) removes the version it names, and nothing
     *    when the address holds another by now, as the engine's conditional remove does,
     *  - [putIfNewer] is the engine's conditional put, decided against the
     *    one document at the address, with no read and no removal.
     * Regular events stay keyed by id. See [EventIndex.supersedesViaPut].
     */
    override val supersedesViaPut: Boolean = false,
) : EventIndex {
    // A ConcurrentHashMap, no monitor: the store deliberately runs its
    // lock-free dedup reads beside locked writes, so the reference must survive
    // a reader scanning while a writer mutates — exactly as the real engine
    // does — and a weakly-consistent scan is that, without serialising every
    // reader behind every other (this is also the bulk mixed path's replay
    // snapshot, not only a test double). Nothing here depends on iteration
    // order: every recall sorts by [EventDoc.NEWEST_FIRST], a total order.
    // Keyed by DOCUMENT id: the event id, or the address when [supersedesViaPut].
    private val docs = ConcurrentHashMap<String, EventDoc>()

    /** Event id -> document id, for the address-keyed mode only (else they are the same string). */
    private val docIds = ConcurrentHashMap<String, String>()

    /**
     * Document ids by pubkey, so a recall naming its authors reads their docs instead of scanning every
     * one: the bulk mixed path's replay asks per event, by author, over its whole snapshot.
     * Mutated with [docs] inside the author's own `compute`, so a bucket never loses a live id.
     */
    private val byAuthor = ConcurrentHashMap<String, MutableSet<String>>()

    /** [byAuthor] by kind too: the replay asks each event's owner for a vanish, and a prolific owner's docs are not vanishes. */
    private val byAuthorKind = ConcurrentHashMap<AuthorKind, Set<String>>()

    private data class AuthorKind(
        val author: String,
        val kind: Int,
    )

    /**
     * Document ids by tag VALUE, of the tags recalls look documents up by: all of a tombstone's and any
     * doc's `d` ([indexesTag]). Not every tag, or a batch of follow lists would index each name in them for
     * nobody. Whatever the tag's name: a superset [Compiled.matches] narrows, sharing the tags' own strings.
     *
     * Like [byAuthorKind], mutated inside the author's `compute`: a doc is added before it is stored and
     * dropped after it is gone, so a bucket never loses a live id. A bucket is an immutable singleton
     * until a second id comes, since most of a tombstone's targets are named once.
     */
    private val byTagValue = ConcurrentHashMap<String, Set<String>>()

    private fun EventDoc.indexedTagValues(): Set<String> = tags.mapNotNullTo(HashSet()) { tag -> tag.getOrNull(1)?.takeIf { indexesTag(kind, tag[0]) } }

    private fun <K : Any> ConcurrentHashMap<K, Set<String>>.index(
        bucket: K,
        key: String,
    ) = compute(bucket) { _, keys ->
        when {
            keys == null -> setOf(key)
            key in keys -> keys
            keys is MutableKeys -> keys.apply { add(key) }
            else -> MutableKeys().apply { addAll(keys + key) }
        }
    }

    private fun <K : Any> ConcurrentHashMap<K, Set<String>>.unindex(
        bucket: K,
        key: String,
    ) = computeIfPresent(bucket) { _, keys ->
        when {
            key !in keys -> keys
            keys is MutableKeys -> keys.apply { remove(key) }.ifEmpty { null }
            else -> null
        }
    }

    /** Read while it is written, like every map here. */
    private class MutableKeys(
        private val keys: MutableSet<String> = ConcurrentHashMap.newKeySet(),
    ) : MutableSet<String> by keys

    /** Where [doc] is stored: its address when address-keyed and it has one, else its id — `VespaEventIndex.docIdOf`. */
    private fun docIdOf(doc: EventDoc): String = if (supersedesViaPut) doc.addressOrNull() ?: doc.id else doc.id

    /** The document id holding event [id], or null when it is not stored. */
    private fun docIdOfEvent(id: String): String? = if (supersedesViaPut) docIds[id] else id

    override suspend fun get(id: String): EventDoc? = docIdOfEvent(id)?.let { docs[it] }?.takeIf { it.id == id }

    override suspend fun put(doc: EventDoc) {
        val key = docIdOf(doc)
        val previous = docs[key]
        if (previous != null && previous.pubkey != doc.pubkey) removeDocument(key)
        byAuthor.compute(doc.pubkey) { _, ids -> store(key, doc, ids) }
    }

    /** Write [doc] at [key], replacing what was there; called inside its author's `compute`, returning the author's new bucket. */
    private fun store(
        key: String,
        doc: EventDoc,
        ids: MutableSet<String>?,
    ): MutableSet<String> {
        val replaced = replace(key, doc)
        if (supersedesViaPut) {
            if (replaced != null && replaced.id != doc.id) docIds.remove(replaced.id, key)
            docIds[doc.id] = key
        }
        return (ids ?: ConcurrentHashMap.newKeySet()).apply { add(key) }
    }

    /** [docs]' put with [byAuthorKind] and [byTagValue] kept beside it; called inside the author's `compute`. Returns what [key] held. */
    private fun replace(
        key: String,
        doc: EventDoc,
    ): EventDoc? {
        val values = doc.indexedTagValues()
        byAuthorKind.index(AuthorKind(doc.pubkey, doc.kind), key)
        values.forEach { byTagValue.index(it, key) }
        val replaced = docs.put(key, doc) ?: return null
        if (replaced.kind != doc.kind) byAuthorKind.unindex(AuthorKind(replaced.pubkey, replaced.kind), key)
        replaced.indexedTagValues().forEach { if (it !in values) byTagValue.unindex(it, key) }
        return replaced
    }

    override suspend fun remove(id: String) {
        val key = docIdOfEvent(id) ?: return
        removeDocument(key, onlyIf = id)
    }

    /**
     * Remove the document at [key] — when [onlyIf] is set, only while it still
     * holds that event (a [remove] by event id, which resolves its document
     * first, as the engine's does).
     */
    private fun removeDocument(
        key: String,
        onlyIf: String? = null,
    ) {
        val doc = docs[key] ?: return
        if (onlyIf != null && doc.id != onlyIf) return
        byAuthor.compute(doc.pubkey) { _, ids ->
            // Re-checked under the author's monitor: a put may have replaced it since.
            val current = docs[key]
            if (current == null || current.pubkey != doc.pubkey || (onlyIf != null && current.id != onlyIf)) return@compute ids
            docs.remove(key)
            byAuthorKind.unindex(AuthorKind(current.pubkey, current.kind), key)
            current.indexedTagValues().forEach { byTagValue.unindex(it, key) }
            if (supersedesViaPut) docIds.remove(current.id, key)
            ids?.apply { remove(key) }?.ifEmpty { null }
        }
    }

    /** The engine's remove per doc: address-keyed, a conditional one, so the version named and no other. */
    override suspend fun removeDocs(docs: List<EventDoc>) {
        if (!supersedesViaPut) return super.removeDocs(docs)
        docs.forEach { removeDocument(docIdOf(it), onlyIf = it.id) }
    }

    /**
     * Address-keyed, the engine's conditional put: create the address, or
     * overwrite it only when [doc] beats the one version stored there (NIP-01:
     * newer, or as new with a lower id) — decided and written inside the
     * author's own `compute`, the atomicity a content node gives a
     * test-and-set put. Id-keyed, the port's read-then-supersede.
     */
    override suspend fun putIfNewer(doc: EventDoc): Boolean {
        if (!supersedesViaPut) return super.putIfNewer(doc)
        val address =
            doc.addressOrNull() ?: run {
                put(doc)
                return true
            }
        var stored = false
        byAuthor.compute(doc.pubkey) { _, ids ->
            val incumbent = docs[address]
            if (incumbent != null && EventDoc.NEWEST_FIRST.compare(doc, incumbent) >= 0) {
                ids
            } else {
                stored = true
                store(address, doc, ids)
            }
        }
        return stored
    }

    /**
     * The engine's test-and-set put, held exactly: the "still stored?" check
     * and the write run inside the author's own `compute`, the same monitor
     * [remove] mutates under, so a removal cannot land between them. Same
     * event id means same pubkey, so the bucket is the stored doc's too.
     */
    override suspend fun putAllIfStored(docs: List<EventDoc>): Set<String> {
        val written = HashSet<String>()
        for (doc in docs) {
            val key = docIdOf(doc)
            byAuthor.compute(doc.pubkey) { _, ids ->
                if (this.docs[key]?.let { it.id == doc.id && it.pubkey == doc.pubkey } == true) {
                    replace(key, doc)
                    written += doc.id
                }
                ids
            }
        }
        return written
    }

    /**
     * The docs [c] can match: none when it cannot match at all, those of its ids when it names any, else the
     * smaller of its authors' docs (of its kinds, when it names any) and those carrying a tag value it asks
     * for, else every doc.
     */
    private fun candidates(c: Compiled): Collection<EventDoc> {
        if (c.unsatisfiable) return emptyList()
        if (c.ids.isNotEmpty()) return c.ids.mapNotNull { id -> docIdOfEvent(id)?.let { docs[it] }?.takeIf { it.id == id } }
        val byAuthors =
            when {
                c.authors.isEmpty() -> null
                c.kinds.isEmpty() -> c.authors.mapNotNull(byAuthor::get)
                else -> c.authors.flatMap { author -> c.kinds.mapNotNull { byAuthorKind[AuthorKind(author, it)] } }
            }
        val byTags = c.indexedTags.map { values -> values.mapNotNull(byTagValue::get) }
        val narrowest = (byTags + listOfNotNull(byAuthors)).minByOrNull { buckets -> buckets.sumOf { it.size } } ?: return docs.values
        // One doc may sit in two buckets: under two of the values, or while a racing put moves it between them.
        val keys = if (narrowest.size == 1) narrowest[0] else narrowest.flatMapTo(LinkedHashSet()) { it }
        return keys.mapNotNull { docs[it] }
    }

    /**
     * THE MEMBER RUNGS, REPRODUCED — the one rank profile this reference does
     * implement, because it is the one whose arithmetic is the contract rather
     * than the engine's judgement.
     *
     * Everything else here reports a null score on purpose: a fabricated
     * relevance would let a test pass against a ranking this index cannot
     * actually perform. But `spliced_member` is not a judgement about text, it
     * is a placement rule stated in `event.sd` §13 — a rung, a confidence span,
     * and a floor at a share of the pointer that found it — so a reference
     * implementation can hold it exactly, and a consumer assembling this index
     * gets the same order it would get from Vespa for the same confidences and
     * the same pointer. The constants are the schema's own defaults.
     *
     * PER DOCUMENT, because the confidence is: a weighted recall carries each
     * member's own number with its key ([EventQuery.authorWeights]), which is
     * what `rawScore` reads back on the real engine and [Compiled.rawScoreOf]
     * reads back here.
     *
     * ONE TERM IT CANNOT SEE, and it is named rather than approximated:
     * `event.sd` §13.1 places a scored member at the pointer's TEXT band times
     * the trust curve over the member's own trust, and that trust is (a) the
     * list's score for it — carried per key, so this index has it — else (b)
     * the member's RANK under the observer, which lives in the reputation
     * index this one does not hold. So (a) and the (c) fallback are exact here
     * and (b) is engine-only: a scoreless list places its members on the floor
     * instead, one rung low, and `FieldCoverageRankIT`/`SplicedMemberWeightsIT`
     * are where (b) is pinned. A reference that guessed at a rank it cannot
     * read would be the fabricated relevance this whole class refuses.
     */
    private fun memberScoreOf(
        query: EventQuery,
        compiled: Compiled,
        doc: EventDoc,
    ): Double? {
        if (query.ranking != EventYql.RANK_SPLICED_MEMBER) return null
        val gamma = query.rankFeatures["w_member_gamma"] ?: 1.0
        // Per DOCUMENT when the recall carried weights, per QUERY otherwise —
        // the schema's own switch, for the same reason: a publisher's honest 0
        // reads as rawScore 0, so the value cannot double as the flag.
        val conf =
            if ((query.rankFeatures[EventYql.F_DOC_CONF] ?: 0.0) > 0.0) {
                compiled.rawScoreOf(doc) / 100.0
            } else {
                query.rankFeatures[EventYql.F_MEMBER_CONF] ?: 1.0
            }
        val weighted = Math.pow(conf.coerceIn(0.0, 1.0), gamma)

        // The rung carries NO trust term, here or in the schema: `event.sd` §13
        // dropped it so both sides of the max() below are in the pointer's
        // units. This line used to be right by accident (no reputation in a
        // reference index, so wot_mult() was 1.0) and is now right by
        // construction — which is the only reason it is unchanged.
        val rung = MEMBER_TIER + MEMBER_SPAN * weighted
        // The pointer floor, absent (0) unless the caller sent one. Same max()
        // the profile takes, so this reference orders a spliced page the way
        // Vespa would for the same confidences and the same pointer.
        val span = query.rankFeatures[EventYql.F_SUBJECT_FLOOR_SPAN] ?: DEFAULT_FLOOR_SPAN
        val floor = (query.rankFeatures[EventYql.F_POINTER_REL] ?: 0.0) * (span + (1 - span) * weighted)
        // §13.1: what the LIST said about this member decides where it goes,
        // on the band the pointer's own words earned. Case (a) only — see the
        // KDoc for why (b) is engine-only — and inert until a caller sends
        // both halves, which is exactly when the schema's own branch fires.
        // ...and it REPLACES the floor rather than competing with it: the floor
        // is where the signer's trust lives, and a scored member is not placed
        // by its signer (see the schema's first-phase for the whole argument).
        // ...and inert until BOTH halves arrive: an engine that reports no text
        // band sends none, and the floor answers as it always did rather than
        // placing every scored member at zero. This reference is one such
        // engine, so the branch below is exercised by the ITs and held here for
        // the callers that do send it.
        val text = query.rankFeatures[EventYql.F_POINTER_TEXT] ?: 0.0
        val scored = (query.rankFeatures[EventYql.F_DOC_CONF] ?: 0.0) > 0.0
        val placed = if (text > 0.0 && scored) text * wotOf(compiled.rawScoreOf(doc), query) else floor
        return maxOf(rung, placed)
    }

    /**
     * `event.sd`'s wot_of(): the convex trust curve over a 0..100 number, with
     * the schema's own defaults and the query's own floor. Reproduced rather
     * than approximated because §13.1 runs it over the LIST's score for a
     * member, which is a contract this index can hold exactly.
     */
    private fun wotOf(
        rank: Double,
        query: EventQuery,
    ): Double {
        val floor = query.rankFeatures["min_rank"] ?: query.minRank ?: 0.0
        if (rank < floor) return 0.0
        return 1.0 + W_WOT * Math.pow((rank - floor).coerceIn(0.0, 100.0), W_WOT_POW)
    }

    /** Both ranked paths score per DOCUMENT now — the weights ride with the keys, so the page is not one number. */
    private fun <R> rankedBy(
        query: EventQuery,
        hits: List<EventDoc>,
        project: (EventDoc) -> R,
    ): List<Ranked<R>> {
        val compiled = Compiled(query)
        return hits.map { Ranked(project(it), memberScoreOf(query, compiled, it)) }
    }

    override suspend fun searchRanked(query: EventQuery): List<Ranked<EventDoc>> = rankedBy(query, search(query)) { it }

    override suspend fun rawSearchRanked(query: EventQuery): List<Ranked<RawEvent>> = rankedBy(query, search(query)) { it.toRawEvent() }

    override suspend fun search(query: EventQuery): List<EventDoc> {
        // A present limit <= 0 is the "matches nothing" sentinel, as in
        // EventYql.build (which returns null for it, never a negative take).
        if ((query.limit ?: 1) <= 0) return emptyList()
        val c = Compiled(query)
        val hits = candidates(c).filter { c.matches(it) }.sortedWith(EventDoc.NEWEST_FIRST)
        val served = query.limit?.let(hits::take) ?: hits
        return if (query.headersOnly) served.map { it.header() } else served
    }

    override suspend fun count(query: EventQuery): Int {
        // Sentinel as in EventYql.grouping: limit <= 0 matches nothing; a
        // positive limit is about hits, not the count, and is ignored.
        if ((query.limit ?: 1) <= 0) return 0
        val c = Compiled(query)
        return candidates(c).count { c.matches(it) }
    }

    /** Same sentinel rule as [count]: a positive limit bounds HITS, never a grouping. */
    override suspend fun countByAuthor(query: EventQuery): Map<String, Int> {
        if ((query.limit ?: 1) <= 0) return emptyMap()
        val c = Compiled(query)
        return candidates(c)
            .filter { c.matches(it) }
            .groupingBy { it.pubkey }
            .eachCount()
    }

    override fun close() {}

    fun size(): Int = docs.size

    /**
     * List constraints compiled to hash sets ONCE per scan: matching runs per
     * doc over the whole map, so membership must not be O(list) too (a
     * 300-author filter over 30k docs would burn ~9M string compares).
     * Semantics identical to the direct interpretation.
     */
    private class Compiled(
        private val q: EventQuery,
    ) {
        // Key constraints normalize exactly as EventYql.hexIn: lowercase, valid
        // 64-hex only. A constraint whose values are ALL invalid is
        // unsatisfiable (hexIn returns null), not unconstrained.
        val ids = q.ids.normHex()
        val kinds = q.kinds.toHashSet()
        val authors = q.authors.normHex()
        private val owners = q.owners.normHex()

        // A WEIGHTED recall constrains exactly as its unweighted twin does —
        // `dotProduct(field, {key: weight})` recalls those keys and nothing
        // else, and a ZERO weight recalls its document like any other key
        // (measured against a real Vespa). The numbers matter only to
        // [rawScoreOf]; to matching they are a key set.
        private val idWeights = q.idWeights.normHexKeys()
        private val authorWeights = q.authorWeights.normHexKeys()
        private val idPrefix = q.idPrefixHex()
        val unsatisfiable =
            (q.ids.isNotEmpty() && ids.isEmpty()) ||
                (q.idPrefix != null && idPrefix == null) ||
                (q.authors.isNotEmpty() && authors.isEmpty()) ||
                (q.idWeights.isNotEmpty() && idWeights.isEmpty()) ||
                (q.authorWeights.isNotEmpty() && authorWeights.isEmpty()) ||
                (q.owners.isNotEmpty() && owners.isEmpty())

        private fun List<String>.normHex(): HashSet<String> = mapTo(HashSet()) { it.lowercase() }.apply { retainAll { Hex.isHexKey(it) } }

        private fun Map<String, Int>.normHexKeys(): Map<String, Int> = entries.mapNotNull { (key, weight) -> key.lowercase().takeIf(Hex::isHexKey)?.let { it to weight } }.toMap()

        /**
         * `rawScore(pubkey) + rawScore(id)` for one document — the weight its
         * own key carried, or 0 where this query weighted nothing it matched.
         * Only one of the two is ever non-zero on a real lookup: a subject is
         * named by an id or by a pubkey, never both.
         */
        fun rawScoreOf(d: EventDoc): Double = ((authorWeights[d.pubkey] ?: 0) + (idWeights[d.id] ?: 0)).toDouble()

        /** One set of `name:value` pairs per OR-tag constraint: the doc matches if any of ITS pairs is in the set. */
        private val tagAny: List<HashSet<String>> = q.tags.map { (name, values) -> values.mapTo(HashSet()) { "$name:$it" } }

        /** The values of each OR-tag constraint [byTagValue] can answer: a match carries at least one of every entry's. */
        val indexedTags: List<Set<String>> =
            q.tags
                .filterKeys { name -> name == "d" || (kinds.isNotEmpty() && kinds.all { indexesTag(it, name) }) }
                .values
                .map { it.toHashSet() }

        /** tagsAll keeps AND semantics: every listed pair must be on the doc. */
        private val tagAll: List<List<String>> = q.tagsAll.map { (name, values) -> values.map { "$name:$it" } }

        /** The phrases as the engine runs them ([PhraseRuns.phrasesOf], [PhraseRuns.pieces]), rewritten once per query, not per doc. */
        private val phrasePieces = PhraseRuns.phrasesOf(q.phrases).map { PhraseRuns.pieces(it) }
        private val exclusionPieces = PhraseRuns.exclusionsOf(q.notSearch).map(PhraseRuns::exclusionPieces)

        // The stemmed column holds bodies only, so like EventYql it is searched only
        // where a body can exist.
        val bodyStem = q.stemLanguage?.takeIf { FuzzyWordGroup.bodyReachable(q.kinds) }

        fun matches(d: EventDoc): Boolean {
            if (unsatisfiable) return false
            // The scalar fields first: the tag pairs are built per doc, and most docs fail before them.
            return (ids.isEmpty() || d.id in ids) &&
                (idWeights.isEmpty() || d.id in idWeights) &&
                (idPrefix == null || d.id.startsWith(idPrefix)) &&
                (kinds.isEmpty() || d.kind in kinds) &&
                (authors.isEmpty() || d.pubkey in authors) &&
                (authorWeights.isEmpty() || d.pubkey in authorWeights) &&
                (owners.isEmpty() || d.owner in owners) &&
                (q.since == null || d.createdAt >= q.since) &&
                (q.until == null || d.createdAt <= q.until) &&
                matchesTags(d) &&
                (q.expiresBefore == null || (d.expiresAt()?.let { it < q.expiresBefore } == true)) &&
                (q.notExpiredAt == null || (d.expiresAt() ?: EventDoc.NO_EXPIRATION) > q.notExpiredAt) &&
                (q.search.isNullOrBlank() || d.search.matches(q.search.trim(), stemLanguage = bodyStem)) &&
                // Phrases and exclusions share the exact-adjacency check, never
                // the loose substring positive words get — mirroring the engine,
                // where both are the same phrase-grammar term — in the same
                // [PhraseRuns.pieces], since those are all the engine can run.
                phrasePieces.all { pieces -> pieces.all { d.search.containsPhrase(it) } } &&
                exclusionPieces.none { pieces -> pieces.all { d.search.containsPhrase(it) } }
        }

        private fun matchesTags(d: EventDoc): Boolean {
            if (tagAny.isEmpty() && tagAll.isEmpty()) return true
            val pairs = d.tagIndex()
            return tagAny.all { set -> pairs.any { it in set } } && tagAll.all { required -> required.all { it in pairs } }
        }
    }

    private companion object {
        /** Whether a [kind] doc's [name] tags are in `byTagValue`. */
        fun indexesTag(
            kind: Int,
            name: String,
        ) = kind == DeletionRequestEvent.KIND || name == "d"

        /** `event.sd` §13 defaults, mirrored so this reference orders as Vespa would. */
        const val MEMBER_TIER = 550.0
        const val MEMBER_SPAN = 3450.0

        /** `event.sd`'s query(w_wot) / query(w_wot_pow) defaults — the trust curve §13.1 runs over a list's score. */
        const val W_WOT = 1.0
        const val W_WOT_POW = 2.7

        /** `event.sd`'s query(w_subject_floor_span) default — one rung below the pointer. */
        const val DEFAULT_FLOOR_SPAN = 0.1769
    }
}

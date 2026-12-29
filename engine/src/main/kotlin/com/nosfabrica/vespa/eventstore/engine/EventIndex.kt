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
import com.nosfabrica.vespa.eventstore.engine.async.PUT_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.async.retryingSweep
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.store.RawEvent

/**
 * The engine port: document-keyed get/put/remove plus [EventQuery] recall.
 * Two implementations: the real Vespa client and the in-memory reference —
 * the executable spec of [EventQuery]'s matching semantics.
 *
 * CONTRACT: [get]/[put]/[remove] are read-your-writes consistent per document,
 * and an acked [put] is visible to [search] (proton updates the memory index
 * on the write path). That is what makes query-then-write sound under a
 * single writer.
 */
interface EventIndex : AutoCloseable {
    /**
     * True when the engine enforces replaceable/addressable supersession via
     * [putIfNewer]'s address-keyed conditional put (the bulk path then skips
     * its version-read stage). Default false: read-then-supersede. A decorator
     * forwards its inner index's answer.
     *
     * True also says WHERE a version lives: at its NIP-01 address, one
     * document per address. So a [put] of a new version replaces the old one
     * IN PLACE, and a removal of ANY version of that address ([removeDocs],
     * which resolves each doc to its address) removes what the address holds
     * NOW — the version just put, if one was. A caller that writes a winner
     * and then sweeps the versions it replaced must not sweep, on such an
     * index, an address it has just put: that deleted the winner, and the
     * address ended empty under an Accepted outcome.
     */
    val supersedesViaPut: Boolean get() = false

    suspend fun get(id: String): EventDoc?

    suspend fun put(doc: EventDoc)

    /** Bulk [put]: same contract (all acked and visible on return); the real client pipelines them all at once. */
    suspend fun putAll(docs: List<EventDoc>) = docs.forEach { put(it) }

    suspend fun remove(id: String)

    /** Bulk [remove]; the real client pipelines the deletes over HTTP/2 (a big sweep is O(1) round trips, not O(N)). */
    suspend fun removeAll(ids: List<String>) = ids.forEach { remove(it) }

    /**
     * [removeAll] for callers already HOLDING the doomed docs. Overrides use
     * the docs to skip reads: a reacting decorator (trust projection) learns
     * what each removal invalidates without a get per id, and the
     * address-keyed client resolves each docid locally.
     */
    suspend fun removeDocs(docs: List<EventDoc>) = removeAll(docs.map { it.id })

    /** Docs matching [query]: newest first (`created_at` desc, id asc tiebreak) unless ranked by a search term. */
    suspend fun search(query: EventQuery): List<EventDoc>

    /**
     * Which of [ids] the index holds — the bulk-dedup EXISTENCE check, the
     * hottest read on a mirroring relay (~99% of offered ids already held).
     * Semantically `search(EventQuery(ids)).map { it.id }` — RAW presence, no
     * expiry filter — but implementations may answer without materializing
     * summaries, the single largest ingest cost at mirror hit rates (measured;
     * see benchmark/README.md). Exactness is the contract: a short answer is a
     * wrong write. A decorator MUST delegate to its inner index or it silently
     * loses the engine-side summary-free path.
     */
    suspend fun existingIds(ids: List<String>): Set<String> {
        // EventQuery treats an empty ids list as "no constraint", so riding
        // search() would answer a membership question about NOTHING with
        // EVERYTHING. The real client short-circuits identically.
        if (ids.isEmpty()) return emptySet()
        return search(EventQuery(ids = ids)).mapTo(HashSet()) { it.id }
    }

    /**
     * The stored events of [ids] as STUBS ([removalStub]): id, pubkey, kind, created_at and
     * owner, plus an addressable kind's `d` tag where the docid is its address
     * ([supersedesViaPut]); no other tag, no content, no signature. For a caller that matches on
     * those fields and hands what it matched to [removeDocs], never to a reader or a reaction:
     * a kind 5's e-tag targets, which a whole-document read brought back with every tag parsed
     * (a stored kind 3 is 50-500 KB of them) under the writer lock, to be thrown away. Absent
     * and non-hex ids are left out; the order is unspecified.
     *
     * The default reads each document whole and strips it, so every engine answers the same
     * shape and a caller that reads a field a stub lacks is wrong against the reference too. A
     * decorator MUST delegate, or the engine's attribute-only read is never reached.
     */
    suspend fun stubs(ids: List<String>): List<EventDoc> = ids.distinct().mapNotNull { get(it)?.removalStub(supersedesViaPut) }

    /**
     * [search] with each match projected to a Quartz [RawEvent] (`tags` kept as
     * its canonical JSON string) — the read path a relay serves straight to a
     * client. The real client builds each [RawEvent] from the decoded summary,
     * so the tag string passes through verbatim with no [EventDoc] and no tag
     * parse. Ordering matches [search].
     */
    suspend fun rawSearch(query: EventQuery): List<RawEvent> = search(query).map { it.toRawEvent() }

    /**
     * [search] with the engine's relevance per hit — for callers that must MERGE
     * several RANKED queries into one order (see [Ranked]). The default answers
     * with null scores, the honest answer for an engine that does not rank.
     *
     * It costs a wrapper per hit, so the store stays on [search] for every
     * single-query recall — everything a relay serves that is not a
     * multi-filter REQ.
     */
    suspend fun searchRanked(query: EventQuery): List<Ranked<EventDoc>> = search(query).map { Ranked(it, null) }

    /**
     * [queries]' union served the way the list read serves it — deduplicated by id, in NIP-01
     * order (`created_at desc, id asc`) — but handed to [onEach] AS IT IS READ, instead of as one
     * list at the end. Only for termless recency reads, every one of them, with a limit; false,
     * having handed nothing, for anything else, and the caller then reads the ordinary way. This
     * default never streams: the in-memory reference answers every read at once.
     */
    suspend fun rawStream(
        queries: List<EventQuery>,
        onEach: (RawEvent) -> Unit,
    ): Boolean = false

    /** [rawSearch] with the scores [searchRanked] carries — the same merge, on the raw read path. */
    suspend fun rawSearchRanked(query: EventQuery): List<Ranked<RawEvent>> = rawSearch(query).map { Ranked(it, null) }

    /**
     * Stream EVERY match's (id, created_at) — the full-corpus walk behind
     * negentropy snapshots and sync diffs. No result cap; the real client
     * pages a document-API visit, and order across pages is engine-defined.
     * [onPage] returns whether to CONTINUE (false stops early); [withDTag]
     * also projects the `d` tag an addressable-corpus walk keys on. This
     * default rides [search] and hands everything as ONE page — only the
     * in-memory reference should use it.
     */
    suspend fun visitIds(
        query: EventQuery,
        withDTag: Boolean = false,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) {
        val _ = onPage(search(query).map { DocRef(it.id, it.createdAt, if (withDTag) it.dTag() else null) })
    }

    /**
     * [search]'s hits as (id, created_at) alone: the same query, gates and limit, for a caller
     * that keeps nothing else, so an engine need not read a document to answer it. Unlike
     * [visitIds] it serves a RANKED read as ranked, which is what its search terms and trust gate
     * need. No order is promised. A decorator MUST delegate to its inner index, or it reads documents.
     */
    suspend fun searchIds(query: EventQuery): List<DocRef> = search(query).map { DocRef(it.id, it.createdAt) }

    /**
     * EVERY match of [query] as its header (id, author, time, kind, tags, owner; `content` and
     * `sig` empty: [header]), in pages of a bounded number of documents, in no promised order.
     * The read of a derivation, which needs the whole match set and holds only what it folds.
     *
     * [search] answers a `complete` read whole, as one engine answer the size of the match set:
     * two such answers of ~36k cards filled the query container's 3 GB heap and killed it, on
     * every retry (#257). Here no request asks for more than a page of documents, whatever
     * matches.
     *
     * [query] takes no limit, no terms and no sample, and is held to `complete` whether it says so
     * or not: a match set that changes between the pages is refused with [MatchSetMoved], AFTER
     * pages may have been handed over, so a caller that retries starts its fold again. [onPage] is
     * called one page at a time.
     *
     * This default rides [search] and pages what it returned: only the in-memory reference should
     * use it. A decorator MUST delegate to its inner index, or it loses the bound.
     */
    suspend fun visitHeaders(
        query: EventQuery,
        onPage: suspend (List<EventDoc>) -> Unit,
    ) {
        requireHeaderWalk(query)
        search(query.copy(complete = true)).chunked(HEADER_PAGE).forEach { page -> onPage(page.map { it.header() }) }
    }

    /**
     * DISTINCT values of a one-letter [tagName] at position 1, aggregated by
     * the engine rather than walked — or null where this index cannot.
     *
     * The narrow twin of [visitTags], and narrow ON PURPOSE. It reads
     * `tag_index`, whose projection is lossy in three ways at once
     * (single-letter names, first values only, nothing of the rest of the
     * tag), so it can answer only the question that survives all three: every
     * value of one short tag, with no condition on any other element. A
     * positional condition — NIP-65's write marker, NIP-85's relay position —
     * is NOT expressible here and must take [visitTags] instead, which is why
     * this returns a set and not a predicate: there is nothing to filter on.
     *
     * Null, never a partial answer, where the backing index has no such
     * aggregate, or the values are too many for one answer. The caller then walks, and gets the same set more slowly.
     *
     * Measured on a 334M-event corpus: every relay url in 3.27M NIP-65 lists
     * in ~1s, against ~157s for the paged walk that reads each list to pull
     * the same tag out client-side.
     */
    suspend fun distinctTagIndexValues(
        query: EventQuery,
        tagName: String,
    ): Set<String>? = null

    /**
     * Stream every match's exact TAG ARRAY (distinct-tag-value discovery), same
     * walk contract as [visitIds]. Deliberately a projection of the stored
     * `tags` field, NOT a grouping over the lossy `tag_index` (single-letter
     * names, FIRST values only — see [EventDoc.tagIndex]), which would silently
     * widen or miss the asked-for set. A decorator MUST delegate to its inner
     * index or it loses the streaming projection.
     */
    suspend fun visitTags(
        query: EventQuery,
        onPage: suspend (List<List<List<String>>>) -> Boolean,
    ) {
        val _ = onPage(search(query).map { it.tags })
    }

    /**
     * One PAGE of FULL docs from a resumable, engine-ordered, exhaustive walk
     * — the corpus-rewrite (reindex) primitive, O(page) memory. [resumeFrom]
     * is the continuation the previous page returned (null starts the walk; a
     * null continuation in the result ends it). The default emulates it by
     * id-ordered paging over [search] — correct but re-lists the match set per
     * call, so only for the in-memory reference; the real client uses the
     * document API's visit.
     */
    suspend fun visitDocsPage(
        query: EventQuery,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage {
        val batch =
            search(query)
                .sortedBy { it.id }
                .filter { resumeFrom == null || it.id > resumeFrom }
                .take(maxDocs)
        return DocsPage(batch, batch.lastOrNull()?.id?.takeIf { batch.size == maxDocs })
    }

    /**
     * HOW MANY DOCUMENTS [query] WOULD SERVE — the size of its match set for a
     * plain filter, and of its GATED page for a ranked one, which is smaller
     * whenever an observer's trust floor deletes hits. "Would serve" rather than
     * "matches" is the load-bearing half: NIP-45 asks what a REQ with this
     * filter would answer with, and a trust-lensed REQ answers with less than it
     * matched.
     *
     * A positive `limit` is about HITS and is ignored here; a caller wanting the
     * STORE-C01 clamp applies it to this number (NostrSemanticsStore.count
     * does). A limit <= 0 is the "matches nothing" sentinel and counts 0.
     *
     * The reference implementation counts matches, which satisfies this contract
     * for the reason it satisfies every other trust-shaped one: it holds no
     * reputation data, so nothing is ever gated out and served == matched.
     */
    suspend fun count(query: EventQuery): Int

    /**
     * The DISTINCT authors of [query]'s matches, each with its DOC COUNT. The
     * real client answers it with ONE server-side grouping, so the orphan-score
     * sweep gets distinct 30382 authors — and the per-service card counts its
     * dry run reports — out of millions of docs without reconstructing them
     * (which times search out). A decorator MUST delegate to its inner index,
     * not this default, or it loses that server-side aggregation.
     */
    suspend fun countByAuthor(query: EventQuery): Map<String, Int> = search(query).groupingBy { it.pubkey }.eachCount()

    /**
     * WHAT EACH HIT'S LINKS ARE WORTH: for each of [targets], the documents
     * [linkers] would serve that LINK to it — an `e` tag naming its id, an `a`
     * tag naming its address — scored by [weights] into one signed [LinkScore]:
     * per PERSON (diminishing repeats within a kind, a cap across kinds, times
     * that person's trust under [linkers]' lens), summed over people, the hit's
     * own author left out. A hit nothing scorable links to is absent: its score
     * is 0. [weights] is the caller's policy, applied here, never chosen here
     * ([LinkWeights] spells the three layers out).
     *
     * "Would serve", as in [count]: [linkers] is an ordinary filter over the
     * LINKING documents (kinds, a time window) and, above all, their lens — an
     * observer with a floor (ranking `EventYql.RANK_RECENCY_GATED`) counts only
     * the people that observer's web of trust clears. A positive limit is about
     * hits and is ignored; a limit <= 0 is the "matches nothing" sentinel.
     *
     * A ZAP RECEIPT's person is the zapper its `P` tag names, not its author
     * (the recipient's LNURL server) — so its trust is the zapper's, and the
     * receipt is counted only when BOTH clear the floor: an untrusted signer's
     * receipt is one anyone could have forged. A receipt with no `P` counts once,
     * on its own, at its signer's trust. Receipts are counted per DOCUMENT; every
     * other kind per tag ENTRY — the engine groups an array attribute by
     * element, so a client's duplicated `e` is two links (a repeat, which the
     * decay already discounts), and de-duplicating would mean materializing
     * every linking document, the cost the grouping exists to avoid.
     *
     * The default materializes the linkers and tallies them — correct, and the
     * in-memory reference's answer (which, holding no reputation data, gates
     * nobody and trusts every person fully, the same way its [count] gates
     * nobody). The real client answers with a grouping, a receipts read and a
     * zapper-trust read. A decorator MUST delegate to its inner index.
     */
    suspend fun scoreLinks(
        targets: List<LinkTarget>,
        linkers: EventQuery,
        weights: LinkWeights,
    ): Map<String, LinkScore> {
        val narrowed = weights.narrow(linkers)
        if ((narrowed.limit ?: 1) <= 0 || targets.isEmpty()) return emptyMap()
        val byKey = HashMap<String, MutableList<LinkTarget>>()
        targets.forEach { t -> t.keys.forEach { byKey.getOrPut(it) { ArrayList() }.add(t) } }
        // One recall per letter — the cross-letter OR the engine writes inline —
        // deduplicated by id so a document naming an `e` AND an `a` key is read once.
        val docs = HashMap<String, EventDoc>()
        for ((letter, entries) in byKey.keys.groupBy { it.substring(0, 1) }) {
            val values = entries.map { it.substring(2) }
            search(narrowed.copy(limit = null, tags = narrowed.tags + (letter to values))).forEach { docs[it.id] = it }
        }
        val people = HashMap<String, HashMap<String, HashMap<Int, Int>>>()
        val unattributed = HashMap<String, MutableList<Linker>>()
        // (hit, person, kind) -> key -> links: counted per KEY, as the engine's
        // grouping counts, then folded by MAX across a hit's keys — one like naming
        // an addressable by `e` and by `a` is one link, not two.
        val perKey = HashMap<Triple<String, String, Int>, HashMap<String, Int>>()
        for (doc in docs.values) {
            if (doc.kind == LinkWeights.ZAP_RECEIPT_KIND) {
                // Lowercased as the engine reads it off `tag_index`: an upper-case `P`
                // naming the hit's own author is still the author, and still excluded.
                val zapper =
                    doc.tags
                        .firstOrNull { it.size > 1 && it[0] == "P" }
                        ?.get(1)
                        ?.lowercase()
                for (t in doc.tagIndex().flatMap { byKey[it].orEmpty() }.distinctBy { it.id }) {
                    if (zapper == null) {
                        unattributed.getOrPut(t.id) { ArrayList() }.add(Linker(1.0, mapOf(doc.kind to 1)))
                    } else {
                        people.getOrPut(t.id) { HashMap() }.getOrPut(zapper) { HashMap() }.merge(doc.kind, 1, Int::plus)
                    }
                }
            } else {
                for (entry in doc.tagIndex()) {
                    for (t in byKey[entry].orEmpty()) perKey.getOrPut(Triple(t.id, doc.pubkey, doc.kind)) { HashMap() }.merge(entry, 1, Int::plus)
                }
            }
        }
        for ((at, byEntry) in perKey) {
            people.getOrPut(at.first) { HashMap() }.getOrPut(at.second) { HashMap() }.merge(at.third, byEntry.values.max(), Int::plus)
        }
        // No reputation data here: every person is fully trusted (see LinkScore).
        return targets
            .associate { t -> t.id to weights.score(t, people[t.id].orEmpty().mapValues { (_, byKind) -> Linker(1.0, byKind) }, unattributed[t.id].orEmpty()) }
            .filterValues { it.people > 0 }
    }

    /**
     * Every distinct author, STREAMED: complete like [countByAuthor]'s key set,
     * but paged through visit continuations instead of one engine response. The
     * guard-owner preload needs full-corpus completeness without that
     * single-response peak — a missed author is a false negative in the guard
     * filter. A decorator MUST delegate to its inner index.
     */
    suspend fun scanAuthors(query: EventQuery): Set<String> = countByAuthor(query).keys

    /**
     * THE STORED WINNER OF EACH PLAIN-REPLACEABLE ADDRESS `(kind, author)` among
     * [authors]: its (id, created_at), keyed by author, under NIP-01's rule —
     * highest `created_at`, ties to the LOWEST id ([EventDoc.NEWEST_FIRST],
     * the same comparator [putIfNewer] decides by). An author with nothing
     * stored is absent. RAW: no expiry filter and no lens, like [existingIds] —
     * it answers "what would an arriving version have to beat", which is a
     * question about the corpus, not about what anyone may read.
     *
     * The ENGINE answers it because the engine owns the winner rule: a caller
     * that reads the versions and picks one itself is a second copy of the
     * tiebreak, and vespa-relay's ingest had exactly that copy — a full-document
     * search with no limit, reduced client-side, unmetered (the stall that
     * forced a body timeout into this client came through it).
     *
     * PLAIN REPLACEABLES ONLY (0, 3, 10000-19999): an addressable's address
     * also carries its `d`, so "the newest version per author" names no address
     * there, and answering it would hand back one arbitrary address's winner as
     * if it were the author's. Refused rather than guessed.
     *
     * The default reads the versions and reduces them here — the in-memory
     * reference's answer. The real client answers with ONE attribute-only
     * grouping per chunk of authors and reads no document. A decorator MUST
     * delegate to its inner index.
     */
    suspend fun newestVersions(
        kind: Int,
        authors: List<String>,
    ): Map<String, DocRef> {
        requirePlainReplaceable(kind)
        // EventQuery reads an empty authors list as "every author": a question
        // about NOBODY must not be answered with the whole kind.
        if (authors.isEmpty()) return emptyMap()
        return search(EventQuery(kinds = listOf(kind), authors = authors))
            .groupBy { it.pubkey }
            .mapValues { (_, versions) -> versions.minWith(EventDoc.NEWEST_FIRST).let { DocRef(it.id, it.createdAt) } }
    }

    /**
     * [newestVersions] with each author's version COUNT, from ONE snapshot:
     * the stored winner of each plain-replaceable address among [authors] and
     * how many versions that address holds (1 normally; more where a sweep
     * failed — see the bulk path's drift repair). An author with nothing stored
     * is absent. RAW, PLAIN REPLACEABLES ONLY, for the reasons [newestVersions]
     * gives.
     *
     * One question where a caller used to ask two (a newest-version grouping
     * and a count-by-author grouping, side by side): two queries, two snapshots
     * a write could land between. The default reads the versions and reduces
     * them — the in-memory reference's answer; the real client answers with
     * one attribute-only grouping per chunk of authors. A decorator MUST
     * delegate to its inner index.
     */
    suspend fun versionCensus(
        kind: Int,
        authors: List<String>,
    ): Map<String, VersionCensus> {
        requirePlainReplaceable(kind)
        if (authors.isEmpty()) return emptyMap()
        return search(EventQuery(kinds = listOf(kind), authors = authors))
            .groupBy { it.pubkey }
            .mapValues { (_, versions) -> VersionCensus(versions.minWith(EventDoc.NEWEST_FIRST).let { DocRef(it.id, it.createdAt) }, versions.size) }
    }

    /**
     * Re-put [docs] only where each is STILL stored as that same event, and
     * return the ids written. A doc removed since the caller read it (a
     * supersession, a NIP-09 delete, a vanish, an expiry sweep) is dropped, not
     * brought back. Events are immutable, so "still stored" is "a document
     * holding this event id still exists".
     *
     * For a writer that read [docs] without holding off other writers (the
     * full-text reindex reads its page unlocked, #160): a plain [putAll] would
     * roll a replaced or erased event back in.
     *
     * The real client OVERRIDES this with one test-and-set put per doc
     * (`event.id == "<id>"`, never created), so the check and the write are
     * one engine operation. That holds against a writer in another process
     * too, which no lock in this one can order. This default reads, then
     * writes ([existingIds], then [putAll]), so it is atomic only where the
     * caller's lock orders every writer, as in the in-memory reference's
     * tests. A REACTING decorator (the trust projection) must forward to inner
     * and react to the ids written, not to [docs].
     */
    suspend fun putAllIfStored(docs: List<EventDoc>): Set<String> {
        if (docs.isEmpty()) return emptySet()
        val alive = existingIds(docs.map { it.id })
        val still = docs.filter { it.id in alive }
        if (still.isNotEmpty()) putAll(still)
        return still.mapTo(HashSet()) { it.id }
    }

    /**
     * Store [doc] IFF it wins its NIP-01 address (highest `created_at`, ties to
     * the LOWEST id): true when stored (older versions removed), false when a
     * same-or-newer version already holds the address. Non-replaceable docs
     * store unconditionally.
     *
     * The default reads-compares-supersedes; the real client OVERRIDES it
     * with an address-keyed conditional put (engine-atomic, no read) when
     * address-keyed. The read is the attribute-only [visitIds] — (id,
     * created_at, d) is all the decision needs, and a stored kind 3 is 50-500 KB
     * of tags a document read would fetch under the store's writer lock to
     * throw away. So the replaced versions reach [removeDocs] as STUBS: id,
     * author, kind, created_at and (addressable) the d tag, nothing else. A
     * REACTING decorator that needs the whole replaced documents — the trust
     * projection, for 30382/10040 — overrides this and supersedes against its
     * inner index itself.
     */
    suspend fun putIfNewer(doc: EventDoc): Boolean {
        val address =
            doc.addressOrNull() ?: run {
                put(doc)
                return true
            }
        val dTag = doc.dTagOrEmpty()
        val q =
            // Narrow by non-empty d so a prolific author's other addresses of
            // this kind don't push the target past the search page. The
            // addressOrNull filter below is the exact match either way, and it
            // normalizes missing == empty d.
            if (doc.kind.isAddressable() && dTag.isNotEmpty()) {
                EventQuery(kinds = listOf(doc.kind), authors = listOf(doc.pubkey), tags = mapOf("d" to listOf(dTag)))
            } else {
                EventQuery(kinds = listOf(doc.kind), authors = listOf(doc.pubkey))
            }
        val addressable = doc.kind.isAddressable()
        val versions = ArrayList<DocRef>()
        visitIds(q, withDTag = addressable) { page ->
            versions += page
            true
        }
        // The exact address match: a d-keyed recall also finds a doc that
        // carries this d in a LATER d tag, and the broad one every d. The
        // walk's d is the FIRST d tag's value, which is what the address uses
        // (missing == empty).
        val existing = if (addressable) versions.filter { it.dTag.orEmpty() == dTag } else versions
        // The NIP-01 winner is the MINIMUM of the serving order (newest first,
        // ties to the lowest id) — see [DocRef.NEWEST_FIRST].
        val incumbent = existing.minWithOrNull(DocRef.NEWEST_FIRST)
        // Incumbent wins or is identical -> reject the incoming (stale) version.
        if (incumbent != null && DocRef.NEWEST_FIRST.compare(DocRef(doc.id, doc.createdAt), incumbent) >= 0) return false
        // The winner FIRST, then the sweep: a put that fails after the remove
        // landed would leave the address holding NEITHER version, permanently
        // (nobody re-offers the old one). This order's failure leaves an extra
        // stale version instead, which the next write to the address removes
        // (every version older than the winner is in [existing]), and which a
        // read may serve beside the winner meanwhile — no read collapses an
        // address to its newest version. [existing] never holds [doc]'s own id:
        // a stored copy of it is the incumbent, refused above.
        put(doc)
        // The doomed docs are in hand: removeDocs skips the get-per-id a
        // decorator's remove(id) pays to learn what it is removing (the trust
        // projection reads the doc to know what the removal invalidates), and
        // pipelines the removes of a drift-repair address with N stale versions.
        // NOT on an address-keyed index (an engine that falls back here for a
        // doc its conditional put cannot express): the put above replaced the
        // address's one document in place, and removing a version by address
        // would remove the winner ([supersedesViaPut]).
        // Retried in place ([retryingSweep]): a sweep that fails leaves a stale
        // version that a re-offer of the winner, now a duplicate, never revisits.
        if (existing.isNotEmpty() && !supersedesViaPut) retryingSweep { removeDocs(existing.map { doc.versionStub(it) }) }
        return true
    }

    /**
     * [putIfNewer] for many docs AT DISTINCT ADDRESSES, in no order: the ids stored. A caller
     * holding several versions of one address sends them in separate calls. The real client,
     * address-keyed, sends them as batches of conditional puts; this default is a call each.
     */
    suspend fun putAllIfNewer(docs: List<EventDoc>): Set<String> = docs.mapBounded(PUT_FANOUT) { doc -> doc.id.takeIf { putIfNewer(doc) } }.filterNotNullTo(HashSet())
}

/**
 * [EventIndex.newestVersions]' precondition, shared by every implementation so
 * the in-memory reference and the engine refuse the same kinds with the same words.
 */
fun requirePlainReplaceable(kind: Int) =
    require(kind.isReplaceable()) {
        "newestVersions($kind): only plain replaceable kinds (0, 3, 10000-19999) have one address per author" +
            if (kind.isAddressable()) "; an addressable's address also carries its d tag" else ""
    }

/** One plain-replaceable address's census ([EventIndex.versionCensus]): its NIP-01 winner, and how many versions it holds. */
data class VersionCensus(
    val newest: DocRef,
    val versions: Int,
)

/** One page of [EventIndex.visitDocsPage]: the docs plus the continuation for the next call (null = the walk is complete). */
data class DocsPage(
    val docs: List<EventDoc>,
    val continuation: String?,
)

/** The (id, created_at[, d tag]) projection [EventIndex.visitIds] streams — all a sync diff or projection walk needs. */
data class DocRef(
    val id: String,
    val createdAt: Long,
    val dTag: String? = null,
) {
    companion object {
        /** NIP-01's serving order, newest first and ties to the LOWEST id — [EventDoc.NEWEST_FIRST] on the projection. */
        val NEWEST_FIRST: Comparator<DocRef> =
            // Primitive compares: a selector comparator boxes a Long per side per compare.
            Comparator { a, b ->
                val byTime = b.createdAt.compareTo(a.createdAt)
                if (byTime != 0) byTime else a.id.compareTo(b.id)
            }
    }
}

/**
 * The most documents one [EventIndex.visitHeaders] request reads. A count bounds memory only as
 * far as documents are small, which is why these reads leave the body out: an ordinary card is
 * ~520 bytes, a page of them ~1 MB, and a body may be megabytes.
 */
const val HEADER_PAGE = 2_000

/** What [EventIndex.visitHeaders] cannot walk, refused rather than answered in part. */
internal fun requireHeaderWalk(query: EventQuery) =
    require(query.limit == null && !query.sampled && query.ranking == null && query.search == null && query.phrases.isEmpty()) {
        "visitHeaders reads a whole, unranked match set: no limit, sample, ranking or terms"
    }

/**
 * A read that must see everything, made in pages, whose match set changed between them: refused,
 * since what was read is no one state of the store. Asking again is the remedy.
 */
class MatchSetMoved(
    message: String,
) : IllegalArgumentException(message)

/** [this] as [EventIndex.visitHeaders] answers it: no body, no signature. Never stored or served as an event. */
fun EventDoc.header(): EventDoc =
    if (content.isEmpty() && sig.isEmpty()) {
        this
    } else {
        EventDoc(id = id, pubkey = pubkey, createdAt = createdAt, kind = kind, tags = tags, content = "", sig = "", owner = owner)
    }

/**
 * [this] as [EventIndex.stubs] answers it: what a deletion matches on and a removal reads
 * (id, pubkey, kind, created_at, owner) and, when [withDTag] (an index whose docid is the
 * address) and the kind is addressable, the `d` tag the docid is built from. Nothing else, so it
 * is never stored, served or reacted to as an event.
 */
fun EventDoc.removalStub(withDTag: Boolean): EventDoc =
    EventDoc(
        id = id,
        pubkey = pubkey,
        createdAt = createdAt,
        kind = kind,
        tags = if (withDTag && kind.isAddressable()) listOf(listOf("d", dTagOrEmpty())) else emptyList(),
        content = "",
        sig = "",
        owner = owner,
    )

/**
 * Another stored version of [this]'s address, as a STUB built from its
 * [ref]: id and created_at from the walk, author and kind from [this] (an
 * address fixes both), the d tag for an addressable kind — and no other tag,
 * no content, no signature. Enough for a remove, which is all it is for
 * ([EventIndex.putIfNewer]); never stored, served or reacted to as an event.
 */
fun EventDoc.versionStub(ref: DocRef): EventDoc =
    EventDoc(
        id = ref.id,
        pubkey = pubkey,
        createdAt = ref.createdAt,
        kind = kind,
        tags = if (kind.isAddressable()) listOf(listOf("d", ref.dTag.orEmpty())) else emptyList(),
        content = "",
        sig = "",
        owner = pubkey,
    )

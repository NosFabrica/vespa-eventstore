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
package com.nosfabrica.vespa.eventstore.trust

import com.nosfabrica.vespa.eventstore.engine.DocRef
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.MatchSetMoved
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.async.QUERY_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.forEachBounded
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationCells
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.nosfabrica.vespa.eventstore.runtime.StoreKnobs
import com.nosfabrica.vespa.eventstore.runtime.WriteLocks
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.subjectPubKey
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.launch

/**
 * HOW the reputation parents are written — the cell path every card takes
 * ([applyCards]), the walk that brings a newly named service's stored cards
 * in ([projectServices]), and the exact derive [TrustReconciler]'s repairs and
 * the crash marker fall back on. Owns the named-service map ([ProviderMap]).
 *
 * The REPAIR path, not the hot path: a derive rebuilds the SUBJECT's whole
 * [ReputationDoc] from the stored 30382s about them, and the write path only
 * asks for one when it cannot apply a change as a cell (a crash marker, a
 * reconcile, a removal by id it cannot resolve). Cells are keyed by the
 * SIGNING SERVICE: the newest card by each mapped service about the subject
 * holds that service's cell, both tags, and is the ONLY version read — a stale
 * one left beside it contributes nothing. A version missing a tag contributes
 * nothing to that dimension (retraction); already-expired cards (NIP-40)
 * contribute nothing — the derive queries carry the same expiry cutoff every
 * read path applies. Idempotent and self-healing; when no cells are left the
 * parent doc is removed.
 */
internal class TrustRecompute(
    private val inner: EventIndex,
    private val reputations: ReputationIndex,
    private val nowSecs: () -> Long = { System.currentTimeMillis() / 1000 },
) {
    /** The named services and every observer's lens, cached across a pass; see [ProviderMap]. */
    private val providers = ProviderMap(inner, nowSecs)

    /** The current attribution maps, rebuilding them once per pass (see [ProviderMap.get]). */
    suspend fun providerMap(): TrustProviders = providers.get()

    /** The live gate's maps without building: null before any pass and after a 10040 write (see [ProviderMap.livePeek]). */
    fun liveProviderMap(): TrustProviders? = providers.livePeek()

    /** The live gate's maps, sharing one rebuild among every waiting caller (see [ProviderMap.live]). */
    suspend fun liveProviderMapBuilt(): TrustProviders = providers.live()

    /**
     * The read-time gate off the same cached pass — who a reader has asked to
     * compute what. See [Delegations]; the write side's projection is above.
     */
    suspend fun delegations(): Delegations = providers.delegations()

    /** Every signer a stored 10040 delegates kind 30382 to, any metric — see [ProviderMap.cardSigners]. */
    suspend fun cardSigners(): Set<String> = providers.cardSigners()

    /** [providerMap] for a read served partial: survives a degraded cluster with a cold cache (see [ProviderMap.servingTrust]). */
    suspend fun servingProviderMap(): TrustProviders = providers.servingTrust()

    /** [delegations] for a read served partial, off the same pass as [servingProviderMap]. */
    suspend fun servingDelegations(): Delegations = providers.servingDelegations()

    /**
     * Drop the cached attribution map after ANY 10040 write or removal — the
     * write paths do it inline (even with the walk deferred); [ProjectionLedger.drain]
     * repeats it for backlog inherited from a crashed process that may have died first.
     */
    fun invalidateProviders() = providers.invalidate()

    /** Rebuild the provider pass now, keeping the old one on failure — see [ProviderMap.refresh]. */
    suspend fun refreshProviders() = providers.refresh()

    /** Seconds since the cached provider pass was issued; null while none is cached. */
    fun providerAgeSecs(): Long? = providers.ageSecs()

    /** A local 10040 write STORED and queued a walk of [services] — see [ProviderMap.walkQueued]. */
    fun walkQueued(services: Set<String>) = providers.walkQueued(services)

    /** Signers whose cards were skipped here and that the cached pass now names — see [ProviderMap.takeSkippedNowNamed]. */
    fun takeSkippedNowNamed(): Set<String> = providers.takeSkippedNowNamed()

    /** Whether there are any; a peek, so a quiet refresh never takes a lock. */
    fun hasSkippedNowNamed(): Boolean = providers.hasSkippedNowNamed()

    /** [takeSkippedNowNamed]'s result back, when its walk was never queued. */
    fun giveBackSkipped(signers: Collection<String>) = providers.giveBack(signers)

    /** Skips not remembered because the set was full — see [ProviderMap.skippedDropped]. */
    fun skippedDropped(): Long = providers.skippedDropped

    /**
     * [recomputeBatch] under a gate, taken PER SLICE rather than once for the
     * whole batch.
     *
     * The batch sizes upstream ([RECOMPUTE_BATCH], [TrustReconciler.ORPHAN_BATCH],
     * both 20,000) were chosen to bound MEMORY, and every caller wrapped the
     * whole of one in `gate.holding { }` — so the store's single write mutex
     * was held for as long as 20,000 subjects took to
     * derive. Measured on staging 2026-09-04, one such call:
     *
     *     lockHeldBy  lock.gate.hold  656s and counting
     *                 "derive 20000 subject(s) in 400 chunk(s), fanout 4"
     *     proj.fetch.derive  ms=769980  calls=1
     *     lock.ingest.hold   ms=560          (ingest's own work: 0.56s)
     *     lock.ingest.wait   ms=2276280      (ingest queueing: 38 minutes)
     *
     * The derivation is per subject and each slice writes only what it
     * derived, so slicing changes no result — it only decides how long anyone
     * else waits. Ingest, the monitor's verdicts and the sweeps all queue on
     * this mutex, so the hold is the whole store's fairness knob.
     *
     * The reads are NOT hoisted out of the gate instead, deliberately: a
     * derive that read before a live insert and wrote after it would clobber
     * that insert's own recompute, with the backlog marker already cleared —
     * permanent drift, which is exactly what the gate exists to prevent.
     * Slicing keeps every subject's derive and write atomic against writers.
     */
    suspend fun recomputeBatchGated(
        subjects: List<String>,
        removeEmpties: Boolean,
        gate: WriteGate,
    ) {
        subjects.chunked(GATE_SLICE).forEach { slice ->
            // The provider map is read INSIDE the gate, per slice — cached, so
            // free when unchanged. Read once outside as an argument (as this
            // was), a 10040 committed mid-batch left every remaining slice
            // deriving under the pre-write map.
            gate.holding { recomputeBatch(slice, providers.get(), removeEmpties) }
        }
    }

    /**
     * The batched recompute behind every [ProjectionLedger] drain and the walks:
     * chunked, concurrency-bounded fetches (unbounded fan-out measurably times
     * the engine out), local derivation, one pipelined [ReputationIndex.putAll].
     */
    suspend fun recomputeBatch(
        subjects: List<String>,
        serviceProviders: TrustProviders,
        removeEmpties: Boolean,
    ) {
        refuseUnservedPass(subjects, serviceProviders)
        val derived = deriveBatch(subjects, serviceProviders)
        IngestStats.timed("proj.write") {
            reputations.putAll(derived.values.toList())
            if (removeEmpties) {
                // Pipelined like the puts above: this used to be one feed round
                // trip per subject at QUERY_FANOUT, under the gate — an orphan
                // sweep that emptied 17k parents held it for ~17k/4 of them.
                val gone = subjects.filter { it !in derived }
                if (gone.isNotEmpty()) reputations.removeAll(gone)
            }
        }
    }

    /**
     * [recomputeBatch]'s write half with `removeEmpties`, for a caller that
     * already holds [derived] — [deriveBatch]'s answer for [subjects], read
     * under the same gate hold — so the subjects are not derived twice.
     */
    suspend fun writeDerived(
        subjects: List<String>,
        derived: Map<String, ReputationDoc>,
        serviceProviders: TrustProviders,
    ) {
        refuseUnservedPass(subjects, serviceProviders)
        IngestStats.timed("proj.write") {
            val present = subjects.mapNotNull { derived[it] }
            if (present.isNotEmpty()) reputations.putAll(present)
            val gone = subjects.filter { it !in derived }
            if (gone.isNotEmpty()) reputations.removeAll(gone)
        }
    }

    /**
     * NEVER WRITE A DERIVATION MADE AGAINST AN UNSERVED PROVIDER PASS.
     *
     * [ProviderMap] answers an empty 10040 read with an empty pass and does not
     * cache it, because "no 10040s" and "the engine has not finished serving
     * them" read the same — observed live, 271 stored lists read as none. A
     * derive against that pass keeps no card, so every subject derives empty,
     * and [recomputeBatch] with `removeEmpties` then DELETES each document: the
     * subject loses every provider's cell and gets back only those of cards
     * written after. That is the 2026-11-02 drift on search.brainstorm.world
     * (dd664d5e: 422 of 698 named providers' cells gone, every one older than
     * 07:40 UTC that day), and the restart path makes it likely — the ledger
     * drain invalidates the pass on crash leftovers and re-derives exactly the
     * subjects a dying process left marked, on the coldest engine it will see.
     *
     * The reconcile, the orphan sweep and the keying migration already refuse
     * an empty pass; the drain, the walks and verify's repair did not. The
     * evidence that the pass is wrong is the store itself: a stored document
     * with cells says some list named its provider. A store that genuinely has
     * no lists holds no scored document, so it passes untouched.
     */
    private suspend fun refuseUnservedPass(
        subjects: List<String>,
        serviceProviders: TrustProviders,
    ) {
        if (!serviceProviders.isEmpty() || subjects.isEmpty()) return
        val scored = subjects.mapBounded(QUERY_FANOUT) { reputations.get(it) }.count { it != null && !it.isEmpty() }
        if (scored > 0) {
            throw ProviderPassUnserved(
                "the provider pass read no kind 10040, yet $scored of ${subjects.size} subject(s) hold scored documents; " +
                    "refusing to re-derive them against it (each would be deleted) until the engine serves its lists",
            )
        }
    }

    /**
     * The read side of [recomputeBatch]: what each subject's parent doc SHOULD
     * be — no writes; empty derivations are absent from the result. Also what
     * [TrustReconciler]'s verify audits against.
     */
    suspend fun deriveBatch(
        subjects: List<String>,
        serviceProviders: TrustProviders,
    ): Map<String, ReputationDoc> {
        // BOUNDED BY CARDS, NOT SUBJECTS (#257). A chunk names a bounded number of
        // subjects and nothing bounds what is stored about them: two chunks of 50
        // on staging matched 36,870 and 35,247 cards, and read whole, full
        // documents and four at a time, they filled the query container's heap and
        // killed it on every retry. So each chunk's cards arrive in pages
        // ([EventIndex.visitHeaders]: no body, no signature) and are folded as they
        // land ([CardFold]), which keeps one small entry per named service and
        // subject: in flight are QUERY_FANOUT pages, whatever a subject's density.
        // The derived docs do accumulate — they are small, and one pipelined write
        // per batch beats one per chunk.
        val derived = LinkedHashMap<String, ReputationDoc>(subjects.size * 2)
        // With nothing named, [CardFold] keeps no card: skip the fetch. The fetch
        // itself never carries the named set — services are per user, so it
        // grows with the user base toward millions of keys, and the per-card
        // `maps` lookup in [CardFold] is the filter that scales. Measured on
        // search.brainstorm.world 2026-11-03: a dense subject's 1,174 cards
        // held 604 from named services, so about half of a fetch is discarded.
        if (serviceProviders.isEmpty() || subjects.isEmpty()) return derived
        val cutoff = nowSecs()
        // SPLIT from the old shared `proj.fetch` (2026-09-04): this and
        // TrustProjection's writes both booked to that one name, so a
        // gate held for 24 minutes could not be attributed to either. The
        // annotation names the shape of THIS call — the chunk count is the
        // loop, the subject count is the work. The counts are for the live
        // hold; a waiter's split books it as `derive`, a closed key.
        IngestStats.annotateHold("derive ${subjects.size} subject(s) in ${(subjects.size + FETCH_CHUNK - 1) / FETCH_CHUNK} chunk(s), fanout $QUERY_FANOUT", WriteLocks.TRUST_GATE, shape = "derive")
        IngestStats.timed("proj.fetch.derive") {
            subjects.chunked(FETCH_CHUNK).forEachBounded(
                QUERY_FANOUT,
                // A partial score set derives a WRONG parent card, so the walk sees
                // every card or refuses (`complete`): the engine still opening
                // buckets after a restart, or a set that moved between two pages.
                // The batch then aborts with its backlog marker intact, and nothing
                // is written or removed from a fetch that missed cards. That is the
                // write-side counterpart of the read path's rounded-100 carve-out,
                // and the failure that removed 17k parents on staging (2026-09-04).
                produce = { chunk -> foldCards(chunk, cutoff, serviceProviders) },
            ) { folded ->
                // Serialized by forEachBounded, so this plain map needs no lock.
                derived += folded
            }
        }
        return derived
    }

    /**
     * The parent docs of [chunk]'s subjects, from every card stored about them; one that derives
     * empty is absent. A set that moved between two pages ([MatchSetMoved]) is folded again from
     * nothing: under the trust gate no card can move, but [TrustReconciler]'s screen derives
     * without it, and a live card about one of 50 dense subjects must not end its audit.
     */
    private suspend fun foldCards(
        chunk: List<String>,
        cutoff: Long,
        serviceProviders: TrustProviders,
    ): Map<String, ReputationDoc> {
        val query = EventQuery(kinds = listOf(UserAssertionEvent.KIND), tags = mapOf("d" to chunk), notExpiredAt = cutoff, complete = true)
        var attempt = 1
        while (true) {
            val folds = chunk.associateWithTo(LinkedHashMap(chunk.size * 2)) { CardFold(it) }
            try {
                inner.visitHeaders(query) { page ->
                    for (card in page) subjectOf(card)?.let(folds::get)?.add(card, serviceProviders)
                }
            } catch (moved: MatchSetMoved) {
                if (attempt++ == FOLD_ATTEMPTS) throw moved
                continue
            }
            return folds.mapValues { it.value.toDoc() }.filterValues { !it.isEmpty() }
        }
    }

    /**
     * Visit every score doc matching [query] and re-derive the subjects in
     * bounded batches, STREAMING: the buffer flushes every [RECOMPUTE_BATCH]
     * distinct subjects, else a full rebuild would hold millions of subject
     * strings (an OOM on the exact "scale-safe" path). A subject spanning a
     * batch boundary is re-derived twice — idempotent, cheaper than an
     * unbounded dedup set. The enumeration carries NO expiry cutoff: an expired
     * card's subject must still re-derive so its stale cells DROP (the derive
     * fetch applies the cutoff).
     *
     * [gate] wraps each mutating flush — identity on the write path (already
     * under the writer lock); [TrustReconciler] passes the real lock so a long
     * walk mutates in short bursts instead of racing live inserts. The provider
     * map is re-read INSIDE the gate each flush (cached, free when unchanged):
     * a 10040 committed mid-walk must not be overwritten by derivations from a
     * walk-start snapshot of the map.
     */
    suspend fun recomputeWalk(
        query: EventQuery,
        onSubjects: ((Int) -> Unit)? = null,
        gate: WriteGate = WriteGate.DIRECT,
    ) {
        val buffer = LinkedHashSet<String>()
        var derived = 0

        suspend fun flush() {
            if (buffer.isNotEmpty()) {
                recomputeBatchGated(buffer.toList(), removeEmpties = true, gate = gate)
                derived += buffer.size
                buffer.clear()
                // Reported after the batch is written, not per page — the page
                // would run ahead of the work.
                onSubjects?.invoke(derived)
            }
        }
        inner.visitIds(query, withDTag = true) { page ->
            page.forEach { ref -> ref.dTag?.takeIf(UserAssertionEvent::isSubjectPubKey)?.let(buffer::add) }
            if (buffer.size >= RECOMPUTE_BATCH) flush()
            true // walk the whole corpus
        }
        flush()
    }

    /**
     * THE HOT PATH: [cards] applied as tensor-cell writes, ONE update per card
     * and no read of any other card. A card's cell is keyed by its signing
     * service, and the store holds one version per (service, subject)
     * address, so the newest version IS the cell: `add` overwrites the key, a
     * tag the version lost is a `remove` in the same atomic update. Folded
     * oldest-first so that a same-address pair inside one batch lands the
     * newest, as a derive would. Only services some 10040 names are written
     * (the reputation type is global and memory-resident); a card by anyone
     * else is dead storage until a list names them, when the drain's service
     * walk ([projectServices]) applies it through this same path.
     *
     * Returns the subjects whose card could NOT be applied — a card that
     * fails to reconstruct — which the caller declares as derive work.
     */
    suspend fun applyCards(
        cards: List<EventDoc>,
        serviceProviders: TrustProviders,
        /** Where the cells go instead of the engine, when they are written behind the commit ([CellsBehind]). */
        into: CommitCells? = null,
    ): Set<String> {
        val updates = ArrayList<ReputationCells>(cards.size)
        val unapplied = LinkedHashSet<String>()
        var unmapped: HashSet<String>? = null
        for (doc in cards.sortedWith(DERIVE_ORDER)) {
            val subject = subjectOf(doc) ?: continue
            if (!serviceProviders.maps(doc.pubkey)) {
                // Remembered, not just dropped: if another process's 10040
                // names this signer later, these cards are owed a walk here.
                (unmapped ?: HashSet<String>().also { unmapped = it }) += doc.pubkey
                continue
            }
            val card = doc.toEvent() as? UserAssertionEvent
            if (card == null) {
                unapplied += subject
                continue
            }
            val influence = card.boundedRank()
            val followers = card.followerCount()?.toDouble()
            updates += ReputationCells(subject, ServiceKey(doc.pubkey), influence, followers, dropInfluence = influence == null, dropFollowers = followers == null)
        }
        unmapped?.let(providers::noteSkipped)
        if (updates.isEmpty()) return unapplied
        if (into != null) {
            into.update(updates)
            return unapplied
        }
        val held = currentCoroutineContext()[WriteLocks.HeldTrustLane]?.lock ?: WriteLocks.TRUST_GATE
        IngestStats.annotateHold("cell update over ${updates.size} card(s)", held, shape = "cell update")
        IngestStats.timed("proj.write") { reputations.updateCells(updates) }
        return unapplied
    }

    /**
     * A NEWLY NAMED service's stored cards become cells: its ids stream off
     * the search index ([EventIndex.visitIds] — cursor-paged, so a service
     * that bulk-published thousands of cards on one second costs one window
     * query, and never a document-API scan of the whole corpus, which is
     * O(corpus) per service), and each page's documents are fetched BY ID and
     * applied through [applyCards] inside one [gate] hold. By id, inside the
     * gate: a card superseded between the id listing and the fetch is simply
     * gone (its winner's own write applied the cell), so no page can land an
     * older cell after a newer one. The one O(cards) operation left in the
     * projection, and it runs once per service, the first time any 10040
     * names it — never on a re-signed or re-pointed list.
     */
    suspend fun projectServices(
        services: Collection<String>,
        onCards: ((Int) -> Unit)? = null,
        gate: WriteGate = WriteGate.DIRECT,
    ) {
        for (service in services) {
            var applied = 0
            // THE DENOMINATOR FOR THE LONGEST OPERATION IN THE STORE. One
            // service's walk is O(its cards) — 279,594 for the largest here —
            // and until now it reported no fraction at all: a page could say
            // "walking this service" and nothing about how far through.
            //
            // Reported from INSIDE the walk rather than through [onCards],
            // because a hook only reports when a caller remembers to pass one
            // and [ProjectionLedger.drain] did not. That is the same mistake
            // this store has now made three times, and the fix is the same
            // each time: the operation reports itself.
            //
            // One count query per service, against a walk that fetches every
            // card it names.
            val total = runCatching { inner.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service))) }.getOrDefault(0)
            TrustProgress.begin(WALK, "walking ${service.take(12)}'s cards into cells", total.toLong())
            // BUFFERED ACROSS PAGES, not chunked within one. A page is whatever
            // the visit happened to deliver, and on the document-API path that
            // is ONE BUCKET's matches — with a selection as narrow as a single
            // author, routinely a single card. Chunking inside the page can
            // only split what already arrived; it cannot gather. So the walk
            // was taking the gate, issuing a by-id fetch and writing a cell
            // ONCE PER CARD: measured at 29,300 `proj.write` calls for 29,300
            // cards, 28ms each.
            // 14 cards/s against the 105/s the same walk reaches when the
            // cells are already right and the writes are skipped.
            //
            // Buffering to PROJECT_PAGE turns 250 round trips into one. It
            // changes nothing about WHICH cells are written: a cell is keyed by
            // (subject, service) and the newest card at an address wins, so the
            // batch a card lands in is not observable. It also holds the gate
            // LESS, not more — one hold per 250 cards instead of 250 holds.
            // THE VISIT MUST NOT WAIT ON THE GATE. The id listing is a live
            // HTTP stream, and its read timeout is a GAP timeout: 120s with no
            // bytes and the server drops it. Writing inside the visit's own
            // callback made every gate wait a gap in that stream — and this
            // deployment's `lock.gate.wait` runs into the hundreds of seconds
            // against live feed traffic. Measured: a walk died at 98,000 of
            // 116,352 cards with `SocketTimeoutException` thrown from
            // `Http2Stream$FramingSource.read`, i.e. from the visit body,
            // never from the write.
            //
            // So the reader and the writer are separate coroutines with a
            // queue between them. The reader streams ids and hands off; the
            // writer takes the gate. A gate wait stalls the WRITER, which is
            // not holding a socket open, and the stream keeps being read.
            //
            // THE QUEUE IS UNBOUNDED, and a bounded one is why the first cut of
            // this did not work. At 64 batches the reader ran ahead, filled the
            // queue, and blocked on `send` — holding the socket idle again, so
            // a SINGLE gate acquisition over 120s still killed the stream. The
            // bound delayed the coupling instead of removing it, and staging
            // went on timing out: services cycling, each restarting from zero,
            // none finishing.
            //
            // Unbounded is affordable because the walk already knows what it is
            // buying: `total` is a count of this service's cards, and an id is
            // ~104 bytes. The largest service seen here is 279,594 cards, so
            // ~29 MB held transiently, for one service at a time. That is the
            // price of a listing that cannot be starved by a contended lock.
            //
            // NOT for the parallelism, which is worth little: measured on the
            // walk above, `proj.fetch.page` and `proj.write` together account
            // for ~80s of its 872s. The reads and writes are not the wall
            // clock — the waiting is. Overlapping them is a side effect; the
            // point is that the visit no longer pays for the gate.
            //
            // Ordering is untouched. Cells are still written by id INSIDE the
            // gate, so a card superseded between listing and fetch is still
            // simply gone, and one writer means batches still land in order.
            coroutineScope {
                val batches = Channel<List<String>>(Channel.UNLIMITED)
                val writer =
                    launch {
                        for (ids in batches) {
                            gate.holding {
                                IngestStats.annotateHold("project service ${service.take(8)}: ${ids.size} card(s)", WriteLocks.TRUST_GATE, shape = "project service")
                                // NOT `complete`: a card superseded between the id
                                // listing and this fetch is SIMPLY GONE, by design.
                                // Asking the engine to see everything on a read
                                // whose contract expects documents to be missing is
                                // a contradiction, and it is the one that stopped
                                // this walk for a day (`requireEverything` refuses
                                // `full: false`, which a node a hair short of its
                                // target reports at a rounded 100%).
                                //
                                // Missing ids cost nothing: applyCards writes a
                                // cell per card it HAS, the absent one's winner
                                // already wrote its own, and the next round re-lists.
                                val docs = IngestStats.timed("proj.fetch.page") { inner.search(EventQuery(ids = ids, kinds = listOf(UserAssertionEvent.KIND), headersOnly = true)) }
                                applyCards(docs, providers.get())
                                applied += docs.size
                            }
                            TrustProgress.advance(WALK, applied.toLong(), total.toLong())
                            onCards?.invoke(applied)
                        }
                    }

                val pending = ArrayList<String>(PROJECT_PAGE)
                // ONE VERSION PER ADDRESS, the newest listed so far. The store
                // keeps one version per (service, subject), except where a sweep
                // failed and left a stale one beside it (OwedSweeps) — and the
                // writer applies batches IN LISTING ORDER, which for the cursor
                // walk is newest first. So a stale version listed in a later
                // batch than its winner landed its cell AFTER the winner's:
                // [applyCards] orders a pair oldest-first only inside one batch.
                // A version older than one already listed is skipped; a newer
                // one listed later (the walk's order is the engine's) is queued
                // and, landing later, wins. One entry per subject of this
                // service, held for its walk only, beside the ids queued anyway.
                val listed = HashMap<String, DocRef>()
                try {
                    // Timed so the split this fix was reasoned from stays visible:
                    // if the listing turns out to be the wall clock after all, this
                    // is the number that says so.
                    IngestStats.timed("proj.visit.ids") {
                        inner.visitIds(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service)), withDTag = true) { page ->
                            for (ref in page) {
                                val d = ref.dTag.orEmpty()
                                val prior = listed[d]
                                if (prior != null && DocRef.NEWEST_FIRST.compare(ref, prior) >= 0) continue
                                listed[d] = ref
                                pending += ref.id
                            }
                            while (pending.size >= PROJECT_PAGE) {
                                batches.send(pending.take(PROJECT_PAGE))
                                pending.subList(0, PROJECT_PAGE).clear()
                            }
                            true
                        }
                    }
                    // The remainder: a service whose card count is not a multiple
                    // of the page would otherwise leave its last cards unapplied
                    // while the round retired it as though they had landed.
                    if (pending.isNotEmpty()) batches.send(pending.toList())
                } finally {
                    // ALWAYS, including when the listing throws — otherwise the
                    // writer suspends forever on a queue nobody will close.
                    //
                    // On a throw the scope then cancels the writer, so queued
                    // batches may go unwritten. That is fine and is the whole
                    // retry contract: cells already written KEEP (each is
                    // complete on its own), the service is not retired, and the
                    // next drain re-lists it. Nothing half-applied is left behind
                    // because a cell is never half-written.
                    batches.close()
                }
                writer.join()
            }
            TrustProgress.finish(WALK)
        }
    }

    /**
     * [subject]'s parent doc, folded from its cards in WHATEVER order they arrive — pure
     * derivation, no I/O, and only the scores of the winners are held, never a card.
     *
     * ONE VERSION PER SERVICE: the address's winner, never a fold of every version. The cards
     * are one subject's, so a signer IS an address (30382, service, subject), and the store
     * holds one version per address except beside a supersession sweep that has not run or has
     * failed (the winner is written first, so a failure leaves a stale version rather than
     * none). Folding every version let an older one's tag survive a newer one that dropped it:
     * a retracted rank came back on every verify repair, crash-marker drain and rebuild, while
     * [applyCards] had faithfully removed it. The winner is the first in [DocRef.NEWEST_FIRST]
     * (newest created_at, then lowest id): the store's replaceable-winner rule, and
     * deterministic (an engine-order pick let rebuilds change served scores with no event
     * changing).
     */
    private class CardFold(
        private val subject: String,
    ) {
        /** One service's winning card so far: the address's order, and what it scores. */
        private class Winner(
            val ref: DocRef,
            val rank: Int?,
            val followers: Double?,
        )

        private val winners = LinkedHashMap<String, Winner>()

        fun add(
            doc: EventDoc,
            serviceProviders: TrustProviders,
        ) {
            // Only services some stored 10040 names are projected (memory: the
            // reputation type is global); a signer per address, so filtering
            // before the pick changes no winner.
            if (!serviceProviders.maps(doc.pubkey)) return
            val ref = DocRef(doc.id, doc.createdAt)
            val prior = winners[doc.pubkey]
            if (prior != null && DocRef.NEWEST_FIRST.compare(ref, prior.ref) >= 0) return
            // Direct by-kind reconstruction — no JSON round trip. A winner that
            // does not reconstruct contributes nothing, and still wins: an older
            // version is not the address's record either.
            val card = doc.toEvent() as? UserAssertionEvent
            winners[doc.pubkey] = Winner(ref, card?.boundedRank(), card?.followerCount()?.toDouble())
        }

        fun toDoc(): ReputationDoc {
            // Keyed by the SIGNING SERVICE, both tags whatever dimension the
            // service was named for — a query reads the dimension it resolved
            // the observer's lens to. A tag the winner lacks contributes
            // nothing (retraction), as in [applyCards].
            val influence = LinkedHashMap<ServiceKey, Int>()
            val followers = LinkedHashMap<ServiceKey, Double>()
            for ((service, winner) in winners) {
                winner.rank?.let { influence[ServiceKey(service)] = it }
                winner.followers?.let { followers[ServiceKey(service)] = it }
            }
            return ReputationDoc(subject, influence, followers)
        }
    }

    internal companion object {
        // Subjects per batched score-fetch. It bounds the query's own size and
        // how much one refusal costs, NOT the answer: a subject's cards grow with
        // the services scoring it (~50 when this was picked, ~720 on average over
        // two chunks on staging, 2026-12-28), and the fetch pages whatever they come to.
        const val FETCH_CHUNK = 50

        /** How many times a chunk is folded before a card set that keeps moving under it ends the derive. */
        const val FOLD_ATTEMPTS = 3

        // Subjects per recompute round in a full walk (memory-bounded batches).
        const val RECOMPUTE_BATCH = 20_000

        /**
         * Cards per gate hold in a service walk — one by-id fetch, applied as
         * pipelined cell updates. The walk's total time barely moves with the
         * page (the updates pipeline either way); what the page decides is how
         * long a live trust write waits: measured at 1000 on a loaded single
         * node, a card insert during a 234k-card walk waited 762 ms median,
         * 1.1 s max — one page hold. `VESPA_TRUST_WALK_PAGE` overrides, or
         * `EngineTuning.trustWalkPage` (process-wide, [StoreKnobs]).
         */
        val PROJECT_PAGE: Int get() = StoreKnobs.trustWalkPage.value

        /**
         * Subjects per WRITE-GATE hold, which is a different question from
         * every batch size above it: those bound memory, this bounds how long
         * every other writer in the store waits. One [FETCH_CHUNK] of 50 took
         * ~1.9s on staging, so 500 is ~19s of hold against the ~13 minutes a
         * whole 20,000-subject batch took. Overridable per deployment
         * (`VESPA_TRUST_GATE_SLICE`, or `EngineTuning.trustGateSlice`).
         *
         * Lower is fairer and costs only the mutex round trip (microseconds
         * against seconds of work); higher approaches the old behaviour.
         */
        val GATE_SLICE: Int get() = StoreKnobs.trustGateSlice.value

        /** Registry key for the per-service card walk — the store's longest single operation. */
        const val WALK = "trust-service-walk"

        /**
         * The serving order REVERSED — oldest first, ties iterated highest-id
         * first — so the last (winning) write per cell is exactly
         * [EventDoc.NEWEST_FIRST]'s first element: (newest, lowest id).
         */
        val DERIVE_ORDER: Comparator<EventDoc> = EventDoc.NEWEST_FIRST.reversed()
    }
}

/**
 * The 30382's d tag is the SUBJECT — a pubkey, so only a pubkey as NIP-01 writes
 * one counts: quartz's [UserAssertionEvent.isSubjectPubKey], exactly 64
 * LOWERCASE hex. Anything else can never join ranking (the reputation import
 * matches an event's own lowercase author key), and admitting arbitrary strings
 * would let a crafted card collide with the projection's bookkeeping ids
 * ([ProjectionLedger]). An upper-case `d` is another ADDRESS, not this
 * subject's card: it used to land a cell under its upper-case key that no
 * event's author could import; it lands none now.
 */
internal fun subjectOf(doc: EventDoc): String? = doc.dTagOrEmpty().takeIf(UserAssertionEvent::isSubjectPubKey)

/** [subjectOf] for an event not yet converted: quartz's own reading of it. */
internal fun subjectOf(event: Event): String? = event.tags.subjectPubKey()

/*
 * A card's rank is read through quartz's `UserAssertionEvent.boundedRank()`
 * (`RankTag.parseBounded`): the rank tag clamped to the served 0..100 scale.
 * Providers are not trusted to stay on-scale, and both bounds are load-bearing:
 * a NEGATIVE score sits below `include:spam`'s min_rank=0 floor and would
 * silently drop the author from the one query shape that promises not to drop
 * anyone; an OVER-SCALE score would distort wot_mult()'s calibrated 0..100
 * tier-crossing thresholds. Clamped at EVERY read of the tag — the fast path,
 * the bulk path, and the derive must land the same cell value or
 * [TrustReconciler] reads drift. A value that is not an Int (beyond its range
 * included) is NO rank, never 100, exactly as this store's own reader had it.
 */

/** A derivation refused because the provider pass read no 10040 while scored documents exist — see [TrustRecompute]. */
class ProviderPassUnserved(
    message: String,
) : IllegalStateException(message)

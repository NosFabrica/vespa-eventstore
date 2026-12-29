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

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.async.QUERY_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.ingest.GuardBloom
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import com.vitorpamplona.quartz.utils.Hex
import java.util.concurrent.atomic.AtomicInteger

/**
 * Repair for projection drift no write can reach — [TrustProjection] derives
 * on WRITE and a trigger only fires once, so a corpus stored before its
 * provider lists stays unprojected with nothing left to trip. [reconcile]
 * repairs per affected service (worth running at startup); [rebuildAll] is the
 * operator's hammer. Also owns the one trust-side DELETION: [sweepOrphanScores]
 * drops the 30382s signed by services no 10040 delegates kind 30382 to.
 *
 * Every MUTATING pass runs through [gate] — the store's writer lock — else a
 * reconcile racing live ingest can overwrite a fresh derivation with one from
 * pre-write state, drift no later trigger repairs. The gate wraps each bounded
 * batch, not the whole walk, so a long rebuild shares the lock with ingest.
 */
class TrustReconciler internal constructor(
    private val index: EventIndex,
    private val reputations: ReputationIndex,
    private val recompute: TrustRecompute,
    private val backlog: ProjectionLedger,
    /** Also the keying migration's, for its sweep's removals ([TrustKeyingMigration.sweepUnmappedCells]). */
    internal val gate: WriteGate = WriteGate.DIRECT,
    private val nowSecs: () -> Long = { System.currentTimeMillis() / 1000 },
) {
    /** What [reconcile] found: services examined, and the ones it had to re-derive. */
    data class Reconciliation(
        val services: Int,
        val rebuilt: List<String>,
    ) {
        fun isClean() = rebuilt.isEmpty()
    }

    /** What [sweepOrphanScores] found — and, unless [dryRun], removed. */
    data class OrphanSweep(
        /** Distinct kind-30382 signers stored when the sweep started. */
        val servicesSeen: Int,
        /** The signers no stored 10040 delegates 30382 to, any metric: swept, or (under [dryRun]) the ones that would be. Complete. */
        val orphans: List<String>,
        /** Cards deleted; under [dryRun], how many WOULD be. */
        val scoresSwept: Int,
        /** Candidates a 10040 claimed mid-sweep: left alone, and absent from [orphans]. */
        val remapped: List<String>,
        val dryRun: Boolean,
        /** Whether the sweep refused to run because no 10040 attribution was readable — see [sweepOrphanScores]. */
        val refused: Boolean,
    ) {
        /**
         * Nothing to do AND nothing skipped. A REFUSED sweep is never clean —
         * reporting it as "no orphans" would turn the one state the guardrail
         * exists for into a silent all-clear.
         */
        fun isClean() = !refused && orphans.isEmpty() && remapped.isEmpty()
    }

    /**
     * One subject whose stored parent doc does not match what the 10040+30382
     * records derive: [actual] null = MISSING (records score it, no doc);
     * [expected] null = ORPHAN or leftover (a doc with no records behind it);
     * both present = STALE cells.
     */
    data class TrustDrift(
        val subject: String,
        val expected: ReputationDoc?,
        val actual: ReputationDoc?,
    )

    /** What [verify] found across BOTH corpora. [drift] holds the first examples; [driftCount] is complete. */
    data class TrustAudit(
        /** Subjects with stored 30382s whose expected-vs-actual doc was compared. */
        val subjectsChecked: Int,
        /** Stored reputation parents examined for the orphan check. */
        val parentsChecked: Int,
        /** Every mismatch found (complete count; [drift] samples the first [VERIFY_DRIFT_SAMPLES]). */
        val driftCount: Int,
        val drift: List<TrustDrift>,
        /** Whether the drifted subjects were re-derived in place. */
        val repaired: Boolean,
    ) {
        fun isClean() = driftCount == 0
    }

    /**
     * FULL audit: does every reputation doc match its 10040+30382 records?
     * Queued deferred work is drained first — that is lag, not drift. Then:
     *
     *  1. COMPLETENESS: every subject with stored 30382s is re-derived
     *     ([TrustRecompute.deriveBatch]) and compared against the stored parent
     *     — catches missing docs, stale cells, cells under the wrong key, leftovers.
     *  2. ORPHANS: every stored parent's pubkey is checked against a
     *     [GuardBloom] of the subjects phase 1 saw. No false negatives, so
     *     "not seen" proves the doc had no records; a false positive
     *     can only HIDE an orphan, never invent drift.
     *
     * Reported on the trust page's steps as [VERIFY], with the phase it is in.
     *
     * Both phases SCREEN lock-free — millions of clean subjects take no lock —
     * and only suspects are re-judged under the gate ([confirm]) after another
     * drain, re-derived and re-read atomically against writers, so a live
     * store cannot produce false positives. Follower cells compare at float32
     * (the stored precision; doubles would report engine rounding as drift).
     * [repair] re-derives exactly the confirmed subjects in place — the
     * targeted alternative to [rebuildAll].
     */
    suspend fun verify(
        repair: Boolean = false,
        onProgress: ((subjectsChecked: Int) -> Unit)? = null,
    ): TrustAudit {
        backlog.drain(gate)
        val walk = EventQuery(kinds = listOf(UserAssertionEvent.KIND))
        // The bloom holds distinct SUBJECTS; sized by cards (a dense subject has
        // hundreds), 164M cards at 1e-6 was ~590 MB of heap. Capped instead:
        // past the cap the false-positive rate rises gracefully, and a false
        // positive only skips a subject's check — it never invents drift.
        val cards = index.count(walk).toLong()
        val seen = GuardBloom(expectedInsertions = cards.coerceIn(1024L, VERIFY_BLOOM_MAX_SUBJECTS.toLong()).toInt(), fpp = 1e-6)
        val samples = ArrayList<TrustDrift>()
        var driftCount = 0
        var subjectsChecked = 0

        // The gated re-judgement of screened suspects; also repairs, when asked.
        // Held per GATE_SLICE, never for the whole list: a service that drifted
        // whole (never projected, or a projection bug) makes EVERY subject of a
        // 20,000-subject batch a suspect, and deriving all of them under one hold
        // is the 656 s writer-lock stall [TrustRecompute.recomputeBatchGated]
        // documents. Each slice is judged and repaired atomically on its own.
        suspend fun confirm(suspects: List<String>) {
            if (suspects.isEmpty()) return
            backlog.drain(gate) // settle work queued since the last drain before judging it
            suspects.chunked(TrustRecompute.GATE_SLICE).forEach { slice ->
                gate.holding {
                    val providers = recompute.providerMap()
                    // Judged against an unserved pass, EVERY scored document
                    // reads as drift — refuse, as the repair below would.
                    if (providers.isEmpty() && slice.any { reputations.get(it)?.isEmpty() == false }) {
                        throw ProviderPassUnserved("the provider pass read no kind 10040 while scored documents exist; an audit against it would call them all drift")
                    }
                    val expected = recompute.deriveBatch(slice, providers)
                    val drifted = ArrayList<String>()
                    slice
                        .mapBounded(QUERY_FANOUT) { it to reputations.get(it) }
                        .forEach { (subject, actual) ->
                            if (!matches(expected[subject], actual)) {
                                driftCount++
                                drifted += subject
                                if (samples.size < VERIFY_DRIFT_SAMPLES) samples += TrustDrift(subject, expected[subject], actual)
                            }
                        }
                    // The derivation just judged IS the repair, read under this same
                    // hold: writing it is what recomputeBatch(removeEmpties = true)
                    // would do after deriving the same subjects a second time.
                    if (repair && drifted.isNotEmpty()) recompute.writeDerived(drifted, expected, providers)
                }
            }
        }

        // Phase 1 — completeness: expected (from the records) vs actual (stored),
        // per batch of subjects streamed off the 30382 corpus.
        val buffer = LinkedHashSet<String>()

        suspend fun screenBatch() {
            val batch = buffer.filter { !seen.mightContain(it) }
            buffer.clear()
            if (batch.isEmpty()) return
            batch.forEach(seen::add)
            val expected = recompute.deriveBatch(batch, recompute.providerMap())
            val suspects =
                batch
                    .mapBounded(QUERY_FANOUT) { it to reputations.get(it) }
                    .filter { (subject, actual) -> !matches(expected[subject], actual) }
                    .map { it.first }
            confirm(suspects)
            subjectsChecked += batch.size
            TrustProgress.advance(VERIFY, subjectsChecked.toLong(), cards)
            onProgress?.invoke(subjectsChecked)
        }
        // The denominator is CARDS, the numerator subjects: a subject spans many
        // cards, so the fraction under-reads and only ever finishes early.
        TrustProgress.begin(VERIFY, "screening every scored subject", cards)
        index.visitIds(walk, withDTag = true) { page ->
            page.forEach { it.dTag?.takeIf(UserAssertionEvent::isSubjectPubKey)?.let(buffer::add) }
            if (buffer.size >= VERIFY_BATCH) screenBatch()
            true
        }
        screenBatch()

        // Phase 2 — orphans: stored parents phase 1 never derived. The non-hex
        // filter keeps the ledger's backlog marker out. Candidates go through the
        // same gated confirm — a subject whose first records landed mid-audit
        // is judged there, not miscalled an orphan.
        var parentsChecked = 0
        // A fresh step: phase 1's card denominator would be wrong here, and advance keeps it.
        TrustProgress.begin(VERIFY, "checking reputation documents for orphans")
        reputations.visitPubkeys { page ->
            parentsChecked += page.count { Hex.isHexKey(it) }
            confirm(page.filter { Hex.isHexKey(it) && !seen.mightContain(it) })
            TrustProgress.advance(VERIFY, parentsChecked.toLong())
            true
        }
        TrustProgress.finish(VERIFY)
        return TrustAudit(subjectsChecked, parentsChecked, driftCount, samples, repair)
    }

    /**
     * Project the named services whose stored cards are not cells yet. Drains
     * the [ProjectionLedger] first: a marker left by a crashed process names drift
     * EXACTLY, so a restart heals before ranked search serves stale cells.
     *
     * Needed because projection happens on WRITE and a trigger only fires once:
     * dedup rejects an already-held event before the projection sees it, so a
     * card skipped because its service had no 10040 yet stays unprojected as
     * long as both events remain stored. Mirrors hit this as a matter of course
     * (scores outnumber lists by ~4 orders of magnitude and arrive first). It
     * is also what re-projects a store fed under the old observer-keyed model,
     * whose documents hold no cell under any service key.
     *
     * Check: per named service, sample a few cards and ask whether a sampled
     * subject carries THAT service's cell in the tensor the card's tag feeds.
     * Only cards that ASSERT a dimension can prove it unprojected, else a
     * corpus that never carries the tag would re-walk on every startup.
     * Sampling settles it because the never-triggered failure is all-or-nothing
     * per service — PARTIAL drift is [ProjectionLedger.drain]'s job.
     *
     * [onProgress] reports before and after the fanned-out sampling; the serial
     * walks report `(total, total, rebuilt, cardsInService)` so a caller can
     * show a real fraction through exactly the slow part.
     */
    suspend fun reconcile(onProgress: ((inspected: Int, total: Int, rebuilt: Int, derivedInService: Int) -> Unit)? = null): Reconciliation {
        backlog.drain(gate)
        val providers = recompute.providerMap()
        if (providers.isEmpty()) return Reconciliation(0, emptyList())
        val total = providers.services.size
        onProgress?.invoke(0, total, 0, 0)

        // Phase 1 — sampling, fanned out: pure reads, no ordering dependency.
        // null = nothing stored for the service; true/false = sampled
        // projected/unprojected.
        val cutoff = nowSecs()
        TrustProgress.begin(RECONCILE, "screening named services", providers.services.size.toLong())
        // AND IT HAS TO ADVANCE, not just begin. This phase is one or two
        // engine queries per NAMED SERVICE and there are hundreds of them, so
        // a `begin` with no counter behind it draws "screening named services:
        // 0, total unknown" for the whole of it — the shape the registry exists
        // to end, re-introduced in the phase before the ones it fixed.
        //
        // ATOMIC because the screening fans out at QUERY_FANOUT; the walks
        // below are serial and count with a plain size.
        val screened = AtomicInteger()
        val named = providers.services.size.toLong()

        fun screenedOne() = TrustProgress.advance(RECONCILE, screened.incrementAndGet().toLong(), named)
        val verdicts =
            providers.services.toList().mapBounded(QUERY_FANOUT) { service ->
                // SAMPLED FROM THE OLD END OF THE SERVICE'S HISTORY, not its
                // newest cards. `limit` serves NEWEST_FIRST, and the live write
                // path projects a card inline as it arrives, so the newest
                // cards carry a cell whether or not the service was ever
                // walked: sampling them asks a question whose answer is
                // always yes. Staging had a service with 279,594 cards and a
                // cell on ~1% of parents pass this check every time, so an
                // observer whose 10040 named it could not find their own
                // profile — while every health signal read clean.
                //
                // Created-at is a proxy for ingest order, and an imperfect one:
                // a bulk mirror ingests old events late. It holds for the case
                // this check exists to catch — cards that arrived BEFORE any
                // 10040 named their service, which is precisely the corpus a
                // relay mirrors first and projects never.
                //
                // A service with nothing older than the horizon falls back to
                // the newest sample: the same answer as before, for a service
                // too young for the bias to have bitten.
                // `sampled`: three cards, and the question is only whether ANY
                // of them carries this service's cell. A match-phase cut hands
                // back fewer cards, never wrong ones, so a short page still
                // answers it — while refusing throws the whole screening away.
                // Staging retried this exact read 42 times over 85 minutes at
                // 57% coverage, with the drain empty and every service walked,
                // which left coverage unmeasurable for want of a page that did
                // not need to be complete.
                val older =
                    index.search(
                        EventQuery(
                            kinds = listOf(UserAssertionEvent.KIND),
                            authors = listOf(service),
                            until = cutoff - SAMPLE_HORIZON_SECONDS,
                            limit = RECONCILE_SAMPLES,
                            notExpiredAt = cutoff,
                            sampled = true,
                            headersOnly = true,
                        ),
                    )
                val sample =
                    older.ifEmpty {
                        index.search(
                            EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service), limit = RECONCILE_SAMPLES, notExpiredAt = cutoff, sampled = true, headersOnly = true),
                        )
                    }
                if (sample.isEmpty()) {
                    screenedOne()
                    return@mapBounded null
                }
                // Only sampled cards that CARRY a tag can prove that dimension
                // unprojected — else every startup would re-walk the service.
                val cards = sample.mapNotNull { doc -> subjectOf(doc)?.let { s -> (doc.toEvent() as? UserAssertionEvent)?.let { s to it } } }
                val rankSubjects = cards.filter { it.second.boundedRank() != null }.map { it.first }.distinct()
                val followerSubjects = cards.filter { it.second.followerCount() != null }.map { it.first }.distinct()
                val parents = (rankSubjects + followerSubjects).distinct().mapNotNull { s -> reputations.get(s)?.let { s to it } }.toMap()
                // Keyed by the service itself now: projected means a sampled
                // subject carries THIS service's cell in the tensor the tag feeds.
                val rankProjected = rankSubjects.isEmpty() || rankSubjects.any { parents[it]?.influenceScores?.containsKey(ServiceKey(service)) == true }
                val followersProjected = followerSubjects.isEmpty() || followerSubjects.any { parents[it]?.followerCounts?.containsKey(ServiceKey(service)) == true }
                screenedOne()
                service to (rankProjected && followersProjected)
            }
        val examined = verdicts.count { it != null }
        onProgress?.invoke(total, total, 0, 0)
        // The verdicts ARE the coverage: this loop already decided, per named
        // service, whether any subject carries its cell. It used to keep only
        // the negatives (what to rebuild) and drop the rest, so nothing in the
        // store could answer "how much of the trust view is usable".
        val projectedServices =
            verdicts
                .filterNotNull()
                .filter { it.second }
                .map { it.first }
                .toHashSet()

        // Recorded AGAIN after every walk below, with the walked service
        // counted as projected: the figure is the state this reconcile LEAVES.
        // Recorded only here, a boot reconcile that repaired every service
        // left the health page and the `trust.coverage.*` gauges showing the
        // pre-repair coverage until the next reconcile, hours later. Recorded
        // here too, so a walk that throws still leaves a measurement.
        fun recordCoverage() {
            val resolvable =
                providers.lenses.values
                    .count { lens -> listOfNotNull(lens.rank, lens.followers).any { it in projectedServices } }
                    .toLong()
            TrustCoverage.record(examined.toLong(), projectedServices.size.toLong(), providers.lenses.size.toLong(), resolvable)
        }
        recordCoverage()

        // Phase 2 — rebuilds: heavy walks whose mutating batches take the
        // writer lock through the gate.
        val rebuilt = mutableListOf<String>()
        val unprojected = verdicts.mapNotNull { v -> v?.takeIf { !it.second }?.first }
        // The denominator an operator actually wants: how many services this
        // run has to walk, not how many exist.
        TrustProgress.begin(RECONCILE, "walking unprojected services", unprojected.size.toLong())
        for (service in unprojected) {
            recompute.projectServices(
                listOf(service),
                onCards = { applied -> onProgress?.invoke(total, total, rebuilt.size, applied) },
                gate = gate,
            )
            rebuilt += service
            projectedServices += service
            recordCoverage()
            TrustProgress.advance(RECONCILE, rebuilt.size.toLong(), unprojected.size.toLong())
            onProgress?.invoke(total, total, rebuilt.size, 0)
        }
        TrustProgress.finish(RECONCILE)
        return Reconciliation(examined, rebuilt)
    }

    /**
     * DELETE the orphan scores: every stored kind-30382 whose SIGNER no stored
     * 10040 delegates kind 30382 to, under ANY metric. Such cards project
     * nothing, rank nothing, gate nothing and unpack in no search — a relay
     * mirroring 30382s by kind accumulates them by the hundreds of thousands
     * per service. A DELETION, not a repair, and deliberately never automatic —
     * [reconcile] never calls it.
     *
     * ANY METRIC, not the projection's two: a service named only under
     * `30382:hops` (GrapeRank's providers name `hops`, `reporters`, `muters`)
     * writes no cell, so [TrustProviders.maps] calls it unmapped — but the
     * reader asked for it and the search gate ([Delegations]) admits its cards.
     * Judged by `maps`, the sweep deleted exactly those, irreversibly. Orphan
     * status reads [TrustRecompute.cardSigners] instead: every signer any
     * stored 10040 delegates 30382 to, off the same pass as the projection.
     *
     * REFUSAL invariant: "no 10040 names it" and "no 10040 was readable"
     * produce the identical candidate list, and the second is a real, observed
     * state (a corpus mirrored before its provider lists — the same ambiguity
     * behind [ProviderMap.get]'s no-empty-cache rule). Sweeping there would
     * irreversibly delete the ENTIRE score corpus, so a pass in which no 10040
     * delegates 30382 at all sweeps nothing and reports [OrphanSweep.refused].
     *
     * Safety: the candidate list is a snapshot, so membership is RE-CHECKED
     * under [gate] before every page — deleting a mapped service's card is the
     * one outcome this must never produce, so a 10040 landing mid-sweep drops
     * its service ([OrphanSweep.remapped]). Pages deleted before that 10040 need
     * no repair: its arrival queues the service walk, which derives from
     * post-deletion state. The orphans themselves need no re-derivation
     * (unmapped signers contribute no cells), which is why this removes through
     * the raw index rather than the projection; stale cells from a
     * formerly-mapped service are [verify]'s job. The re-check assumes ONE
     * writer — this process's lock (docs/multi-node-consistency.md).
     *
     * A deletion is not a tombstone: a by-kind mirror re-downloads what this
     * freed — a companion to narrowing that sync, not a substitute. [dryRun]
     * answers "how much would this free" from the one grouping query, no writes.
     */
    suspend fun sweepOrphanScores(
        dryRun: Boolean = false,
        onProgress: ((servicesDone: Int, totalServices: Int, scoresSwept: Int, totalScores: Int) -> Unit)? = null,
    ): OrphanSweep {
        val delegated = recompute.cardSigners()
        // The refusal above: no attribution readable = every service looks
        // orphaned. Nothing is deleted and the caller is told why.
        if (delegated.isEmpty()) return OrphanSweep(0, emptyList(), 0, emptyList(), dryRun, refused = true)

        // ONE server-side grouping (EventIndex.countByAuthor): every signer and
        // its card count with no doc reconstruction, so the dry run needs no
        // per-service query. A signer the grouping missed keeps its cards —
        // completeness only matters in the harmless direction.
        val cardsBySigner = index.countByAuthor(EventQuery(kinds = listOf(UserAssertionEvent.KIND)))
        val candidates = cardsBySigner.keys.filterNot(delegated::contains)
        val doomed = candidates.sumOf { cardsBySigner[it] ?: 0 }
        onProgress?.invoke(0, candidates.size, 0, doomed)
        if (candidates.isEmpty()) return OrphanSweep(cardsBySigner.size, emptyList(), 0, emptyList(), dryRun, refused = false)

        // The dry run is answered entirely by the grouping above — no further
        // reads, no lock taken anywhere.
        if (dryRun) return OrphanSweep(cardsBySigner.size, candidates, doomed, emptyList(), dryRun = true, refused = false)

        val swept = ArrayList<String>()
        val remapped = ArrayList<String>()
        var scores = 0
        for (service in candidates) {
            val page =
                EventQuery(
                    // No expiry cutoff: an expired orphan card is still stored,
                    // and this pass exists to reclaim exactly that storage.
                    kinds = listOf(UserAssertionEvent.KIND),
                    authors = listOf(service),
                    limit = SWEEP_PAGE,
                    // A sweep wants ANY page: explicit ranking opts out of the
                    // recency planner's count probes, compiling to identical YQL.
                    ranking = EventYql.RANK_UNRANKED,
                    headersOnly = true,
                )
            var stillOrphan = true
            var rounds = 0
            var drained = false
            var lastPage: Set<String>? = null
            while (!drained && rounds++ < MAX_SWEEP_ROUNDS) {
                gate.holding {
                    // Re-read INSIDE the lock, per page: a 10040 committed since
                    // the snapshot must stop the deletion at the first page
                    // boundary, not at the end.
                    if (service in recompute.cardSigners()) {
                        stillOrphan = false
                        drained = true
                        return@holding
                    }
                    val docs = index.search(page)
                    if (docs.isEmpty()) {
                        drained = true
                        return@holding
                    }
                    val ids = docs.mapTo(HashSet()) { it.id }
                    // An acked remove is visible to search (EventIndex contract),
                    // so an identical page means deletes are not landing —
                    // better than reporting freed storage that is still stored.
                    check(ids != lastPage) { "orphan sweep is not shrinking: ${ids.size} scores by $service survived their own removal" }
                    index.removeDocs(docs)
                    scores += docs.size
                    lastPage = ids
                }
                // PROCESSED services, not swept ones: a progress bar must still
                // reach the total when a candidate turns out remapped.
                onProgress?.invoke(swept.size + remapped.size, candidates.size, scores, doomed)
            }
            check(drained) { "orphan sweep did not drain $service after $MAX_SWEEP_ROUNDS rounds of $SWEEP_PAGE" }
            if (stillOrphan) swept += service else remapped += service
            onProgress?.invoke(swept.size + remapped.size, candidates.size, scores, doomed)
        }
        return OrphanSweep(cardsBySigner.size, swept, scores, remapped, dryRun = false, refused = false)
    }

    /**
     * Re-derive every parent doc from scratch, THEN sweep the parents the card
     * walk cannot reach: a doc whose subject has no cards left (its last card's
     * removal crashed pre-recompute) is enumerated from the REPUTATION corpus
     * and re-derived to empty, which removes it — the card walk by construction
     * only visits subjects that still have cards. Bounded only by the corpus.
     */
    suspend fun rebuildAll(onProgress: ((derived: Int, sweptParents: Int) -> Unit)? = null) {
        // TWO PHASES, and the caller is told which. The card walk derives every
        // subject that still has a card; the parent sweep then reaches the ones
        // the card walk cannot see. Both are bounded only by the corpus, and
        // this was the one repair in the store that reported nothing at all —
        // `recomputeWalk` has taken an `onSubjects` the whole time and this
        // passed none, so the heaviest operation available was also the only
        // blind one.
        var derived = 0
        TrustProgress.begin(REBUILD, "deriving every card's subject")
        recompute.recomputeWalk(
            EventQuery(kinds = listOf(UserAssertionEvent.KIND)),
            onSubjects = { n ->
                derived = n
                TrustProgress.advance(REBUILD, n.toLong())
                onProgress?.invoke(n, 0)
            },
            gate = gate,
        )
        TrustProgress.advance(REBUILD, derived.toLong(), phase = "sweeping parents the card walk cannot reach")
        val buffer = ArrayList<String>(ORPHAN_BATCH)
        var swept = 0

        suspend fun flush() {
            if (buffer.isNotEmpty()) {
                recompute.recomputeBatchGated(buffer.toList(), removeEmpties = true, gate = gate)
                swept += buffer.size
                buffer.clear()
                TrustProgress.advance(REBUILD, swept.toLong())
                onProgress?.invoke(derived, swept)
            }
        }
        reputations.visitPubkeys { page ->
            // Only real subjects (64-hex): the projection's own bookkeeping doc
            // (ProjectionLedger's marker) must not be "repaired" away mid-crash.
            page.filterTo(buffer) { Hex.isHexKey(it) }
            if (buffer.size >= ORPHAN_BATCH) flush()
            true
        }
        flush()
        TrustProgress.finish(REBUILD)
    }

    internal companion object {
        /** Registry keys — the operator sees these strings, so they name the operation and not the method. */
        const val RECONCILE = "trust-reconcile"
        const val REBUILD = "trust-rebuild"
        const val VERIFY = "trust-verify"

        // Cards sampled per service by [reconcile]: the never-triggered failure
        // is all-or-nothing per service, so a handful settles it.
        const val RECONCILE_SAMPLES = 3

        /**
         * How far back the projected-check samples. Far enough that a card
         * this old cannot owe its cell to the live write path having just
         * projected it, which is what made the newest-first sample useless.
         */
        const val SAMPLE_HORIZON_SECONDS = 30L * 24 * 60 * 60

        // Subjects per orphan-sweep re-derive round (memory-bounded, like
        // TrustRecompute's walk batches).
        const val ORPHAN_BATCH = 20_000

        // Subjects compared per gated [verify] batch (memory- and lock-hold-bounded).
        const val VERIFY_BATCH = 20_000

        // Drift examples carried in the [TrustAudit] report; the COUNT is always complete.
        const val VERIFY_DRIFT_SAMPLES = 100

        // [verify]'s seen-subject bloom is sized for at most this many distinct
        // subjects: ~58 MB at its 1e-6 rate. A few million pubkeys are scored at
        // all; past the cap the rate degrades instead of the heap growing.
        const val VERIFY_BLOOM_MAX_SUBJECTS = 16_000_000

        // Cards deleted per [sweepOrphanScores] round — one page read, one bulk
        // delete, one lock hold. Same size the store's own sweep pages at.
        const val SWEEP_PAGE = 10_000

        // Runaway backstop per service, not a delete cap (100M cards at the page
        // above); only reachable when a service keeps publishing INTO the sweep.
        const val MAX_SWEEP_ROUNDS = 10_000

        /**
         * Expected-vs-stored equality for [verify]. Influence cells (int8) are
         * exact; follower cells compare at their stored float32 precision — a
         * double compare would call engine rounding "drift". An EMPTY
         * derivation matches exactly a missing doc.
         */
        fun matches(
            expected: ReputationDoc?,
            actual: ReputationDoc?,
        ): Boolean {
            // A parent whose last cell was removed by the hook-free cell path
            // stands empty until a derive drops it: no cells IS the derived
            // answer for it, not drift.
            val stored = actual?.takeUnless { it.isEmpty() }
            if (expected == null || stored == null) return (expected == null) && (stored == null)
            val actual = stored
            return expected.influenceScores == actual.influenceScores &&
                expected.followerCounts.keys == actual.followerCounts.keys &&
                expected.followerCounts.all { (key, count) -> actual.followerCounts[key]?.toFloat() == count.toFloat() }
        }
    }
}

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
package com.nosfabrica.vespa.eventstore.ingest

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.async.QUERY_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.async.mapGated
import com.nosfabrica.vespa.eventstore.engine.async.retryingSweep
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.versionStub
import com.nosfabrica.vespa.eventstore.ingest.Rejections
import com.nosfabrica.vespa.eventstore.mapping.VespaText
import com.nosfabrica.vespa.eventstore.mapping.toDoc
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.nosfabrica.vespa.eventstore.runtime.DEFAULT_DEDUP_CHUNK
import com.nosfabrica.vespa.eventstore.runtime.StoreKnobs
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.addressTagOrNull
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isEphemeral
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.owner
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip40Expiration.isExpirationBefore
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit

/**
 * The bulk insert fast path for one run of plain events (no kind 5/62 — those
 * batches take [BulkMixedInsert]). Same Nostr rules as the per-event
 * [NostrSemanticsStore] path (3–5 round trips per event), but with BATCHED I/O:
 *
 *  A. local checks (ephemeral accepted-not-stored, expired, in-run duplicates);
 *  B. one `id in (…)` duplicate query per [CHECK_CHUNK], fanned out bounded;
 *  C. per-owner tombstone/vanish guards — decided in [commit], UNDER the writer
 *     lock: a kind 5/62 committed by a neighbouring batch between a lock-free
 *     guard read and this batch's writes would resurrect the events it covers.
 *     A narrow batch reads them early, beside B (unless recent narrow batches
 *     mostly came out of B empty, [EARLY_GUARDS_MIN_SURVIVING]), and [commit]
 *     keeps that read only when no guard was written to the index since it was
 *     taken ([GuardOwners.guardWrites]); otherwise it reads them again under the lock.
 *     [GuardOwners] keeps the cost at zero for the common no-flagged-owners batch;
 *  D. per-address supersession resolved IN RUN ORDER, ending exactly where
 *     sequential inserts would;
 *  E. one pipelined [EventIndex.putAll] of the survivors, THEN the removal of
 *     the versions they superseded (winner first, so a failure never leaves an
 *     address empty).
 *
 * Every stage read is unbounded — batched I/O may not trade exactness for
 * speed; a short page here would be a wrong write, not a small answer.
 */
internal class BulkRecordInsert(
    private val index: EventIndex,
    private val relay: NormalizedRelayUrl?,
    private val guards: GuardOwners,
    /** The store's clock for NIP-40 admission, as [EventAdmission]'s — see its `nowSecs`. */
    private val nowSecs: () -> Long,
    /** Addresses whose sweep a failed write left owing — see [OwedSweeps]. */
    private val owed: OwedSweeps = OwedSweeps(),
    /** The other urls this relay answers at, inside NIP-62's scope like [relay]. */
    private val aliases: Set<NormalizedRelayUrl> = emptySet(),
) {
    /** Stage D's attribute-only version reads, shared with [BulkMixedInsert]'s preload. */
    private val versionReads = VersionReads(index)

    /**
     * A moving estimate of how often a recent narrow batch (one [plan] may read early, see
     * [EARLY_GUARDS_MAX]) had anything left after its dedup: 1 when every one did, 0 when none
     * did. [plan] reads guards early only while it is at least [EARLY_GUARDS_MIN_SURVIVING];
     * see there for why. Starts at 1, a publish stream's fresh events, and is moved by every
     * narrow batch's dedup, early read or not, so it follows the stream both ways.
     *
     * Read and written without a lock: two batches racing an update lose one of them, which
     * only delays the estimate by a batch.
     */
    @Volatile
    private var survivingShare: Double = 1.0

    /**
     * What [plan] resolved lock-free (stages A–B). Dedup can race: an event a
     * neighbouring batch commits between this plan and its commit slips
     * through. For a REGULAR event that is an idempotent re-put of identical
     * bytes. A REPLACEABLE one is caught again in [commit], whose locked
     * version read returns the stored copy itself — and that must be answered
     * as a duplicate, never as a winner (removing the copy and re-putting it).
     * The guard and supersession reads canNOT race: they decide against the
     * store's current state, so they are decided in [commit], atomic with the
     * writes; an early guard read ([earlyGuards]) is only kept there when
     * nothing could have changed it.
     */
    internal class Plan(
        val events: List<Event>,
        val outcome: Array<IEventStore.InsertOutcome?>,
        /** Stage C read early, beside the dedup, for every owner stage A left alive; null when it was not. */
        val earlyGuards: Map<String, Pair<List<EventDoc>, List<EventDoc>>>? = null,
        /** [GuardOwners.guardWrites] read before [earlyGuards]: [commit] reuses them only if it has not moved. */
        val guardWritesAtRead: Long = -1,
        /**
         * Each later copy of an id in the batch (row -> the row of its first copy). Its outcome
         * holds a placeholder until [copied] gives it the first copy's verdict.
         */
        val copies: Map<Int, Int> = emptyMap(),
    )

    /**
     * [outcomes] with every later copy of an id given its first copy's verdict, as the
     * per-event path would answer it: a copy of an accepted event is a duplicate, and a copy of
     * one rejected or failed is rejected or failed the same way. Answered `duplicate:` (OK true)
     * from stage A, a copy of a blocked or `replaced:` event told the client it was stored.
     * A first copy still undecided ([plan], before the commit) leaves its copies' placeholders.
     */
    private fun copied(
        copies: Map<Int, Int>,
        outcomes: Array<IEventStore.InsertOutcome?>,
    ) {
        for ((copy, first) in copies) {
            val verdict = outcomes[first] ?: continue
            outcomes[copy] = if (verdict is IEventStore.InsertOutcome.Accepted) IEventStore.InsertOutcome.Rejected(Rejections.DUPLICATE) else verdict
        }
    }

    /** [commit]'s answer: an undecided row is the store's failure, and copies follow their first ([copied]). */
    private fun answer(
        plan: Plan,
        outcome: Array<IEventStore.InsertOutcome?>,
    ): List<IEventStore.InsertOutcome> {
        // A row this run never decided is the STORE's fault, not the event's:
        // Failed tells the caller to re-offer it, where Rejected would say
        // dropping it is safe.
        val final = Array<IEventStore.InsertOutcome?>(outcome.size) { outcome[it] ?: IEventStore.InsertOutcome.Failed(Rejections.INSERT_FAILED) }
        copied(plan.copies, final)
        return final.map { it!! }
    }

    /**
     * The LOCK-FREE half: stages A–B, reads whose staleness is harmless (see
     * [Plan]), so parallel relays' batches overlap them.
     */
    suspend fun plan(events: List<Event>): Plan {
        val outcome = arrayOfNulls<IEventStore.InsertOutcome>(events.size)

        fun alive() = events.indices.filter { outcome[it] == null }

        // Stage A — no I/O: ephemeral accepted-not-stored, expired rejected,
        // in-run repeated ids set aside for their first copy's verdict,
        // unstorable text rejected before it can throw in the feed client.
        // id -> the row of its first copy; a later copy is recorded in `copies`.
        val seen = HashMap<String, Int>()
        val copies = HashMap<Int, Int>()
        // One instant for the whole batch, as the per-event path reads one per event.
        val now = nowSecs()
        events.forEachIndexed { i, e ->
            when {
                e.kind.isEphemeral() -> {
                    outcome[i] = IEventStore.InsertOutcome.Accepted
                }

                e.isExpirationBefore(now) -> {
                    outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.EXPIRED)
                }

                // A placeholder, so the copy is not written twice: [copied] gives it the first
                // copy's verdict once that is known.
                seen.putIfAbsent(e.id, i) != null -> {
                    copies[i] = seen.getValue(e.id)
                    outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.DUPLICATE)
                }

                VespaText.hasUnsetNumber(e) -> {
                    outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.UNSTORABLE_NUMBER)
                }

                // Last of the free checks (it walks the content) — still far
                // cheaper than the feed client throwing mid-batch and taking
                // every event beside it down. See [VespaText].
                VespaText.firstIllegalField(e) != null -> {
                    outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.UNSTORABLE_TEXT)
                }
            }
        }

        // Stage B — ids already stored, via the EXISTENCE check (membership
        // only, no summaries: materializing full documents to read ids back was
        // the single largest ingest cost — see EventIndex.existingIds). Chunks
        // fan out with BOUNDED concurrency: serialized round trips starve the
        // batch, unbounded fan-out measurably 504s the engine's summary stage.
        //
        // Stage C's guards are read HERE too, beside the dedup, when the batch is narrow enough
        // that its guards are one query pair ([EARLY_GUARDS_MAX]): a publish batch then waits
        // for one round of engine reads instead of two, which under a loaded query container
        // is the whole difference (each round queues behind every reader). [commit] keeps them
        // only if no guard was written to this index since they were read; see
        // [GuardOwners.guardWrites] for why that is as exact as reading them under the lock.
        // Only while recent narrow batches mostly had survivors ([EARLY_GUARDS_MIN_SURVIVING]):
        // a batch left with none never commits, and its early read was thrown away.
        val owners = alive().groupBy { events[it].owner() }
        val narrow = owners.isNotEmpty() && alive().size <= EARLY_GUARDS_MAX
        val early = narrow && survivingShare >= EARLY_GUARDS_MIN_SURVIVING
        val guardWritesAtRead = guards.guardWrites()
        val stored = HashSet<String>()
        val earlyGuards =
            coroutineScope {
                val guardRead = if (early) async { IngestStats.timed("guards.early") { readGuards(owners, events, Semaphore(QUERY_FANOUT)) } } else null
                IngestStats.timed("dedup") {
                    alive()
                        .map { events[it].id }
                        .chunked(DEDUP_CHUNK)
                        .mapBounded(QUERY_FANOUT) { chunk -> index.existingIds(chunk) }
                        .forEach { stored += it }
                }
                guardRead?.await()
            }
        alive().forEach { i -> if (events[i].id in stored) outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.DUPLICATE) }
        if (narrow) {
            val survived = if (alive().isEmpty()) 0.0 else 1.0
            survivingShare += SURVIVING_WEIGHT * (survived - survivingShare)
        }
        // Copies of an event the plan already decided (stored, unstorable) are settled now, so a
        // batch the plan decides whole still skips the commit.
        copied(copies, outcome)
        return Plan(events, outcome, earlyGuards, guardWritesAtRead, copies)
    }

    /**
     * The LOCKED half: guards and supersession read+resolve — both must see
     * every prior commit's writes, so they run under the single writer lock —
     * then the pipelined writes. Kept short: guard queries vanish for unflagged
     * owners, and an empty remove/put set skips its round trip.
     */
    suspend fun commit(plan: Plan): List<IEventStore.InsertOutcome> {
        val events = plan.events
        // The version read (stage D) does not wait for the guards (stage C):
        // it is started now, for every address the batch's live events name,
        // and runs beside the guard queries. The guards can only REMOVE
        // addresses from the set stage D then resolves, so reading the
        // candidates' versions up front reads a superset — what stage D looks
        // up is exactly what it would have read after them — and the locked
        // commit waits for the slower of the two reads, not their sum.
        val candidates =
            if (index.supersedesViaPut) {
                emptySet()
            } else {
                events.indices.filter { plan.outcome[it] == null }.mapNotNullTo(LinkedHashSet()) { addressKey(events[it]) }
            }
        // ONE BOUND FOR THE COMMIT'S READS. The version read, the tombstone and
        // vanish guards and each version read's grouping pair run at once, and
        // each used to spend its own QUERY_FANOUT: up to ~4x the operator's
        // ceiling in flight, the very thing the knob exists to stop (proton's
        // summary stage times out past it). Every engine read below takes a
        // permit of this one gate.
        val reads = Semaphore(QUERY_FANOUT)
        return coroutineScope {
            val versions = if (candidates.isEmpty()) null else async { IngestStats.timed("versions") { readVersions(candidates, reads) } }
            commitWith(plan, versions, reads)
        }
    }

    /** [commit] once its version read is under way; [versions] is null when stage D reads none. */
    private suspend fun commitWith(
        plan: Plan,
        versions: Deferred<Map<Triple<Int, String, String?>, List<EventDoc>>>?,
        /** The commit's one engine-read bound — see [commit]. */
        reads: Semaphore,
    ): List<IEventStore.InsertOutcome> {
        val events = plan.events
        val outcome = plan.outcome

        fun alive() = events.indices.filter { outcome[it] == null }

        // Stage C — tombstone + vanish guards, BATCHED by owner: one query pair
        // per CHECK_CHUNK of owners, not per owner (per-owner was ~1000 round
        // trips per content batch — the ingest's real bottleneck). Nothing caps
        // the guard queries, so the batched view is exact by construction.
        val owners = alive().groupBy { events[it].owner() }
        // The early read covered every owner alive before the dedup, a superset of these, and
        // stands when no guard was written since it was taken.
        val guardSets =
            plan.earlyGuards?.takeIf { guards.guardWrites() == plan.guardWritesAtRead }?.also { IngestStats.tick(EARLY_GUARDS_KEPT) }
                ?: IngestStats.timed("guards") { readGuards(owners, events, reads) }
        // Applying the guards, as opposed to fetching them (`guards`, above):
        // one pass over every tombstone/vanish tag in the batch to build the
        // per-owner id/address cutoffs. Pure CPU, inside the lock.
        IngestStats.timed("guards.apply") {
            for ((owner, idxs) in owners) {
                val (tombs, vanishes) = guardSets.getValue(owner)
                // target -> the newest guarding tombstone's created_at.
                val byId = HashMap<String, Long>()
                val byAddress = HashMap<String, Long>()
                tombs.forEach { doc ->
                    doc.tags.forEach { t ->
                        if (t.size > 1) {
                            when (t[0]) {
                                "e" -> byId.merge(t[1], doc.createdAt, ::maxOf)
                                "a" -> byAddress.merge(t[1], doc.createdAt, ::maxOf)
                            }
                        }
                    }
                }
                val vanishAt =
                    vanishes
                        .mapNotNull { doc -> (doc.toEvent() as? RequestToVanishEvent)?.takeIf { it.vanishesFrom(relay, aliases) }?.createdAt }
                        .maxOrNull() ?: Long.MIN_VALUE
                for (i in idxs) {
                    val e = events[i]
                    val guard = maxOf(byId[e.id] ?: Long.MIN_VALUE, e.addressTagOrNull()?.let { byAddress[it] } ?: Long.MIN_VALUE)
                    if (guard >= e.createdAt) {
                        outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.DELETED)
                    } else if (e.createdAt <= vanishAt) {
                        outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.VANISHED)
                    }
                }
            }
        }

        // Group survivors by replaceable address; plain events go straight to
        // toPut. Local work — after stage C, so a guard-rejected event can
        // never reach the writes below.
        val toPut = LinkedHashMap<String, Event>() // id -> event scheduled for storage
        val groups = LinkedHashMap<Triple<Int, String, String?>, MutableList<Int>>()
        alive().forEach { i ->
            val e = events[i]
            val key = addressKey(e)
            if (key != null) groups.getOrPut(key) { mutableListOf() } += i else toPut[e.id] = e
        }

        // Stage D — supersession per replaceable address.
        if (index.supersedesViaPut) {
            // The address-keyed engine enforces newest-wins per put. The answers are those of
            // the per-event path, which offers an address's versions in order, in as few
            // rounds: a version that loses to an earlier one of its run loses whatever is
            // stored, and once one is stored every newer one of the run would be too, so only
            // the last of them is written.
            IngestStats.timed("versions") {
                val runs =
                    groups.values.mapTo(ArrayList()) { idxs ->
                        val contenders = ArrayDeque<Int>()
                        for (i in idxs) {
                            val best = contenders.lastOrNull()?.let { events[it] }
                            val e = events[i]
                            if (best == null || e.createdAt > best.createdAt || (e.createdAt == best.createdAt && e.id < best.id)) {
                                contenders += i
                            } else {
                                outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.REPLACED)
                            }
                        }
                        contenders
                    }
                while (runs.isNotEmpty()) {
                    val stored = index.putAllIfNewer(runs.map { events[it.first()].toDoc() })
                    runs.removeAll { run ->
                        val i = run.removeFirst()
                        if (events[i].id in stored) {
                            while (run.size > 1) run.removeFirst()
                        } else {
                            outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.REPLACED)
                        }
                        run.isEmpty()
                    }
                }
                // The condition refuses an IDENTICAL incumbent too, so a loser
                // whose own id is stored is the raced duplicate (see [Plan]),
                // not a stale version: `duplicate:` (OK true), which is what the
                // per-event path's locked dup probe answers. One existence read
                // over the losers only — usually none, so usually no round trip.
                val losers = groups.values.flatten().filter { outcome[it] != null }
                val storedLosers =
                    losers
                        .map { events[it].id }
                        .chunked(DEDUP_CHUNK)
                        .flatMap { index.existingIds(it) }
                        .toSet()
                losers.forEach { i -> if (events[i].id in storedLosers) outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.DUPLICATE) }
            }
            if (toPut.isNotEmpty()) index.putAll(toPut.values.map { it.toDoc() })
            alive().forEach { i -> outcome[i] = IEventStore.InsertOutcome.Accepted }
            return answer(plan, outcome)
        }

        // Read-then-supersede (default): the stored versions of every touched
        // address, read by [readVersions] beside the guards (see [commit]).
        val existing = versions?.await().orEmpty()
        val removeFromStore = ArrayList<EventDoc>()
        val removeIds = HashSet<String>()

        fun scheduleRemove(doc: EventDoc) {
            if (removeIds.add(doc.id)) removeFromStore += doc
        }
        // Timed apart from the `versions` recall above: deciding the winner per
        // address is plain CPU over the whole batch, but on a replaceable-heavy
        // stream it runs inside the writer lock with every other worker queued
        // behind it.
        IngestStats.timed("supersede") {
            for ((key, idxs) in groups) {
                val versions = existing[key].orEmpty()
                // The run competes against the store's best. Every stored version
                // strictly older than the final winner is swept.
                var bestDoc: EventDoc? = versions.maxWithOrNull(compareBy<EventDoc> { it.createdAt }.thenByDescending { it.id })
                var bestAt = versions.maxOfOrNull { it.createdAt } ?: Long.MIN_VALUE
                var bestId = versions.filter { it.createdAt == bestAt }.minOfOrNull { it.id }
                var bestInRun: Int? = null
                for (i in idxs) {
                    val e = events[i]
                    // Already stored: the raced duplicate (see [Plan]). Without
                    // this, `lost` is false for the store's best when it IS this
                    // event (same created_at, same id), so the stored copy was
                    // removed, the same bytes re-put, and the event reported
                    // Accepted. The per-event path's dup probe runs first and says
                    // duplicate; so does this, and the address keeps its doc.
                    if (versions.any { it.id == e.id }) {
                        outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.DUPLICATE)
                        continue
                    }
                    val lost = bestId != null && (bestAt > e.createdAt || (bestAt == e.createdAt && bestId < e.id))
                    if (lost) {
                        outcome[i] = IEventStore.InsertOutcome.Rejected(Rejections.REPLACED)
                    } else {
                        // The previous best is superseded. An in-run best stays
                        // Accepted but never lands; a stored best is removed.
                        bestInRun?.let { toPut.remove(events[it].id) }
                        bestDoc?.let { scheduleRemove(it) }
                        bestDoc = null
                        bestInRun = i
                        bestAt = e.createdAt
                        bestId = e.id
                        toPut[e.id] = e
                    }
                }
                // Older stored versions beyond the single best also fall (drift repair).
                versions.forEach { doc -> if (doc.id != bestDoc?.id && doc.id !in removeIds) scheduleRemove(doc) }
            }
        }
        // Stage E — one pipelined write for everything that survived, BEFORE
        // the versions it supersedes are removed. The other order left every
        // superseded address holding neither version from the remove's ack to
        // the put's, and for good when the put failed or the commit was
        // cancelled between them: nobody re-offers the old version. A failure
        // after the put leaves a stale extra version instead, which the next
        // write to the address sweeps (the drift repair above), or the re-offer
        // of its winner ([OwedSweeps], below), and which a read may serve
        // beside the winner until then. (Timing is booked by the
        // layers below: the projection decorator splits it into write /
        // proj.fetch / proj.write.)
        //
        // A failure from here on is remembered per address ([OwedSweeps]):
        // the caller re-offers the batch, its winners come back DUPLICATES,
        // and without the memory nothing would look at those addresses again.
        // The sweep itself is retried in place first ([retryingSweep]).
        try {
            if (toPut.isNotEmpty()) index.putAll(toPut.values.map { it.toDoc() })
            // Skip the round trip when nothing supersedes — the common case for a
            // fresh corpus (first-seen addresses remove nothing). The docs are in
            // hand, so removeDocs lets the projection react without a get per id;
            // it records nothing for a superseded card (TrustProjection.removed).
            if (removeFromStore.isNotEmpty()) retryingSweep { index.removeDocs(removeFromStore) }
        } catch (t: Throwable) {
            owed.owe(groups.keys)
            throw t
        }
        // Stage D read EVERY stored version of these addresses and swept all
        // but the winner: whatever they owed is paid. The re-offered DUPLICATES
        // of an owed address never reached stage D, and are settled here.
        owed.clear(groups.keys)
        owed.settle(index, events)
        alive().forEach { i -> outcome[i] = IEventStore.InsertOutcome.Accepted }
        return answer(plan, outcome)
    }

    /**
     * The supersession key of [e]: (kind, author, d) for an addressable kind,
     * (kind, author, null) for a replaceable one, null for a regular event.
     * Missing d normalizes to "" (one address per NIP-01), matching the
     * doc-side dTagOrEmpty() bucketing in [readVersions].
     */
    private fun addressKey(e: Event): Triple<Int, String, String?>? =
        when {
            e.kind.isAddressable() -> Triple(e.kind, e.pubKey, e.tags.dTag().orEmpty())
            e.kind.isReplaceable() -> Triple(e.kind, e.pubKey, null)
            else -> null
        }

    /**
     * The stored versions of every address in [keys], bucketed by key, chunked.
     * Replaceables are read by (kind, authors…). Addressables by (kind,
     * author, d-tags…) via tag_index recall, then bucketed by their FIRST d tag
     * (the address's; the d filter is exact there). Unbounded and exact: each
     * read feeds a write decision.
     *
     * WITHOUT THE DOCUMENTS, except where a reaction needs them. Supersession
     * needs a version's id, created_at and d alone, and a full-document read of
     * a stored kind 3 is 50-500 KB of tags, read under the writer lock to be
     * thrown away. So a plain replaceable kind is answered by ONE attribute-only
     * grouping — [EventIndex.versionCensus], each author's winner and version
     * count — and an addressable one by the attribute-only
     * id walk ([EventIndex.visitIds] with its d tag); their versions come back as
     * STUBS ([versionStub]: id, author, kind, created_at, d), which stage D only
     * compares and hands to `removeDocs`. An author the census shows holding
     * MORE than one version (a sweep that failed, see stage E) is read in full,
     * so the drift repair still sweeps every one. [WHOLE_DOC_KINDS] — the trust
     * projection's, whose removal reaction reads the replaced card or list —
     * are read with their tags, but never their bodies ([EventQuery.headersOnly]).
     */
    private suspend fun readVersions(
        keys: Collection<Triple<Int, String, String?>>,
        gate: Semaphore,
    ): Map<Triple<Int, String, String?>, List<EventDoc>> {
        val addressable = keys.filter { it.third != null }
        val replaceable = keys.filter { it.third == null }
        // One read per entry: the docs it answers.
        val reads =
            buildList<suspend () -> List<EventDoc>> {
                for ((kind, ks) in replaceable.groupBy { it.first }) {
                    ks.map { it.second }.distinct().chunked(CHECK_CHUNK).forEach { authors ->
                        val q = EventQuery(kinds = listOf(kind), authors = authors)
                        add(if (kind in WHOLE_DOC_KINDS) ({ gate.withPermit { index.search(q.copy(headersOnly = true)) } }) else ({ versionReads.replaceable(kind, authors, gate) }))
                    }
                }
                // Addressables recall PER (kind, author), never across authors:
                // a multi-author (authors x d-tags) query is a CROSS PRODUCT —
                // unbounded on the ingest hot path, and silently truncated
                // (missed versions) on a deployment that caps hits. One
                // author's d-set is bounded.
                for ((ka, ks) in addressable.groupBy { it.first to it.second }) {
                    val (kind, author) = ka
                    val ds = ks.mapNotNull { it.third }.filter { it.isNotEmpty() }.distinct()
                    val queries =
                        ds.chunked(CHECK_CHUNK).map { chunk -> EventQuery(kinds = listOf(kind), authors = listOf(author), tags = mapOf("d" to chunk)) } +
                            // Empty d: a stored version with NO d tag carries no "d:"
                            // pair in tag_index, so the d-keyed query above can never
                            // recall it. Go broad by (kind, author) — same fallback as
                            // putIfNewer and the mixed preload; bounded to one author.
                            listOfNotNull(EventQuery(kinds = listOf(kind), authors = listOf(author)).takeIf { ks.any { it.third.isNullOrEmpty() } })
                    for (q in queries) add(if (kind in WHOLE_DOC_KINDS) ({ gate.withPermit { index.search(q.copy(headersOnly = true)) } }) else ({ versionReads.addressable(q, kind, author, gate) }))
                }
            }
        val existing = HashMap<Triple<Int, String, String?>, MutableList<EventDoc>>()
        // A doc two reads both recall (the broad empty-d read and a d-keyed one) is one version.
        val seen = HashSet<String>()
        // Each read takes its own permits of [gate] (a grouping pair takes two),
        // so the reads themselves are started together and the gate bounds them.
        coroutineScope { reads.map { async { it() } }.awaitAll() }.forEach { docs ->
            docs.forEach { doc ->
                if (!seen.add(doc.id)) return@forEach
                val d = if (doc.kind.isAddressable()) doc.dTagOrEmpty() else null
                existing.getOrPut(Triple(doc.kind, doc.pubkey, d)) { mutableListOf() } += doc
            }
        }
        return existing
    }

    /**
     * Stage C's reads for [owners] (rows of [events] by owner): each owner's tombstones that can
     * guard these events and its vanish requests, as a pair, for every owner.
     */
    private suspend fun readGuards(
        owners: Map<String, List<Int>>,
        events: List<Event>,
        reads: Semaphore,
    ): Map<String, Pair<List<EventDoc>, List<EventDoc>>> {
        // Unflagged owners (GuardOwners) have provably empty guard sets
        // — usually ALL of a content batch, skipping both queries.
        // Gated independently: deleters vastly outnumber vanishers, so
        // the vanish query usually disappears even in a flagged batch.
        val flaggedDeleters = guards.filterFlaggedDeleters(owners.keys)
        val flaggedVanishers = guards.filterFlaggedVanishers(owners.keys)
        // The two guard reads are independent: run together.
        return coroutineScope {
            val tombs =
                if (flaggedDeleters.isEmpty()) {
                    null
                } else {
                    async { tombstoneDocs(owners.filterKeys { it in flaggedDeleters }, events, reads) }
                }
            val vanishes = if (flaggedVanishers.isEmpty()) emptyMap() else guardDocs(flaggedVanishers, RequestToVanishEvent.KIND, reads)
            val tombstones = tombs?.await().orEmpty()
            owners.keys.associateWith { (tombstones[it].orEmpty() to vanishes[it].orEmpty()) }
        }
    }

    /**
     * Every guard event of [kind] for [owners], bucketed by author. One query
     * per [CHECK_CHUNK] of owners; no query carries a limit, so a chunk always
     * comes back whole and one prolific deleter cannot crowd out its chunk.
     * Whole but for the bodies ([EventQuery.headersOnly]): a guard is its tags and
     * its date, and one stored vanish is read by every batch holding its author.
     */
    private suspend fun guardDocs(
        owners: Collection<String>,
        kind: Int,
        gate: Semaphore,
    ): Map<String, List<EventDoc>> =
        owners
            .toList()
            .chunked(CHECK_CHUNK)
            .mapGated(gate) { chunk ->
                index.search(EventQuery(kinds = listOf(kind), authors = chunk, headersOnly = true))
            }.flatten()
            .groupBy { it.pubkey }

    /**
     * The owners' tombstones that can guard THIS batch: those e-tagging one
     * of its ids or a-tagging one of its addresses — the only tombstones
     * `guards.apply` can act on. Every tombstone the owner ever stored was
     * fetched before, as full summaries, per content batch: a heavy deleter
     * (an outbox stream is ~98% kind 5) with 100k stored tombstones made every
     * batch carrying one of their events pull all 100k under the writer lock.
     * Tag-narrowed queries instead, built by [tombstoneQueries] (which the
     * mixed path's preload shares); a doc named by both arrives once.
     */
    private suspend fun tombstoneDocs(
        flagged: Map<String, List<Int>>,
        events: List<Event>,
        gate: Semaphore,
    ): Map<String, List<EventDoc>> =
        tombstoneQueries(flagged.mapValues { (_, rows) -> rows.map { events[it] } }, CHECK_CHUNK)
            .mapGated(gate) { index.search(it) }
            .flatten()
            .distinctBy { it.id }
            .groupBy { it.pubkey }

    internal companion object {
        /**
         * The kinds whose replaced versions are read with ALL THEIR TAGS in stage D, not as
         * stubs, and still without the body ([EventQuery.headersOnly]; a batch replacing 150
         * lists of 3 MB failed on a 512 MB query container, LargeBodyTrustReadsIT): the trust
         * projection's ([com.nosfabrica.vespa.eventstore.trust.TrustProjection]'s
         * `TRUST_KINDS`, which a test holds this to), whose removal reaction reads
         * the card's subject and the list's services off the document itself.
         */
        val WHOLE_DOC_KINDS = setOf(UserAssertionEvent.KIND, TrustProviderListEvent.KIND)

        // Ids/authors/d-tags per check query. Not a result cap — no query here
        // carries a limit — just how wide one round trip is built.
        const val CHECK_CHUNK = DEFAULT_DEDUP_CHUNK

        /**
         * The widest batch whose guards [plan] reads beside its dedup: one [CHECK_CHUNK] of
         * events is one tombstone query and one vanish query, the same reads [commit] would make.
         * A wider batch is a mirror's, mostly duplicates, whose guards are read for the
         * survivors alone, under the lock, as before. A narrow one too, while recent narrow
         * batches have mostly come out of the dedup empty ([EARLY_GUARDS_MIN_SURVIVING]).
         */
        const val EARLY_GUARDS_MAX = CHECK_CHUNK

        /**
         * The least [survivingShare] at which [plan] still reads a narrow batch's guards beside
         * its dedup. The early read costs its guard queries for every batch (under SHARED_STRICT,
         * the default, every owner is flagged: a tombstone and a vanish search), while the locked
         * read costs them only for a batch something survived, since a batch left with nothing
         * never commits. With a share p of batches surviving, reading early wastes 2(1 - p)
         * searches per batch beside the dedup's one existence read. At p = 1/2 that is one search
         * per batch, the price of sparing each surviving batch its second round of reads under
         * the writer lock; below it the waste climbs toward the 3x a stream of all-duplicate
         * batches (a relay syncing from relays it already mirrors) paid. A midpoint of that
         * argument, not a measured optimum.
         *
         * Per BATCH, not per event: a batch with one survivor in twenty needs its guards read just
         * as much as a fresh one, so the share of surviving events would turn the early read off
         * for batches that waste nothing by it.
         */
        const val EARLY_GUARDS_MIN_SURVIVING = 0.5

        /**
         * How far one narrow batch moves [survivingShare]: an exponential moving average over
         * roughly the last 1 / weight batches. At 1/4, three all-duplicate batches turn a fresh
         * stream's early read off (1 -> 0.42) and three batches with survivors turn it back on.
         */
        const val SURVIVING_WEIGHT = 0.25

        /** Counted each time [commit] keeps the guards [plan] read: no locked guard round trip. */
        const val EARLY_GUARDS_KEPT = "guards.early.kept"

        /**
         * Stage B's dedup chunk width alone (guard/version queries keep
         * [CHECK_CHUNK]). Measured (benchmark/README.md, dedup A/B): throughput
         * still climbs at 2000 ids/chunk (~1.5x), but wider queries occupy the
         * engine longer and starve reads — so the default stays at the width
         * the REQ-latency A/B was measured at, and `VESPA_DEDUP_CHUNK` lets a
         * sync-speed-first deployment widen it (`EngineTuning.dedupChunk`
         * sets it strictly, for the process — see [StoreKnobs]).
         */
        val DEDUP_CHUNK: Int get() = StoreKnobs.dedupChunk.value
    }
}

/**
 * The kind-5 queries that recall every tombstone [owned]'s owners stored
 * against [owned]'s own events: per chunk of [chunk] owners, their events'
 * ids (`e`) and addresses (`a`), each chunked by [chunk] too. [owned] is keyed
 * by OWNER ([owner], the gift-wrap recipient for kind 1059), which is the
 * author of any tombstone that can cover the event.
 *
 * EACH OWNER CHUNK CARRIES ONLY ITS OWN EVENTS' KEYS, and both sides are
 * chunked. Two ways to get this wrong, and the record path has had both (the
 * mixed path's preload had the first until it came here):
 *
 *  - The batch's ids UNCHUNKED. A 20,000-event batch — the size a mirror
 *    feeds, and the size the bulk paths exist for — compiled one YQL holding
 *    20,000 `tag_index contains "e:<64-hex>"` terms, ~1.4 MB of query
 *    text, under the writer lock, once per owner chunk.
 *  - Chunked but CROSSED. Pairing every owner chunk with every id chunk is
 *    the cartesian product: 6 queries became 240 for that same batch, and
 *    8,000 for a 100k one — the overwhelming majority matching nothing,
 *    because an owner chunk was paired with ids nobody in it authored.
 *
 * NIP-09 is same-owner-only ([Deletions.isDeleted]), so a tombstone by owner
 * X can only cover X's own events: pairing X's chunk with X's keys loses
 * nothing and makes the query count LINEAR in the batch. No query carries a
 * limit: each feeds a write decision, which reads tags and dates and no body.
 */
internal fun tombstoneQueries(
    owned: Map<String, List<Event>>,
    chunk: Int,
): List<EventQuery> =
    owned.entries.chunked(chunk).flatMap { owners ->
        val authors = owners.map { it.key }
        val evs = owners.flatMap { it.value }
        buildList {
            evs.map { it.id }.distinct().chunked(chunk).forEach {
                add(EventQuery(kinds = listOf(DeletionRequestEvent.KIND), authors = authors, tags = mapOf("e" to it), headersOnly = true))
            }
            evs.mapNotNull { it.addressTagOrNull() }.distinct().chunked(chunk).forEach {
                add(EventQuery(kinds = listOf(DeletionRequestEvent.KIND), authors = authors, tags = mapOf("a" to it), headersOnly = true))
            }
        }
    }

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
import com.nosfabrica.vespa.eventstore.engine.async.retryingSweep
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.ingest.Rejections
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.owner
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit

/**
 * The bulk path for a batch that CONTAINS deletions/vanishes (pure-record
 * batches take [BulkRecordInsert]). Run-splitting on every kind 5/62 would
 * collapse ingest to per-event speed (an outbox stream is ~98% kind 5), so
 * instead: batch-read the working set, REPLAY the sequential
 * [EventAdmission] rules against an in-memory snapshot (preserving
 * intra-batch ordering for free), then write the net diff in bulk. Correct by
 * construction — the replay runs the same code the per-event path does. Runs
 * under the writer lock, so query-then-write stays atomic.
 *
 * ONE ERASE IS NOT REPLAYED IN MEMORY: a vanish's sweep of the owner's stored
 * history. That history is unbounded, so it is never preloaded; the replay
 * sweeps what the snapshot holds, and [run] then applies the vanish to the
 * real index through [Deletions.applyVanish] — the per-event path's own paged
 * sweep — before it writes the batch's survivors (see [run] for why that order
 * is exact).
 */
internal class BulkMixedInsert(
    private val index: EventIndex,
    private val relay: NormalizedRelayUrl?,
    private val nowSecs: () -> Long,
    private val guards: GuardOwners,
    /** The store's own sweep page size: a vanish in the batch sweeps the snapshot, and then the index, through it. */
    private val sweepPage: Int,
    /** Addresses whose sweep a failed write left owing — see [OwedSweeps]. */
    private val owed: OwedSweeps = OwedSweeps(),
    /** The other urls this relay answers at, inside NIP-62's scope like [relay]. */
    private val aliases: Set<NormalizedRelayUrl> = emptySet(),
) {
    /** The vanish erase against the REAL index — the per-event path's paged [Deletions.sweep]. */
    private val erase = Deletions(index, relay, sweepPage, aliases)

    /**
     * Preload, replay, write the diff. Callers hold the store's writer lock across the whole run,
     * which counts as one guard write ([GuardOwners.writingGuards]): its batch carries a kind 5 or 62.
     */
    suspend fun run(events: List<Event>): List<IEventStore.InsertOutcome> = guards.writingGuards { replayAndWrite(events) }

    private suspend fun replayAndWrite(events: List<Event>): List<IEventStore.InsertOutcome> {
        val snapshot = InMemoryEventIndex()
        preloadWorkingSet(snapshot, events)
        val beforeDocs = snapshot.search(EventQuery())
        val before = beforeDocs.mapTo(HashSet()) { it.id }
        // The exact per-event rules, over the snapshot — the SAME class the
        // per-event path runs, so the two cannot drift. Its guards are the
        // snapshot's own (SHARED_STRICT: no cache, probe every time), built
        // without reading the environment ([GuardOwners.forReplay]).
        val replay = EventAdmission(snapshot, Deletions(snapshot, relay, sweepPage, aliases), GuardOwners.forReplay(snapshot), nowSecs)
        val outcomes = events.map { replay.tryAdmit(it) }
        val after = snapshot.search(EventQuery())
        val afterIds = after.mapTo(HashSet()) { it.id }
        // The removed DOCS (not just ids) were preloaded into the snapshot, so
        // removeDocs lets the projection react without re-reading each one.
        val removed = beforeDocs.filter { it.id !in afterIds }
        val added = after.filter { it.id !in before }
        // The surviving RECORDS land first, before the versions they supersede
        // are removed: removing first left a superseded address holding
        // neither version until the put, and for good when the put failed —
        // nobody re-offers the old one. A failure after them leaves a stale
        // extra version, which the address then owes a sweep ([OwedSweeps]). The
        // GUARDS (kind 5 / 62) are the opposite case and still land last,
        // after the erase they stand for: a tombstone stored over a removal
        // that then failed would be a deletion recorded and never enforced, and
        // its re-offer would come back a duplicate.
        val (guardsAdded, records) = added.partition { it.kind == DeletionRequestEvent.KIND || it.kind == RequestToVanishEvent.KIND }
        // A failure from the first record write to the last removal is
        // remembered per address, as on the record path ([OwedSweeps]): the
        // re-offered winners come back duplicates and would never sweep.
        val touched = (records + removed).mapNotNullTo(LinkedHashSet()) { OwedSweeps.addressOf(it) }
        // Newest ADMITTED vanish per owner — see the erase below.
        val vanishes =
            outcomes
                .zip(events)
                .mapNotNull { (outcome, e) -> (e as? RequestToVanishEvent)?.takeIf { outcome is IEventStore.InsertOutcome.Accepted && it.vanishesFrom(relay, aliases) } }
                .groupBy { it.pubKey }
                .values
                .map { owned -> owned.maxBy { it.createdAt } }
        // NOTHING TO ERASE BETWEEN THEM — no removal, no vanish (a kind 5 naming
        // nothing stored, the common outbox case): the guards' "after the erase"
        // has nothing to come after, so records and guards go in ONE pipelined
        // write instead of two round trips.
        val together = removed.isEmpty() && vanishes.isEmpty()
        // The guards' owners are noted BEFORE any write that can store a guard: a write that
        // lands and then fails stored it all the same, and its re-offer is a duplicate, which
        // notes nothing (the per-event path does the same, [EventAdmission]). Over-flagging, for
        // a write that never landed, only costs the owner's events a probe ([GuardOwners]).
        guardsAdded.forEach {
            when (it.kind) {
                DeletionRequestEvent.KIND -> guards.noteDeletionStored(it.pubkey)
                RequestToVanishEvent.KIND -> guards.noteVanishStored(it.pubkey)
            }
        }
        try {
            writeRecords(if (together) records + guardsAdded else records, removed)
        } catch (t: Throwable) {
            owed.owe(touched)
            throw t
        }
        // The replay read every version of the records' addresses and its
        // putIfNewer swept all but the winner, so those owe nothing now; an
        // owed address re-offered as a duplicate is settled here.
        owed.clear(records.mapNotNull { OwedSweeps.addressOf(it) })
        owed.settle(index, events.filter { it !is DeletionRequestEvent && it !is RequestToVanishEvent })
        // The vanishes' erase of what the snapshot never held. Per owner, the
        // newest ADMITTED vanish covering this relay decides it: each one
        // erases the owner's stored history strictly before its own created_at
        // ([Deletions.applyVanish]), so for documents stored BEFORE this batch
        // the union is the newest one's window, whatever the batch order.
        // Applied after the removes and BEFORE the requests are put, which is
        // what makes it exact: the replay already decided every event of this
        // batch with the same rule (an owner's event inside a window was erased
        // or VANISHED there, so no record put above is inside one, and one at
        // the vanish's own second, ahead of it, is outside every window; an
        // older request a newer window covers is put after). Paged by [sweepPage], so neither the read nor
        // the remove is ever the whole history, and a deployment that caps
        // unlimited hits cannot cut it short: the preload query this replaced
        // came back truncated there, and the vanish was reported Accepted over
        // the rest.
        vanishes.forEach { erase.applyVanish(it) }
        if (guardsAdded.isNotEmpty() && !together) index.putAll(guardsAdded)
        return outcomes
    }

    /** The surviving records, then the removals the replay decided — retried in place ([retryingSweep]). */
    private suspend fun writeRecords(
        records: List<EventDoc>,
        removed: List<EventDoc>,
    ) {
        if (records.isNotEmpty()) index.putAll(records)
        // On an ADDRESS-KEYED index a record put above already replaced its
        // address's stored version in place, and removing that version — by
        // its address, the only docid it has — removed the WINNER: the
        // address ended empty while the event was answered Accepted (a kind 5
        // and a newer version of a stored address in one batch). So a version
        // whose address a record was just put at is not removed; every other
        // removal (an erased address, a deleted id) still is.
        val sweep =
            if (index.supersedesViaPut && records.isNotEmpty()) {
                val putAt = records.mapNotNullTo(HashSet()) { it.addressOrNull() }
                removed.filter { it.addressOrNull() !in putAt }
            } else {
                removed
            }
        if (sweep.isNotEmpty()) retryingSweep { index.removeDocs(sweep) }
    }

    /**
     * Load every stored doc [run]'s replay could read — a SUPERSET of what the
     * per-event insert's queries touch: existing ids, the owners'
     * tombstones/vanishes, address versions and deletion a-tag targets. Fanned
     * out as independent reads; the replay then needs no further I/O. NOT a
     * vanish owner's history: [run] erases that from the index, paged, after
     * the replay — nothing the replay DECIDES reads it (dedup, guards and
     * supersession each have their own preload above).
     */
    private suspend fun preloadWorkingSet(
        snapshot: InMemoryEventIndex,
        events: List<Event>,
    ) {
        val deletions = events.filterIsInstance<DeletionRequestEvent>()
        val owners = events.map { it.owner() }.distinct()
        val batchIds = events.map { it.id }
        val records = events.filter { it !is DeletionRequestEvent && it !is RequestToVanishEvent }
        // Only owners with a provably stored tombstone/vanish (GuardOwners) can
        // guard this batch; everyone else's probes come back empty, so skip
        // them — turning ~3 heavy queries/owner-chunk into zero. Gated per
        // guard kind, same as the per-event path and BulkRecordInsert.
        val flaggedDeleters = guards.filterFlaggedDeleters(owners)
        val flaggedVanishers = guards.filterFlaggedVanishers(owners)

        // One read per entry. A plain query reads full documents; a VERSION
        // read of a kind no decorator reacts to by reading the document reads
        // STUBS instead ([VersionReads]: id, created_at, d — all the replay's
        // supersession, deletion and vanish rules read of a stored version, and
        // all `removeDocs` needs of one it removes). The whole documents were a
        // stored kind 3's 50-500 KB of tags, read under both locks for every
        // batch of two or more carrying a kind 5 (BULK_MIN): the per-event path
        // such a batch used to take reads stubs.
        val versionReads = VersionReads(index)
        val reads = ArrayList<suspend () -> List<EventDoc>>()
        // One bound for every preload read, a grouping pair's two queries
        // included: each takes its own permit (see BulkRecordInsert.commit).
        val gate = Semaphore(QUERY_FANOUT)

        fun versions(
            q: EventQuery,
            kind: Int,
        ) {
            val author = q.authors.singleOrNull()

            fun read(block: suspend () -> List<EventDoc>) {
                reads += block
            }
            when {
                kind in BulkRecordInsert.WHOLE_DOC_KINDS -> read { gate.withPermit { index.search(q.copy(headersOnly = true)) } }

                kind.isAddressable() && author != null -> read { versionReads.addressable(q, kind, author, gate) }

                // Plain replaceables by author chunk: the groupings take no
                // `until`, so a deletion target's read is its whole address — a
                // superset, which the replay's own `until` narrows.
                !kind.isAddressable() && q.tags.isEmpty() -> read { versionReads.replaceable(kind, q.authors, gate) }

                else -> read { gate.withPermit { index.search(q) } }
            }
        }

        val queries =
            buildList {
                // Existing docs by id: batch ids + every deletion's e-tag targets. No body:
                // the replay matches, removes and reacts on the rest, and rewrites none of them.
                batchIds.distinct().chunked(PRELOAD_CHUNK).forEach { add(EventQuery(ids = it, headersOnly = true)) }
                // The targets only as far as a deletion's author OWNS them, which is all the replay
                // may touch: one kind 5 naming 2,000 other people's follow lists had every one of
                // them read here, tags and all, under both locks, to delete none.
                deletions
                    .flatMap { del -> del.deleteEventIds().map { it to del.pubKey } }
                    .distinct()
                    .chunked(PRELOAD_CHUNK)
                    .forEach { named -> add(EventQuery(ids = named.map { it.first }.distinct(), owners = named.map { it.second }.distinct(), headersOnly = true)) }

                // Guards: the flagged owners' stored tombstones targeting THEIR
                // OWN records in this batch (NIP-09 is same-owner-only, and a
                // kind 5/62 is immune, so nobody else's ids can be covered), in
                // the record path's shape — see [tombstoneQueries]. This sent the
                // WHOLE batch's ids and addresses, unchunked, in every owner
                // chunk's query: one YQL per chunk as wide as the batch, under
                // both locks. Then their vanishes.
                val flagged = flaggedDeleters.toHashSet()
                addAll(tombstoneQueries(records.filter { it.owner() in flagged }.groupBy { it.owner() }, PRELOAD_CHUNK))
                flaggedVanishers.chunked(PRELOAD_CHUNK).forEach { auth ->
                    add(EventQuery(kinds = listOf(RequestToVanishEvent.KIND), authors = auth, headersOnly = true))
                }

                // Supersession: existing versions of every record address (same
                // shapes as currentVersions — replaceable by (kind, authors),
                // addressable by (kind, author, d-tags), empty-d stays broad).
                for ((kind, evs) in records.filter { it.kind.isReplaceable() && !it.kind.isAddressable() }.groupBy { it.kind }) {
                    evs
                        .map { it.pubKey }
                        .distinct()
                        .chunked(PRELOAD_CHUNK)
                        .forEach { versions(EventQuery(kinds = listOf(kind), authors = it), kind) }
                }
                for ((ka, evs) in records.filter { it.kind.isAddressable() }.groupBy { it.kind to it.pubKey }) {
                    val ds = evs.mapNotNull { it.tags.dTag() }.distinct()
                    ds.chunked(PRELOAD_CHUNK).forEach { versions(EventQuery(kinds = listOf(ka.first), authors = listOf(ka.second), tags = mapOf("d" to it)), ka.first) }
                    if (evs.any { it.tags.dTag().isNullOrEmpty() }) versions(EventQuery(kinds = listOf(ka.first), authors = listOf(ka.second)), ka.first)
                }

                // Deletion a-tag targets, exactly the set the replay can touch
                // (Deletions.applyDeletion): SAME-OWNER addresses only — a
                // cross-author kind 5 is stored but inert, and preloading the
                // addresses it names pulled a whole foreign (kind, author)
                // corpus into the snapshot under both locks (a kind 5 naming
                // one provider's 30382 address fetched that provider's 242k
                // cards, then deleted none of them); narrowed by non-empty d,
                // the same pushdown the per-event path and putIfNewer apply;
                // and no newer than the deletion itself, which is the replay's
                // own `until`. Grouped by kind and chunked by author like the
                // other preload shapes, save the empty-d ones below.
                val ownAddresses =
                    deletions.flatMap { del ->
                        del
                            .deleteAddresses()
                            .filter { it.pubKeyHex == del.pubKey && (it.kind.isAddressable() || it.kind.isReplaceable()) }
                            .map { it to del.createdAt }
                    }
                // Replaceable kinds, and addressable ones with an empty d (no
                // "d:" pair to match on): by (kind, author), up to the newest
                // deletion naming that pair.
                ownAddresses
                    .filter { (a, _) -> !a.kind.isAddressable() || a.dTag.isEmpty() }
                    .groupBy({ (a, _) -> a.kind to a.pubKeyHex }, { (_, at) -> at })
                    .entries
                    .groupBy({ it.key.first }, { it.key.second to it.value.max() })
                    .forEach { (kind, authorsAt) ->
                        // An addressable kind an author at a time: their versions are read as stubs
                        // off an id walk, which names one author ([VersionReads.addressable]). Two in
                        // one query fell through to every document of the kind both ever wrote.
                        authorsAt.chunked(if (kind.isAddressable()) 1 else PRELOAD_CHUNK).forEach { chunk ->
                            versions(EventQuery(kinds = listOf(kind), authors = chunk.map { it.first }, until = chunk.maxOf { it.second }), kind)
                        }
                    }
                // Addressable with a d: by (kind, author, d-tags).
                ownAddresses
                    .filter { (a, _) -> a.kind.isAddressable() && a.dTag.isNotEmpty() }
                    .groupBy({ (a, _) -> a.kind to a.pubKeyHex }, { (a, at) -> a.dTag to at })
                    .forEach { (ka, dsAt) ->
                        val until = dsAt.maxOf { it.second }
                        dsAt.map { it.first }.distinct().chunked(PRELOAD_CHUNK).forEach { ds ->
                            versions(EventQuery(kinds = listOf(ka.first), authors = listOf(ka.second), tags = mapOf("d" to ds), until = until), ka.first)
                        }
                    }
            }

        IngestStats.timed("preload") {
            // Every preload query feeds a WRITE decision (dedup, guards, supersession,
            // vanish scope), so none of them carries a limit.
            // A version read may hand back a STUB of a document the id read
            // above also returned in full; either is the same version to the replay.
            val all = ArrayList<suspend () -> List<EventDoc>>()
            queries.forEach { q -> all += suspend { gate.withPermit { index.search(q) } } }
            all += reads
            coroutineScope { all.map { async { it() } }.awaitAll() }.forEach { page -> page.forEach { snapshot.put(it) } }
        }
    }

    private companion object {
        // Ids/authors/d-tags per preload query. Not a result cap — these queries
        // carry no limit — just how wide one round trip is built.
        const val PRELOAD_CHUNK = 500
    }
}

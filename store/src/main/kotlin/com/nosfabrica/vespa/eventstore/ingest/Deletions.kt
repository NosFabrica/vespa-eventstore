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
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.addressTagOrNull
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.core.isReplaceable
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.owner
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive

/**
 * NIP-09 (deletion request) and NIP-62 (request to vanish) enforcement, plus
 * the paged [sweep] every bulk erase runs on. Every method must be called
 * under the store's writer lock — query-then-write is only atomic there. For
 * [sweep] that means each ROUND: a caller may hold the lock across the whole
 * sweep, or hand in a `round` wrapper that takes it per round.
 */
internal class Deletions(
    private val index: EventIndex,
    private val relay: NormalizedRelayUrl?,
    /**
     * Events removed per [sweep] round. A sweep re-runs its query until it
     * comes back empty, so this bounds how many matches are held at once, NOT
     * how many get deleted — without it a vanish over a prolific author would
     * materialize every doomed event in one list.
     */
    private val sweepPage: Int,
    /** The other urls this relay answers at; a vanish naming one is a vanish from [relay]. */
    private val aliases: Set<NormalizedRelayUrl> = emptySet(),
) {
    /** How an a-tag deletion reads its victims: as stubs, unless a decorator needs them whole. */
    private val versionReads = VersionReads(index)

    /**
     * NIP-09: a kind 5 authored by this event's OWNER, e/a-tagging it, with
     * created_at >= the event's, blocks the insert. Both target styles are
     * time-guarded.
     */
    suspend fun isDeleted(event: Event): Boolean {
        // Deletion requests and vanish requests are immune to kind-5 tombstones.
        if (event is DeletionRequestEvent || event is RequestToVanishEvent) return false
        val owner = event.owner()

        // An EXISTENCE probe on the insert hot path, answered by the engine's
        // COUNT rather than a page: a `limit 1` search read the matching kind 5
        // as a whole document — its summary off the document store — to learn
        // only that one exists. The count is a grouping over the same match set
        // (unranked: no rank phase, no recency planning, no summary at all),
        // exact, and schema-independent, which an attribute-only summary is
        // not. Still stamped unranked (the sweeps' convention), so a profile
        // that would plan a window never takes it.
        suspend fun deletionExists(
            tagKey: String,
            value: String,
        ): Boolean =
            index.count(
                EventQuery(
                    kinds = listOf(DeletionRequestEvent.KIND),
                    authors = listOf(owner),
                    tags = mapOf(tagKey to listOf(value)),
                    since = event.createdAt,
                    ranking = EventYql.RANK_UNRANKED,
                ),
            ) > 0
        val address = event.addressTagOrNull() ?: return deletionExists("e", event.id)
        // A replaceable or addressable event has TWO independent probes, and
        // this runs under the writer lock: send them together, so the insert
        // waits one round trip, not two. Either one answering true blocks it,
        // the same verdict the sequential pair gave.
        //
        // The address probe's FAILURE is held as a value, not thrown into the
        // scope: thrown, it cancelled the id probe and failed the insert even
        // when the id probe had already answered true — a verdict that needs no
        // second answer. It is rethrown only when the id probe says false and
        // the address probe is the one that decides.
        return coroutineScope {
            val byAddress = async { runCatching { deletionExists("a", address) } }
            if (deletionExists("e", event.id)) {
                byAddress.cancel()
                true
            } else {
                byAddress.await().getOrThrow()
            }
        }
    }

    /** NIP-62: a stored vanish request by this event's OWNER covering [relay] or an alias blocks their events up to its time. */
    suspend fun isVanished(event: Event): Boolean {
        val vanishes = index.search(EventQuery(kinds = listOf(RequestToVanishEvent.KIND), authors = listOf(event.owner()), since = event.createdAt, headersOnly = true))
        return vanishes.any { doc -> (doc.toEvent() as? RequestToVanishEvent)?.vanishesFrom(relay, aliases) == true }
    }

    /**
     * NIP-09 enforcement: erase this kind 5's targets — by id when the doc's
     * OWNER is the deletion author (a recipient deletes gift-wraps sent to
     * them), by address (addressable AND replaceable kinds) up to the
     * deletion's created_at, same author only. The caller stores the event
     * itself afterwards, as the tombstone.
     */
    suspend fun applyDeletion(ev: DeletionRequestEvent) {
        // Deletions routinely carry dozens of e-tags: resolve them in one
        // bounded-concurrent read and remove the victims in ONE pipelined
        // removeDocs — which also hands the trust projection its batch react.
        //
        // STUBS, not documents (EventIndex.stubs: id, kind, author, owner,
        // created_at, and the d an address-keyed docid needs): all the match
        // below and removeDocs read of a victim, as the a-tag victims below are
        // read. A deleted kind 3 is 50-500 KB of tags, read here under the
        // writer lock to be thrown away. A victim whose removal a decorator
        // reacts to by reading the document (a 30382 card, a 10040: the trust
        // projection's) is read again with its tags, in one query for them all,
        // and never its body, which its author chose the size of.
        val byId =
            index
                .stubs(ev.deleteEventIds())
                // Kind 5 against a kind 5 or a kind 62 has no effect.
                .filter { it.kind != DeletionRequestEvent.KIND && it.kind != RequestToVanishEvent.KIND }
                .filter { it.owner == ev.pubKey }
                .let { stubs ->
                    val (whole, stubbed) = stubs.partition { it.kind in BulkRecordInsert.WHOLE_DOC_KINDS }
                    // A card removed between the two reads is simply not removed here.
                    stubbed +
                        whole
                            .chunked(BulkRecordInsert.CHECK_CHUNK)
                            .mapBounded(TARGET_GET_FANOUT) { chunk ->
                                index.search(EventQuery(ids = chunk.map { it.id }, kinds = BulkRecordInsert.WHOLE_DOC_KINDS.toList(), headersOnly = true))
                            }.flatten()
                }
        if (byId.isNotEmpty()) index.removeDocs(byId)
        // A-tag targets: the queries are independent, so they run
        // bounded-concurrent and their victims are removed in ONE pipelined
        // call. A kind 5 may carry dozens of a-tags, and this whole method runs
        // under the store's single writer lock — a query per address in series
        // held every other writer out for the sum of them, and handed the trust
        // projection one react per address instead of one per deletion.
        val victims =
            ev
                .deleteAddresses()
                .filter { it.pubKeyHex == ev.pubKey && (it.kind.isAddressable() || it.kind.isReplaceable()) }
                .distinctBy { Triple(it.kind, it.pubKeyHex, it.dTag) }
                .mapBounded(TARGET_GET_FANOUT) { address ->
                    val byAuthor = EventQuery(kinds = listOf(address.kind), authors = listOf(address.pubKeyHex), until = ev.createdAt)
                    // Narrow by non-empty d — the same pushdown EventIndex.putIfNewer
                    // and both bulk preloads apply. Without it, deleting ONE address
                    // pulls back every OTHER address of that kind by the same author as
                    // full docs, in one list, under the writer lock, to keep at most one
                    // (a trust service holds ~150k 30382s). Broad stays correct for the
                    // two cases a d-keyed query cannot serve: replaceable kinds have ONE
                    // address whatever the a-tag's d part, and an empty d carries no
                    // "d:" pair in tag_index to match on.
                    val keyed = address.kind.isAddressable() && address.dTag.isNotEmpty()
                    val q = if (keyed) byAuthor.copy(tags = mapOf("d" to listOf(address.dTag))) else byAuthor
                    // STUBS, not documents (id, created_at and the first d off the id walk;
                    // kind and author from the address): all the match below and
                    // removeDocs read of a victim — the store's own putIfNewer sweeps its
                    // replaced versions the same way. A deleted kind 3 is 50-500 KB of
                    // tags, read here under the writer lock to be thrown away. Whole only
                    // where a decorator reacts to the removal by reading the document.
                    (if (address.kind in BulkRecordInsert.WHOLE_DOC_KINDS) index.search(q.copy(headersOnly = true)) else versionReads.walked(q, address.kind, address.pubKeyHex))
                        // Still the exact match: it normalizes missing == empty d.
                        .filter { !address.kind.isAddressable() || it.dTagOrEmpty() == address.dTag }
                }.flatten()
                // Two a-tags can name overlapping match sets (a replaceable kind
                // ignores the d part), and removeDocs must not carry a doc twice.
                .distinctBy { it.id }
        if (victims.isNotEmpty()) index.removeDocs(victims)
    }

    /**
     * NIP-62 enforcement: when the request covers [relay] or an alias, erase the owner's
     * history STRICTLY BEFORE its created_at, as Quartz's STORE-D07 (and its
     * SQLite trigger, `created_at < NEW.created_at`) draws the horizon: an
     * event already stored at the request's own second survives it. Blocking
     * stays INCLUSIVE ([isVanished], and the bulk guard's `<=`): an event at
     * that second offered afterwards is refused, so the asymmetry is Quartz's.
     * Every vanish erase runs through here: the per-event path, the mixed
     * batch's replay over its snapshot and its erase of the real index. The
     * request itself is only stored after this runs.
     */
    suspend fun applyVanish(ev: RequestToVanishEvent) {
        if (!ev.vanishesFrom(relay, aliases)) return
        sweep(EventQuery(owners = listOf(ev.pubKey), until = ev.createdAt - 1))
    }

    /**
     * Remove every match, [sweepPage] at a time, until the query comes back
     * empty. No offset: each round re-runs the SAME query, and the removes
     * shrink the match set, so the next round naturally sees the next batch.
     * (Offset paging would be wrong — deleting under an offset skips rows.)
     *
     * The caller holds the writer lock across the WHOLE sweep (a vanish inside
     * its own admission, an admin delete, a mixed batch's replay): each round
     * re-matches what is left, which is only correct while nothing else
     * writes. The expiry sweep, which releases its locks between pages, walks
     * instead — [sweepWalk].
     *
     * Every round re-matches and re-sorts the whole remaining set, so a sweep
     * of N costs O(N² / page) matching. [sweepWalk] does not; these callers
     * keep this loop because their match set is bounded by one owner or one
     * filter, and because a walk's read happens outside a hold, which only a
     * sweep that may release between pages can use.
     *
     * Cancellation is checked before every round. Nothing else in the loop is
     * guaranteed to: an uncontended `Mutex.lock` returns without suspending,
     * and an index that answers without suspending (the in-memory reference)
     * never reaches a cancellation point, so a cancelled sweep would run to
     * its end.
     */
    suspend fun sweep(q: EventQuery) {
        val paged = paged(q)
        var lastPage: Set<String>? = null
        repeat(MAX_SWEEP_ROUNDS) {
            currentCoroutineContext().ensureActive()
            val removed = sweepRound(paged, lastPage) ?: return
            // A limit'd delete is satisfied by its first page.
            if (q.limit != null) return
            lastPage = removed
        }
        // Loud, not silent: the caller (a vanish, an expiry pass, an admin
        // delete) must not believe the sweep completed.
        error("sweep did not drain after $MAX_SWEEP_ROUNDS rounds of ${paged.limit} for $q")
    }

    /**
     * A MULTI-FILTER erase, `delete(filters)`'s: the UNION of each query's match
     * set, every one evaluated on the state the erase began with — SQLite's one
     * `DELETE … WHERE row_id IN (subq1 UNION subq2)` (STORE-F07, with STORE-D08's
     * per-filter limit). Same lock rule as [sweep]: the caller holds it across
     * the whole call.
     *
     * A LIMITED query is what makes the order matter: its match set is "the
     * first N of what is stored", so swept after a sibling had already removed
     * rows, it took the next N instead and the erase removed more than the
     * union (two identical limit-2 filters removed four). So every limited
     * query reads its one page FIRST, before anything is removed, and the union
     * of those pages goes in one removal. The unlimited ones then keep the paged
     * [sweep]: "every match" is the same set whatever a limited sibling took
     * first, since the rows it removed are matches either way, and paging is
     * what keeps an unlimited match set out of one list.
     */
    suspend fun sweepUnion(queries: List<EventQuery>) {
        val (limited, unlimited) = queries.partition { it.limit != null }
        if (limited.isNotEmpty()) {
            currentCoroutineContext().ensureActive()
            // Every page read before the first removal: that is the point.
            val pages = limited.map { index.search(paged(it)) }
            val union = pages.flatten().distinctBy { it.id }
            // The docs are in hand, as in a sweep round — removeDocs lets the
            // trust projection react without a get per id.
            if (union.isNotEmpty()) index.removeDocs(union)
        }
        unlimited.forEach { sweep(it) }
    }

    /**
     * [q] as one [sweep] round reads it. The caller's own limit, if any, decides
     * whether one page is the whole job, so page on q.limit rather than sweepPage.
     * Plain sweeps stamp RANK_UNRANKED to opt out of the recency planner's count
     * probes — a sweep wants ANY page — which compiles to identical YQL.
     * `headersOnly`: a removal, and the projection's reaction to one, reads no body.
     */
    private fun paged(q: EventQuery): EventQuery =
        if (q.search == null && q.ranking == null) {
            q.copy(limit = q.limit ?: sweepPage, ranking = EventYql.RANK_UNRANKED, headersOnly = true)
        } else {
            q.copy(limit = q.limit ?: sweepPage, headersOnly = true)
        }

    /**
     * ONE ROUND of [sweep]: read a page of [paged], remove exactly it, and
     * return its ids — or null when the page came back empty and the sweep is
     * done. [previous] is the page the last round removed.
     */
    private suspend fun sweepRound(
        paged: EventQuery,
        previous: Set<String>?,
    ): Set<String>? {
        val page = index.search(paged)
        if (page.isEmpty()) return null
        val ids = page.mapTo(HashSet()) { it.id }
        // An acked remove is visible to search (the EventIndex contract), so
        // a page identical to the one just removed means the deletes are not
        // landing. Returning silently would report a vanish/delete as
        // enforced while the events are still served.
        check(ids != previous) { "sweep is not shrinking: ${ids.size} matches for $paged survived their own removal" }
        // The docs are already in hand — removeDocs lets the trust
        // projection react without a get per id.
        index.removeDocs(page)
        return ids
    }

    /**
     * Remove every match of [q] by WALKING it once — [EventIndex.visitIds], the
     * engine's `created_at`-sliced cursor over the attribute-only `idtime`
     * summary — and removing it [page] ids at a time, each batch inside one
     * [hold]. The expiry sweep's primitive (`NostrSemanticsStore.deleteExpiredEvents`).
     *
     * WHY A WALK, not [sweep]'s re-query: a round of [sweep] matches and sorts
     * everything still left to return the newest page, so a backlog of N costs
     * O(N² / page) matching, its `order by` invites the sorting degrader, and
     * every page is read as FULL documents. The walk reads each slice once
     * (`VespaEventIndex.visitIdsByCursor`, about one page per slice since #209,
     * and a page the engine cut is asked again, never kept), projects only `id, created_at`, and the
     * removes go by id: [EventIndex.removeAll], which the trust projection
     * answers by reading back FULL documents only for its own kinds, the one
     * place a removal needs them.
     *
     * WHY ONLY FOR A FIXED MATCH SET. The walk's reads happen OUTSIDE [hold];
     * only the removes are inside it. That is sound when the match set cannot
     * grow behind the cursor in a way the caller must catch — the expiry
     * sweep's fixed cutoff — and when removing a stale id is harmless: an
     * event is immutable per id, so an id that matched still matches, and one
     * removed since by someone else is a no-op remove. A filter delete or a
     * vanish needs the read and the write in one hold; they use [sweep].
     *
     * [remove] removes one batch, inside its hold, and returns the ids it
     * removed: [EventIndex.removeAll] for the trust pass; for the plain pass,
     * a remover that leaves the trust kinds stored, which it may not remove
     * without the trust gate (`NostrSemanticsStore.removeAllButTrust`).
     *
     * [before] sees each batch ahead of its hold and returns the ids to remove: where
     * `NostrSemanticsStore.eraseAuthor` hands the caller what is about to go.
     *
     * Cancellation is checked before every batch. The first batch's removes
     * are checked to have landed (an acked remove is visible, the EventIndex
     * contract): a broken engine then fails the sweep loudly instead of
     * reporting it done with every event still stored — one id read per
     * sweep rather than per page, since a remove that is dropped is dropped
     * for every page alike.
     */
    suspend fun sweepWalk(
        q: EventQuery,
        page: Int,
        remove: suspend (List<String>) -> List<String>,
        before: suspend (List<String>) -> List<String> = { it },
        hold: suspend (suspend () -> Unit) -> Unit,
    ) {
        require(page >= 1) { "sweep page $page is below 1" }
        var verified = false
        index.visitIds(q) { refs ->
            for (batch in refs.chunked(page)) {
                currentCoroutineContext().ensureActive()
                val ids = before(batch.map { it.id })
                if (ids.isEmpty()) continue
                hold {
                    val doomed = remove(ids)
                    if (doomed.isNotEmpty()) {
                        if (!verified) {
                            val survived = index.existingIds(doomed)
                            check(survived.isEmpty()) { "sweep is not landing: ${survived.size} of ${doomed.size} removed ids for $q are still stored" }
                            verified = true
                        }
                    }
                }
            }
            true
        }
    }

    private companion object {
        // Runaway backstop, not a delete cap: the non-shrinking case is caught
        // earlier, after ONE repeated page.
        const val MAX_SWEEP_ROUNDS = 10_000

        // Concurrent reads when resolving a kind 5's targets: its a-tag
        // queries, and the whole-document gets of its trust-kind e-tag
        // victims. Light reads, so this floats above QUERY_FANOUT.
        const val TARGET_GET_FANOUT = 16
    }
}

/**
 * NIP-62's scope for a relay known by more than one url: the request names [relay], one of
 * [aliases] (another domain pointed at the same server), or every relay. A relay that answers at
 * a name honours a vanish sent to that name.
 */
internal fun RequestToVanishEvent.vanishesFrom(
    relay: NormalizedRelayUrl?,
    aliases: Set<NormalizedRelayUrl>,
): Boolean = shouldVanishFrom(relay) || aliases.any { shouldVanishFrom(it) }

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
import com.nosfabrica.vespa.eventstore.engine.DocsPage
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.LinkScore
import com.nosfabrica.vespa.eventstore.engine.LinkTarget
import com.nosfabrica.vespa.eventstore.engine.LinkWeights
import com.nosfabrica.vespa.eventstore.engine.Ranked
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.VersionCensus
import com.nosfabrica.vespa.eventstore.engine.async.QUERY_FANOUT
import com.nosfabrica.vespa.eventstore.engine.async.mapBounded
import com.nosfabrica.vespa.eventstore.engine.async.retryingSweep
import com.nosfabrica.vespa.eventstore.engine.doc.CellRemoval
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.isAddressable
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import com.vitorpamplona.quartz.utils.EventFactory
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * Maintains the `reputation` parent documents (per-pubkey trust tensors the
 * schema imports into ranking, keyed by the SERVICE that signed each score)
 * as an [EventIndex] DECORATOR: every deletion style — supersession, kind-5,
 * vanish, sweeps — funnels into [put]/[remove] here, so the tensors stay
 * current with ZERO deletion-specific code.
 *
 * A card is ONE cell update on its subject, a removed card one cell remove,
 * both applied at the end of the store COMMIT that wrote them, one pipelined
 * pass for the whole commit ([commit], [TrustRecompute.applyCards]). The only
 * deferred reaction is a 10040 naming a service nobody named before, whose
 * stored cards become cells through a walk ([TrustRecompute.projectServices])
 * — declared as [ProjectionWork] and settled inline (read-your-writes; what
 * the unit tests assert) or by the background drain ([ProjectionLedger.drainInBackground]).
 * Every trust-mutating op runs [ProjectionLedger.insuring]: the event and projection
 * writes are separate acks and dedup fires a trigger only once, so a crash
 * between them would be PERMANENT drift (the retry comes back all-duplicates)
 * — the ledger persists what the op could leave stale before it starts, and
 * the exact derive repairs it at the next settle, drain, or reconcile. Drift
 * no write trigger can see is [TrustReconciler]'s job.
 *
 * The observer never appears in a cell: their kind 10040 is resolved to a
 * service key per query (NostrSemanticsStore.lensed), so a list re-signed or
 * re-pointed writes nothing here. See docs/service-keyed-trust.md.
 */
class TrustProjection(
    private val inner: EventIndex,
    internal val reputations: ReputationIndex,
    nowSecs: () -> Long = { System.currentTimeMillis() / 1000 },
) : EventIndex {
    /** The recompute engine the ledger's drains drive; [TrustReconciler] shares it. */
    internal val recompute = TrustRecompute(inner, reputations, nowSecs)

    /** The work ledger: crash marker + (optionally deferred) projection queue; [TrustReconciler] drains it at startup. */
    internal val backlog = ProjectionLedger(reputations, recompute)

    override suspend fun get(id: String): EventDoc? = inner.get(id)

    override suspend fun search(query: EventQuery): List<EventDoc> = inner.search(query)

    override suspend fun existingIds(ids: List<String>): Set<String> = inner.existingIds(ids)

    // A plain read: a stub removed reacts to nothing here unless it is a trust kind, whose
    // removal reads the document (removed()), so a caller reads those whole (Deletions).
    override suspend fun stubs(ids: List<String>): List<EventDoc> = inner.stubs(ids)

    // MUST delegate, not ride the interface default, which would route through
    // this decorator's search() and lose the raw passthrough (see EventIndex.rawSearch).
    override suspend fun rawSearch(query: EventQuery): List<RawEvent> = inner.rawSearch(query)

    // Same rule: the default would never stream.
    override suspend fun rawStream(
        queries: List<EventQuery>,
        onEach: (RawEvent) -> Unit,
    ): Boolean = inner.rawStream(queries, onEach)

    // Same rule, and this is the production stack's only decorator: riding the
    // default would route through search()/rawSearch() above and hand the store
    // null scores for every hit, so a multi-filter REQ would silently fall back
    // to recency and the relevance merge would never run against Vespa.
    override suspend fun searchRanked(query: EventQuery): List<Ranked<EventDoc>> = inner.searchRanked(query)

    override suspend fun searchIds(query: EventQuery): List<DocRef> = inner.searchIds(query)

    override suspend fun rawSearchRanked(query: EventQuery): List<Ranked<RawEvent>> = inner.rawSearchRanked(query)

    override suspend fun visitHeaders(
        query: EventQuery,
        onPage: suspend (List<EventDoc>) -> Unit,
    ) = inner.visitHeaders(query, onPage)

    override suspend fun visitIds(
        query: EventQuery,
        withDTag: Boolean,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) = inner.visitIds(query, withDTag, onPage)

    override suspend fun visitTags(
        query: EventQuery,
        onPage: suspend (List<List<List<String>>>) -> Boolean,
    ) = inner.visitTags(query, onPage)

    override suspend fun count(query: EventQuery): Int = inner.count(query)

    // MUST forward: the interface default re-lists the ENTIRE corpus through
    // this decorator's search() per page — O(corpus²). Pure read; nothing to react to.
    override suspend fun visitDocsPage(
        query: EventQuery,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage = inner.visitDocsPage(query, resumeFrom, maxDocs)

    // The aggregates below MUST forward to inner: the interface defaults
    // materialize the whole match set via search() where the real client groups
    // or streams server-side. scanAuthors backs the guard-owner Bloom preload
    // over the ENTIRE corpus — materializing that is an OOM, not a paged walk.

    /**
     * FORWARDED, like every other read: the projection decorates WRITES, and
     * an aggregate it does not forward silently becomes the port's `= null`
     * default — which reads as "this engine has no such aggregate" and sends
     * the caller down the paged walk instead (~157s against ~1s on the corpus
     * [EventIndex.distinctTagIndexValues] measures). A decorator that does not
     * override a defaulted port member does not merely fail to decorate it; it
     * ANSWERS it, wrongly.
     */
    override suspend fun distinctTagIndexValues(
        query: EventQuery,
        tagName: String,
    ): Set<String>? = inner.distinctTagIndexValues(query, tagName)

    override suspend fun countByAuthor(query: EventQuery): Map<String, Int> = inner.countByAuthor(query)

    override suspend fun scoreLinks(
        targets: List<LinkTarget>,
        linkers: EventQuery,
        weights: LinkWeights,
    ): Map<String, LinkScore> = inner.scoreLinks(targets, linkers, weights)

    override suspend fun scanAuthors(query: EventQuery): Set<String> = inner.scanAuthors(query)

    // A read: nothing to react to, and the default would answer with full documents.
    override suspend fun newestVersions(
        kind: Int,
        authors: List<String>,
    ): Map<String, DocRef> = inner.newestVersions(kind, authors)

    // A read, as [newestVersions]: forwarded, or the default answers with full documents.
    override suspend fun versionCensus(
        kind: Int,
        authors: List<String>,
    ): Map<String, VersionCensus> = inner.versionCensus(kind, authors)

    override fun close() {
        inner.close()
        reputations.close()
    }

    // The engine's atomic conditional put IS enough now: a card's cell is a
    // function of the newest version at its address alone (the same key is
    // overwritten), so the projection no longer needs to see the version it
    // replaced. Forwarding lets the bulk path skip its version-read stage.
    override val supersedesViaPut: Boolean get() = inner.supersedesViaPut

    /**
     * ONE STORE COMMIT, ONE REACTION. Run [body] — a commit under the trust
     * gate, which may make any number of port calls on this decorator, from
     * any number of coroutines — and apply what its trust writes change ONCE,
     * at the end: one crash-ledger bracket and one pipelined cell write for
     * the commit, however its writes were split into calls (a `putAll` insured
     * by subject writes its cells beside its documents instead, see [putAll]).
     *
     * The reaction used to be per CALL, and calls are not shaped by trust: the
     * bulk path's address-keyed supersession is one `putIfNewer` per event,
     * its read-then-supersede one `putAll` then one `removeDocs`. Measured on
     * one GrapeRank assistant run (20,000 cards by one service, batch 1000,
     * address-keyed), every card paid its own bracket and cell write — 1,000
     * `proj.write` calls and 3,000 marker round trips per batch, the marker
     * ones all updating ONE document 32 callers deep (78 ms each): 139 cards/s,
     * ~18 minutes for the 150,000-card run the publisher re-signs every five.
     * And the remove-then-put retracted every superseded card's cell for the
     * put to write it straight back. Batching at the commit fixes every path at
     * once, including the ones no one has written yet, with no port member to
     * add — the alternative tried first (a batch form of each call) had to be
     * rediscovered by every caller that loops.
     *
     * WHAT IS RECORDED, AND WHY THE NET IS EXACT. A card's cell is a function
     * of the newest stored version at its (service, subject) address alone, so
     * each call records, per address, only the last thing that happened to it
     * — stored, or removed — and the flush applies exactly that. Calls on ONE
     * address arrive in order (the store sequences an address's run; distinct
     * addresses are distinct cells), so last-recorded is last-happened. A
     * removal followed by its winner is therefore one update, not a retraction
     * and a re-write; a card stored and then deleted in the same commit is one
     * retraction. A 10040's reaction stays INLINE — the provider map dropped
     * the moment the list is stored — so a later call in the commit judges
     * fresh services, and the flush applies cards, against the map that
     * includes it.
     *
     * CRASH SAFETY is the ledger's, one bracket wide: [planned] (the events the
     * store is about to commit) is insured before anything is written, and
     * each call extends the cover with whatever it was not told about before
     * its own write ([ProjectionLedger.Cover]) — so a pre-declared batch writes
     * the marker once, and the commit's 32 concurrent conditional puts write it
     * not at all. A failure anywhere queues the whole cover.
     *
     * Atomic against the drain for the same reason the per-call bracket was:
     * the whole commit, flush included, runs under the caller's trust gate. A
     * call made OUTSIDE any commit (a test, a direct caller) opens its own, so
     * it behaves exactly as the per-call reaction did. Nested commits join the
     * outer one. A long commit flushes every [FLUSH_AT] addresses, so its buffer
     * stays bounded; flushes are serialized and drain the buffer in order.
     */
    internal suspend fun <T> commit(
        planned: List<Event> = emptyList(),
        /** The trust lane the caller holds when it is not the whole gate; see [ProjectionLedger.insuring]. */
        lane: Int? = null,
        body: suspend () -> T,
    ): T {
        if (currentCoroutineContext()[CommitScope] != null) return body()
        val insurance = insuranceForPlanned(planned)
        return backlog.insuring(insurance, lane) { cover ->
            val scope = CommitScope(cover, coarse = insurance.toRewalk.isNotEmpty())
            val result = withContext(scope) { body() }
            flush(scope)
            Outcome(result, scope.workLeft())
        }
    }

    /** Run one call's write [op] inside the current commit — or a commit of its own — insured by [puts] and [removals] before it writes. */
    private suspend fun <T> reacting(
        puts: List<EventDoc>,
        removals: List<EventDoc>,
        fresh: Set<String>,
        op: suspend (CommitScope) -> T,
    ): T {
        val scope = currentCoroutineContext()[CommitScope] ?: return commit { reacting(puts, removals, fresh, op) }
        // A REMOVAL is the one point that settles what the commit buffered so
        // far, mid-commit: every removal path is a single sequential call (a
        // supersession's sweep, a deletion, a vanish page), never part of the
        // conditional puts' fan-out, so nothing else is usually in flight —
        // which is what [ProjectionLedger.Cover.retire] needs to shrink the
        // marker. A long removal commit (a vanish of a scoring service, page by
        // page) thereby holds one page of insurance at a time instead of all of
        // it. Puts never trigger this: a put cannot be undone by a later call
        // in a way that costs a write, while a removal can be refilled by the
        // winner the NEXT call stores (a kind 5 then a newer card in one mixed
        // batch), and settling between the two is exactly the
        // retract-then-rewrite the commit exists to avoid. A supersession puts
        // its winner FIRST and sweeps the replaced version after, which writes
        // nothing here: see [removed].
        if (removals.isNotEmpty()) settle(scope)
        rememberNamedBeforeRemoval(scope, removals)
        // A commit insured by SERVICE (a planned batch past DIRT_SUBJECT_CAP)
        // keeps its puts insured by service: per-subject cover here would be a
        // marker write per card, the very cost the commit exists to remove.
        // [fresh] counts as named: this call's own list is about to name it.
        val insures = insurableSigners(fresh)
        val putCover = if (scope.coarse) servicesOf(puts, insures) else insuranceForPuts(puts, insures)
        // EVERY fresh service, not only those [owingWalks] will find owed: a write that lands and
        // then throws queues the cover, and its walks are what make the next drain drop the
        // provider map the list made stale. A clean finish clears the ones nobody owes.
        scope.cover.extend(putCover + insuranceForRemovals(removals) + ProjectionWork(emptySet(), fresh), call = true)
        val result =
            try {
                op(scope)
            } finally {
                scope.cover.landed()
            }
        // The buffer's bound, for puts: their cells written now, removals kept
        // for a winner that may still refill them (see above).
        if (scope.pendingStored() >= FLUSH_AT) flush(scope, storedOnly = true)
        return result
    }

    /** Apply everything [scope] buffered, then retire the insurance it no longer needs — see [reacting]. */
    private suspend fun settle(scope: CommitScope) {
        val flushed = flush(scope, storedOnly = false)
        val written =
            if (scope.cover.cells == null) {
                flushed
            } else {
                // Written behind, the cells would have to be waited for, which a supersession's sweep
                // is not worth: only a commit whose marker has grown (a vanish, page by page) does.
                if (scope.cover.persistedSize() <= DIRT_SUBJECT_CAP) return
                backlog.landNow(scope.cover)
            }
        // Not the subjects still owed a derive: they stay insured until the drain.
        scope.cover.retire(written - scope.rederiving())
    }

    /**
     * Supersession of a trust doc is ONE reaction: the winner's cells. The
     * versions it replaces need no hook — the cell is keyed by the address
     * they share, so the winner's `add` overwrites it and its `remove` of a
     * dropped tag retracts it — so the read-then-supersede default, which
     * would route each replaced version through [removeDocs], is replayed here
     * on the INNER index and only the winner is recorded. Non-trust kinds go
     * straight through.
     */
    override suspend fun putIfNewer(doc: EventDoc): Boolean {
        if (doc.kind !in TRUST_KINDS) return inner.putIfNewer(doc)
        // A 10040's fresh services must be judged against the map BEFORE the
        // write lands, else a first-ever map read would already hold the new
        // list and the walk that projects its service would never run.
        val fresh = if (doc.kind == TrustProviderListEvent.KIND) freshServicesOf(listOf(doc)) else emptySet()
        return droppingProvidersOnFailure(doc.kind == TrustProviderListEvent.KIND) {
            reacting(listOf(doc), emptyList(), fresh) { scope ->
                val stored = if (inner.supersedesViaPut) inner.putIfNewer(doc) else supersedeReading(doc)
                // A loser records nothing: its fresh services were never written.
                if (stored) stored(scope, listOf(doc), fresh)
                stored
            }
        }
    }

    /** [EventIndex.putIfNewer]'s read-then-supersede, against [inner] alone (see [putIfNewer]). */
    private suspend fun supersedeReading(doc: EventDoc): Boolean {
        val address =
            doc.addressOrNull() ?: run {
                inner.put(doc)
                return true
            }
        val dTag = doc.dTagOrEmpty()
        val q =
            if (doc.kind.isAddressable() && dTag.isNotEmpty()) {
                EventQuery(kinds = listOf(doc.kind), authors = listOf(doc.pubkey), tags = mapOf("d" to listOf(dTag)), headersOnly = true)
            } else {
                EventQuery(kinds = listOf(doc.kind), authors = listOf(doc.pubkey), headersOnly = true)
            }
        val existing = inner.search(q).filter { it.addressOrNull() == address }
        val incumbent = existing.minWithOrNull(EventDoc.NEWEST_FIRST)
        if (incumbent != null && EventDoc.NEWEST_FIRST.compare(doc, incumbent) >= 0) return false
        // Winner first, as the port's default: a failed put must leave the old version, not neither.
        inner.put(doc)
        if (existing.isNotEmpty()) retryingSweep { inner.removeDocs(existing) }
        return true
    }

    override suspend fun put(doc: EventDoc) {
        if (doc.kind !in TRUST_KINDS) return inner.put(doc)
        val fresh = if (doc.kind == TrustProviderListEvent.KIND) freshServicesOf(listOf(doc)) else emptySet()
        droppingProvidersOnFailure(doc.kind == TrustProviderListEvent.KIND) {
            reacting(listOf(doc), emptyList(), fresh) { scope ->
                inner.put(doc)
                stored(scope, listOf(doc), fresh)
            }
        }
    }

    /**
     * The bulk path: cards land as tensor-cell UPDATES with ZERO reads, one
     * update per card (its service's cell on its subject), written beside the
     * documents (after them when the batch carries a 10040). Supersession guarantees each card here is the newest for
     * its (service, subject) address, and the cell is keyed by exactly that
     * service, so the update IS the derivation. A card that lost a tag drops
     * that dimension's cell in the same update (a tensor `remove`), so the one
     * thing left for the read-based derive is a card that fails to reconstruct.
     *
     * A batch with NO trust kind goes straight through, as [putIfNewer],
     * [removeAll] and [removeDocs] already did for one: it has no reaction, so
     * it opens no commit — and a commit is ledger work (with no background
     * drainer, one that settles inline). A plain writer holds `writes` and not
     * the trust gate, and card commits hold the gate and not `writes`, so a
     * plain batch must not touch the ledger at all.
     *
     * With the drain inline (`deferTrustProjection = false`), that means a
     * plain write no longer settles trust work a failed commit left queued, as
     * every write used to: the next trust write, the reconciler or a drain
     * does. The default background drainer never relied on it.
     */
    override suspend fun putAll(docs: List<EventDoc>) {
        if (docs.none { it.kind in TRUST_KINDS }) return IngestStats.timed("write") { inner.putAll(docs) }
        val lists = docs.filter { it.kind == TrustProviderListEvent.KIND }
        val fresh = if (lists.isEmpty()) emptySet() else freshServicesOf(lists)
        droppingProvidersOnFailure(lists.isNotEmpty()) { putAllReacting(docs, lists, fresh) }
    }

    /**
     * The reindex's re-put ([EventIndex.putAllIfStored]): forwarded, so the
     * engine's test-and-set put decides what is still stored, and reacted to
     * for the docs it WROTE only. A card or list dropped because it was
     * superseded or deleted since the page was read must not have its cells
     * applied or its fresh services released: the version that replaced it
     * reacted on its own write. Insurance still covers every doc offered,
     * because which ones the engine keeps is unknown until it answers, and an
     * insured doc that was dropped just re-derives to what is stored.
     *
     * The cells follow the documents here, as in [putAll]'s by-service branch:
     * a cell written beside a put that then failed its condition would name a
     * card that is not stored.
     */
    override suspend fun putAllIfStored(docs: List<EventDoc>): Set<String> {
        if (docs.isEmpty()) return emptySet()
        if (docs.none { it.kind in TRUST_KINDS }) return IngestStats.timed("write") { inner.putAllIfStored(docs) }
        return keptReacting(docs) { IngestStats.timed("write") { inner.putAllIfStored(docs) } }
    }

    /** Many supersessions, ONE reaction: [putIfNewer]'s rules, over the docs that won. */
    override suspend fun putAllIfNewer(docs: List<EventDoc>): Set<String> {
        if (docs.none { it.kind in TRUST_KINDS }) return inner.putAllIfNewer(docs)
        if (!inner.supersedesViaPut) return super.putAllIfNewer(docs)
        return keptReacting(docs) { inner.putAllIfNewer(docs) }
    }

    /** [write] of [docs] by an engine that decides which are kept, answered as their ids: only those are reacted to. */
    private suspend fun keptReacting(
        docs: List<EventDoc>,
        write: suspend () -> Set<String>,
    ): Set<String> {
        val lists = docs.filter { it.kind == TrustProviderListEvent.KIND }
        val offeredFresh = if (lists.isEmpty()) emptySet() else freshServicesOf(lists)
        return droppingProvidersOnFailure(lists.isNotEmpty()) {
            reacting(docs, emptyList(), offeredFresh) { scope ->
                val written = write()
                val kept = docs.filter { it.id in written }
                // Only the KEPT lists' services: a list that lost must not
                // release its services' skips. Narrowed from the judgment made
                // before the write rather than judged again, because a cold map
                // rebuilt now would already see the lists just written.
                val keptLists = kept.filter { it.kind == TrustProviderListEvent.KIND }
                val fresh = if (keptLists.isEmpty()) emptySet() else offeredFresh intersect ProviderMap.trustServicesOf(keptLists).toSet()
                if (kept.isNotEmpty()) stored(scope, kept, fresh)
                written
            }
        }
    }

    /** [putAll] once its lists' fresh services are judged. */
    private suspend fun putAllReacting(
        docs: List<EventDoc>,
        lists: List<EventDoc>,
        fresh: Set<String>,
    ) {
        reacting(docs, emptyList(), fresh) { scope ->
            if (lists.isEmpty() && insuredBySubject(scope, docs, fresh)) {
                // The cells and the documents they come from are different document types and read
                // nothing of each other; a subject's insurance repairs either landing alone.
                stored(scope, docs, fresh)
                supervisorScope {
                    val cells = async { flush(scope, storedOnly = true) }
                    // A failed cell write must not cut the documents short: they finish, then it throws.
                    IngestStats.timed("write") { inner.putAll(docs) }
                    cells.await()
                }
            } else {
                // A 10040 changes the provider map its batch's cells are written under, and insurance
                // by service repairs only stored cards: the cells follow the documents.
                IngestStats.timed("write") { inner.putAll(docs) }
                stored(scope, docs, fresh)
            }
        }
    }

    /** Whether this call's puts are insured subject by subject, the cover that repairs a cell whose card was never stored. */
    private fun insuredBySubject(
        scope: CommitScope,
        docs: List<EventDoc>,
        fresh: Set<String>,
    ): Boolean = !scope.coarse && insuranceForPuts(docs, insurableSigners(fresh)).toRewalk.isEmpty()

    /**
     * Stored trust docs, recorded: the provider map dropped NOW after any
     * 10040 (so the rest of the commit sees the list), the walks its [fresh]
     * services are owed ([owingWalks]), and the cards left for the flush.
     */
    private suspend fun stored(
        scope: CommitScope,
        docs: List<EventDoc>,
        fresh: Set<String>,
    ) {
        if (docs.any { it.kind == TrustProviderListEvent.KIND }) recompute.invalidateProviders()
        // Counted AFTER the map is dropped: from here on every card of these services is
        // flushed under the new map, so whatever the count finds was stored under the old one.
        val walks = owingWalks(fresh, docs)
        // HERE, once the list is stored and its walk is about to be queued —
        // not where [fresh] is judged: a list that loses supersession queues
        // nothing, and releasing its services' skips then would lose them.
        // Every fresh service's: one left unwalked has no card stored under the old map.
        recompute.walkQueued(fresh)
        scope.walk(walks)
        scope.record(docs.filter { it.kind == UserAssertionEvent.KIND }, stored = true)
    }

    /**
     * Removed trust docs, recorded. A removed 10040 drops the provider map
     * now; the cells its services own stay — no lens resolves to an unnamed
     * service, so they are dead weight for the orphan sweep — and its services
     * stay named for the rest of the commit's freshness judgement, so the
     * newer version a supersession writes next owes no walk ([freshServicesOf]).
     *
     * A SUPERSEDED card's removal retracts nothing. Every supersession stores
     * its winner before it sweeps the versions the winner replaced (a failed
     * put must leave the old version, never neither), so by the time the old
     * card is removed this commit has already stored a DIFFERENT card at its
     * address — and the cell, a function of the newest version at that address
     * alone, is the winner's. Recording the removal would make it the
     * address's last op and retract the cell the winner just wrote. One case
     * keeps the retraction the old remove-then-put order made (a refill, see
     * [flush]): a winner whose signer no 10040 maps writes no cell, so the
     * predecessor's — left by a service that went unnamed since — is retracted.
     */
    private suspend fun removed(
        scope: CommitScope,
        docs: List<EventDoc>,
    ) {
        if (docs.any { it.kind == TrustProviderListEvent.KIND }) recompute.invalidateProviders()
        val cards = docs.filter { it.kind == UserAssertionEvent.KIND }
        val superseded = scope.supersededByStored(cards)
        val map = if (superseded.isEmpty()) null else recompute.providerMap()
        val (outranked, orphaned) = survivingVersions(cards.filter { it.id !in superseded })
        if (orphaned.isNotEmpty()) scope.rederive(orphaned)
        scope.record(cards.filter { it.id !in outranked && (it.id !in superseded || map?.maps(it.pubkey) == false) }, stored = false)
    }

    /**
     * A REMOVED CARD WITH A VERSION STILL STORED AT ITS ADDRESS — a stale
     * version a drift repair sweeps, a kind 5 by id of one, its expiry — is
     * not the card the cell came from, or not the only one. A removal no
     * winner of this commit explains used to be recorded as the address's
     * retraction whatever was left stored: a trust batch offering an OLDER card
     * C0 for an address holding {C2 newest, C1 stale} kept C2, swept C1, and
     * the flush removed the cell C2 backs — C2 stored, its subject unranked
     * by that service until the reconciler ran.
     *
     * So, after the removal, the address is read (attribute-only, one walk per
     * [WALK_CHECK_CHUNK] subjects of a service): a card a NEWER version still
     * outranks is [Pair.first] — its removal retracts nothing — and one that
     * WAS the newest but left an older version behind is [Pair.second], whose
     * subject is re-derived from what is stored after its retraction. Most
     * card removals (a kind 5 of a card, a vanish page) find nothing and change nothing; they pay
     * the one walk. On an address-keyed index too: a removal there takes the version it names, so a
     * card another process replaced meanwhile leaves its successor stored, whose cell must stay.
     */
    private suspend fun survivingVersions(cards: List<EventDoc>): Pair<Set<String>, Set<String>> {
        if (cards.isEmpty()) return emptySet<String>() to emptySet()
        val left = HashMap<Pair<String, String>, DocRef>()
        for ((service, ofService) in cards.groupBy { it.pubkey }) {
            for (chunk in ofService.mapNotNull { subjectOf(it) }.distinct().chunked(WALK_CHECK_CHUNK)) {
                val q = EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service), tags = mapOf("d" to chunk), complete = true)
                inner.visitIds(q, withDTag = true) { page ->
                    for (ref in page) {
                        val key = service to (ref.dTag ?: continue)
                        val prior = left[key]
                        if (prior == null || DocRef.NEWEST_FIRST.compare(ref, prior) < 0) left[key] = ref
                    }
                    true
                }
            }
        }
        if (left.isEmpty()) return emptySet<String>() to emptySet()
        val outranked = HashSet<String>()
        val orphaned = HashSet<String>()
        for (card in cards) {
            val subject = subjectOf(card) ?: continue
            val survivor = left[card.pubkey to subject] ?: continue
            if (DocRef.NEWEST_FIRST.compare(survivor, DocRef(card.id, card.createdAt)) < 0) outranked += card.id else orphaned += subject
        }
        return outranked to orphaned
    }

    /**
     * Apply what the commit recorded since the last flush, in ONE pass: the
     * stored cards as cell updates ([TrustRecompute.applyCards], under the
     * provider map as it stands now), the removed ones as cell removes. Each
     * address appears once, so the updates and the removes touch disjoint
     * cells and their order does not matter.
     *
     * A removed card is exact for ranking: the store holds one version per
     * (service, subject) address, so the removed card was the one backing the
     * cell. What a removal leaves behind is bookkeeping, not drift: a parent
     * with no cells left, which may now read high — an upper bound still, so
     * the descent stays sound and only pays a rung; both are tightened by a
     * derive (the crash marker, a verify with repair).
     *
     * A winner that REFILLED an address this commit emptied writes the cell
     * itself, so no retraction is sent — unless its signer is one no 10040
     * maps, which writes no cell at all: then the predecessor's cell (left by
     * a service that went unnamed since) is retracted, as its removal alone
     * would have. A winner that fails to reconstruct is derive work, and the
     * derive writes the subject's exact parent, stale cell included.
     */
    private suspend fun flush(
        scope: CommitScope,
        storedOnly: Boolean = false,
    ): Set<String> {
        val written = LinkedHashSet<String>()
        scope.flushing(storedOnly) { ops ->
            val puts = ops.filter { it.stored }
            val map = if (puts.isEmpty()) null else recompute.providerMap()
            if (map != null) {
                // A remembered service whose card this flush SKIPS (its list removed, the new one not
                // yet stored) has a card with no cell: a list naming it later must walk it again.
                if (scope.remembersNamed()) scope.forgetNamed(puts.mapNotNullTo(HashSet()) { op -> op.doc.pubkey.takeUnless(map::maps) })
                scope.rederive(recompute.applyCards(puts.map { it.doc }, map, into = scope.cover.cells))
            }
            val removals = ArrayList<CellRemoval>()
            for (op in ops) {
                val subject = subjectOf(op.doc) ?: continue
                written += subject
                if (op.stored && (!op.refills || map?.maps(op.doc.pubkey) == true)) continue
                removals += CellRemoval(subject, ServiceKey(op.doc.pubkey), influence = true, followers = true)
            }
            val behind = scope.cover.cells
            if (behind != null) {
                behind.remove(removals)
            } else if (removals.isNotEmpty()) {
                IngestStats.timed("proj.write") { reputations.removeCells(removals) }
            }
        }
        return written
    }

    /**
     * Of the [fresh] services a stored list just named, the ones with a card
     * stored under the OLD provider map, which may lack its cell: only those
     * are owed a walk. Called once the list is stored and the map dropped, so
     * every card of these services from here on, [ownDocs] included, is
     * flushed under the new map and writes its own cell. A count above the
     * call's own cards of a service is a card stored before.
     *
     * A walk reads a service's cards as they are WHEN IT RUNS, not when it was
     * queued. A relay mirroring a provider's lists and its cards at once names
     * hundreds of services in its first seconds, nearly all with no card yet,
     * and the drain then walked each one minutes later, re-applying every
     * card stored since. Measured on one provider relay's day of cards: its
     * lists named 974 services in the first 16 s, one of them with cards
     * (323); the walks ran 50-170 s in and re-applied 58k, 33k and 110k
     * cards that already had their cells, a quarter of the trust gate's time.
     *
     * Exact for THIS process: the store holds the trust gate for the whole
     * write ([com.nosfabrica.vespa.eventstore.runtime.WriteLocks.gated]). A
     * second writer's card that lands after the count, under a map that does
     * not name the service yet, is that writer's to walk, through its own
     * skip memory ([ProviderMap.noteSkipped]); the walk this used to queue
     * caught such a card only when it happened to run later
     * (docs/multi-node-consistency.md). One grouping per [WALK_CHECK_CHUNK]
     * services. If the count fails, every fresh service is walked, as before.
     */
    private suspend fun owingWalks(
        fresh: Set<String>,
        ownDocs: List<EventDoc>,
    ): Set<String> {
        if (fresh.isEmpty()) return fresh
        return try {
            val own = HashMap<String, Int>()
            ownDocs.forEach { if (it.kind == UserAssertionEvent.KIND && it.pubkey in fresh) own.merge(it.pubkey, 1, Int::plus) }
            val owed = LinkedHashSet<String>()
            for (chunk in fresh.chunked(WALK_CHECK_CHUNK)) {
                inner.countByAuthor(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = chunk)).forEach { (author, n) ->
                    if (author in fresh && n > (own[author] ?: 0)) owed += author
                }
            }
            owed
        } catch (e: CancellationException) {
            throw e
        } catch (t: Throwable) {
            // Walking a service with no card costs one count and one empty listing: the old cost, never a missed cell.
            fresh
        }
    }

    /**
     * A call that carried a 10040 and threw may have stored it all the same
     * (an ack lost after the engine applied the write, one bad document of a
     * batch): the provider map is dropped either way, so the next flush does
     * not judge the list's services unnamed. Its walks were queued with the
     * cover ([ProjectionLedger.insuring]).
     */
    private suspend inline fun <T> droppingProvidersOnFailure(
        carriesList: Boolean,
        body: () -> T,
    ): T {
        if (!carriesList) return body()
        return try {
            body()
        } catch (t: Throwable) {
            recompute.invalidateProviders()
            throw t
        }
    }

    /**
     * The services [lists] name that the CURRENT map does not — the ones whose stored cards have no
     * cells yet. Read before the lists are written.
     *
     * Nor one a list REMOVED earlier in this commit named ([rememberNamedBeforeRemoval]): a removal
     * drops the map, so a list written after one in the same commit (a kind 5 of the old list, then
     * a new one, in a mixed batch) reads a map rebuilt from an index holding NEITHER version. The
     * bulk paths superseded a 10040 that way too (`removeDocs(old)` then `putAll(new)`), and a
     * re-signed list then judged every service only it named fresh, and the walk [owingWalks] found
     * owed re-applied the whole service — ~200k cards for a personalized key — for cells that were
     * all there. Every supersession now writes its winner first, so it is judged against the map
     * that still holds the old list; the memory stays for the removal-first orders.
     */
    private suspend fun freshServicesOf(lists: List<EventDoc>): Set<String> {
        val named = ProviderMap.trustServicesOf(lists)
        if (named.isEmpty()) return emptySet()
        val before = recompute.providerMap()
        val scope = currentCoroutineContext()[CommitScope]
        return named.filterNot { before.maps(it) || scope?.wasNamedBeforeRemoval(it) == true }.toSet()
    }

    /**
     * Before [removals] land, remember which services their 10040s name that the map names NOW —
     * whose cards have their cells, or a walk queued — so a list this commit writes next does not
     * judge them fresh ([freshServicesOf]). Read before the removal drops the map; the map is
     * usually cached here, since the commit's own puts read it. A read that fails remembers
     * nothing, which only costs the redundant walk this exists to avoid.
     */
    private suspend fun rememberNamedBeforeRemoval(
        scope: CommitScope,
        removals: List<EventDoc>,
    ) {
        val lists = removals.filter { it.kind == TrustProviderListEvent.KIND }
        if (lists.isEmpty()) return
        val named = ProviderMap.trustServicesOf(lists)
        if (named.isEmpty()) return
        val map =
            try {
                recompute.providerMap()
            } catch (e: CancellationException) {
                throw e
            } catch (t: Throwable) {
                return
            }
        scope.rememberNamed(named.filterTo(HashSet(), map::maps))
    }

    /**
     * CATCH UP WITH 10040s ANOTHER PROCESS STORED — the provider refresher's
     * tick (`NostrSemanticsStore.refreshTrustProviders`).
     *
     * The rebuild runs unlocked, like any pass. What it may leave is WORK:
     * cards this process skipped because their signer was unnamed here, whose
     * signer the pass now names (the sync mirroring cards for a service first
     * named on the relay's socket). Their walk is queued exactly as a local
     * 10040 write queues one — through [ProjectionLedger.insuring], under
     * [underTrustLock], which must hold the trust gate: the ledger's stamps are
     * ordered under it ([ProjectionLedger]'s `invalidatedThrough`), and an
     * inline settle drains under it. Not `writes`: this writes no event
     * document, and holding it stalled every plain writer for nothing. Checked even when the rebuild throws, against whatever
     * pass is cached — a cold read may have built one — and the lock is
     * skipped when there is nothing to queue, so a quiet tick never waits
     * behind a drain.
     */
    internal suspend fun refreshProviders(underTrustLock: suspend (suspend () -> Unit) -> Unit) {
        try {
            recompute.refreshProviders()
        } finally {
            if (recompute.hasSkippedNowNamed()) underTrustLock { queueSkippedWalks() }
        }
    }

    private suspend fun queueSkippedWalks() {
        val found = recompute.takeSkippedNowNamed()
        if (found.isEmpty()) return
        val walk = ProjectionWork(emptySet(), found)
        try {
            backlog.insuring(walk) { Outcome(Unit, walk) }
        } catch (t: Throwable) {
            // Only what never reached the ledger goes back. [insuring] queues
            // before an inline settle can throw, and a queued walk that then
            // fails stays in the ledger for the drain to retry; handing it back
            // too would re-queue it every tick, each time with a new stamp that
            // drops the provider cache again.
            recompute.giveBackSkipped(found - backlog.queuedRewalks())
            throw t
        }
    }

    override suspend fun remove(id: String) {
        // The doomed doc says what the removal invalidates — read before deleting.
        val doc = inner.get(id)
        if (doc != null) removeDocs(listOf(doc)) else inner.remove(id)
    }

    /**
     * Bulk remove by id: only TRUST docs (30382/10040) can invalidate the
     * projection, so read back just those via chunked kind-filtered searches —
     * never a get per id — then delete pipelined, recorded once for the batch.
     */
    override suspend fun removeAll(ids: List<String>) {
        val docs =
            ids
                .chunked(REMOVE_CHUNK)
                // `complete`, like every read that feeds a write: a short answer
                // here is a removed card whose subject is never re-derived, so its
                // cells linger after a kind-5 — refusing beats silent drift.
                .mapBounded(QUERY_FANOUT) { chunk -> inner.search(EventQuery(ids = chunk, kinds = TRUST_KINDS, complete = true, headersOnly = true)) }
                .flatten()
        if (docs.isEmpty()) return inner.removeAll(ids)
        val byId = docs.associateBy { it.id }
        val plain = ids.filter { it !in byId }
        reacting(emptyList(), docs, emptySet()) { scope ->
            if (plain.isNotEmpty()) inner.removeAll(plain)
            inner.removeDocs(docs)
            removed(scope, docs)
        }
    }

    /**
     * Remove every id in [ids] that is NOT one of this projection's kinds, and
     * return the ids removed; the cards and provider lists among [ids] are
     * left stored and untouched. For a caller holding `writes` but NOT the
     * trust gate — the expiry sweep's plain pass — which may remove anything
     * whose removal is no trust reaction, and nothing else.
     *
     * ONE trust-kind lookup per [SPARE_CHUNK] ids answers both questions: which
     * ids to spare, and that nothing removed needs a reaction (other kinds
     * never do, see [removeAll]). The sweep used to ask it once itself and then
     * hand the rest to [removeAll], which asked it again in chunks of
     * [REMOVE_CHUNK]: three lookups per 1,000 ids where one does.
     *
     * The answer holds until the remove, though a card or list commits under
     * the trust gate alone and can land meanwhile: an event is immutable per
     * id, so an id the lookup found plain stays plain, and one it did not find
     * (a trust doc removed since the walk listed it) cannot be stored again —
     * the expiry sweep's ids are expired at its cutoff, and every admission
     * path refuses an event already expired when offered.
     */
    internal suspend fun removeAllButTrust(ids: List<String>): List<String> {
        if (ids.isEmpty()) return ids
        val trust = HashSet<String>()
        // IDS, not documents: a walk of the lookup (the attribute-only id
        // summary) rather than a search, which on the engine resolves its hits
        // id-first and then reads each card's document — a second query for
        // ids this method only needs to leave alone. `complete`, as every read
        // that decides a removal: a card a short answer missed would be removed
        // with no reaction.
        for (chunk in ids.chunked(SPARE_CHUNK)) {
            inner.visitIds(EventQuery(ids = chunk, kinds = TRUST_KINDS, limit = chunk.size, complete = true)) { refs ->
                refs.mapTo(trust) { it.id }
                true
            }
        }
        val plain = if (trust.isEmpty()) ids else ids.filterNot { it in trust }
        if (plain.isNotEmpty()) inner.removeAll(plain)
        return plain
    }

    /**
     * Bulk remove for callers that already HOLD the doomed docs: ZERO reads —
     * the docs themselves say what each removal invalidates.
     */
    override suspend fun removeDocs(docs: List<EventDoc>) {
        if (docs.none { it.kind in TRUST_KINDS }) return inner.removeDocs(docs)
        reacting(emptyList(), docs, emptySet()) { scope ->
            // Timed for symmetry with putAll's `write`: this is a supersession's
            // other half — the sweep of the versions the winner replaced — on
            // the same bulk path inside the same writer lock, so leaving it
            // untimed reads as "the write is all there is".
            IngestStats.timed("remove") { inner.removeDocs(docs) }
            removed(scope, docs)
        }
    }

    /**
     * Crash insurance for a PUT of [docs]: the cards whose signer [insures]
     * admits ([insurableSigners]). Card subjects are recorded exactly
     * while they fit [DIRT_SUBJECT_CAP]; a bigger batch records the cards'
     * SERVICES instead — few keys however large the batch, repaired by
     * re-walking each service (safe for puts: the stored cards make the walk
     * reach every touched subject). A 10040 insures nothing — its walk is
     * declared as work, not insured.
     */
    private fun insuranceForPuts(
        docs: List<EventDoc>,
        insures: (String) -> Boolean,
    ): ProjectionWork = putCover(docs, { it.kind }, ::subjectOf, { it.pubkey }, insures)

    /** [insuranceForPuts] coarsened outright: the services of [docs]' insurable cards. */
    private fun servicesOf(
        docs: List<EventDoc>,
        insures: (String) -> Boolean,
    ): ProjectionWork = ProjectionWork(emptySet(), docs.filter { it.kind == UserAssertionEvent.KIND && insures(it.pubkey) }.mapTo(LinkedHashSet()) { it.pubkey })

    /**
     * [insuranceForPuts] for the EVENTS a commit is about to write, before any
     * is converted — the same rule and cap, by construction ([putCover]), so
     * the planned cover and each call's own cover name the same keys. A 10040
     * among them counts its services as named, as a call's `fresh` does: the
     * commit is about to store it, and its cards would then write cells.
     * Matched by KIND, not class: a caller may hand the store a plain [Event]
     * of kind 10040, and `as?` alone read that as naming nothing.
     */
    private fun insuranceForPlanned(events: List<Event>): ProjectionWork {
        val lists =
            events.mapNotNull { e ->
                if (e.kind != TrustProviderListEvent.KIND) return@mapNotNull null
                e as? TrustProviderListEvent ?: EventFactory.create(e.id, e.pubKey, e.createdAt, e.kind, e.tags, e.content, e.sig) as? TrustProviderListEvent
            }
        val named = if (lists.isEmpty()) emptySet() else ProviderMap.providersIn(lists).services
        return putCover(events, { it.kind }, ::subjectOf, { it.pubKey }, insurableSigners(named))
    }

    /**
     * WHOSE CARDS NEED INSURANCE: only a signer some 10040 maps, or one in
     * [named]. [TrustRecompute.applyCards] writes no cell for any other
     * signer, so a crash between such a card's write and the flush leaves
     * nothing to repair — insuring it bought a marker write-ahead and its
     * clear, two serial round trips under the trust gate, for no cell at all.
     * A mirror's by-kind card ingest is mostly this (issue #183).
     *
     * Read off the provider map's PEEK ([TrustRecompute.liveProviderMap]): no
     * I/O on the write path, and no new way for a commit to fail. Everything
     * is insured, as before, whenever the peek cannot answer: no pass built
     * yet, one dropped by a 10040 write since, or a pass naming no service at
     * all — which is a relay holding no 10040s OR an engine not yet serving
     * them, and only the second needs the insurance ([ProviderMap.get] refuses
     * to cache that emptiness for the same reason).
     *
     * THE WINDOW THIS OPENS, stated so nobody reads it as a guarantee: a pass
     * that newly names a signer can land between a card's cover and the
     * commit's flush — a refresher tick carrying another process's 10040 —
     * and a crash in that gap leaves the card's cell unwritten and unnamed.
     * That is the drift a commit already leaves when the map is stale at its
     * FLUSH (the skip is remembered only in memory, [ProviderMap.noteSkipped]),
     * a gap one commit wide beside it, and the reconciler's to repair. This
     * process's own 10040s never open it: their services are [named] here,
     * and each insures its walk before the list is written.
     */
    private fun insurableSigners(named: Set<String>): (String) -> Boolean {
        val map = recompute.liveProviderMap()
        if (map == null || map.services.isEmpty()) return { true }
        return { map.maps(it) || it in named }
    }

    /** The one put-insurance rule, for docs and events alike: insurable card subjects under [DIRT_SUBJECT_CAP], else their services. */
    private inline fun <T> putCover(
        items: List<T>,
        kind: (T) -> Int,
        subject: (T) -> String?,
        service: (T) -> String,
        insures: (String) -> Boolean,
    ): ProjectionWork {
        val subjects = LinkedHashSet<String>()
        for (item in items) if (kind(item) == UserAssertionEvent.KIND && insures(service(item))) subject(item)?.let(subjects::add)
        if (subjects.size <= DIRT_SUBJECT_CAP) return ProjectionWork(subjects, emptySet())
        val services = LinkedHashSet<String>()
        for (item in items) if (kind(item) == UserAssertionEvent.KIND && insures(service(item))) services += service(item)
        return ProjectionWork(emptySet(), services)
    }

    /** What a REMOVE of [docs] insures: card subjects exactly — a lost cell remove is repaired by the exact derive, which also drops an emptied parent. */
    private fun insuranceForRemovals(docs: List<EventDoc>): ProjectionWork {
        val subjects = LinkedHashSet<String>()
        for (doc in docs) if (doc.kind == UserAssertionEvent.KIND) subjectOf(doc)?.let(subjects::add)
        return ProjectionWork(subjects, emptySet())
    }

    /** The last thing a commit did to one card address: stored [doc], or removed it; [refills] when a removal preceded the store. */
    private class CardOp(
        val doc: EventDoc,
        val stored: Boolean,
        val refills: Boolean,
    )

    /**
     * One commit's recorded reactions — a coroutine-context element, so the
     * calls of the commit find it from whichever child coroutine makes them
     * (the bulk path fans its conditional puts out [com.nosfabrica.vespa.eventstore.engine.async.PUT_FANOUT] wide).
     */
    private class CommitScope(
        val cover: ProjectionLedger.Cover,
        /** Insured by service (a planned batch past [DIRT_SUBJECT_CAP]): later puts are too. */
        val coarse: Boolean,
    ) : AbstractCoroutineContextElement(CommitScope) {
        companion object Key : CoroutineContext.Key<CommitScope>

        private val lock = Any()
        private var ops = LinkedHashMap<String, CardOp>()
        private var storedCount = 0
        private val walks = LinkedHashSet<String>()
        private val rederive = LinkedHashSet<String>()
        private val flushLock = Mutex()

        /** Services a 10040 this commit removed named while the map still did — see [freshServicesOf]. */
        private val namedBeforeRemoval = HashSet<String>()

        /**
         * Per card address, the id this commit last STORED there and has not
         * removed since. Kept across flushes (a flush drains [ops], and the
         * removal that follows a winner settles first), and bounded by the
         * commit's own cards — see [removed].
         */
        private val storedIds = HashMap<String, String>()

        /** The ids of [cards] whose address this commit stored a DIFFERENT card at: superseded versions. */
        fun supersededByStored(cards: List<EventDoc>): Set<String> {
            if (cards.isEmpty()) return emptySet()
            return synchronized(lock) {
                cards.mapNotNullTo(HashSet()) { doc ->
                    val winner = doc.addressOrNull()?.let(storedIds::get)
                    doc.id.takeIf { winner != null && winner != doc.id }
                }
            }
        }

        fun rememberNamed(services: Set<String>) {
            if (services.isNotEmpty()) synchronized(lock) { namedBeforeRemoval += services }
        }

        fun forgetNamed(services: Set<String>) {
            if (services.isNotEmpty()) synchronized(lock) { namedBeforeRemoval -= services }
        }

        fun wasNamedBeforeRemoval(service: String): Boolean = synchronized(lock) { service in namedBeforeRemoval }

        fun remembersNamed(): Boolean = synchronized(lock) { namedBeforeRemoval.isNotEmpty() }

        fun record(
            cards: List<EventDoc>,
            stored: Boolean,
        ) {
            if (cards.isEmpty()) return
            synchronized(lock) {
                for (doc in cards) {
                    val address = doc.addressOrNull() ?: continue
                    if (stored) {
                        storedIds[address] = doc.id
                    } else if (storedIds[address] == doc.id) {
                        storedIds.remove(address)
                    }
                    val prior = ops[address]
                    if (prior?.stored == true) storedCount--
                    if (stored) storedCount++
                    ops[address] = CardOp(doc, stored, refills = stored && prior != null && (!prior.stored || prior.refills))
                }
            }
        }

        /** Stored ops waiting — the buffer [FLUSH_AT] bounds; removals wait for a refill (see [reacting]). */
        fun pendingStored(): Int = synchronized(lock) { storedCount }

        fun rederiving(): Set<String> = synchronized(lock) { rederive.toSet() }

        fun walk(services: Set<String>) {
            if (services.isNotEmpty()) synchronized(lock) { walks += services }
        }

        fun rederive(subjects: Set<String>) {
            if (subjects.isNotEmpty()) synchronized(lock) { rederive += subjects }
        }

        fun workLeft(): ProjectionWork = synchronized(lock) { ProjectionWork(rederive.toSet(), walks.toSet()) }

        /**
         * Take what is recorded so far — every op, or with [storedOnly] the
         * stored ones, leaving removals for a refill — and [apply] it.
         * Serialized, so two flushes land in the order they took.
         */
        suspend fun flushing(
            storedOnly: Boolean,
            apply: suspend (List<CardOp>) -> Unit,
        ) = flushLock.withLock {
            val batch =
                synchronized(lock) {
                    if (storedOnly) {
                        val taken = ops.values.filter { it.stored }
                        ops.values.removeAll { it.stored }
                        storedCount = 0
                        taken
                    } else {
                        ops.values.toList().also {
                            ops = LinkedHashMap()
                            storedCount = 0
                        }
                    }
                }
            if (batch.isNotEmpty()) apply(batch)
        }
    }

    internal companion object {
        /** The only kinds whose write or removal can touch the projection — what the store's trust gate is taken for. */
        val TRUST_KINDS = listOf(UserAssertionEvent.KIND, TrustProviderListEvent.KIND)

        /** Ids per removeAll read-back query — round-trip width, not a result cap. */
        const val REMOVE_CHUNK = 500

        /**
         * Ids per [removeAllButTrust] lookup: one query for a whole expiry-sweep
         * batch (1,000 by default). Its answer is the trust kinds among the ids —
         * nearly always none, so no summaries — and the width is the engine's
         * own id-lookup width (`VespaEventIndex.HYDRATE_CHUNK`).
         */
        const val SPARE_CHUNK = 2_000

        /**
         * Max subjects persisted per put insurance before coarsening to services
         * — bounds the marker write to noise against the batch it brackets while
         * keeping the precise, cheaper repair for normally-sized batches.
         */
        const val DIRT_SUBJECT_CAP = 5_000

        /** Services per grouping in [owingWalks]: an author list this long is one ordinary query body. */
        const val WALK_CHECK_CHUNK = 500

        /**
         * Card addresses a commit buffers before it flushes mid-way — a bound
         * on the buffer, not a batching knob: a relay's ingest batch (1000 by
         * default, the mirror lane's 20,000 at most) flushes once, beside its
         * `putAll` or at its end, and only a commit bigger than that splits. Past ~1000 cells a
         * flush is throughput-bound (5000 cells measured 16% cheaper per cell
         * than 1000), so a bigger buffer would buy nothing.
         */
        internal const val FLUSH_AT = 20_000
    }
}

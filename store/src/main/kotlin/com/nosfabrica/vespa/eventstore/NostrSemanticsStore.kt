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
package com.nosfabrica.vespa.eventstore

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.ServedDegraded
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.metrics.Activity
import com.nosfabrica.vespa.eventstore.engine.metrics.CostLedger
import com.nosfabrica.vespa.eventstore.engine.metrics.withActivity
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.engine.query.PhraseRuns
import com.nosfabrica.vespa.eventstore.engine.text.IndexableChars
import com.nosfabrica.vespa.eventstore.ingest.BulkMixedInsert
import com.nosfabrica.vespa.eventstore.ingest.BulkRecordInsert
import com.nosfabrica.vespa.eventstore.ingest.CrossPathIds
import com.nosfabrica.vespa.eventstore.ingest.Deletions
import com.nosfabrica.vespa.eventstore.ingest.EventAdmission
import com.nosfabrica.vespa.eventstore.ingest.GuardOwners
import com.nosfabrica.vespa.eventstore.ingest.OwedSweeps
import com.nosfabrica.vespa.eventstore.ingest.Rejections
import com.nosfabrica.vespa.eventstore.mapping.DEFAULT_MIN_RANK
import com.nosfabrica.vespa.eventstore.mapping.LiveWords
import com.nosfabrica.vespa.eventstore.mapping.SearchExtractors
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.nosfabrica.vespa.eventstore.mapping.toEventQuery
import com.nosfabrica.vespa.eventstore.negentropy.PackedNegentropyStorage
import com.nosfabrica.vespa.eventstore.runtime.DEFAULT_GUARD_REFRESH_MILLIS
import com.nosfabrica.vespa.eventstore.runtime.DEFAULT_PROVIDER_REFRESH_MILLIS
import com.nosfabrica.vespa.eventstore.runtime.StoreKnobs
import com.nosfabrica.vespa.eventstore.runtime.WriteLocks
import com.nosfabrica.vespa.eventstore.runtime.WriterTopology
import com.nosfabrica.vespa.eventstore.runtime.readOnlyRefusal
import com.nosfabrica.vespa.eventstore.search.LinkRerank
import com.nosfabrica.vespa.eventstore.search.PageAssembly
import com.nosfabrica.vespa.eventstore.search.QueryIntent
import com.nosfabrica.vespa.eventstore.search.SearchExpansionLimits
import com.nosfabrica.vespa.eventstore.search.SearchReferenceExpansion
import com.nosfabrica.vespa.eventstore.search.SearchReferences
import com.nosfabrica.vespa.eventstore.search.SubjectKeys
import com.nosfabrica.vespa.eventstore.search.countUnion
import com.nosfabrica.vespa.eventstore.search.isRanked
import com.nosfabrica.vespa.eventstore.trust.Delegations
import com.nosfabrica.vespa.eventstore.trust.Enrolment
import com.nosfabrica.vespa.eventstore.trust.ProviderRefresher
import com.nosfabrica.vespa.eventstore.trust.TrustCells
import com.nosfabrica.vespa.eventstore.trust.TrustExplain
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.nosfabrica.vespa.eventstore.trust.TrustProviders
import com.vitorpamplona.negentropy.storage.IStorage
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip01Core.metadata.MetadataEvent
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.FtsReindexProgress
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import com.vitorpamplona.quartz.nip01Core.store.IdAndTime
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import com.vitorpamplona.quartz.nip01Core.store.StoreQueryContext
import com.vitorpamplona.quartz.nip01Core.tags.dTag.dTag
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip50Search.strippingSearchExtensions
import com.vitorpamplona.quartz.nip59Giftwrap.wraps.GiftWrapEvent
import com.vitorpamplona.quartz.nip62RequestToVanish.RequestToVanishEvent
import com.vitorpamplona.quartz.nip65RelayList.AdvertisedRelayListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.coroutines.async
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.supervisorScope
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import kotlin.coroutines.coroutineContext

/**
 * The Nostr-semantics layer: a Quartz [IEventStore] backed by the search
 * engine itself — one copy of the data, queryable with full NIP-01 filters
 * plus NIP-50 search. It is engine-agnostic (any [EventIndex] works, including
 * the in-memory one); [VespaEventStore.open] assembles it over Vespa.
 *
 * [EventAdmission] enforces the Nostr write rules: dedup ("duplicate:"),
 * replaceable/addressable supersession with the NIP-01 tiebreak — same
 * created_at, LOWEST id wins — ("replaced:", answered `OK false`: a stale
 * version is not stored, see Rejections.REPLACED), NIP-09 deletions and NIP-62
 * vanishes ("blocked:", enforcement in [Deletions], keyed on the event's
 * OWNER — the gift-wrap recipient for kind 1059, else the author),
 * already-expired events rejected and due expirations swept (NIP-40), and
 * ephemeral kinds accepted WITHOUT storing (an observable wrapper still
 * broadcasts them live).
 *
 * NIP-50: only kinds implementing SearchableEvent are searchable, via
 * [SearchExtractors]. Filters arrive with `search` verbatim; this store
 * interprets the `sort:`/`filter:rank:`/`include:spam`/`observer:` extensions
 * and the `-word` / `"exact phrase"` term syntax, and ignores extensions it
 * doesn't know. A resolved observer also trust-gates PLAIN recall — the
 * observer gate, see [toExpiryQuery].
 *
 * Correctness rests on two properties: all writes serialize behind one
 * [Mutex], so query-then-write is atomic against other writers in this
 * process; and [EventIndex] guarantees an acked put is visible to search.
 * There are no cross-document transactions — [transaction] buffers and applies
 * sequentially without rollback. Both properties are about writes THIS process
 * makes; when another process feeds the same index, say so with [writers] —
 * the guard-owner cache and the kind-10040 provider pass are the two pieces of
 * state that would otherwise trust this process's writes to be all of them.
 *
 * Events are NOT verified here; verification is the ingest path's job, once,
 * before insert.
 */
class NostrSemanticsStore(
    private val index: EventIndex,
    override val relay: NormalizedRelayUrl? = null,
    private val nowSecs: () -> Long = { System.currentTimeMillis() / 1000 },
    /**
     * Whether anything ELSE writes [index] — an assertion only the caller can
     * make, since the store cannot see a second feeder. The guard-owner cache is
     * self-maintaining only for a writer that sees all of its owners' guards, so
     * the default [WriterTopology.SHARED_STRICT] caches nothing and probes every
     * insert. See [WriterTopology].
     */
    writers: WriterTopology = WriterTopology.SHARED_STRICT,
    /**
     * A store that only READS: another process writes [index], and every write entry point here
     * refuses before any work ([checkWritable]). `VespaEventStore.open(readOnly = true)` sets it,
     * and also wraps the index in `ReadOnlyEventIndex`, the port-level backstop. A reader cannot
     * be the only writer, so [WriterTopology.SINGLE_WRITER] with it is refused.
     */
    private val readOnly: Boolean = false,
    /** Guard-cache rebuild cadence under [WriterTopology.SHARED]; 0 disables the refresher. */
    guardRefreshMillis: Long = DEFAULT_GUARD_REFRESH_MILLIS,
    /**
     * How stale the kind-10040 provider pass may get under any topology but
     * [WriterTopology.SINGLE_WRITER] — the window in which a list ANOTHER
     * process stored is not yet this one's lens, gate or card projection (see
     * `trust/ProviderRefresher`). 0 disables the refresher, which is exactly
     * the pre-#145 behaviour: correct only while this process is the sole writer.
     */
    providerRefreshMillis: Long = DEFAULT_PROVIDER_REFRESH_MILLIS,
    /** Events removed per sweep round (see [Deletions]). Internal — a test seam, like [nowSecs]. */
    internal val sweepPage: Int = 10_000,
    /**
     * How much of a searching read's answer may be events it POINTS AT rather
     * than events it matched — see [SearchReferenceExpansion]. Always applied,
     * because it only ever engages on a read carrying TERMS: a plain NIP-01
     * recall, a mirror's paging, a NIP-77 catch-up and this store's own
     * provider-list read all carry none, and are left exactly as they were.
     * [SearchExpansionLimits.Off] turns it off outright.
     */
    private val searchExpansion: SearchExpansionLimits = SearchExpansionLimits.Default,
    /**
     * Whether a searching read first asks [QueryIntent] if its words name an
     * entity the reader trusts, and ranks as TOPICAL when they do not (the
     * perfect-match rung stops paying apps and events named the topic). On by
     * default, measured in docs/embedding-experiment.md §8.5 and §10. Off
     * (`VESPA_INTENT_PROBE=false`) is the ranking as it was, without the probe's
     * round trip.
     */
    intentProbe: Boolean = true,
    /**
     * HOW MANY HITS ONE AUTHOR MAY HOLD ON A RANKED PAGE, or null — the
     * default — for no cap at all.
     *
     * Ranking answers "how good is this document"; nothing in it answers "how
     * many of these does one page need". A single Wikipedia-mirror bot took 27
     * of the top 50 for `Verified Human` (measured 2026-09-01), and
     * `rank_cases.json`'s `jack` row has the same shape from a different
     * author — 13 of 40 slots, one account's identical kind-20 pictures. Both
     * are one document being right many times, which is a DIVERSITY problem
     * and not a relevance one: no rung can fix it, because every one of those
     * documents genuinely earned its rung.
     *
     * OFF BY DEFAULT, and this is a deliberate refusal rather than caution. A
     * cap DROPS events a filter matched, so a page can come back shorter than
     * the limit the client asked for — a NIP-01 answer with rows missing, which
     * is the operator's call to make and not a library's. The store adds no
     * cap of its own anywhere else either (see [count]); bounding a read is the
     * FILTER's job.
     *
     * RANKED PAGES ONLY when it is on. A recency-ordered recall is a mirror
     * paging a corpus or a NIP-77 catch-up, where dropping an author's events
     * is data loss rather than an editorial choice; only a relevance page is
     * making a judgement that a cap can participate in.
     */
    private val maxHitsPerAuthor: Int? = null,
    /**
     * The `sort:links[:<strength>]` rerank — a PROTOTYPE, see [LinkRerank]: a
     * search page's head rescored by how many links each hit drew from the
     * observer's web of trust. Per query, by token; a read without the token
     * is untouched. Null makes the token a no-op.
     */
    private val linkRerank: LinkRerank? = LinkRerank(),
    /**
     * WHERE THIS STORE'S RESOURCES GO — see docs/telemetry.md.
     *
     * The store owns the ledger rather than receiving one, because it books the
     * altitude nothing below it can see: ADMISSION OUTCOMES. A duplicate never
     * reaches [EventIndex], so a decorator down there observes a dedup probe
     * and the absence of a write, which is not the same statement. The port
     * calls themselves are counted by `MeteredEventIndex` wrapped around
     * [index], which `VespaEventStore.open` installs.
     */
    val metrics: CostLedger = CostLedger(),
    /**
     * `GUARD_OWNERS_DISABLE` as a value: true forces [WriterTopology.SHARED_STRICT]
     * whatever [writers] says, false leaves [writers] alone, and null — the
     * default — reads the environment variable as this store always has. LAST,
     * so no positional argument shifts.
     */
    guardOwnersDisabled: Boolean? = null,
    /**
     * Ids removed per lock hold by [deleteExpiredEvents], or null — the
     * default — for `VESPA_EXPIRY_SWEEP_PAGE` ([EngineTuning.expirySweepPage]).
     * Internal — a test seam, like [sweepPage]. After every earlier
     * parameter, so no positional argument shifts.
     */
    internal val expirySweepPage: Int? = null,
    /**
     * Other urls that reach this same relay besides [relay] (a second domain
     * pointed at it). NIP-62 honours a vanish naming any of them, since the
     * request reached the server it names. LAST, so no positional argument shifts.
     */
    val relayAliases: Set<NormalizedRelayUrl> = emptySet(),
    /** Asked before every write; throws while the engine is not ready for it. Told whether the write only frees space. Last. */
    private val admitWrite: (freesSpace: Boolean) -> Unit = {},
    /** Trust lanes ([WriteLocks.underTrustLanes]), or null — the default — for `VESPA_TRUST_LANES`. Internal — a test seam. */
    internal val trustLanes: Int? = null,
) : LensedEventStore {
    init {
        require(!(readOnly && writers == WriterTopology.SINGLE_WRITER)) {
            "readOnly with writers = SINGLE_WRITER: a store that writes nothing cannot be the only writer of its index"
        }
    }

    /**
     * Refuses [operation] on a [readOnly] store or an engine not ready for it, before it takes a lock or reads anything: the
     * per-event admission path turns some failures into `Failed` outcomes, and a reader's batch
     * must not come back as a column of quiet failures.
     */
    private fun checkWritable(
        operation: String,
        freesSpace: Boolean = false,
    ) {
        if (readOnly) readOnlyRefusal(operation)
        admitWrite(freesSpace)
    }

    /** The two writer mutexes and their wait/hold accounting — see [WriteLocks]. */
    private val locks = WriteLocks(trustLanes ?: StoreKnobs.trustLanes.value)

    // Owners with any stored tombstone/vanish; everyone else's inserts skip the
    // NIP-09/62 guard probes entirely (see GuardOwners for the safety argument).
    private val guards =
        GuardOwners(
            index,
            writers,
            guardRefreshMillis,
            override =
                when (guardOwnersDisabled) {
                    // GUARD_OWNERS_DISABLE, read as it always was.
                    null -> GuardOwners.envOverride()

                    true -> WriterTopology.SHARED_STRICT

                    false -> null
                },
        )

    /**
     * Bounds the provider pass's age when another process may store 10040s
     * (#145). Null for a store without the projection — it has no pass.
     */
    private val providerRefresher =
        (index as? TrustProjection)?.let { trust ->
            ProviderRefresher(trust, if (writers == WriterTopology.SINGLE_WRITER) 0L else providerRefreshMillis) { body ->
                locks.underGate(WriteLocks.PROVIDERS_TRUST) { body() }
            }
        }

    /** The topical-intent probe, or null when [intentProbe] is off. */
    private val intent: QueryIntent? = if (intentProbe) QueryIntent(index) else null

    /**
     * [lensed], then the topical intent of every searching query ([QueryIntent]):
     * for the two paths that SERVE a ranked page. Counts and gates never read
     * the rung the intent moves, so they skip the probe.
     */
    private suspend fun lensedRanked(queries: List<EventQuery>): List<EventQuery> = lensed(queries).let { lensedQueries -> intent?.apply(lensedQueries) ?: lensedQueries }

    private val deletions = Deletions(index, relay, sweepPage, relayAliases)

    /** Addresses a failed write left owing the sweep of the versions its winner replaced — every write path's. */
    private val owedSweeps = OwedSweeps()

    /** The per-event write rules — shared verbatim with [BulkMixedInsert]'s replay. */
    private val admission = EventAdmission(index, deletions, guards, nowSecs, owedSweeps)

    /**
     * WHO THIS READER ASKED TO COMPUTE WHAT — the gate the search expansion
     * checks before unpacking a Trusted List or a NIP-85 assertion.
     *
     * Read off [TrustProjection] rather than derived here, and the type check is
     * the honest statement of the dependency: the projection is the decorator
     * every write already passes through, so its [ProviderMap] is invalidated by
     * every 10040 put and remove with no write-path code of its own — and,
     * for the 10040s another process stores, rebuilt on [providerRefresher]'s
     * interval (#145). A second
     * cache in this class would need its own hook on four separate write entry
     * points and would still be a second answer to one question.
     *
     * A store assembled WITHOUT the projection — a bare index in a test — has no
     * Map to read and so admits no declaration. Labels are unaffected: NIP-32 is
     * ungated by design, and this gate never applied to them.
     */
    private suspend fun delegations(): Delegations {
        val recompute = (index as? TrustProjection)?.recompute ?: return Delegations.NONE
        return if (servesPartial()) recompute.servingDelegations() else recompute.delegations()
    }

    /**
     * THE CONNECTION'S OBSERVER, NORMALIZED — lower-cased hex or nothing.
     *
     * The `observer:` search token is normalized where it is parsed
     * ([FilterMapping]), and this is the other way in: a NIP-42 identity off
     * [StoreQueryContext]. It has to agree with the token, because since the
     * lens became SERVICE-keyed the resolution is an exact map lookup
     * (`ProviderMap.lensOf`) keyed by the 10040's own canonical pubkey — a
     * mixed-case observer misses it, resolves to NO_LENS, and the query goes
     * out with `user_q = {}` ("trusts nobody"). Under the observer gate, which
     * stamps a floor on the very same query, every document then scores below
     * it and the read comes back EMPTY rather than un-lensed — a silent wrong
     * answer, not a degraded one.
     *
     * Non-hex is dropped rather than passed through: `EventYql` would drop it
     * anyway, and a value that cannot key a lens must not switch on the gate.
     */
    private suspend fun connectionObserver(): String? = coroutineContext[StoreQueryContext]?.observer?.lowercase()?.takeIf(Hex::isHexKey)

    /**
     * THE LENS, RESOLVED: the reputation tensors are keyed by SERVICE key, so
     * a query carrying an observer is handed the service their kind 10040
     * names per dimension ([EventQuery.rankKey], [EventQuery.followersKey])
     * off the projection's cached provider map — the same pass the write
     * side and the search gate read, invalidated by every 10040 write here
     * and rebuilt on an interval for another process's (#145). An
     * observer with no stored list resolves to no key and ranks as trusting
     * nobody, which is what an observer with no cells ranked as before. A
     * store assembled without the projection has no map and resolves nothing.
     *
     * ONLY FOR A QUERY THAT READS IT ([EventYql.readsLens]). `include:spam` with
     * no text, `sort:` or floor carries the caller's observer and reads nothing
     * through it, and [ReadShape] tells a consumer it answers every connection
     * alike. Resolving its lens anyway made that false where it shows: with the
     * map cold and the 10040 read failing, the signed-in read threw and the
     * anonymous one answered — and on a relay with no 10040s, whose empty map
     * is never cached, every signed-in mirror read paid a 10040 query for a
     * lens it never used.
     */
    private suspend fun lensed(queries: List<EventQuery>): List<EventQuery> {
        if (queries.none { it.observer != null && EventYql.readsLens(it) }) return queries
        val providers = providers() ?: return queries
        if (providers.partial) ServedDegraded.markCurrent()
        return queries.map { q ->
            val observer = q.observer?.takeIf { EventYql.readsLens(q) } ?: return@map q
            val lens = providers.servedLensOf(observer)
            q.copy(rankKey = lens.rank, followersKey = lens.followers)
        }
    }

    /**
     * The projection's cached provider map, or null for a store assembled without it. Under
     * [AcceptPartial] a cold cache on a degraded cluster resolves from what it can still search.
     */
    private suspend fun providers(): TrustProviders? {
        val recompute = (index as? TrustProjection)?.recompute ?: return null
        return if (servesPartial()) recompute.servingProviderMap() else recompute.providerMap()
    }

    /** Whether the caller installed [AcceptPartial] around this read. */
    private suspend fun servesPartial(): Boolean = coroutineContext[AcceptPartial] != null

    /**
     * [block], reporting to the caller's [PartialServed] whether any engine read behind it was
     * served part of the corpus. Its own engine tracker per call, so a report covers this read.
     */
    private suspend fun <T> reportingPartial(block: suspend () -> T): T {
        val report = coroutineContext[PartialServed] ?: return block()
        val seen = ServedDegraded()
        try {
            return withContext(seen) { block() }
        } finally {
            if (seen.seen) report.served = true
        }
    }

    /**
     * The live gate's lens lookup, the same `lensOf(observer).rank` [lensed] stamps on a stored read,
     * asked per event so a subscription follows its observer's 10040 (see [LiveGate]). It reads the
     * newest provider pass while no 10040 write has invalidated it — empty included, so a store with
     * no lists pays nothing per event — and after one it defers, and the deferred events share one
     * rebuild. A store with no projection resolves no lens, as [lensed] leaves its queries.
     */
    private val liveLenses =
        object : LiveGate.Lenses {
            override fun now(observer: String): LiveGate.Resolved {
                val recompute = (index as? TrustProjection)?.recompute ?: return LiveGate.Resolved.Service(null)
                val providers = recompute.liveProviderMap() ?: return LiveGate.Resolved.Unknown
                return LiveGate.Resolved.Service(providers.lensOf(observer).rank)
            }

            override suspend fun read(observer: String): String? =
                (index as? TrustProjection)
                    ?.recompute
                    ?.liveProviderMapBuilt()
                    ?.lensOf(observer)
                    ?.rank
        }

    /**
     * The read path's page assembly — ordering, splicing, narrowing, the cap.
     * Handed the enrolment supplier rather than the projection: on a relay
     * holding no 10040s that read is never cached, so it resolves at most once
     * per observer, and only on the paths that consult the gate.
     */
    private val pages = PageAssembly(searchExpansion, maxHitsPerAuthor, { observer -> if (observer == null) Enrolment.NONE else delegations().of(observer) }, linkRerank)

    /**
     * How the page assembly reads and recalls a stored document.
     *
     * EVERY ENGINE READ A PAGE MAKES GOES THROUGH [served], and only those: the
     * recall, the expansion's companions and spliced subjects, the `sort:links`
     * rerank. Under [AcceptPartial] a cluster missing a node answers them with
     * the corpus it can still reach (`EventQuery.acceptsPartial`) rather than
     * with an error. The lens and the delegations this read resolves on the
     * way are NOT pages — both are cached, and a partial read cached there
     * would outlive the outage — so they keep refusing.
     */
    private val docPage =
        PageAssembly.Projection(
            newestFirst = EventDoc.NEWEST_FIRST,
            keys = DOC_KEYS,
            idOf = EventDoc::id,
            kindOf = EventDoc::kind,
            authorOf = EventDoc::pubkey,
            pointerOf = { if (it.kind in SearchReferences.KINDS) it.toEvent() else null },
            search = { index.search(served(it)) },
            searchRanked = { index.searchRanked(served(it)) },
            scoreLinks = { targets, linkers, weights -> index.scoreLinks(targets, served(linkers), weights) },
        )

    /** The same, off a raw row — the projection the wire-serving path uses. */
    private val rawPage =
        PageAssembly.Projection(
            newestFirst = RAW_NEWEST_FIRST,
            keys = RAW_KEYS,
            idOf = RawEvent::id,
            kindOf = RawEvent::kind,
            authorOf = RawEvent::pubKey,
            pointerOf = { if (it.kind in SearchReferences.KINDS) it.toEvent() else null },
            search = { index.rawSearch(served(it)) },
            searchRanked = { index.rawSearchRanked(served(it)) },
            scoreLinks = { targets, linkers, weights -> index.scoreLinks(targets, served(linkers), weights) },
        )

    /**
     * [q] as a page read: allowed a partial answer when the caller installed
     * [AcceptPartial], strict otherwise. Read off the context per query rather
     * than once per page, because the expansion builds its own queries and
     * this is the one place every one of them passes.
     */
    private suspend fun served(q: EventQuery): EventQuery = if (!q.acceptsPartial && servesPartial()) q.copy(acceptsPartial = true) else q

    /** Which split path holds an id — the guard for ids that do not fix their kind ([CrossPathIds]). */
    private val crossPathIds = CrossPathIds()

    private val bulkRecords = BulkRecordInsert(index, relay, guards, nowSecs, owedSweeps, relayAliases)

    private val bulkMixed = BulkMixedInsert(index, relay, nowSecs, guards, sweepPage, owedSweeps, relayAliases)

    /**
     * Trust-relevant writes take the trust gate; everything else takes only
     * [writes]. A card or a provider list takes the gate ALONE
     * ([isTrustRecord], [lockedForTrustRecords]); a kind 5 or 62 takes both,
     * since it removes event documents of any kind.
     *
     * CONSERVATIVE BY CONSTRUCTION — the question asked is "could this write
     * change a reputation document?", and anything that might answers yes:
     * a contact card (30382) and a provider list (10040) are the two kinds
     * [TrustProjection] insures before it writes, and a deletion or a
     * request-to-vanish can REMOVE one, which is trust work through
     * `TrustProjection.remove`. A kind-1 note, a reaction, a repost and a zap
     * are none of those, and they are the overwhelming majority of what a
     * relay is asked to store.
     *
     * Its public twin is [FilterLocality.writeIsFilterLocal] (false where this
     * is true, except a deletion naming only addresses of other kinds): the
     * same kinds, asked by a relay's NEG-OPEN snapshot cache. Change both.
     */
    private fun touchesTrust(event: Event): Boolean =
        event.kind == UserAssertionEvent.KIND ||
            event.kind == TrustProviderListEvent.KIND ||
            event is DeletionRequestEvent ||
            event is RequestToVanishEvent

    /**
     * A card (30382) or a provider list (10040): a write whose every conflict
     * is with another holder of the trust gate, so it commits under the gate
     * ALONE and never holds [writes] — see [lockedForTrustRecords].
     */
    private fun isTrustRecord(event: Event): Boolean = event.kind == UserAssertionEvent.KIND || event.kind == TrustProviderListEvent.KIND

    /**
     * Commit cards and provider lists (only those: [isTrustRecord]) under the
     * TRUST GATE ALONE, as one trust commit.
     *
     * They used to take [writes] too, and hold it for the whole commit — the
     * crash marker written ahead, the conditional card puts, one cell update
     * per card, the marker cleared — so a plain insert waited for any card
     * commit in flight (`CardCommitLockTest`, in memory). A provider re-signs
     * in bursts (one GrapeRank assistant, 150,000 cards every five minutes),
     * which is where that wait was expected to add up; how much of the
     * production ingest stall it was is for the lock panel to say once this
     * ships, not measured here.
     *
     * What [writes] orders, a card's commit does not need from it. Each thing
     * its admission decides is decided against another TRUST writer, and
     * every one of those holds the gate:
     *  - dedup is per id, and an event's id fixes its kind: no plain event
     *    shares one with a card (a raced duplicate is an idempotent re-put).
     *    This store never checks that an id is the hash of its event, so for
     *    a caller who feeds ids that are not, each path claims its ids first
     *    and the second of two different events under one id is refused
     *    ([CrossPathIds]);
     *  - supersession is per address, `(kind, pubkey, d)`, which no other kind
     *    shares — every other writer of a card or a list is this path;
     *  - the NIP-09 / NIP-62 guards are written by kinds 5 and 62 alone, which
     *    take the gate and then [writes] ([touchesTrust]);
     *  - the drain, the reconciler, the provider refresher and the sweeps'
     *    trust passes hold the gate.
     * The two holders of [writes] alone that touch documents of any kind both
     * stay clear of trust kinds: the reindex's plain pass re-puts no card, and
     * the expiry sweep's plain pass spares them by a lookup that a card
     * landing meanwhile cannot falsify ([deleteExpiredEvents]). A plain
     * write's own put goes through the projection without a commit
     * (`TrustProjection.putAll`), so it never touches the ledger a card
     * commit holds.
     */
    private suspend fun <T> lockedForTrustRecords(
        event: Event,
        body: suspend () -> T,
    ): T = trustRecordsLocked(trustLaneOf(event)?.let(::listOf)) { lane -> committing(trust = true, lane = lane, body = body) }

    /**
     * Whether cards commit in LANES, each for the people it carries, or one at
     * a time under the whole gate.
     *
     * WHY BY PERSON SCORED. Everything a card's commit orders is about the
     * person it scores: its versions share `(30382, signer, person)`, and its
     * cell is on that person's reputation document. So two lanes share no
     * address and no reputation document, and a run one service signed still
     * spreads over every lane, which a split by signer would not do. What does
     * cross people takes every lane: a provider list (it changes the map every
     * card is judged by), kinds 5 and 62, the drain, the sweeps, the reindex.
     * The crash marker is per lane ([ProjectionLedger]).
     *
     * Needs the background drain: an inline one derives whoever is queued
     * ([ProjectionLedger.drainsInBackground]).
     */
    private fun lanesCards(): Boolean = locks.trustLanes > 1 && (index as? TrustProjection)?.backlog?.drainsInBackground == true

    /** The lane [event]'s commit takes, or null when it takes the whole gate. */
    private fun trustLaneOf(event: Event): Int? {
        if (!lanesCards() || event.kind != UserAssertionEvent.KIND) return null
        val h =
            event.tags
                .dTag()
                .orEmpty()
                .hashCode()
        return Math.floorMod(h xor (h ushr 16), locks.trustLanes)
    }

    /** [body] under [lanes] of the trust gate, or all of it for null; handed the lane whose crash marker it writes. */
    private suspend fun <T> trustRecordsLocked(
        lanes: List<Int>?,
        body: suspend (lane: Int?) -> T,
    ): T = if (lanes == null) locks.underGate(WriteLocks.INGEST_TRUST) { body(null) } else locks.underTrustLanes(lanes) { body(lanes.first()) }

    private suspend fun <T> lockedForWrite(
        event: Event,
        body: suspend () -> T,
    ): T {
        if (isTrustRecord(event)) return lockedForTrustRecords(event, body)
        // ONE answer for both: a gate taken without its commit would leave the
        // flush unordered, a commit without its gate would flush outside it.
        val trust = touchesTrust(event)
        return locks.gated(trust, WriteLocks.INGEST) { committing(trust, body = body) }
    }

    /**
     * [body] as ONE trust commit when [trust] ([TrustProjection.commit]):
     * however its writes are split into port calls — a conditional put per
     * event, a remove then a put — the projection reacts once, at the end.
     * Taken INSIDE the trust gate, always: the commit's flush is reputation
     * work, and the gate is what orders it against the drain. A store without
     * the projection just runs [body].
     *
     * [planned] is insured up front, so the calls that write it pay no marker
     * I/O of their own. Only a caller that has ALREADY dropped its duplicates
     * passes it (the bulk records path, after its lock-free dedup): a planned
     * card that turns out stored costs a marker write and its clear for a cell
     * nobody writes. Everyone else leaves it empty and each call insures what
     * it is about to write — for one event, or a sub-BULK_MIN batch, that is no
     * more than the old per-call bracket paid.
     *
     * A [RejectedException] is the admission path's way of RETURNING a verdict
     * (duplicate, replaced, deleted, …), not a failed write, so it is carried
     * out of the commit as a value and re-thrown after it closes cleanly. Thrown
     * through, the ledger read it as "the writes may have died half way" and
     * queued the whole cover: every re-offered card left a re-derive and a
     * marker cell behind.
     */
    private suspend fun <T> committing(
        trust: Boolean,
        planned: List<Event> = emptyList(),
        /** The trust lane held, when it is not the whole gate. */
        lane: Int? = null,
        body: suspend () -> T,
    ): T {
        val projection = index as? TrustProjection
        if (!trust || projection == null) return body()
        val outcome =
            projection.commit(planned, lane) {
                try {
                    Result.success(body())
                } catch (e: RejectedException) {
                    Result.failure(e)
                }
            }
        return outcome.getOrThrow()
    }

    override suspend fun insert(event: Event) {
        checkWritable("insert")
        withActivity(Activity.Insert) { insertOne(event) }
    }

    /**
     * The I/O-free verdicts ([EventAdmission.settle]) are answered BEFORE the
     * writer lock, holding nothing: they read only the event, so no other
     * writer can change them, and an ephemeral OK used to queue behind
     * whatever held the lock to learn that nothing would be written.
     *
     * NOT for a trust kind ([touchesTrust]): its write is a trust COMMIT, and a
     * commit settles the projection's ledger even when it writes nothing —
     * that is how a re-offer heals a batch whose cells failed after its events
     * landed. An expired card keeps that, at the cost of the wait; an ephemeral
     * kind is never a trust kind.
     */
    private suspend fun insertOne(event: Event) {
        if (isTrustRecord(event)) return claimingOne(CrossPathIds.Path.TRUST, event) { lockedForWrite(event) { admission.admit(event) } }
        if (touchesTrust(event)) return lockedForWrite(event) { admission.admit(event) }
        if (!admission.settle(event)) claimingOne(CrossPathIds.Path.PLAIN, event) { lockedForWrite(event) { admission.admitStored(event) } }
    }

    /**
     * [body] holding [event]'s id for [path] ([CrossPathIds]). Refused — the
     * other path is writing a different event under the same id — it is a
     * transient failure, thrown as the engine's would be, so the caller
     * re-offers it rather than reading a verdict.
     */
    private suspend fun claimingOne(
        path: CrossPathIds.Path,
        event: Event,
        body: suspend () -> Unit,
    ) = crossPathIds.holding(path, listOf(event.id), listOf(claimLane(event))) { refused ->
        if (refused.isNotEmpty()) throw IllegalStateException("event ${event.id} (kind ${event.kind}): another event with this id is being written; offer it again")
        body()
    }

    /**
     * Run [body] under this store's TRUST writer lock. For the trust
     * reconciler's mutating batches: its repairs derive from a read of the
     * corpus, and racing a live insert would let a derivation from pre-write
     * state land after the insert's own recompute. NOT reentrant (a plain
     * [Mutex]): never call from a path that already holds the lock.
     *
     * Booked under [LOCK_GATE], separately from ingest's own acquisitions: the
     * callers are the projection drain and the reconciler, and telling their
     * hold apart from ingest's is the entire point of the split.
     *
     * ON [trustGate], NOT [writes], since 2026-09-04: this is
     * reputation-document work, so holding it no longer stalls a kind-1 insert
     * that has no reputation work to do. Writes that DO touch reputation still
     * queue for it — see [touchesTrust].
     */
    internal suspend fun <T> withWriteLock(body: suspend () -> T): T =
        locks.underGate(WriteLocks.GATE) {
            // Cells written behind their commits land first: [body] derives from cards it can read, and must not be overwritten by an older cell.
            (index as? TrustProjection)?.backlog?.settleBehind()
            body()
        }

    /**
     * [lockedForWrite] for a BATCH that must stay whole: the trust gate is
     * taken when ANY event in it touches reputation.
     *
     * The bulk path writes reputation state inline — the commit it runs as
     * ([committing]) ends in `reputations.updateCells` for the batch's cards — so a batch
     * carrying one card mutates the same documents the drain re-derives.
     * Missing this is how the trust-gate split first shipped: `insert` took
     * both locks and `batchInsert` took neither, which left the mirror's bulk
     * card ingest racing the drain with no mutual exclusion at all. The
     * single-lock design could not have this bug; the split has to earn its
     * exclusion at every write entry point, and there are several.
     */
    private suspend fun <T> lockedForBatch(
        events: List<Event>,
        body: suspend () -> T,
    ): T {
        val trust = events.any { touchesTrust(it) }
        return locks.gated(trust, WriteLocks.INGEST) { committing(trust, body = body) }
    }

    /**
     * Batches take a BULK path — the per-event path costs 3–5 index round
     * trips each, which caps ingest in the low thousands per second. Two
     * shapes, by whether the batch mutates via deletions:
     *
     *  - PURE RECORDS: [BulkRecordInsert] chunks the read checks and pipelines
     *    one [EventIndex.putAll]; its dedup reads run outside the writer lock
     *    so parallel relays overlap them (a raced duplicate is an idempotent
     *    re-put, or for a replaceable kind caught by the locked version read
     *    and answered `duplicate:`); guards and supersession stay under it.
     *  - CONTAINS kind 5/62: [BulkMixedInsert] batch-reads the working set and
     *    replays the per-event rules in memory, order preserved, then writes
     *    the diff.
     *
     * A single event (a batch under [BULK_MIN]) loops [EventAdmission.admit].
     *
     * A PURE-RECORD BATCH IS SPLIT BY TRUST. The events that touch reputation
     * (cards, provider lists — see [touchesTrust]) commit under the trust gate;
     * everything else commits under [writes] alone, first. The two halves
     * cannot interact: a card's or a list's supersession address is
     * `(kind, pubkey, d)`, which no other kind in the batch can share; dedup is
     * per id; the guard probes are per owner and read-only. So the split
     * changes no outcome (they are merged back by position) and it takes the
     * mirror's 999 notes out from behind the drain slice their one card has to
     * wait for — and holds the gate for one small commit instead of the whole
     * write stage. A MIXED batch (any kind 5/62) stays whole: [BulkMixedInsert]
     * replays it in order because a deletion may target an event earlier in
     * the same batch, and a kind 5 by id may be pointing at a card.
     */
    override suspend fun batchInsert(events: List<Event>): List<IEventStore.InsertOutcome> {
        checkWritable("batchInsert")
        return withActivity(Activity.BatchInsert) {
            val outcomes = batchInsertUnder(events)
            // Every write path already reports a typed outcome per event; this
            // just keeps the tally. "81% of what this node is offered is
            // already stored" is what tells an operator to narrow a sync.
            bookOutcomes(Activity.BatchInsert, outcomes)
            outcomes
        }
    }

    /** [batchInsert]'s body; split because `withActivity` cannot express a non-local return. */
    private suspend fun batchInsertUnder(events: List<Event>): List<IEventStore.InsertOutcome> {
        // A batch decided WITHOUT I/O (all ephemeral, expired or unstorable)
        // is answered holding nothing, like the single insert, unless it
        // carries a trust kind (whose commit settles the ledger — see
        // [insertOne]). `all` stops at the first event that needs the store,
        // which in an ordinary batch is the first one, so this costs one
        // event's checks.
        if (events.all { admission.localOutcome(it) != null } && events.none { touchesTrust(it) }) {
            return events.map { admission.localOutcome(it)!! }
        }
        if (events.any { it is DeletionRequestEvent || it is RequestToVanishEvent }) {
            return lockedForBatch(events) { if (events.size < BULK_MIN) events.map { admission.tryAdmit(it) } else bulkMixed.run(events) }
        }
        // Bulk-or-loop is decided on the batch the CALLER sent, not on a
        // half: a 30-event batch split 15/15 must not fall to the per-event
        // loop on both sides for having been split.
        val bulk = events.size >= BULK_MIN
        val trustAt = BooleanArray(events.size) { touchesTrust(events[it]) }
        val trustCount = trustAt.count { it }
        if (trustCount == 0) return insertRecords(events, trust = false, bulk = bulk)
        if (trustCount == events.size) return insertTrustRecords(events, bulk)
        val plainOut = insertRecords(events.filterIndexed { i, _ -> !trustAt[i] }, trust = false, bulk = bulk)
        val trustOut = insertTrustRecords(events.filterIndexed { i, _ -> trustAt[i] }, bulk)
        var p = 0
        var t = 0
        return events.indices.map { i -> if (trustAt[i]) trustOut[t++] else plainOut[p++] }
    }

    /**
     * A batch's cards and provider lists, the cards spread over the trust lanes
     * ([lanesCards]) when there are lanes.
     *
     * The LISTS GO FIRST, under the whole gate: a card that follows its service's
     * list in one batch must be judged by the map that names it. Nothing else
     * about their order shows; a list and a card share no address. Then each
     * lane's cards commit at once, a commit each.
     *
     * A run too small to be worth a commit per lane ([LANE_MIN] cards each)
     * stays one commit, under the lanes it needs.
     *
     * A lane that fails does not stop the others: they finish, then the batch
     * throws, and the caller's re-offer reads what landed as stored.
     */
    private suspend fun insertTrustRecords(
        events: List<Event>,
        bulk: Boolean,
    ): List<IEventStore.InsertOutcome> {
        if (!lanesCards()) return insertRecords(events, trust = true, bulk = bulk)
        val outcomes = arrayOfNulls<IEventStore.InsertOutcome>(events.size)
        val (cards, lists) = events.indices.partition { events[it].kind == UserAssertionEvent.KIND }

        suspend fun run(
            rows: List<Int>,
            lanes: List<Int>?,
        ) = insertRecords(rows.map { events[it] }, trust = true, bulk = bulk, lanes = lanes).forEachIndexed { i, o -> outcomes[rows[i]] = o }

        if (lists.isNotEmpty()) run(lists, null)
        val byLane = cards.groupBy { trustLaneOf(events[it])!! }.toSortedMap()
        if (byLane.size == 1 || cards.size < byLane.size * LANE_MIN) {
            if (cards.isNotEmpty()) run(cards, byLane.keys.toList())
        } else {
            val failures =
                supervisorScope {
                    byLane.map { (lane, rows) -> async { run(rows, listOf(lane)) } }.mapNotNull { part ->
                        try {
                            part.await()
                            null
                        } catch (t: Throwable) {
                            currentCoroutineContext().ensureActive()
                            t
                        }
                    }
                }
            failures.firstOrNull()?.let { first ->
                failures.drop(1).forEach { if (it !== first) first.addSuppressed(it) }
                throw first
            }
        }
        return outcomes.map { it!! }
    }

    /** What an event's id is claimed under beside its path ([CrossPathIds]): its trust lane, or -1 for what takes none. */
    private fun claimLane(event: Event): Int = trustLaneOf(event) ?: -1

    /**
     * One run of plain records (no kind 5/62) — the bulk path when [bulk], a
     * loop otherwise — under [writes] when it holds no trust kind, and under
     * the trust gate ALONE when [trust]: then every event in it is a card or a
     * provider list ([lockedForTrustRecords]).
     */
    private suspend fun insertRecords(
        events: List<Event>,
        trust: Boolean,
        bulk: Boolean,
        /** The trust lanes its cards take, null for the whole gate. */
        lanes: List<Int>? = null,
    ): List<IEventStore.InsertOutcome> {
        // The caller routes any kind 5/62 to the mixed path first; a trust run here is cards and lists.
        check(!trust || events.all(::isTrustRecord)) { "a trust run of records holds a kind that needs writes" }
        // Claimed BEFORE the plan, whose dedup probe is the first read that decides a write.
        val path = if (trust) CrossPathIds.Path.TRUST else CrossPathIds.Path.PLAIN
        return crossPathIds.holding(path, events.map { it.id }, events.map(::claimLane)) { refused ->
            if (refused.isEmpty()) return@holding insertClaimedRecords(events, trust, bulk, lanes)
            // Another event under the same id is being written by the other path: a transient
            // failure the caller re-offers, never `duplicate:` (that write may yet fail).
            val kept = events.filter { it.id !in refused }
            val keptOut = if (kept.isEmpty()) emptyList() else insertClaimedRecords(kept, trust, bulk, lanes)
            var k = 0
            events.map { if (it.id in refused) IEventStore.InsertOutcome.Failed(Rejections.INSERT_FAILED) else keptOut[k++] }
        }
    }

    /** [insertRecords], its ids held ([CrossPathIds]). */
    private suspend fun insertClaimedRecords(
        events: List<Event>,
        trust: Boolean,
        bulk: Boolean,
        lanes: List<Int>?,
    ): List<IEventStore.InsertOutcome> {
        if (!bulk) return recordsLocked(trust, lanes) { lane -> committing(trust, lane = lane) { events.map { admission.tryAdmit(it) } } }
        // PLANNED OUTSIDE THE LOCKS, as before: the plan is reads only.
        val plan = bulkRecords.plan(events)
        // Only what survived the lock-free dedup is declared: a mirror's card
        // batch is mostly duplicates, and insuring those would be marker writes
        // for cells nobody writes.
        val planned = if (trust) plan.events.filterIndexed { i, _ -> plan.outcome[i] == null } else emptyList()
        // Every event decided lock-free (duplicates, ephemeral, expired — a
        // mirror's re-offer of what it fed last time): the commit would write
        // nothing and change no outcome, so it does not queue for the lock.
        // A TRUST run commits anyway: an empty trust commit still settles the
        // projection's ledger, and an all-duplicates re-offer of a batch whose
        // cells failed is exactly the write that heals it (TrustProjectionTest).
        // Unless one of them names an address a failed write left owing a
        // sweep: that re-offer is the write that finishes it ([OwedSweeps]).
        if (!trust && plan.outcome.all { it != null } && !owedSweeps.owesAny(events)) return plan.outcome.map { it!! }
        return recordsLocked(trust, lanes) { lane -> committing(trust, planned, lane) { bulkRecords.commit(plan) } }
    }

    /** [insertRecords]' lock: the gate alone, or [lanes] of it, for a trust run (its commit is the caller's), [writes] for a plain one. */
    private suspend fun <T> recordsLocked(
        trust: Boolean,
        lanes: List<Int>?,
        body: suspend (lane: Int?) -> T,
    ): T = if (trust) trustRecordsLocked(lanes, body) else locks.underWrites(WriteLocks.INGEST) { body(null) }

    /**
     * Tally a batch's typed outcomes onto the outcomes altitude.
     *
     * TALLIED LOCALLY FIRST, then booked once per distinct reason. A batch is
     * overwhelmingly one reason — a mirroring relay's is ~99% duplicates — so
     * per-event booking paid two `computeIfAbsent` lookups 20,000 times to
     * reach a handful of counters (measured: 63.2 ns/event against 33.3 ns
     * batched).
     */
    private fun bookOutcomes(
        activity: Activity,
        outcomes: List<IEventStore.InsertOutcome>,
    ) {
        if (outcomes.isEmpty()) return
        val tally = HashMap<String, Long>(4)
        for (o in outcomes) {
            val reason =
                when (o) {
                    is IEventStore.InsertOutcome.Accepted -> CostLedger.ADMITTED

                    is IEventStore.InsertOutcome.Rejected -> Rejections.reasonOf(o.reason)

                    // A transient engine failure, not a semantic verdict. Kept
                    // separate from the rejection reasons so a broken engine can
                    // never read as a corpus full of duplicates.
                    else -> OUTCOME_FAILED
                }
            tally[reason] = (tally[reason] ?: 0L) + 1L
        }
        tally.forEach { (reason, n) -> metrics.outcome(activity, reason, n) }
    }

    /** No rollback: buffered inserts apply in order; the first rejection propagates and aborts the rest. */
    override suspend fun transaction(body: IEventStore.ITransaction.() -> Unit) {
        checkWritable("transaction")
        withActivity(Activity.BatchInsert) {
            val buffered = ArrayList<Event>()
            object : IEventStore.ITransaction {
                override fun insert(event: Event) {
                    buffered += event
                }
            }.body()
            lockedForBatch(buffered) { buffered.forEach { admission.admit(it) } }
        }
    }

    // ---- queries ------------------------------------------------------------

    /**
     * Map a filter to an [EventQuery] stamped with the request's clock (one
     * [cutoffSecs] per request, so sibling filters can't disagree about an
     * event expiring on the boundary — nor, since it is also the RECENCY
     * ranking instant, about how old the same document is) and the ranking
     * observer. An explicit
     * `observer:` search token wins over the connection [observer] — scores
     * are public, so a client may rank through any lens.
     *
     * THE OBSERVER GATE: supplying an observer opts the whole request into
     * that lens — including plain recall. A non-search query with a resolved
     * observer keeps its NIP-01 recency order but drops authors below the
     * trust floor ([EventQuery.minRank] if the query set one via
     * `filter:rank:…`, else [DEFAULT_MIN_RANK]). `include:spam` opts out of
     * the DEFAULT floor only — an explicit floor survives it. Queries that
     * chose a profile (`sort:`) or carry terms already gate through their own
     * profile; reads that never resolve an observer are untouched — recall
     * without a lens is never gated.
     */
    private fun Filter.toExpiryQuery(
        cutoffSecs: Long,
        observer: String? = null,
    ): EventQuery? =
        toEventQuery()?.let {
            // nowSecs: the same instant the expiry cutoff uses. recallOrdered
            // MERGES sibling filters' hits by engine score, and with recency in
            // the profile a score is a function of the instant it was asked at
            // — so letting each filter stamp its own clock would put one merge
            // on two scales, which is the exact thing cutoffSecs exists to stop.
            // It also puts the store's injectable clock in charge of ranking.
            val q = it.copy(notExpiredAt = cutoffSecs, nowSecs = it.nowSecs ?: cutoffSecs, observer = it.observer ?: observer)
            val floor = q.minRank ?: DEFAULT_MIN_RANK.takeUnless { q.includeSpam }
            // Phrases count as search text (they gate through the search
            // profiles); an exclusion-only (notSearch) query is plain recall.
            val termless = q.search == null && q.phrases.isEmpty()
            when {
                q.observer != null && termless && q.ranking == null && floor != null -> {
                    q.copy(ranking = EventYql.RANK_RECENCY_GATED, minRank = floor)
                }

                // `sort:recent` with nothing to gate through AND nothing to
                // search IS a plain NIP-01 filter — the gated profile would
                // order it identically while forgoing the recency profile and
                // the count-probe planner (both key on a ranking-free query),
                // and would rank every match to say so. Handed back to the
                // plain path. A `sort:recent` carrying TERMS keeps the profile:
                // there, ranking-free means the RELEVANCE profiles, which is
                // the order the caller just asked us not to use.
                q.observer == null && termless && q.ranking == EventYql.RANK_RECENCY_GATED -> {
                    q.copy(ranking = null, minRank = null)
                }

                else -> {
                    q
                }
            }
        }

    override suspend fun <T : Event> query(filter: Filter): List<T> = query(listOf(filter))

    /**
     * NOTE ON [T]: the reference expansion adds rows the caller's own recall
     * never returned — the subjects a matched label, assertion or Trusted List
     * nominates — so a SEARCHING read can serve more events than it matched.
     * What it cannot do is serve a KIND the filters did not name: `PageAssembly.asked`
     * holds the page to the caller's own kinds, so `query<MetadataEvent>(
     * kinds=[0], search=…)` is still all kind 0 and the unchecked cast below —
     * the interface's own idiom — stays honest. A read that named NO kinds
     * admits everything by definition, and there a mixed page is what was
     * asked for.
     */
    @Suppress("UNCHECKED_CAST")
    override suspend fun <T : Event> query(filters: List<Filter>): List<T> = withActivity(Activity.Query) { queryUnder(filters) }

    /** [query]'s body; split for the reason [batchInsertUnder] is. */
    private suspend fun <T : Event> queryUnder(filters: List<Filter>): List<T> = reportingPartial { pageOf(filters) }

    /** [queryUnder]'s page. */
    @Suppress("UNCHECKED_CAST")
    private suspend fun <T : Event> pageOf(filters: List<Filter>): List<T> {
        val observer = connectionObserver()
        val cutoff = nowSecs()
        val queries = lensedRanked(filters.mapNotNull { it.toExpiryQuery(cutoff, observer) })
        // Reconstruct via Quartz's by-kind factory straight from the stored
        // fields, skipping the serialize+parse round trip; see [toEvent].
        return pages.serve(queries, filters, docPage).map { it.toEvent() } as List<T>
    }

    /**
     * Raw read path: recall matches as Quartz [RawEvent]s, skipping the
     * per-hit tag parse and the Event object model — a relay serving REQs
     * straight to the wire re-serializes each event anyway (see
     * [EventIndex.rawSearch]). Same recall, expiry, dedup, and ordering as
     * [query]; only the projection differs.
     *
     * STREAMED where the engine can ([EventIndex.rawStream]): a REQ of termless recency reads is
     * handed to [onEach] as it is read instead of as one list after [PageAssembly.serve]. Nothing
     * that pipeline does applies to such a read — no expansion and no rerank without terms, no
     * kind narrowing without an expansion, no per-author cap on an unranked page — so the rows and
     * their order are the list's. Any other REQ, or an engine that declines, takes the list.
     */
    override suspend fun rawQuery(
        filters: List<Filter>,
        onEach: (RawEvent) -> Unit,
    ) = withActivity(Activity.Query) {
        val rows =
            reportingPartial {
                val observer = connectionObserver()
                val cutoff = nowSecs()
                val queries = lensedRanked(filters.mapNotNull { it.toExpiryQuery(cutoff, observer) })
                if (queries.isNotEmpty() && index.rawStream(queries.map { served(it) }, onEach)) null else pages.serve(queries, filters, rawPage)
            }
        rows?.forEach(onEach)
        Unit
    }

    /**
     * Kind-0 profiles whose OWN text matches [text], each with its engine score
     * under [observer]'s lens: the default relevance profile at the default
     * trust floor, as a NIP-50 `"<text> observer:<hex>"` read ranks them. No
     * reference expansion — a spliced subject carries its pointer's placement,
     * not a score of its own. Extensions in [text] are overridden, not honoured.
     *
     * ONE engine query. Hits only when [observer]'s 10040 resolves a rank service
     * in the projection's cached provider map: without one the engine would rank
     * by text alone, which is not the observer's ranking. The map is the one every
     * lensed read shares, so a cold one (first read, or after a 10040 write) costs
     * this call the same kind-10040 read it costs a NIP-50 read. Whether that
     * service's scores are mirrored yet is not asked — a sample of its cards could
     * not tell anyway — so a profile with no projected score is gated out like any
     * NIP-50 read's.
     *
     * The lens is resolved ONCE and applied here, not through [lensed]: a second
     * lookup could land on a rebuilt map and query under a different service than
     * the one [ScoredSearch.rankService] reports.
     */
    override suspend fun scoredProfileSearch(
        text: String,
        observer: String,
        limit: Int,
    ): ScoredSearch = withActivity(Activity.Query) { reportingPartial { scoredProfiles(text, observer, limit) } }

    /** [scoredProfileSearch]'s body. */
    private suspend fun scoredProfiles(
        text: String,
        observer: String,
        limit: Int,
    ): ScoredSearch =
        run {
            require(limit > 0) { "limit must be positive" }
            val key = observer.lowercase()
            require(Hex.isHexKey(key)) { "observer must be 64-hex" }
            val providers = providers()
            if (providers?.partial == true) ServedDegraded.markCurrent()
            val lens = providers?.servedLensOf(key)
            val service = lens?.rank ?: return@run ScoredSearch(emptyList(), null)
            val cutoff = nowSecs()
            val q =
                Filter(kinds = listOf(MetadataEvent.KIND), search = text, limit = limit)
                    .toExpiryQuery(cutoff, key)
                    ?.copy(observer = key, rankKey = service, followersKey = lens.followers, ranking = null, minRank = DEFAULT_MIN_RANK, includeSpam = false)
            // Extensions alone leave nothing to match on.
            if (q == null || (q.search == null && q.phrases.isEmpty())) return@run ScoredSearch(emptyList(), service)
            val hits =
                index
                    .searchRanked(served(q))
                    // An engine that does not rank reports no score; one is never invented.
                    // NaN/Inf has no JSON form and no place in an order: dropped, not serialized.
                    .mapNotNull { r -> r.score?.takeIf { it.isFinite() }?.let { ScoredSearch.Hit(r.hit.pubkey, it) } }
                    .sortedByDescending { it.score }
                    .distinctBy { it.pubkey }
            ScoredSearch(hits, service)
        }

    override suspend fun <T : Event> query(
        filter: Filter,
        onEach: (T) -> Unit,
    ) = query<T>(filter).forEach(onEach)

    /**
     * The observer gate for [filters]' LIVE events — or null when there is
     * nothing to hold them to: no filter gates (no observer, `include:spam`'s
     * floor of 0, `sort:text`) and none searches, so such a subscription pays
     * nothing. Built from the same query each filter's stored read compiles to
     * (connection observer and `observer:` token, floor, lens — resolved in one
     * pass), and gated by `EventYql.gateFloor`, the rule every read path
     * shares. See [LiveGate]; call it in the subscription's own context, where
     * the connection observer is read from.
     */
    override suspend fun liveGate(filters: List<Filter>): LiveGate? = liveGateWith(filters, liveWords::of)

    /** [liveGate] reading an event's words through [wordsOf] — the store's shared [liveWords] in production, anything a test compares it with. */
    internal suspend fun liveGateWith(
        filters: List<Filter>,
        wordsOf: (Event) -> List<String>,
    ): LiveGate? {
        val observer = connectionObserver()
        val cutoff = nowSecs()
        val compiled = filters.mapNotNull { f -> f.toExpiryQuery(cutoff, observer)?.let { f to it } }
        // NO LENS RESOLVED HERE. A rule needs the observer, the floor and the words; each live event
        // resolves its own lens through [liveLenses], which defers while the map is unknown. Resolving
        // it here was strict (the gate is built outside AcceptPartial), so with the provider map cold
        // and a content node down it failed every ranked REQ before the REQ read a stored row.
        val rules =
            compiled.map { (f, q) ->
                val floor = EventYql.gateFloor(q)
                val text =
                    LiveGate.Text(
                        // The words the page was read with, cut as EventYql cuts them
                        // ([IndexableChars.searchWords]: the first words within the word,
                        // token and length caps): a word the engine never asked for must
                        // not refuse a live note the page served.
                        terms =
                            q.search
                                ?.let(IndexableChars::searchWords)
                                .orEmpty()
                                .flatMap(LiveGate.Text::words),
                        phrases =
                            PhraseRuns
                                .phrasesOf(q.phrases)
                                .flatMap(PhraseRuns::pieces)
                                .map(LiveGate.Text::words)
                                .filter { it.isNotEmpty() },
                        excluded =
                            PhraseRuns
                                .exclusionsOf(q.notSearch)
                                .map { w -> PhraseRuns.exclusionPieces(w).map(LiveGate.Text::words).filter { it.isNotEmpty() } }
                                .filter { it.isNotEmpty() },
                    )
                LiveGate.Rule(f, text.takeUnless { it.isEmpty() }, if (floor != null) q.observer else null, floor)
            }
        if (rules.none { it.floor != null || it.text != null }) return null
        return LiveGate(rules, trustCells, liveLenses, wordsOf)
    }

    /**
     * One words memo for EVERY gate this store builds, which is the point of it: each live
     * subscription has its own gate, so a memo per gate would still extract and tokenize a note
     * once per open searching feed. See [LiveWords].
     */
    internal val liveWords = LiveWords()

    /**
     * [pubkey]'s trust chain: their stored 10040, the lens it resolves to (the
     * cached pass AND the stored list), and whether the rank service has signed
     * anything here — three reads of at most one document each. A store built
     * without [TrustProjection] resolves no lens and says so: the list is still
     * read, the services and cards are not.
     */
    override suspend fun lensOf(pubkey: String): TrustChain =
        withActivity(Activity.Query) {
            val key = pubkey.lowercase()
            require(Hex.isHexKey(key)) { "pubkey must be 64-hex" }
            val trust = index as? TrustProjection
            if (trust == null) {
                val listed = index.search(EventQuery(kinds = listOf(TrustProviderListEvent.KIND), authors = listOf(key), notExpiredAt = nowSecs(), limit = 1, headersOnly = true)).isNotEmpty()
                return@withActivity TrustChain(key, listed, null, null, null, null, null, null)
            }
            val l = TrustExplain(index, trust.reputations, trust.recompute, nowSecs).lens(key)
            TrustChain(key, l.hasProviderList, l.rankService, l.followersService, l.storedRankService, l.storedFollowersService, l.rankServiceHasCards, l.passAgeSecs)
        }

    /** The rank cells [liveGate] reads: the projection's reputation index, or none on a store assembled without it. */
    private val trustCells = TrustCells((index as? TrustProjection)?.reputations, nowSecs)

    override suspend fun <T : Event> query(
        filters: List<Filter>,
        onEach: (T) -> Unit,
    ) = query<T>(filters).forEach(onEach)

    /**
     * NIP-45 COUNT == the REQ's MATCHED feed, exactly: the same observer
     * (ranking gates included), the same per-filter limits, the same
     * cross-filter id dedup — the number a client could verify by running the
     * REQ and counting what it MATCHED. One deliberate exception: the search
     * expansion's ADDED rows — converted pointers and their spliced subjects —
     * are not counted, so a searching COUNT can undercount the frames its REQ
     * serves. Counting them would cost the full ranked recall plus the
     * expansion's subject lookups on a path whose whole point is to be cheaper
     * than the REQ, to count rows that exist to be *extra*; a client sizing a
     * slice wants the match set, and that is what it gets.
     *
     * A GATED count is therefore a recall, not a grouping: the trust floor
     * reads the observer's cell in the author's reputation tensor, which no YQL
     * `count()` can express, so an observer's count costs a full ranked pass
     * over the match set. Only the ungated shapes reach the cheap engine count
     * below. Bounding that cost is the FILTER's job, as with every other query
     * here — the store adds no cap of its own (see [VespaEventStore.open]).
     */
    override suspend fun count(filter: Filter): Int = count(listOf(filter))

    override suspend fun count(filters: List<Filter>): Int = withActivity(Activity.Count) { countUnder(filters) }

    /** [count]'s body; split for the reason [batchInsertUnder] is. */
    private suspend fun countUnder(filters: List<Filter>): Int {
        val observer = connectionObserver()
        val cutoff = nowSecs()
        val queries =
            lensed(filters.mapNotNull { it.toExpiryQuery(cutoff, observer) })
                // A present limit <= 0 is the "matches nothing" sentinel on the
                // feed, so it contributes nothing to the count either.
                .filterNot { (it.limit ?: 1) <= 0 }
        if (queries.isEmpty()) return 0
        // Multi-filter: the feed dedups across filters, so the count is the union of their served sets —
        // counted without holding it (search/UnionCount.kt).
        return if (queries.size == 1) countOne(queries[0]) else countUnion(index, queries, ::countOne)
    }

    /** One filter's served count, clamped to its limit (STORE-C01). */
    private suspend fun countOne(q: EventQuery): Int =
        when {
            // Ranked/searching: only the search path applies the observer's
            // trust floor and spam gate, so the count must be of what the
            // feed would SERVE, not of what the filter matches. That used to
            // mean recalling the page and taking its size, which fetched a
            // full document summary per counted event to produce an integer
            // — 76.0s for a "bitcoin" COUNT on the production relay against
            // 4.9s for the same search (2026-09-01). [EventIndex.count]
            // answers the same gated number from the engine's own
            // `totalCount` with one hit; the clamp below is unchanged, so
            // the ANSWER is identical (STORE-C01: a count honours its
            // filter's limit).
            q.isRanked() || q.limit != null -> {
                val served = index.count(q.copy(limit = null))
                q.limit?.let { minOf(served, it) } ?: served
            }

            // Plain, unbounded: the engine's exact grouping count.
            else -> {
                index.count(q)
            }
        }

    /**
     * Every distinct value of [tagName] at position [valueIndex] across
     * [filter]'s matches, optionally narrowed by [where] — which sees the
     * WHOLE tag, so a positional condition on another element is expressible
     * (NIP-65's write marker, NIP-85's relay position).
     *
     * It rides the tags-only visit projection ([EventIndex.visitTags]) BY
     * DEFAULT, not a grouping over `tag_index`: that field is a derived, lossy
     * view (single-letter names, first values only), so a grouping never sees a
     * multi-character name and cannot apply a positional condition — it would
     * return a SUPERSET.
     *
     * WHERE THE SUPERSET IS THE ANSWER, though, the grouping is exactly right,
     * and [unconditional] is how a caller says so: a one-letter tag read at
     * position 1 with no condition on the rest of it. Then the engine
     * aggregates and the corpus is never walked — measured at ~1s against
     * ~157s for every relay url in 3.27M NIP-65 lists. Any other shape takes
     * the walk and gets the exact set.
     *
     * Empty values are skipped, and expiry is honored like [count]. An
     * `observer:` on [filter] reads through that observer's lens like every
     * read here: the values come from the GATED set, and a gated select always
     * walks, since the grouping cannot gate.
     */
    override suspend fun distinctTagValues(
        filter: Filter,
        tagName: String,
        valueIndex: Int,
        /**
         * Whether the caller's [where] actually looks at the tag. It cannot be
         * inferred — a lambda is opaque — and guessing wrong would answer a
         * SUPERSET silently, so the default is the safe one and only a caller
         * that knows it has no positional condition opts in.
         *
         * BEFORE [where], not after: `where` is function-typed, so a parameter
         * added past it captures every trailing-lambda call site as this
         * Boolean instead. The compiler caught it; the ordering keeps it caught
         * for good.
         */
        unconditional: Boolean,
        where: (List<String>) -> Boolean,
    ): Set<String> = withActivity(Activity.Query) { distinctTagValuesUnder(filter, tagName, valueIndex, unconditional, where) }

    /** [distinctTagValues]'s body; split for the reason [batchInsertUnder] is. */
    private suspend fun distinctTagValuesUnder(
        filter: Filter,
        tagName: String,
        valueIndex: Int,
        unconditional: Boolean,
        where: (List<String>) -> Boolean,
    ): Set<String> {
        // lensed, like every other read: a filter's `observer:` token must reach
        // the engine as the services its 10040 names, or the gate reads the
        // empty lens ("trusts nobody") and the select answers nothing.
        val q = filter.toExpiryQuery(nowSecs())?.let { lensed(listOf(it)).single() } ?: return emptySet()
        // THE FAST PATH, and every one of these conditions is load-bearing.
        // `tag_index` is lossy in three ways at once — single-letter names,
        // first values only, nothing of the rest of the tag — so a grouping
        // over it answers this question and no other. Drop any condition and
        // the answer silently widens. Including the GATE: a grouping runs
        // unranked, so a gated select would get every author's values.
        if (unconditional && valueIndex == 1 && tagName.length == 1 && EventYql.gateFloor(q) == null) {
            index.distinctTagIndexValues(q, tagName)?.let { return it }
        }
        val out = HashSet<String>()
        index.visitTags(q) { page ->
            for (tags in page) {
                for (tag in tags) {
                    if (tag.size > valueIndex && tag[0] == tagName && where(tag)) {
                        tag[valueIndex].takeIf(String::isNotEmpty)?.let(out::add)
                    }
                }
            }
            true
        }
        return out
    }

    /**
     * (created_at, id) pairs straight off the docs — no Event materialization.
     * Every TERMLESS filter goes to the engine's id walk, so a negentropy
     * session sees the COMPLETE set even when it dwarfs a search page, and a
     * GATED one through the lens that observer's 10040 resolves to (the walk
     * gates engine-side on EventYql.gateFloor, the rule the REQ gates on).
     * The observer is chosen exactly as [query] chooses it: an `observer:`
     * token on the filter, else the connection's NIP-42 identity off
     * [StoreQueryContext], and `include:spam` waives the default floor of
     * either. So a NEG-OPEN and a REQ of one filter on one connection answer
     * one set; when they did not, an authenticated peer reconciled every
     * below-floor id as missing and its by-id REQ was then gated to nothing,
     * every pass.
     *
     * STRICT, never under [AcceptPartial]: a reconcile acts on absence, so a
     * set read from part of a degraded cluster, or a lens resolved from part of
     * the provider lists, would have a peer delete or re-push what it was not
     * shown. So on a degraded cluster ANY NEG-OPEN fails (the relay answers
     * NEG-ERR) where its REQ is served partial: the walk never accepts a partial
     * answer, signed in or not. One that reads a lens ([EventYql.readsLens]) has a
     * second way to fail: its lens lookup is never accepted partial either, so
     * with the provider map cold and the 10040s unreadable it fails even where the
     * walk itself could be answered. A read that reads no lens — `include:spam`,
     * no text, no `sort:`, no floor — never looks one up, so it fails or answers
     * alike for every caller. A limit'd walk is the
     * newest N with NIP-01's id tiebreak, the page a recency read serves; a
     * limit'd TRUST SORT's first N are its most trusted, so the engine answers
     * it with the same ranked search its REQ runs (VespaEventIndex.visitIds).
     * Only searching filters keep the search path here, since their semantics
     * live there — and there the NEG set and the REQ page can still differ: the
     * snapshot takes the engine's ranked hits (`index.search`) as they are, while
     * the REQ's page assembly adds the reference expansion's pointers and spliced
     * subjects and applies the per-author cap. A searching filter is a relevance
     * question, which a reconcile does not answer exactly; documented, not fixed.
     *
     * Both used to go wrong on a relay that stamped its REQ `default_limit` on
     * NEG-OPEN: a limit'd filter left the walk for one bounded search page, so
     * a reconcile covered the newest `default_limit` events and called that the
     * set; and the token's gate ran with no lens resolved — the empty tensor,
     * "trusts nobody" — so an observer-declared reconcile covered NOTHING.
     *
     * [maxEntries] returns at most `maxEntries + 1` — one over, so the caller
     * can tell "at budget" from "over budget" — and STOPS the walk there: a
     * caller sizing a sync window only needs to learn the set exceeds its
     * budget, not scan a 10M corpus to prove it.
     *
     * That cap counts UNIQUE ids, which is why cross-filter dedup runs INLINE
     * rather than over the collected list at the end. Capping RAW hits would
     * stop the walk while the deduped union was still under budget, handing back
     * a partial set indistinguishable from a complete one.
     *
     * [onProgress] fires after every page — the walk is the longest silent phase
     * a mirror has.
     */
    override suspend fun snapshotIdsForNegentropy(
        filters: List<Filter>,
        maxEntries: Int?,
        onProgress: ((collected: Int) -> Unit)?,
    ): List<IdAndTime> = withActivity(Activity.Snapshot) { snapshotUnder(filters, maxEntries, onProgress) }

    /** [snapshotIdsForNegentropy]'s body; split for the reason [batchInsertUnder] is. */
    private suspend fun snapshotUnder(
        filters: List<Filter>,
        maxEntries: Int?,
        onProgress: ((collected: Int) -> Unit)?,
    ): List<IdAndTime> {
        val all = ArrayList<IdAndTime>()
        val cap = sentinelCap(maxEntries)
        walkSnapshot(filters, cap, onProgress) { id, createdAt -> all += IdAndTime(createdAt, id) }
        // A page (or a search, which has no page hook to stop on) can carry
        // the count past the cap — trim to the sentinel the contract promises.
        return if (cap != null && all.size > cap) all.subList(0, cap) else all
    }

    /**
     * The same walk as [snapshotIdsForNegentropy], inserted straight into a sealed negentropy
     * storage, so a single-filter walk holds no per-id object (a multi-filter one still dedups by
     * id); null when the set exceeds [maxEntries]. The storage is this store's own, since a relay
     * holds it for as long as the peer leaves its session open ([PackedNegentropyStorage]).
     */
    override suspend fun sealedNegentropyStorage(
        filters: List<Filter>,
        maxEntries: Int,
    ): IStorage? =
        withActivity(Activity.Snapshot) {
            val storage = PackedNegentropyStorage()
            val unique = walkSnapshot(filters, sentinelCap(maxEntries), null) { id, createdAt -> storage.insert(createdAt, id) }
            if (unique > maxEntries) null else storage.also { it.seal() }
        }

    /** One past [maxEntries], the overflow sentinel; no cap at all where one past would not fit an Int. */
    private fun sentinelCap(maxEntries: Int?): Int? = maxEntries?.takeIf { it < Int.MAX_VALUE }?.plus(1)

    /** Hands every unique matching (id, created_at) to [sink]; stops once [cap] are handed. Returns how many were. */
    private suspend fun walkSnapshot(
        filters: List<Filter>,
        cap: Int?,
        onProgress: ((collected: Int) -> Unit)?,
        sink: (id: String, createdAt: Long) -> Unit,
    ): Int {
        var count = 0
        // Only a multi-filter snapshot can repeat an id — one query never
        // returns a doc twice — so the single-filter walk pays nothing here.
        val seen = if (filters.size > 1) HashSet<String>() else null

        fun collect(
            id: String,
            createdAt: Long,
        ) {
            if (seen == null || seen.add(id)) {
                sink(id, createdAt)
                count++
            }
        }

        // Exclude already-expired events (NIP-40), exactly as query/count do —
        // otherwise a peer keeps trying to reconcile events we refuse to serve.
        val cutoff = nowSecs()
        // SERIAL, where `query` and `count` fan out at QUERY_FANOUT — and it is
        // a choice, not an oversight. The fold below is unsynchronized (the sink,
        // `seen`), so a fan-out would have to hand each walk its own list and
        // merge after, which on the one read that materializes a whole corpus
        // slice adds a partial copy per in-flight filter to the peak. What that
        // buys is bounded by the cap: its early exit — the filters left can
        // only add to the union — is work a fan-out has already done. Worth
        // revisiting for the uncapped NIP-77 catch-up, with the heap measured.
        // The connection's lens, as the REQ reads it: a NEG-OPEN that answered
        // ungated would name ids its REQ then refuses to serve, every pass.
        val observer = connectionObserver()
        // lensed: a filter's `observer:` token must reach the engine as the
        // services its 10040 names, or the gate reads an empty lens.
        for (q in lensed(filters.mapNotNull { it.toExpiryQuery(cutoff, observer) })) {
            // Already over budget: the filters left can only add to the union.
            if (cap != null && count >= cap) break
            if (q.search == null && q.phrases.isEmpty()) {
                index.visitIds(q) { page ->
                    page.forEach { collect(it.id, it.createdAt) }
                    onProgress?.invoke(count)
                    cap == null || count < cap
                }
            } else {
                // Ids alone, and no more than settle the overflow: whole documents were read here,
                // every match of the words, before anything compared their number to the cap.
                index.searchIds(if (cap == null) q else q.copy(limit = minOf(q.limit ?: cap, cap))).forEach { collect(it.id, it.createdAt) }
                onProgress?.invoke(count)
            }
        }
        return count
    }

    // ---- deletes ------------------------------------------------------------

    override suspend fun delete(filter: Filter) = delete(listOf(filter))

    /**
     * BOTH LOCKS, unconditionally — a sweep is defined by a filter, so what it
     * will delete is not known until it runs, and it may well be cards. A
     * removal does not write reputation inline (it queues projection work and the drain
     * re-derives), but `ProjectionLedger.insuring` PERSISTS that mark as a reputation
     * document, and the drain loads and rewrites the same marker under the
     * trust gate. Racing it would drop work the drain had already snapshotted.
     *
     * Cheap where it matters: a sweep is periodic, not the client write path
     * the gate split exists to keep clear.
     */
    override suspend fun delete(filters: List<Filter>) {
        checkWritable("delete", freesSpace = true)
        withActivity(Activity.Delete) { deleteUnder(filters) }
    }

    /** [delete]'s body; split for the reason [batchInsertUnder] is. */
    private suspend fun deleteUnder(filters: List<Filter>) {
        // An EMPTY filter deletes NOTHING (STORE-F10, the reference's deliberate
        // asymmetry with query): as a query it means "everything", and a stray
        // one here would sweep the corpus 10k at a time until the round cap
        // threw, half-wiped.
        //
        // The search extensions go FIRST, as the SQLite store strips them before
        // its own empty-filter check: a delete is matched on its terms alone. In
        // the other order a filter that was nothing but extensions
        // (`include:spam`, `observer:<hex>`, `sort:recent`, `language:pt`), or a
        // blank search, passed the guard and mapped to an UNCONSTRAINED query,
        // since toEventQuery reads a query of nothing but extensions as no
        // constraint, and the sweep deleted the whole store. Stripped, each is
        // the empty filter, and a blank search is no constraint (STORE-S01). It
        // also leaves a delete with terms and an `observer:` ungated, as SQLite
        // deletes it: a sweep never resolves a lens, so an observer it carried
        // read the empty one on Vespa and matched nothing.
        val queries =
            filters
                .strippingSearchExtensions()
                .filterNot { it.isEmpty() || (it.search?.isBlank() == true && it.copy(search = null).isEmpty()) }
                .mapNotNull { it.toEventQuery() }
        if (queries.isEmpty()) return
        locks.gated(trust = true, WriteLocks.SWEEP, WriteLocks.SWEEP_TRUST) {
            // The union, each filter read on the same state (STORE-F07 + D08),
            // not one filter after another: see Deletions.sweepUnion.
            deletions.sweepUnion(queries)
        }
    }

    /**
     * Every author with a live stored event and no live NIP-65 relay list
     * (kind 10002), gift-wrap keys left out — Quartz's contract, answered off
     * author scans instead of Quartz's default, which streams `query(Filter())`
     * and so, on a store whose `query` returns a List, MATERIALIZES THE WHOLE
     * CORPUS (211M events on the production relay) to read one field of each.
     *
     * Three [EventIndex.scanAuthors] walks — everyone, the 10002 authors, the
     * 1059 authors — each a paged visit projecting `pubkey` alone, so the cost
     * is O(events) in the engine and O(authors) here, never a decoded event.
     * The gift-wrap rule ("a 1059's pubkey is a one-time key, not an author")
     * is the one an author scan cannot express, since no [EventQuery] says "not
     * kind 1059": a key that signed a 1059 is dropped unless it ALSO signed
     * something else, which two per-author groupings per 500 such keys decide
     * exactly. Raw corpus semantics, as the contract says "in this store":
     * no lens; expiry honored like every read, so an author whose only 10002
     * expired is missing. Order unspecified.
     */
    override suspend fun authorsMissingOutbox(): List<HexKey> =
        withActivity(Activity.Snapshot) {
            val live = EventQuery(notExpiredAt = nowSecs())
            val withOutbox = index.scanAuthors(live.copy(kinds = listOf(AdvertisedRelayListEvent.KIND)))
            val wrappers = index.scanAuthors(live.copy(kinds = listOf(GiftWrapEvent.KIND)))
            val missing = LinkedHashSet<HexKey>()
            for (author in index.scanAuthors(live)) if (author !in withOutbox) missing += author
            for (chunk in missing.filter { it in wrappers }.chunked(OUTBOX_WRAPPER_CHUNK)) {
                val all = index.countByAuthor(live.copy(authors = chunk))
                val wraps = index.countByAuthor(live.copy(authors = chunk, kinds = listOf(GiftWrapEvent.KIND)))
                // Only gift wraps under this key: a one-time key, not an author.
                for (key in chunk) if ((all[key] ?: 0) <= (wraps[key] ?: 0)) missing -= key
            }
            missing.toList()
        }

    /**
     * NIP-40: remove every event whose expiration has passed — WALKED ONCE, and
     * removed a batch per lock hold, so a publish waits for at most one batch of
     * the sweep rather than all of it. A backlog of N expired events used to
     * hold both writer locks for N / [sweepPage] rounds back to back, each
     * round re-matching and re-sorting everything left (O(N² / page)) and
     * reading full documents; every write in the process queued behind it.
     *
     * TWO PASSES over one fixed cutoff ([Deletions.sweepWalk] each):
     *
     *  1. The TRUST kinds (cards, provider lists) under the trust gate per
     *     batch: their removal is a trust reaction — cells removed, the crash
     *     marker written ahead — that must not race the drain or a card's own
     *     commit, and both hold the gate. Not `writes`: removing a card or a
     *     list conflicts with nothing a plain writer does, the same argument
     *     that lets a card commit without it ([lockedForTrustRecords]). It used
     *     to take both, so a provider whose cards carry `expiration` stalled
     *     every plain writer for each 1,000-card batch of the sweep.
     *  2. Everything else under `writes` ALONE per batch. The removal of any
     *     other kind is no trust reaction at all (`TrustProjection.removeAll`
     *     hands ids of other kinds straight to the index), so it needs what a
     *     plain insert needs and no more. Each batch first looks its ids up
     *     for the trust kinds, inside its hold, and spares any it finds (one
     *     lookup, [removeAllButTrust]) — a
     *     card that landed after pass 1 walked past it, left for the next
     *     sweep. That lookup is sound for the rest of the hold although a
     *     card commits under the gate alone ([lockedForTrustRecords]) and can
     *     land meanwhile: an event is immutable per id, so an id found plain
     *     stays plain (a card offered under a stored plain event's id reads it
     *     as a duplicate, and one racing a plain write of that id is refused,
     *     [CrossPathIds]), and one not found cannot be stored again — every id
     *     here is expired at the cutoff, and admission refuses an event
     *     already expired when offered. Neither pass holds both locks, so the
     *     lock order has nothing to hold. What this buys: the plain bulk of
     *     a backlog neither waits for a trust drain nor stalls one.
     *
     * WHY RELEASING BETWEEN BATCHES IS SAFE HERE, and is not for every sweep:
     *
     *  - Each batch's removes run inside one hold; the walk's READS do not —
     *    the shape the reindex has used since #160. That is sound because an
     *    event is immutable per id: an id the walk saw still names an expired
     *    event, and one removed meanwhile by a supersession or a kind 5 is a
     *    no-op remove (the trust projection reads its own kinds back inside
     *    the hold and reacts only to what is still stored).
     *  - A write between batches sees a state the old sweep never exposed
     *    (some expired events gone, some not), but every event in it is
     *    already expired: reads hide it (`notExpiredAt`), and NIP-40 lets a
     *    relay drop it at any time, so "this expired event is still stored"
     *    was never an invariant anything could rest on. No other document's
     *    admission depends on which expired events are left — a supersession,
     *    tombstone or vanish check against an expired doc already had both
     *    answers depending on when the periodic sweep last ran.
     *  - The cutoff is taken ONCE, before either pass, so the match set is
     *    fixed: an event only joins it with an expiration at or before the
     *    sweep's start, and every admission path rejects an event already
     *    expired by THIS STORE'S clock ([nowSecs], the clock the cutoff is
     *    read from) when it is offered (`EventAdmission.localOutcome`, which
     *    the per-event path, the mixed replay and a transaction all apply,
     *    and the bulk planner's stage A). The only arrivals that can still
     *    match are writes whose expiry check passed BEFORE the cutoff and
     *    commit after it — finitely many, and each walk is a single descent of
     *    `created_at`, so the sweep terminates. Such an arrival is swept by
     *    this pass only if it lands below the walk's cursor before the walk
     *    reaches it; one that lands above the cursor, or after the walk, is
     *    left stored, already hidden from reads, for the next pass — which is
     *    also what the old single-hold sweep did with a write that queued
     *    behind it.
     *
     * The batch is `VESPA_EXPIRY_SWEEP_PAGE` ([EngineTuning.expirySweepPage],
     * default 1,000 ids per hold — see `StoreKnobs.expirySweepPage` for why).
     *
     * An admin [delete] and a vanish keep [Deletions.sweep] under one hold: a
     * filter's match set is NOT fixed — a write between pages could add an
     * event a later page then deletes, which a single-lock delete never would
     * — and a vanish runs inside its own admission, before the request is
     * stored.
     */
    override suspend fun deleteExpiredEvents() {
        checkWritable("deleteExpiredEvents", freesSpace = true)
        withActivity(Activity.Delete) {
            // expiresBefore is strict (<): +1 makes "expires exactly now" due, per NIP-40.
            // NOT `complete`. The walk refuses a degraded page anyway (the cursor's
            // PartialAnswer), and an expired event a short page missed is only
            // left for the next sweep, already hidden from reads. `complete` on
            // the walk used to refuse every page past the first on real Vespa
            // (its totalCount is the whole due set), so a backlog bigger than
            // one walk page never drained. The id lookups that decide a removal
            // keep it.
            val due = EventQuery(expiresBefore = nowSecs() + 1)
            val page = expirySweepPage ?: StoreKnobs.expirySweepPage.value
            deletions.sweepWalk(due.copy(kinds = TrustProjection.TRUST_KINDS), page, remove = { ids -> ids.also { index.removeAll(it) } }) { batch ->
                locks.underGate(WriteLocks.SWEEP_TRUST) { batch() }
            }
            deletions.sweepWalk(due, page, remove = { ids -> removeAllButTrust(ids) }) { batch -> locks.underWrites(WriteLocks.SWEEP) { batch() } }
        }
    }

    /**
     * Everything [pubkey] signed, removed in one walk per lock class with the locks released
     * between batches: [deleteExpiredEvents]'s two passes over an author. A [delete] by author
     * holds both locks to its end and re-matches what is left on every page, which for an author
     * with millions of events stops every writer for as long as it takes.
     *
     * [onErasing] hears each batch, read back from the store, BEFORE it is removed and outside
     * the locks, so a caller that records the ids can never lose one to a crash between the two;
     * a throw from it leaves that batch stored and ends the erase. A crash or a removal that
     * raced this one can have it hear an id twice.
     *
     * The caller refuses the author's writes FIRST. One admitted meanwhile can land behind the
     * walk and stay stored: call again until it returns 0.
     */
    override suspend fun eraseAuthor(
        pubkey: String,
        onErasing: suspend (List<ErasedEvent>) -> Unit,
    ): Long {
        checkWritable("eraseAuthor", freesSpace = true)
        require(Hex.isHexKey(pubkey)) { "eraseAuthor takes a hex pubkey, not '$pubkey'" }
        return withActivity(Activity.Delete) {
            var erased = 0L
            val theirs = EventQuery(authors = listOf(pubkey.lowercase()))
            val page = expirySweepPage ?: StoreKnobs.expirySweepPage.value
            // Only what the store read back is removed: an id it could not name is left for the next call.
            val announce: suspend (List<String>) -> List<String> = { ids ->
                val stored = index.stubs(ids)
                if (stored.isNotEmpty()) onErasing(stored.map { ErasedEvent(it.id, it.createdAt, it.kind) })
                stored.map { it.id }
            }
            val removeCards: suspend (List<String>) -> List<String> = { ids -> ids.also { index.removeAll(it) }.also { erased += it.size } }
            val removePlain: suspend (List<String>) -> List<String> = { ids -> removeAllButTrust(ids).also { erased += it.size } }
            deletions.sweepWalk(theirs.copy(kinds = TrustProjection.TRUST_KINDS), page, remove = removeCards, before = announce) { batch ->
                locks.underGate(WriteLocks.SWEEP_TRUST) { batch() }
            }
            deletions.sweepWalk(theirs, page, remove = removePlain, before = announce) { batch -> locks.underWrites(WriteLocks.SWEEP) { batch() } }
            erased
        }
    }

    /**
     * The expiry sweep's plain-pass remover, called holding `writes` and NOT
     * the trust gate: remove [ids] except the trust kinds, and return what was
     * removed. The projection answers it with one lookup
     * ([TrustProjection.removeAllButTrust]). Any other index looks the trust
     * kinds up here and removes the rest: an index that is not the projection
     * may still be a decorator around one, whose removeAll would react to a
     * card with no gate held.
     */
    private suspend fun removeAllButTrust(ids: List<String>): List<String> {
        (index as? TrustProjection)?.let { return it.removeAllButTrust(ids) }
        val spared =
            index
                .search(EventQuery(ids = ids, kinds = TrustProjection.TRUST_KINDS, limit = ids.size, complete = true, ranking = EventYql.RANK_UNRANKED, headersOnly = true))
                .mapTo(HashSet()) { it.id }
        val doomed = if (spared.isEmpty()) ids else ids.filterNot { it in spared }
        if (doomed.isNotEmpty()) index.removeAll(doomed)
        return doomed
    }

    // ---- full-text reindex --------------------------------------------------

    /**
     * Re-derive the search fields for every stored event. Which kinds are
     * searchable — and how [SearchExtractors] decomposes them — is baked into
     * this build, so docs indexed under old code can be stale until this runs.
     * It also clears fields for kinds that LOST searchability, and it is the
     * RE-FEED that backfills the near-tier prefix/fuzzy attributes on a corpus
     * fed before they existed — a Vespa reindex cannot, because fed fields
     * only change on a put.
     *
     * ORDER MATTERS on an upgraded deployment: deploy the bundled schema
     * BEFORE running this — a serving schema that predates the near fields
     * rejects the backfill puts outright, failing loudly instead of
     * backfilling nothing.
     *
     * It also feeds the STEMMED body columns (`search_text_pt`, `search_text_es`)
     * to the documents fed before they existed: those columns are fed and
     * index-only, so no drift check can see them, and every body that reads as
     * Portuguese or Spanish is re-put on every walk. A walk therefore never
     * converges to zero puts on a corpus holding such notes; that is the price of
     * a column nothing can read back, and it is a small one (about 1% of kind 1s).
     *
     * THIS DOES NOT BACKFILL `search_text_gram`, and the symmetry with the near
     * tier is exactly inverted. That column is DERIVED BY VESPA
     * (`indexing: input search_text | index`), not fed, so nothing this method
     * compares can see it missing: `columnsChanged` reads the search columns,
     * which are identical, and `nearStale` reads the near arrays, which are
     * identical too — so no document is re-put and the walk reports success
     * having repaired nothing. The corpus keeps working, minus body
     * partial-word reach, with no error anywhere. VERIFIED on Vespa 8
     * (2026-08-15): deploying the column onto a populated cluster leaves it
     * empty for every existing document while `search_text` keeps serving.
     *
     * Two things do repair it, and an operator must pick one:
     *   - Vespa REINDEXING, which the deploy response asks for by name
     *     ("Non-document field 'search_text_gram' added; this may be populated
     *     by reindexing"). Triggered on the config server at
     *     `POST …/reindex?clusterId=content&documentType=event`. It is
     *     asynchronous — it goes `pending` and is dispatched by a maintenance
     *     job, not on the call — so do not treat the 200 as completion.
     *   - A full RE-FEED. A plain put re-derives the column at index time, even
     *     with byte-identical content (verified). This method cannot be that
     *     re-feed, by the drift check above.
     */
    override suspend fun reindexFullTextSearch() =
        withActivity(Activity.Reconcile) {
            var cursor: String? = null
            do {
                val progress = reindexFullTextSearch(cursor)
                cursor = progress.cursor
            } while (!progress.done)
        }

    /**
     * Resumable batch: one page of the engine's document walk, with the walk's
     * continuation carried in the opaque [FtsReindexProgress.cursor]. O(page)
     * memory and O(corpus) total.
     */
    override suspend fun reindexFullTextSearch(
        resumeFrom: String?,
        batchSize: Int,
    ): FtsReindexProgress = reindexPage(EventQuery(), resumeFrom, batchSize)

    /**
     * [reindexFullTextSearch] over [kinds] only: the repair for a change that
     * moves a KNOWN set of kinds, which is what a Quartz pin bump usually is.
     * The same per-document drift check and the same writes, but the walk is a
     * kind selection the engine evaluates server-side, so documents of other
     * kinds are never shipped, parsed or re-extracted. The difference is the
     * whole cost: the d792ebc4bf bump moved about 75 000 documents (kinds 38000,
     * 30267 and the four list kinds) on a 445M-event corpus, which the
     * unscoped walk would have to read entirely to find them.
     *
     * Only as complete as [kinds]: a kind left out is not repaired. When
     * unsure which kinds a change touched, run the unscoped walk.
     */
    override suspend fun reindexFullTextSearch(kinds: List<Int>) =
        withActivity(Activity.Reconcile) {
            var cursor: String? = null
            do {
                val progress = reindexFullTextSearch(kinds, cursor)
                cursor = progress.cursor
            } while (!progress.done)
        }

    /** Resumable form of the kind-scoped walk; the cursor is only valid for the same [kinds]. */
    override suspend fun reindexFullTextSearch(
        kinds: List<Int>,
        resumeFrom: String?,
        batchSize: Int,
    ): FtsReindexProgress {
        // An empty list is EventQuery's "every kind", the whole-corpus walk this
        // overload exists to avoid; asking for it by accident must not start one.
        require(kinds.isNotEmpty()) { "no kinds to reindex: call reindexFullTextSearch() for the whole corpus" }
        return reindexPage(EventQuery(kinds = kinds.distinct()), resumeFrom, batchSize)
    }

    /**
     * PROTOTYPE (#161) backfill for `search_text_edge`: re-put EVERY stored
     * document that has a body, over [kinds] (empty = all), whatever the drift
     * check says.
     *
     * The ordinary reindex cannot do this, and neither can Vespa's own: the
     * column is FED (so a Vespa reindex has nothing to derive it from) and
     * index-only (so a visit cannot read it back, and [reindexFullTextSearch]
     * sees no drift and skips every document). Without this, turning on
     * `EventQuery.bodyEdgeMatching` over a populated corpus would silently lose
     * partial-word body search on everything written before the column was fed.
     *
     * Only meaningful against an index that FEEDS the column
     * (`VESPA_BODY_EDGE=1` on VespaEventIndex): otherwise every re-put writes
     * exactly what was there. Costs a full re-put of every body document.
     */
    suspend fun backfillBodyEdge(
        kinds: List<Int> = emptyList(),
        batchSize: Int = IEventStore.DEFAULT_FTS_REINDEX_BATCH,
    ) = withActivity(Activity.Reconcile) {
        var cursor: String? = null
        do {
            val progress = reindexPage(EventQuery(kinds = kinds.distinct()), cursor, batchSize, refeedBodies = true)
            cursor = progress.cursor
        } while (!progress.done)
    }

    private suspend fun reindexPage(
        scope: EventQuery,
        resumeFrom: String?,
        batchSize: Int,
        refeedBodies: Boolean = false,
    ): FtsReindexProgress {
        // Every reindex and backfill overload pages through here.
        checkWritable(if (refeedBodies) "backfillBodyEdge" else "reindexFullTextSearch")
        // THE PAGE IS READ WITH NO LOCK HELD (#160). The visit is a read, and on
        // a sparse selection — a kind-scoped repair — it is most of the page's
        // time: Vespa scans buckets until it has [batchSize] matches or reaches
        // its server timeout (VespaVisits.SERVER_TIMEOUT_SECONDS), so one page
        // can take seconds. Holding [writes] across it stalled every other write
        // in the process (client EVENTs, deletes, NIP-86) for the whole scan.
        // Only the re-put takes a lock now.
        val page = index.visitDocsPage(scope, resumeFrom, batchSize)
        // ONE pipelined write per page: serial awaited puts pay per-op ack
        // latency — hours of it on a churny reindex.
        val changed = ArrayList<EventDoc>()
        for (doc in page.docs) {
            val fields = SearchExtractors.extract(doc.toEvent())
            // The near-tier arrays are FED data derived from the search
            // columns at put time, so identical columns can still hide a
            // stale or MISSING near tier (a corpus fed before those fields
            // existed). storedNearFields is the visit's evidence of what the
            // engine holds (null = no evidence). Checked second, since a
            // changed column already forces the re-put.
            val columnsChanged = fields != doc.search
            val nearStale = !columnsChanged && doc.storedNearFields?.let { it != fields.nearFieldsWritten() } == true
            // [backfillBodyEdge]: a body is re-put unconditionally — its
            // edge column is invisible to every drift check above.
            val bodyRefeed = refeedBodies && fields.text != null
            // The stemmed body columns are FED and index-only too, so no visit
            // can show them missing or stale: a body that would carry stems is
            // re-put on every walk. That is how a corpus fed before the columns
            // existed gets them, at the cost of re-putting the Portuguese and
            // Spanish bodies (about 1% of kind 1s on the live relay) per walk.
            val stemRefeed = !columnsChanged && !nearStale && !bodyRefeed && fields.stemFields().isNotEmpty()
            if (columnsChanged || nearStale || bodyRefeed || stemRefeed) changed += doc.copy(search = fields)
        }
        // A page can carry cards, and the projection applies their cells
        // INLINE on the re-put — the same documents the drain re-derives — so those
        // queue for the trust gate like every other write that touches
        // reputation. The gate ALONE, as a card's own commit takes it
        // ([lockedForTrustRecords]): a re-put of cards and lists conflicts only
        // with gate holders. Values agree either way — the card is the newest
        // for its address — so this is the split's rule kept at its fifth entry
        // point, not a repair.
        val (trust, plain) = changed.partition { it.kind in TrustProjection.TRUST_KINDS }
        // Each half is re-put only where its doc is STILL stored
        // ([EventIndex.putAllIfStored]), because the page was read without a
        // lock: a supersession, a NIP-09 delete, a vanish or an expiry sweep may
        // have removed a doc since, and re-putting the page's copy would bring a
        // replaced or erased event back. On Vespa that is one test-and-set put
        // per doc, so it holds against a writer in another process too. The
        // locks stay for in-process order: the projection's cells, and the
        // default implementation's read-then-write.
        if (plain.isNotEmpty()) locks.underWrites(WriteLocks.REINDEX) { index.putAllIfStored(plain) }
        if (trust.isNotEmpty()) locks.underGate(WriteLocks.REINDEX_TRUST) { index.putAllIfStored(trust) }
        return FtsReindexProgress(cursor = page.continuation, processedThisBatch = page.docs.size, done = page.continuation == null)
    }

    /**
     * Rebuild the guard-owner cache from the corpus NOW — the explicit barrier
     * for the staleness [WriterTopology.SHARED] otherwise bounds by its refresh
     * interval. Worth calling after a known foreign write (a sync round that
     * mirrored kinds 5/62 from upstream), or to make a test deterministic
     * instead of interval-bound. Costs one distinct-author scan per guard kind;
     * union-only, so it can never unflag an owner.
     */
    suspend fun refreshGuardOwners() = withActivity(Activity.GuardRefresh) { guards.refresh() }

    /**
     * Rebuild the kind-10040 provider pass NOW, rather than at the refresher's
     * next tick, and queue a walk for any service it names that this process
     * never did. For after a known foreign 10040 write, and for a test that
     * must not wait on a clock. The previous pass stays if the rebuild fails
     * (this throws) or reads no lists. A no-op on a store without the projection.
     */
    suspend fun refreshTrustProviders() {
        providerRefresher?.refresh()
    }

    /**
     * Seconds since the cached provider pass was ISSUED, or null while none is
     * cached — the staleness gauge. Above the refresh interval means refreshes
     * are failing (see `backgroundStatus`); under [WriterTopology.SINGLE_WRITER]
     * it only says when this process last wrote a 10040.
     */
    fun trustProviderAgeSecs(): Long? = (index as? TrustProjection)?.recompute?.providerAgeSecs()

    override fun close() {
        // Before the index its background walks read through goes away.
        guards.close()
        providerRefresher?.close()
        index.close()
    }

    private companion object {
        /** Gift-wrap keys per pair of author groupings in [authorsMissingOutbox]: the width every author-chunked read here uses. */
        const val OUTBOX_WRAPPER_CHUNK = 500

        /** The outcome key for an insert that failed on the ENGINE rather than on a rule. */
        const val OUTCOME_FAILED = "failed"

        /**
         * Batches this size or larger take the bulk path. A single event keeps the per-event loop;
         * anything wider is cheaper in bulk. It was 16, on the guess that small batches were not worth
         * the bulk setup, and that was wrong: under the writer lock the loop pays each event's own
         * round trips one after another (2 for a note, ~5 for a replaceable), the bulk path ~4 for
         * the whole batch. Measured through vespa-relay on 2026-11-23 (benchmark/README.md, "Small
         * batches take the bulk path"): 20 publishers, each awaiting its OK, so batches of a few
         * events, ran at 312-413 ev/s with 16 and 1,169-1,186 with 2; 100 publishers, whose batches
         * already passed 16, unchanged.
         */
        const val BULK_MIN = 2

        /**
         * Cards per lane below which a batch is not split over the trust lanes ([insertTrustRecords]):
         * each part is a commit with its own fixed round trips (version read, marker write and clear).
         * A judgement, not measured.
         */
        const val LANE_MIN = 64

        /** [EventDoc.NEWEST_FIRST] for the raw read path — the same order over [RawEvent]s. */
        val RAW_NEWEST_FIRST = compareByDescending(RawEvent::createdAt).thenBy(RawEvent::id)

        /** NIP-01's parameterized-replaceable range — the kinds an `a` tag can name. */
        private val ADDRESSABLE = 30_000..39_999

        /** How the expansion reads a subject out of a document. */
        private val DOC_KEYS =
            SubjectKeys<EventDoc>(
                idOf = { it.id },
                authorOf = { it.pubkey },
                addressOf = { if (it.kind in ADDRESSABLE) "${it.kind}:${it.pubkey}:${it.dTagOrEmpty()}" else null },
            )

        /**
         * The same, off a raw row. The address costs a tag parse, so it is paid
         * only for the addressable kinds — the raw path exists to skip exactly
         * that parse on the hits, and a spliced addressable is a rounding error
         * beside them.
         */
        private val RAW_KEYS =
            SubjectKeys<RawEvent>(
                idOf = { it.id },
                authorOf = { it.pubKey },
                addressOf = { raw -> if (raw.kind in ADDRESSABLE) raw.toEvent<Event>().let { "${it.kind}:${it.pubKey}:${it.tags.dTag()}" } else null },
            )
    }
}

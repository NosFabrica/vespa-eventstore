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
import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.app.SchemaDeployer
import com.nosfabrica.vespa.eventstore.engine.client.AddressKeyMigration
import com.nosfabrica.vespa.eventstore.engine.client.DocumentKeying
import com.nosfabrica.vespa.eventstore.engine.client.EngineGate
import com.nosfabrica.vespa.eventstore.engine.client.IdWordsProgress
import com.nosfabrica.vespa.eventstore.engine.client.KeyingMarker
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.client.VespaReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.metrics.Activity
import com.nosfabrica.vespa.eventstore.engine.metrics.CostLedger
import com.nosfabrica.vespa.eventstore.engine.metrics.DegradedReads
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.nosfabrica.vespa.eventstore.engine.metrics.MeteredEventIndex
import com.nosfabrica.vespa.eventstore.engine.metrics.withActivity
import com.nosfabrica.vespa.eventstore.runtime.BackgroundFailures
import com.nosfabrica.vespa.eventstore.runtime.DEFAULT_GUARD_REFRESH_MILLIS
import com.nosfabrica.vespa.eventstore.runtime.DEFAULT_PROVIDER_REFRESH_MILLIS
import com.nosfabrica.vespa.eventstore.runtime.ReadOnlyEventIndex
import com.nosfabrica.vespa.eventstore.runtime.ReadOnlyReputationIndex
import com.nosfabrica.vespa.eventstore.runtime.StoreKnobs
import com.nosfabrica.vespa.eventstore.runtime.WriterTopology
import com.nosfabrica.vespa.eventstore.runtime.readOnlyRefusal
import com.nosfabrica.vespa.eventstore.search.SearchExpansionLimits
import com.nosfabrica.vespa.eventstore.trust.TrustCoverage
import com.nosfabrica.vespa.eventstore.trust.TrustExplain
import com.nosfabrica.vespa.eventstore.trust.TrustKeyingMigration
import com.nosfabrica.vespa.eventstore.trust.TrustKeyingProgress
import com.nosfabrica.vespa.eventstore.trust.TrustProgress
import com.nosfabrica.vespa.eventstore.trust.TrustProjection
import com.nosfabrica.vespa.eventstore.trust.TrustReconciler
import com.nosfabrica.vespa.eventstore.trust.WriteGate
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.NormalizedRelayUrl
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import java.net.URI
import java.time.Duration

/**
 * The library's public handle and front door: [open] wires the whole
 * NostrSemanticsStore(TrustProjection(VespaEventIndex, VespaReputationIndex))
 * stack over a running Vespa (deploying the schema on first run by default) and
 * delegates the full [IEventStore] surface to it. Vespa itself is a
 * prerequisite, like a database. Closeable, so `open(...).use { ... }` works.
 */
class VespaEventStore internal constructor(
    /**
     * The concrete store — an ESCAPE HATCH for ops and benchmarks, like
     * [engine]. Every capability beyond Quartz's interface that a consumer's
     * production path needs is delegated on this class through
     * [LensedEventStore] (`liveGate`, `scoredProfileSearch`, the kind-scoped
     * reindex, `distinctTagValues`), so `vespaEventStore.liveGate(...)` and
     * `(anyStore as? LensedEventStore)?.liveGate(...)` both work; a consumer
     * reaching through here for something else is a missing facade member.
     */
    val store: NostrSemanticsStore,
    /**
     * The engine client itself. PRIVATE: what a caller outside may do with it
     * is [engine], which is read-only — this handle can write to the index
     * behind every rule this store enforces.
     */
    private val eventIndex: VespaEventIndex,
    /** [eventIndex] under the store's meter, for the reads [engine] books as production traffic. */
    private val meteredIndex: EventIndex,
    /** Repair tool for the trust view over the engine index; see [reconcileTrust]. */
    private val reconciler: TrustReconciler,
    /** The projection, for the deferred-mode drain barrier ([awaitTrustProjection]). */
    private val trust: TrustProjection,
    /** The background drain worker's scope in deferred mode; null when the projection settles inline. */
    private val drainScope: CoroutineScope? = null,
    /** The one-time re-keying of a store fed under the observer-keyed model — see [awaitTrustKeying]. */
    private val keying: kotlinx.coroutines.Deferred<TrustKeyingMigration.Migration>? = null,
    /** The keying migration's live view; a store built without one reports nothing rather than lying. */
    private val keyingProgress: TrustKeyingProgress = TrustKeyingProgress(),
    /** Opened with `readOnly = true`: the trust repairs below refuse too, as the store's own writes do. */
    private val readOnly: Boolean = false,
    /** The background move of stored ids to their words; null unless opened with `VESPA_ID_FORM=both`. */
    private val idWords: Job? = null,
    private val idWordsProgress: IdWordsProgress = IdWordsProgress(),
    /** Moves the stored replaceables to address keys; null for a store built without [open]. */
    private val addressKeys: AddressKeyMigration? = null,
) : LensedEventStore by store {
    private fun checkWritable(operation: String) {
        if (readOnly) readOnlyRefusal(operation)
    }

    /**
     * The engine read directly — un-lensed and un-metered; see [EngineReads]
     * for the two jobs that want that. Everything else should read through the
     * `IEventStore` surface this class delegates.
     */
    val engine: EngineReads = EngineReads(eventIndex, meteredIndex, store.metrics)

    /** What is held off the engine right now, and why; null for a store opened without a gate. */
    val gate: StateFlow<StoreGateState>? get() = eventIndex.gate?.state

    /**
     * Suspends until the whole corpus is searchable; at once for a store opened without a gate. After a hold the
     * waiters resume spread over up to a minute, and [heavy] ones, jobs over the whole corpus, over the minutes after.
     */
    suspend fun awaitCorpus(heavy: Boolean = false) {
        eventIndex.gate?.awaitCorpus(heavy)
    }

    /** [awaitCorpus], for a store that takes writes. */
    suspend fun awaitWritable(heavy: Boolean = false) {
        eventIndex.gate?.awaitWrites(heavy)
    }

    /**
     * Write the id words of every document stored before the schema derived them, and return how
     * many still have none: the step between deploying `VESPA_ID_FORM=both` and `=longs`, which the
     * second deploy is refused without (docs/upgrading.md). A store opened with `both` runs it by
     * itself in the background; this is the same work for a tool that wants to wait for it.
     */
    suspend fun backfillIdWords(progress: IdWordsProgress = idWordsProgress): Long {
        checkWritable("backfillIdWords")
        return withActivity(Activity.Reconcile) { eventIndex.backfillIdWords(progress) }
    }

    /**
     * Makes it safe to let Vespa compact its lid space, which hands back the document slots removes left empty.
     * Searches miss the documents being moved and call themselves complete, so EVERY process on this Vespa has to
     * stop deciding from them: this stores a marker their gates read, and returns once they have all had
     * [EngineGate.COMPACTION_NOTICE_MILLIS] to. From then on strict reads, walks, inserts and removes are held
     * ([EngineGate.Reason.COMPACTING]), and client reads are served marked partial. A process opened without a gate
     * is NOT held; stop it first. The hold survives a restart of any process: only [releaseAfterCompaction] ends it,
     * a hold whose call failed or was cancelled included.
     *
     * The deploys between the two calls are the operator's; `docs/lid-space.md` has the steps, and what to
     * try before this.
     */
    suspend fun holdForCompaction() {
        checkWritable("holdForCompaction")
        val gate = checkNotNull(eventIndex.gate) { "holdForCompaction needs a store opened with a gate: without one nothing here would hold" }
        trust.reputations.put(ReputationDoc(EngineGate.COMPACTION_MARKER, emptyMap(), emptyMap()))
        delay(EngineGate.COMPACTION_NOTICE_MILLIS)
        val held = gate.state.value.corpus
        check(held?.reason == EngineGate.Reason.COMPACTING) {
            "the compaction marker was stored, but this store's gate says ${held?.reason ?: "nothing is held"}: do not compact. " +
                "The marker stays, and holds whoever does see it, until this succeeds or releaseAfterCompaction()"
        }
    }

    /**
     * Ends [holdForCompaction]'s hold, everywhere, within a few probes. Refuses while Vespa could still move a
     * document: unless the application active at [configUrl] keeps `allowedlidbloatfactor` at 1.0 in every content
     * cluster and every service runs it.
     */
    suspend fun releaseAfterCompaction(configUrl: String) {
        checkWritable("releaseAfterCompaction")
        check(withContext(Dispatchers.IO) { SchemaDeployer(configUrl).lidCompactionOff() }) {
            "the application active at $configUrl may still compact, could not be read, or is not on every service yet: " +
                "deploy it with allowedlidbloatfactor 1.0 first. The hold stands."
        }
        trust.reputations.remove(EngineGate.COMPACTION_MARKER)
    }

    /**
     * Moves a store whose replaceable and addressable events are stored under their event ids to their NIP-01 addresses,
     * with every process serving and writing meanwhile, and leaves it there for good. A new version then overwrites the
     * old one in place, decided by Vespa: no version read, no remove, and no removed id for Vespa to remember.
     *
     * Returns how many events moved; 0 for a store already there, as every store created empty is. It takes three minutes
     * of notice to the other processes, then walks the corpus at least twice. Run it again if it fails or the process
     * dies: it goes on from what is left. **Stop every process on an older version first, and do not go back to one**:
     * it would look for these events, and write them, under their event ids (`docs/upgrading.md`).
     */
    suspend fun migrateToAddressKeys(onProgress: ((moved: Long) -> Unit)? = null): Long {
        checkWritable("migrateToAddressKeys")
        return checkNotNull(addressKeys) { "migrateToAddressKeys needs a store from VespaEventStore.open" }.run(onProgress)
    }

    /** The engine's feed-health status line (bulk-ingest backpressure), for progress/status output. */
    fun feedStatus(): String = eventIndex.feedStatus()

    /**
     * What the ENGINE has left, per content node — the other half of a status
     * page that until now only said what the STORE was doing. Two content
     * nodes were lost to OOM on 2026-09-07/08 while every page looked healthy,
     * because none of them showed this.
     */
    suspend fun engineHeadroom() = eventIndex.engineHeadroom()

    /**
     * WHERE THIS STORE'S RESOURCES GO — the structured, cumulative record
     * behind an operator dashboard. See docs/telemetry.md.
     *
     * Counters and gauges, never ratios: a window is the difference between two
     * snapshots, so a caller may sample this as often as it likes and nothing
     * is consumed by being read. Pair it with [IngestStats.snapshot] for the
     * write-path stage split and [IngestStats.blockedSplit] for what ingest was
     * waiting behind.
     */
    fun metrics(): CostLedger.Snapshot = store.metrics.snapshot()

    /**
     * Every number a status page reads off this store — the ledger, the
     * process-wide ingest stages, holds, blocked split and degraded reads, the
     * feed and background lines, and the engine's headroom — read at ONE
     * instant ([StoreTelemetry]). The headroom probe is the one read that may
     * do I/O, so it goes first and the counters follow it back to back; a
     * failed probe leaves the last good reading (or null), never the page.
     */
    suspend fun telemetry(): StoreTelemetry {
        val headroom =
            try {
                engineHeadroom()
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }
        return StoreTelemetry(
            atMillis = System.currentTimeMillis(),
            metrics = metrics(),
            stages = IngestStats.snapshot(),
            held = IngestStats.heldAll(),
            blocked = IngestStats.blockedSplit(),
            degraded = DegradedReads.snapshot(),
            feed = runCatching { feedStatus() }.getOrDefault(""),
            background = backgroundStatus(),
            headroom = headroom,
            gate = gate?.value,
        )
    }

    /**
     * Wait until the reputation documents are keyed by service: a store fed
     * before the service-keyed model holds cells under observer keys that no
     * lens reads, and [TrustKeyingMigration] re-projects every named service
     * and sweeps the old cells once, in the background, at [open]. Until it
     * returns, a ranked search under an observer whose provider is not yet
     * walked serves an EMPTY page (the gate fails closed); a boot line should
     * say so. A store that was never fed the old way returns at once.
     */
    suspend fun awaitTrustKeying(): TrustKeyingMigration.Migration = keying?.await() ?: TrustKeyingMigration.Migration(0, 0, refused = false)

    /**
     * WHAT THE BACKGROUND WORK IS DOING, and what has gone wrong with it.
     * Progress comes first: "is it moving, and when does it end" is the
     * question actually asked of a migration, and [BackgroundFailures] can
     * only ever answer "did it break". The failure half stays EMPTY while the
     * workers are healthy, so a status display can splice this in
     * unconditionally.
     *
     * The trust drain and the guard refresh retry forever and keep their state
     * safe when they fail, which makes a permanently broken one silent: ranking
     * quietly stops tracking trust writes, or [WriterTopology.SHARED]'s
     * staleness bound quietly stops holding. This is the only place that says
     * so — see [BackgroundFailures] and [TrustKeyingProgress].
     */
    fun backgroundStatus(): String =
        // A reader runs no migration; "notstarted" there would read as one still owed.
        listOf(if (readOnly) "read-only (the writer migrates)" else keyingProgress.line(), TrustProgress.line(), TrustCoverage.line(), DegradedReads.line(), idWordsProgress.line(), BackgroundFailures.statusLine())
            .filter { it.isNotBlank() }
            .joinToString("; ")

    /**
     * Repair the trust view: drain queued projection work a crashed process left
     * behind (see ProjectionLedger), then re-derive any service whose scores are not
     * projected under every observer naming it. Worth running at startup — dedup
     * means a corpus mirrored before its provider lists arrived stays silently
     * unprojected, and every ranked search comes back empty.
     */
    suspend fun reconcileTrust(onProgress: ((inspected: Int, total: Int, rebuilt: Int, derivedInService: Int) -> Unit)? = null): TrustReconciler.Reconciliation {
        checkWritable("reconcileTrust")
        return withActivity(Activity.Reconcile) { reconciler.reconcile(onProgress = onProgress) }
    }

    /**
     * The trust view's health for a status page: coverage, and what is being
     * repaired. Reads the registries rather than measuring, so it is cheap
     * enough to poll — [TrustCoverage] is whatever the last reconcile saw.
     */
    fun trustHealth(): TrustHealth =
        TrustHealth(
            servicesNamed = TrustCoverage.servicesNamed,
            servicesProjected = TrustCoverage.servicesProjected,
            lensesTotal = TrustCoverage.lensesTotal,
            lensesResolvable = TrustCoverage.lensesResolvable,
            measuredAtMs = TrustCoverage.checkedAtMs,
            steps = TrustProgress.snapshot().map { TrustHealth.Step(it.op, it.phase, it.done, it.total, it.elapsedSec, it.finished) },
        )

    /**
     * WHY ONE PUBKEY SEES WHAT IT SEES: profile, lens, the service that lens
     * resolves to, and whether this subject's parent carries that service's
     * cell. The question "an observer cannot find their own profile" reduces to
     * these facts, and assembling them by hand against the document API is how
     * an afternoon goes — one query silently returning nothing, another
     * truncated at ten groups by a ceiling this path sets and a curl does not.
     *
     * Under the caller's [AcceptPartial] it answers while a content node is
     * down, from what the cluster can still search, and the line ends
     * `[partial: …]` when it did; strict, it refuses for the outage.
     */
    suspend fun explainTrust(pubkey: String): String = withActivity(Activity.Query) { TrustExplain(eventIndex, trust.reputations, trust.recompute).explain(pubkey).line() }

    /**
     * Re-derive the WHOLE trust view from the stored scores — the operator's
     * hammer, bounded only by the corpus. [reconcileTrust] does the same repair
     * per affected service and normally finds nothing to do.
     */
    suspend fun rebuildTrust(onProgress: ((derived: Int, sweptParents: Int) -> Unit)? = null) {
        checkWritable("rebuildTrust")
        withActivity(Activity.Reconcile) { reconciler.rebuildAll(onProgress) }
    }

    /**
     * Full audit: does every reputation doc match its 10040+30382 records?
     * Drains queued deferred work (lag, not drift), compares each stored parent
     * against a fresh derivation, and finds orphan docs with no records behind
     * them. Read-only beyond that drain; with [repair], drifted subjects are
     * re-derived in place — the targeted alternative to [rebuildTrust]. See
     * [TrustReconciler.verify] for the full contract.
     */
    suspend fun verifyTrust(
        repair: Boolean = false,
        onProgress: ((subjectsChecked: Int) -> Unit)? = null,
    ): TrustReconciler.TrustAudit {
        // The audit alone only reads, so a reader may run it.
        if (repair) checkWritable("verifyTrust(repair = true)")
        return withActivity(Activity.Reconcile) { reconciler.verify(repair, onProgress) }
    }

    /**
     * DELETE the orphan scores: every stored kind-30382 signed by a service no
     * stored kind-10040 delegates kind 30382 to, under any metric (a service
     * named only for `30382:hops` is kept: the search gate admits its cards).
     * Those cards can never become a tensor cell for any observer nor unpack in
     * any search, so a mirror that syncs 30382s by kind can reclaim them
     * wholesale. [dryRun] gives the same report with no writes; it is not a
     * tombstone, so pair the sweep with narrowing the sync.
     *
     * Guardrails (in [TrustReconciler.sweepOrphanScores]): a store with NO
     * readable 10040 sweeps nothing — indistinguishable from "no provider list
     * mirrored yet", where deleting would take the whole score corpus — and a
     * service claimed mid-sweep is dropped at the next page boundary. Deletions
     * take the writer lock a page at a time, sharing the store with live
     * ingest. Operator action only — [reconcileTrust] never calls it.
     */
    suspend fun sweepOrphanScores(
        dryRun: Boolean = false,
        onProgress: ((servicesDone: Int, totalServices: Int, scoresSwept: Int, totalScores: Int) -> Unit)? = null,
    ): TrustReconciler.OrphanSweep {
        if (!dryRun) checkWritable("sweepOrphanScores")
        return withActivity(Activity.Sweep) { reconciler.sweepOrphanScores(dryRun, onProgress) }
    }

    /**
     * The deferred-projection barrier: drain every queued trust reaction so
     * ranking reflects all inserts acked before the call (not the writes racing
     * it — the drain chases the queue until a pass finds nothing new). Safe
     * alongside the background drainer: it waits for a running drain, then
     * drains what is left (`ProjectionLedger.drain`); a no-op with deferral off.
     */
    suspend fun awaitTrustProjection() {
        // Draining writes the reputation documents; a reader's barrier is the writer's to call.
        checkWritable("awaitTrustProjection")
        trust.backlog.drain { store.withWriteLock(it) }
    }

    /**
     * The guard-cache barrier, the counterpart to [awaitTrustProjection] for
     * NIP-09/NIP-62 admission: rebuild the set of owners with a stored
     * tombstone/vanish from the corpus NOW, instead of waiting out
     * `guardRefreshSeconds`. For a deployment where something ELSE writes this
     * Vespa ([WriterTopology.SHARED]) and knows when — call it after a sync
     * round that mirrored kinds 5/62, and the next insert honours what it
     * brought in. Costs one distinct-author scan per guard kind; union-only, so
     * it can never unflag an owner.
     */
    suspend fun refreshGuardOwners() = store.refreshGuardOwners()

    /**
     * The provider-pass barrier: rebuild this process's view of the stored
     * kind-10040s NOW, instead of waiting out `providerRefreshSeconds`. For a
     * process that knows another one just stored a 10040 (a sync round that
     * mirrored some). Costs one read of every stored 10040; the previous pass
     * stays if it fails. See `NostrSemanticsStore.refreshTrustProviders`.
     */
    suspend fun refreshTrustProviders() = store.refreshTrustProviders()

    /** Seconds since the cached kind-10040 pass was issued, or null while none is — see `NostrSemanticsStore.trustProviderAgeSecs`. */
    fun trustProviderAgeSecs(): Long? = store.trustProviderAgeSecs()

    override fun close() {
        // Drainer first: queued work survives in the persisted marker for the
        // next open — shutdown must not block on a six-figure walk.
        drainScope?.cancel()
        // The keying migration, and for a sharper reason than tidiness:
        // `runUntilDone` RETRIES FOREVER by design (a store with reputation
        // documents but no readable 10040 is a legitimate state — a corpus
        // mirrored ahead of its provider lists — so it waits rather than
        // failing). Left running past close() it wakes every few seconds
        // against a closed index, fails, and books another
        // BackgroundFailures.TRUST_KEYING — one such loop per opened-and-closed
        // store, for the life of the process.
        keying?.cancel()
        idWords?.cancel()
        store.close()
    }

    companion object {
        /**
         * Open a store over the Vespa at [url] (its query/document endpoint).
         *
         * [autoDeploy] (default) deploys the bundled schema to [configUrl] on
         * first contact; turn it off when an operator owns schema deployment.
         * [schema] says the same with more choices ([SchemaDeploy]).
         * [relay] is the store's own relay url (NIP-62 vanish scope / NIP-42
         * identity); null for a bare store. [endpoints] names every container
         * endpoint of a multi-container cluster — the feed client spreads its
         * HTTP/2 connections across all of them, which beats one load-balancer
         * address (see docs/scaling.md).
         *
         * A deployment that runs separate feed and query container clusters
         * names each instead: [feedEndpoints] the `<document-api/>` containers
         * (every write, the get by id, every visit — events and reputations
         * alike), [queryEndpoints] the `<search/>` ones (every query, count and
         * admission probe). Both default to [endpoints], and an empty list
         * means [url]; so [url] only has to be a container that answers
         * `/ApplicationStatus`, which every container does, for [autoDeploy]'s
         * first-contact check. The bundled application package declares ONE
         * cluster serving both, so a split cluster deploys its own package and
         * opens with `autoDeploy = false` (docs/services-multinode-example.xml).
         *
         * [deferTrustProjection] (default ON) moves the projection's read-based
         * reactions (a 10040's service walk can hold the writer lock for
         * minutes) onto a background drainer. Inserts get faster and reactions
         * coalesce; ranked search lags trust writes by the drain cycle — the
         * events themselves are always read-your-writes, and
         * [awaitTrustProjection] is the explicit barrier. Correctness is
         * identical in both modes: the same crash-safe persisted marker is
         * drained here, at the next write, or by [reconcileTrust].
         *
         * [writers] states whether ANY OTHER process feeds this same Vespa — a
         * second store instance, a sync router, a mirror. It cannot be detected
         * from here, and the guard-owner cache it governs is a pure read
         * optimization whose only failure is serving an event a tombstone
         * covers, so it defaults to [WriterTopology.SHARED_STRICT]: no cache,
         * every insert probes NIP-09/NIP-62. A deployment that owns every write
         * for its owners buys the read savings back — with no window either — by
         * asserting [WriterTopology.SINGLE_WRITER]; [WriterTopology.SHARED] is
         * the middle ground, accepting a window bounded by
         * [guardRefreshSeconds].
         *
         * [writers] governs the kind-10040 provider pass too — the cache the
         * observer's lens and the Trusted List gate read. It is invalidated by
         * every 10040 THIS process writes; under any topology but
         * [WriterTopology.SINGLE_WRITER] it is also rebuilt every
         * [providerRefreshSeconds], so a list another process stored applies
         * within that window rather than at this process's next restart
         * (#145). Unlike the guard owners it is never uncached: an uncached
         * pass would put a `complete` read of every 10040 on every observer
         * query, and fail them all whenever coverage dips.
         *
         * [readOnly] opens a store that WRITES NOTHING, for a process that only reads an index
         * another process writes (vespa-relay's sync, once the relay is its only writer). Every
         * write refuses with an `IllegalStateException` before any work: the `IEventStore`
         * writes, the reindexes, [reconcileTrust], [rebuildTrust], [awaitTrustProjection], and
         * the repairing forms of [verifyTrust] and [sweepOrphanScores] (their read-only forms
         * still run). Neither background writer starts: no trust drainer, and no keying
         * migration ([awaitTrustKeying] answers "nothing done here"). The engine ports are
         * wrapped as well, so a write path added later fails at the port rather than writing.
         * The provider pass keeps refreshing, since the writer stores the 10040s. A reader
         * implies another writer, so [WriterTopology.SINGLE_WRITER] with it is refused.
         *
         * The store imposes no result cap of its own: bounding a query's cost
         * belongs to whoever writes the filter.
         */
        fun open(
            url: String = "http://localhost:8080",
            relay: NormalizedRelayUrl? = null,
            autoDeploy: Boolean = true,
            configUrl: String = deriveConfigUrl(url),
            endpoints: List<String> = emptyList(),
            feedEndpoints: List<String> = endpoints,
            queryEndpoints: List<String> = endpoints,
            deferTrustProjection: Boolean = true,
            writers: WriterTopology = WriterTopology.SHARED_STRICT,
            guardRefreshSeconds: Long = DEFAULT_GUARD_REFRESH_MILLIS / 1000,
            /** Provider-pass rebuild cadence unless [writers] is [WriterTopology.SINGLE_WRITER]; 0 disables it. */
            providerRefreshSeconds: Long = DEFAULT_PROVIDER_REFRESH_MILLIS / 1000,
            /**
             * How much of a searching read's answer may be events it POINTS AT
             * — a label's subject, a Trusted List's members. The caps and the
             * placement are the OPERATOR's call, so they arrive here rather than
             * being decided in the store; what the store owns is applying them.
             * Only ever engages on a read carrying terms, so a mirror's paging
             * and a NIP-77 catch-up are untouched whatever this says.
             */
            searchExpansion: SearchExpansionLimits = SearchExpansionLimits.Default,
            /**
             * How many hits ONE AUTHOR may hold on a ranked page, or null — the
             * default — for no cap. Off because a cap drops events a filter
             * matched, which is an editorial decision an operator makes and a
             * library does not; see `NostrSemanticsStore.maxHitsPerAuthor` for
             * what it is for (one mirror bot taking 27 of a page's top 50) and
             * why it never touches a recency-ordered recall.
             */
            maxHitsPerAuthor: Int? = null,
            /**
             * Capture reads slower than this many milliseconds in the
             * slow-query ring, or null (the default) to capture none.
             *
             * OFF BY DEFAULT because the ring is the one place this store
             * retains a QUERY STRING, and a query string is user data. An
             * operator choosing to keep a record of what people searched for
             * should have to say so rather than discover it. Bounded by the
             * ring rather than by how many distinct queries exist, so turning
             * it on cannot grow without limit; observer keys are truncated
             * where they are captured.
             */
            slowQueryThresholdMillis: Long? = null,
            readOnly: Boolean = false,
            /**
             * The operator settings ([EngineTuning]), as values. The default
             * names none, and every one it leaves unnamed is read from the
             * environment as `open()` always read it; a deployment that wants
             * a typo to stop the boot passes `EngineTuning.fromEnv(System.getenv())`.
             * Its per-process settings are PINNED here, for every store this
             * process opens after.
             */
            tuning: EngineTuning = EngineTuning(),
            /**
             * How the bundled schema reaches Vespa — see [SchemaDeploy]. Follows
             * [autoDeploy] unless set: [SchemaDeploy.IF_ABSENT] or
             * [SchemaDeploy.NEVER], as before. [SchemaDeploy.IF_CHANGED] also
             * pays the convergence wait an unchanged package may still owe,
             * before any write; a caller that wants that wait beside its other
             * boot steps, or to decide which deploy failures it survives, calls
             * [deploySchema] itself and opens with [SchemaDeploy.NEVER]. A failed
             * deploy throws [SchemaDeployException].
             */
            schema: SchemaDeploy = if (autoDeploy) SchemaDeploy.IF_ABSENT else SchemaDeploy.NEVER,
            /** Other urls that reach this relay besides [relay]; NIP-62 honours a vanish naming any of them. */
            relayAliases: Set<NormalizedRelayUrl> = emptySet(),
            /**
             * Holds reads and writes off a cluster that is reloading or short of memory; see
             * [EngineGate]. Null, the default, holds nothing and probes nothing.
             */
            gate: StoreGateSettings? = null,
        ): VespaEventStore {
            require(!(readOnly && writers == WriterTopology.SINGLE_WRITER)) {
                "readOnly with writers = SINGLE_WRITER: a store that writes nothing cannot be the only writer of its index"
            }
            // Before anything below reads one of them.
            tuning.pinProcessKnobs()
            val client = tuning.client()
            deploySchema(url, configUrl, schema, tuning).awaitConvergence()
            val ledger = CostLedger(slowQueryThresholdNanos = slowQueryThresholdMillis?.let { it * 1_000_000 })
            // The ledger reaches the engine client too: rank profile, docs
            // matched and Vespa's own timing are only knowable from inside the
            // thing that speaks to Vespa (docs/telemetry.md §3.5).
            // The events' feed client is built here, unless nothing will write: a feed setting it
            // refuses stops the store from opening. The reputations' reads the same settings, so it
            // is left to its first write, and the open pays one client's handshake instead of two.
            // Read off the store itself, on its first use: processes with different settings must not key one store two ways.
            lateinit var marker: KeyingMarker
            val addressKeyed = client.addressKeyedOrUnset()
            val documentKeying = DocumentKeying(if (addressKeyed == true) DocumentKeying.Stage.ADDRESS else DocumentKeying.Stage.EVENT_ID) { writing -> marker.load(writing) }
            val eventIndex =
                VespaEventIndex(
                    url,
                    feedEndpoints = feedEndpoints,
                    queryEndpoints = queryEndpoints,
                    tuning = client,
                    ledger = ledger,
                    eagerFeed = !readOnly,
                    gateSettings = gate,
                    keying = documentKeying,
                )
            val reputations = VespaReputationIndex(url, endpoints = feedEndpoints, eagerFeed = false, tuning = client, gate = eventIndex.gate)
            marker = KeyingMarker(reputations, eventIndex, adoptsEmpty = !readOnly && addressKeyed != false)
            // METERED AT THE ENGINE SEAM: everything below this line is what
            // actually reached Vespa, whichever route asked for it — the
            // store's own reads, the projection's, a sweep's. Nothing above
            // needs a call-site timer.
            val metered = MeteredEventIndex(ledger, eventIndex)
            // The port-level backstop of a reader; the store's own entry points refuse first.
            val trust =
                if (readOnly) {
                    TrustProjection(ReadOnlyEventIndex(metered), ReadOnlyReputationIndex(reputations))
                } else {
                    TrustProjection(metered, reputations)
                }
            val store =
                NostrSemanticsStore(
                    trust,
                    relay = relay,
                    relayAliases = relayAliases,
                    writers = writers,
                    guardRefreshMillis = guardRefreshSeconds * 1000,
                    providerRefreshMillis = providerRefreshSeconds * 1000,
                    searchExpansion = searchExpansion,
                    maxHitsPerAuthor = maxHitsPerAuthor,
                    metrics = ledger,
                    readOnly = readOnly,
                    guardOwnersDisabled = tuning.guardOwnersDisabled,
                    intentProbe = tuning.intentProbe ?: EngineTuning.intentProbeFromEnv(System.getenv()),
                    admitWrite = { freesSpace -> eventIndex.gate?.admitWrite(freesSpace) },
                )
            // GAUGES: instantaneous, pulled at snapshot time, and read from
            // their owners rather than mirrored — a queue depth has no
            // cumulative form and must never be diffed like a counter.
            // QUEUED, not "pending": this is the drain's QUEUE depth, and a
            // service enters it only the first time a 10040 names it. Read as
            // coverage — which the old name invited — an empty queue looks like
            // a complete projection, and that misreading is what let a service
            // with 279,594 cards sit unwalked while every signal read clean.
            // trust.coverage.* below is the number that means what people ask.
            ledger.gauge("trust.queued.subjects") { trust.backlog.pendingSubjects() }
            ledger.gauge("trust.queued.services") { trust.backlog.pendingServices() }
            // Commits whose cells are still on their way, with VESPA_TRUST_BEHIND; at most CellsBehind.SLOTS and the parts of one long commit.
            ledger.gauge("trust.behind.commits") { trust.backlog.behindCommits() }
            // What fraction of the trust view is usable, from the last reconcile.
            ledger.gauge("trust.coverage.services.named") { TrustCoverage.servicesNamed }
            ledger.gauge("trust.coverage.services.projected") { TrustCoverage.servicesProjected }
            ledger.gauge("trust.coverage.lenses.total") { TrustCoverage.lensesTotal }
            ledger.gauge("trust.coverage.lenses.resolvable") { TrustCoverage.lensesResolvable }
            // How old the kind-10040 pass is; -1 while none is cached. Above
            // the refresh interval means the refresher is failing (#145).
            ledger.gauge("trust.providers.age.secs") { store.trustProviderAgeSecs() ?: -1L }
            // Cards by an unnamed signer that could not be remembered for a
            // later walk (the skip set is bounded); non-zero means a reconcile
            // is owed if another process names those signers.
            ledger.gauge("trust.skipped.dropped") { trust.recompute.skippedDropped() }
            ledger.gauge("feed.inflight") { eventIndex.feedInflight() }
            // 1 while a 404 has the batch path parked and documents go one per request: the ~30%
            // of Vespa CPU batching saves is being spent (VespaBatchFeed).
            ledger.gauge("feed.batch.parked") { if (eventIndex.feedBatchParked) 1L else 0L }
            ledger.gauge("lock.held") { IngestStats.heldAll().size.toLong() }
            // The reconciler's and drainer's mutating batches take the store's
            // writer lock (the gate): repairs must not race live inserts'
            // recomputes.
            val gate = WriteGate.after({ eventIndex.gate?.awaitWrites() }) { store.withWriteLock(it) }
            // THE METERED INDEX, like everything else that reads through the
            // port. The reconciler was handed the raw one, so its corpus walks
            // — the heaviest read this store makes, hundreds of thousands of
            // cards on a real deployment — landed in no activity at all. An
            // operator watching the page during a reconcile saw a store doing
            // nothing while Vespa was busy, which is the exact reading the page
            // exists to prevent.
            val reconciler = TrustReconciler(metered, reputations, trust.recompute, trust.backlog, gate = gate)
            val drainScope = if (deferTrustProjection && !readOnly) startDrainer(trust, gate) else null
            // Once, for a store written under the observer-keyed model: every
            // named service walked into cells, the old cells swept, a marker
            // left. A store born on this model reads the marker and returns.
            // HELD, not discarded: its progress is the answer to "when will
            // this finish", which nothing could give while the instance lived
            // and died inside the async block.
            val keyingMigration = TrustKeyingMigration(reputations, reconciler, trust.recompute)
            // A reader leaves the migration to the writer: it re-keys documents.
            val keying =
                if (readOnly) {
                    null
                } else {
                    CoroutineScope(SupervisorJob() + Dispatchers.Default).async {
                        keyingMigration.runUntilDone(BACKFILL_RETRY_MILLIS)
                    }
                }
            // The gauges the migration was missing. Every layer already
            // reported; the store called each of them with `onProgress` left
            // out, so an hours-long walk looked identical to one not started.
            // 0 event ids, 1 and 2 on the way, 3 addresses ([DocumentKeying.Stage]).
            ledger.gauge("documents.keying.stage") { documentKeying.stage.ordinal.toLong() }
            ledger.gauge("trust.keying.phase") {
                keyingMigration.progress.phase.ordinal
                    .toLong()
            }
            ledger.gauge("trust.keying.visited") { keyingMigration.progress.visited.get() }
            ledger.gauge("trust.keying.total") { keyingMigration.progress.total.get() }
            ledger.gauge("trust.keying.keys.removed") { keyingMigration.progress.keysRemoved.get() }
            val idWordsProgress = IdWordsProgress()
            val idWords = if (!readOnly && tuning.idFormOrEnv() == IdForm.BOTH) moveIdWords(eventIndex, idWordsProgress) else null
            ledger.gauge("idwords.missing") { idWordsProgress.left.get() }
            ledger.gauge("idwords.written") { idWordsProgress.moved.get() }
            return VespaEventStore(store, eventIndex, metered, reconciler, trust, drainScope, keying, keyingMigration.progress, readOnly, idWords, idWordsProgress, AddressKeyMigration(eventIndex, documentKeying, marker, reputations))
        }

        /** [VespaEventIndex.backfillIdWords] until no document is left without its words, retried on failure: what is written stays written. */
        private fun moveIdWords(
            index: VespaEventIndex,
            progress: IdWordsProgress,
        ): Job =
            CoroutineScope(SupervisorJob() + Dispatchers.Default).launch {
                var wait = ID_WORDS_RETRY_MILLIS
                while (true) {
                    val moved = progress.moved.get()
                    try {
                        val left = withActivity(Activity.Reconcile) { index.backfillIdWords(progress) }
                        BackgroundFailures.succeeded(BackgroundFailures.ID_WORDS)
                        if (left == 0L) return@launch
                    } catch (e: CancellationException) {
                        throw e
                    } catch (t: Throwable) {
                        BackgroundFailures.record(BackgroundFailures.ID_WORDS, t)
                    }
                    // A walk that wrote nothing is not worth another so soon: what it left (an id that is not hex) it will leave again.
                    wait = if (progress.moved.get() > moved) ID_WORDS_RETRY_MILLIS else minOf(wait * 2, ID_WORDS_RETRY_MAX_MILLIS)
                    delay(wait)
                }
            }

        /**
         * The deferred-mode drain worker: a CONFLATED signal (a burst of writes
         * = one wake-up; drain processes everything pending anyway), retrying
         * with fixed backoff on engine failure — the marker keeps the work, so
         * a failed drain loses nothing. Fired once at startup so work a
         * previous process left queued doesn't wait for the first write.
         */
        private fun startDrainer(
            trust: TrustProjection,
            gate: WriteGate,
        ): CoroutineScope {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            val signal = Channel<Unit>(Channel.CONFLATED)
            trust.backlog.drainInBackground { signal.trySend(Unit) }
            if (StoreKnobs.trustBehind.value) trust.backlog.writeBehind(scope)
            scope.launch {
                for (wake in signal) {
                    try {
                        withActivity(Activity.Drain) { trust.backlog.drain(gate) }
                        BackgroundFailures.succeeded(BackgroundFailures.TRUST_DRAIN)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (t: Throwable) {
                        // Engine hiccup mid-drain: the marker still names the
                        // work, so retrying loses nothing. Counted rather than
                        // swallowed — a drain that never succeeds stops ranking
                        // from tracking trust writes, and looks exactly like a
                        // drain with nothing to do (see [BackgroundFailures]).
                        BackgroundFailures.record(BackgroundFailures.TRUST_DRAIN, t)
                        delay(DRAIN_RETRY_MILLIS)
                        signal.trySend(Unit)
                    }
                }
            }
            signal.trySend(Unit)
            return scope
        }

        /**
         * Bring the bundled schema to the Vespa at [url] as [mode] says, BEFORE
         * opening a store — the step [open] runs itself, for a caller that
         * needs its pieces: the convergence wait to run beside other boot work
         * ([SchemaDeployment.awaitConvergence]), and the choice of which failed
         * deploys to survive ([SchemaDeployException.serving]). Then
         * `open(…, schema = SchemaDeploy.NEVER)`.
         *
         * [tuning] supplies the access-log choice for the deployed package
         * (`VESPA_ACCESS_LOG` when it names none). [awaitTimeout] bounds
         * [SchemaDeploy.AWAIT]'s wait for another process's deploy.
         */
        fun deploySchema(
            url: String,
            configUrl: String = deriveConfigUrl(url),
            mode: SchemaDeploy = SchemaDeploy.IF_CHANGED,
            tuning: EngineTuning = EngineTuning(),
            awaitTimeout: Duration = Duration.ofMinutes(10),
        ): SchemaDeployment = runSchemaDeploy(SchemaDeployer(configUrl), url, mode, tuning.accessLogOrEnv(), awaitTimeout, tuning.bucketMap(), tuning.idFormOrEnv())

        /** Backoff between drain retries after an engine failure. */
        private const val DRAIN_RETRY_MILLIS = 5_000L

        /** Backoff between background walk attempts after an engine failure — the same cadence as the drain's, for the same reason. */
        private const val BACKFILL_RETRY_MILLIS = 5_000L

        /** Between walks of [moveIdWords]: a second walk is the whole corpus again, for the few documents the first one missed. */
        private const val ID_WORDS_RETRY_MILLIS = 60_000L
        private const val ID_WORDS_RETRY_MAX_MILLIS = 3_600_000L

        /**
         * The config server for the Vespa whose query endpoint is [queryUrl]:
         * the same scheme and host on :19071, Vespa's convention. What [open]
         * deploys to when no `configUrl` is given — public so a consumer that
         * deploys or waits on its own (a process that never deploys, a boot
         * line naming the target) derives the same address instead of a copy.
         */
        fun deriveConfigUrl(queryUrl: String): String {
            val u = URI.create(queryUrl)
            return URI(u.scheme, null, u.host, 19071, null, null, null).toString()
        }
    }
}

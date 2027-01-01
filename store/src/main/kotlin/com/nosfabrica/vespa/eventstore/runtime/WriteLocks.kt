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
package com.nosfabrica.vespa.eventstore.runtime

import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * THE WRITE LADDER: the two mutexes every mutating path in this store goes
 * through, and the wait/hold accounting that says which side of a stall you
 * are on.
 *
 * Lifted out of `NostrSemanticsStore` so the order below is a property of ONE
 * small file rather than of a 1,600-line class: every two-lock path in the
 * store goes through [gated], and there is nowhere else a `withLock` can be
 * written without this file's author noticing. It holds no Nostr semantics —
 * WHICH writes are trust-relevant is the store's decision, handed in as
 * [gated]'s `trust` flag — so nothing here can drift with the protocol.
 *
 * The stages are labels for `IngestStats`, not locks: several share one mutex
 * (see [Stage.lock]), which is exactly what the wait attribution has to match
 * on. See docs/locking.md for every lock in this codebase and its verdict.
 */
internal class WriteLocks(
    /** How many lanes [trustGate] is split into; 1 is one mutex. See [underTrustLanes]. */
    val trustLanes: Int = 1,
) {
    init {
        require(trustLanes in 1..MAX_TRUST_LANES) { "trustLanes must be 1..$MAX_TRUST_LANES, not $trustLanes" }
    }

    private val writes = listOf(Mutex())

    /**
     * THE TRUST GATE, separate from [writes] since 2026-09-04.
     *
     * One mutex used to serialise every write in this store, and the hazard it
     * was documented against is recompute-versus-recompute: "repairs must not
     * race live inserts' recomputes". A plain kind-1 note has NO recompute —
     * `TrustProjection.insuranceFor` returns `ProjectionWork.NONE` for every kind but 30382 and
     * 10040 — so it was excluded against work it cannot conflict with. Measured
     * on staging: an ephemeral event, which takes the lock and returns without
     * storing anything, took 35-41 SECONDS to answer OK while the trust drain
     * held the lock re-deriving reputation documents. (An ephemeral insert
     * now takes neither lock: the verdicts that need no I/O — ephemeral,
     * expired, unstorable text — are answered before them, in
     * `NostrSemanticsStore.insertOne`.)
     *
     * What a plain insert genuinely needs exclusion for is the DELETION race —
     * check `isDeleted`, then put, with a kind-5 landing in between would
     * resurrect a deleted event. That is event-document work and stays on
     * [writes]. Reputation-document work moves here.
     *
     * A CARD OR A PROVIDER LIST takes this gate ALONE, never [writes]
     * (`NostrSemanticsStore.lockedForTrustRecords`): everything its commit can
     * conflict with holds the gate, and holding [writes] as well put every
     * plain writer behind a provider's card commits. So do the other paths
     * that write only trust kinds: the expiry sweep's and the reindex's trust
     * passes, and the provider refresher.
     *
     * LOCK ORDER, where both are needed (a kind 5 or 62, a filter delete, a
     * mixed batch, a transaction):
     * [trustGate] FIRST, then [writes] — never the reverse. The order was
     * writes-then-gate when the split shipped, and that leaked the drain's
     * stall back onto every plain writer: a card took [writes] and then waited
     * for the gate WHILE HOLDING IT, so for the length of a drain slice every
     * kind-1 in the process queued behind the card. Gate first means a
     * two-lock writer waits for the drain holding nothing, and once it has the
     * gate it takes [writes] for one short hold. The drain and the reconciler only ever
     * hold the gate, so the pair cannot deadlock as long as every two-lock
     * path here goes through [gated].
     *
     * LANES: the gate is [trustLanes] mutexes. A commit of cards takes only the
     * lanes of the people its cards score ([underTrustLanes]); everything else
     * that takes the gate takes every lane, so it excludes what it always did.
     * EVERY taker acquires in ascending lane order, which is what keeps two of
     * them from waiting on each other.
     */
    private val trustGate = List(trustLanes) { Mutex() }

    /** A writer-lock label's two [IngestStats] stage names, interned at construction. */
    class Stage(
        name: String,
        /**
         * WHICH MUTEX this label takes. Several share one: `lock.gate`,
         * `lock.ingest.trust`, `lock.sweep.trust` and `lock.reindex.trust` are
         * all [trustGate]; `lock.ingest`, `lock.sweep` and `lock.reindex` are
         * all [writes]. The wait attribution matches waiter to holder by THIS,
         * because matching by label misses every cross-label contention — which
         * is most of it (docs/telemetry.md §15.1).
         */
        val lock: String,
    ) {
        val wait = "$name.wait"
        val hold = "$name.hold"
    }

    /**
     * Take [writes], booking the WAIT and the HOLD under separate [IngestStats]
     * stages named for [stage].
     *
     * Every other stage timer starts once the lock is already held, so a writer
     * starved by another holder would otherwise show up as fast stages and a
     * stalled pipeline with nothing naming the reason. The deferred trust
     * projection makes that real: it re-derives off the ingest path but INSIDE
     * this lock (ProjectionLedger.drain's gate), so `proj.fetch` and an ingest commit
     * contend for one mutex while both look cheap individually. `lock.*.wait`
     * makes that visible; `lock.*.hold` attributes it.
     */
    suspend fun <T> underWrites(
        stage: Stage,
        body: suspend () -> T,
    ): T = on(writes, stage, body = body)

    /** [underWrites], on a named lock's mutexes, taken in the order given — see [trustGate] for why there are two locks. */
    private suspend fun <T> on(
        mutexes: List<Mutex>,
        stage: Stage,
        /** The name the hold is known by: [stage]'s lock, or one lane of it. */
        lock: String = stage.lock,
        /** Tells this hold from another live one under [stage]; see [IngestStats.beginHold]. */
        holdKey: String = stage.hold,
        body: suspend () -> T,
    ): T {
        val requested = System.nanoTime()
        // WHAT THIS WRITER IS ABOUT TO QUEUE BEHIND, sampled before we block —
        // the one causal edge in this design. Keyed by the MUTEX, not the stage
        // label, because several labels share each mutex and a label match
        // silently attributes nothing (docs/telemetry.md §15.1). The hold as it
        // stands now; the split books it by its closed shape, not its detail.
        val blockedBy = IngestStats.holderOf(lock)
        var acquired = 0L
        try {
            return mutexes.withAll {
                acquired = System.nanoTime()
                // Live holder, for the question the cumulative stages cannot
                // answer: not "the gate was held for 24 minutes since boot"
                // but "the gate is held RIGHT NOW, by this, for this long".
                // Two volatile writes per critical section, against a section
                // that is measured in seconds.
                IngestStats.beginHold(stage.hold, lock = lock, key = holdKey)
                try {
                    // Marked, so an engine read inside does not wait out a degraded
                    // cluster while every other writer waits on this one.
                    if (currentCoroutineContext()[WriterLockHeld.Key] != null) body() else withContext(WriterLockHeld) { body() }
                } finally {
                    IngestStats.endHold(holdKey)
                }
            }
        } finally {
            // Booked AFTER release: recording inside would put two map lookups
            // and two atomic adds in the critical section this exists to
            // measure, and `hold` would stop short of the actual release.
            // acquired == 0 means the lock was never taken (cancelled while
            // waiting) — nothing to attribute.
            if (acquired != 0L) {
                val released = System.nanoTime()
                val waited = acquired - requested
                IngestStats.add(stage.wait, waited)
                IngestStats.add(stage.hold, released - acquired)
                // Only when something was actually holding: an uncontended
                // acquire waited on nobody, and charging it to a phantom holder
                // would make the split lie about where contention is.
                if (blockedBy != null) IngestStats.addBlocked(stage.wait, blockedBy, waited)
            }
        }
    }

    /** [body] holding every mutex of this list, taken in its order and released in reverse. */
    private suspend fun <T> List<Mutex>.withAll(body: suspend () -> T): T {
        var taken = 0
        try {
            for (m in this) {
                m.lock()
                taken++
            }
            return body()
        } finally {
            while (taken > 0) this[--taken].unlock()
        }
    }

    /**
     * Take only [lanes] of [trustGate] (ascending, no repeats): a commit of
     * cards about the people those lanes carry. Two such commits with no lane
     * in common run side by side; every other taker of the gate excludes them.
     *
     * Every lane held is the whole gate, and books as it, under [INGEST_TRUST].
     * Fewer books under [INGEST_LANE], whose holds overlap: N commits side by
     * side for a second book N seconds.
     */
    suspend fun <T> underTrustLanes(
        lanes: List<Int>,
        body: suspend () -> T,
    ): T {
        require(lanes.isNotEmpty() && lanes.zipWithNext().all { (a, b) -> a < b }) { "lanes must be ascending and distinct: $lanes" }
        if (lanes.size == trustLanes) return on(trustGate, INGEST_TRUST, body = body)
        if (lanes.size > 1) return on(lanes.map { trustGate[it] }, INGEST_LANE, TRUST_GATE, "${INGEST_LANE.hold} $lanes", body)
        val lock = TRUST_GATE + IngestStats.LANE_SEPARATOR + lanes.single()
        return on(listOf(trustGate[lanes.single()]), INGEST_LANE, lock, "${INGEST_LANE.hold} $lock") { withContext(HeldTrustLane(lock)) { body() } }
    }

    /** The single trust lane a commit holds, for an annotation that must name that hold and no other (`TrustRecompute.applyCards`). */
    class HeldTrustLane(
        val lock: String,
    ) : AbstractCoroutineContextElement(HeldTrustLane) {
        companion object Key : CoroutineContext.Key<HeldTrustLane>
    }

    /**
     * Take [trustGate] ALONE, under [stage] — reputation-document work that
     * never touches an event document: the projection drain and the trust
     * reconciler. A plain insert is not stalled by it (that is the whole point
     * of the split); a card insert queues for it through [gated].
     */
    suspend fun <T> underGate(
        stage: Stage,
        body: suspend () -> T,
    ): T = on(trustGate, stage, body = body)

    /**
     * THE ONE TWO-LOCK SHAPE: [trustGate] when [trust], then [writes] under
     * [stage]. Every path that needs both goes through here, which is what
     * makes the order (see [trustGate]) a property of the file rather than of
     * each call site.
     *
     * The gate wait is charged to its OWN stage, not to LOCK_GATE: `lock.gate.*`
     * is the drain's, and folding an insert's wait for the drain into the same
     * name would make "the drain is slow" and "a card is waiting for the
     * drain" one number. They have different remedies.
     */
    suspend fun <T> gated(
        trust: Boolean,
        stage: Stage,
        /** The stage the GATE wait is booked under — ingest's by default; a sweep or a reindex names its own, so a sweep waiting on the drain does not read as "a card is waiting". */
        gateStage: Stage = INGEST_TRUST,
        body: suspend () -> T,
    ): T = if (trust) on(trustGate, gateStage) { underWrites(stage) { body() } } else underWrites(stage) { body() }

    companion object {
        /** The [writes] mutex, as the wait attribution names it. */
        const val WRITE_LOCK = "writes"

        /** The [trustGate] mutex, as the wait attribution names it. */
        const val TRUST_GATE = "trustGate"

        /** The most lanes [trustGate] splits into. A boot reads one crash marker per possible lane (`ProjectionLedger`), so this is a bound on that too. */
        const val MAX_TRUST_LANES = 16

        /**
         * Writer-lock stage labels, named for the CALLER rather than the
         * operation: these exist to say which side of the contention a stall is
         * on ("ingest waited 40s while the gate held 40s"). Built once per
         * label, since `insert()` takes this lock per event and a String
         * allocation is not what a measurement should cost.
         */
        val INGEST = Stage("lock.ingest", WRITE_LOCK)
        val GATE = Stage("lock.gate", TRUST_GATE)

        /**
         * A trust-relevant insert on [trustGate] — see `NostrSemanticsStore.touchesTrust`. A card's
         * or a provider list's whole commit is its HOLD, since they take no [writes]; a kind 5/62
         * books only its gate wait here and its commit under [INGEST].
         */
        val INGEST_TRUST = Stage("lock.ingest.trust", TRUST_GATE)

        /** A card commit on some of several trust lanes ([underTrustLanes]). Apart from [INGEST_TRUST] because its holds overlap, so their sum may exceed the clock. */
        val INGEST_LANE = Stage("lock.ingest.lane", TRUST_GATE)
        val SWEEP = Stage("lock.sweep", WRITE_LOCK)
        val REINDEX = Stage("lock.reindex", WRITE_LOCK)

        /** A sweep's / a reindex page's wait for the trust gate, apart from ingest's — different holders, different remedies. */
        val SWEEP_TRUST = Stage("lock.sweep.trust", TRUST_GATE)
        val REINDEX_TRUST = Stage("lock.reindex.trust", TRUST_GATE)

        /** The provider refresher queueing a walk for a service a foreign 10040 named — rare, and never on a quiet tick. Gate only. */
        val PROVIDERS_TRUST = Stage("lock.providers.trust", TRUST_GATE)
    }
}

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

import com.nosfabrica.vespa.eventstore.NostrSemanticsStore
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.MatchSetMoved
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationCells
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.doc.serviceCells
import com.nosfabrica.vespa.eventstore.engine.header
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryReputationIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.mapping.toDoc
import com.vitorpamplona.quartz.nip01Core.relay.normalizer.RelayUrlNormalizer
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** The repair for a projection no write can reach: reconcile's drift detection and the rebuild hammer. */
class TrustReconcilerTest {
    private val observer = "0b".repeat(32)
    private val observer2 = "2b".repeat(32)
    private val service = "5e".repeat(32)
    private val service2 = "6e".repeat(32)
    private val subject = "ab".repeat(32)

    private val index = InMemoryEventIndex()
    private val reputations = InMemoryReputationIndex()
    private val projection = TrustProjection(index, reputations)
    private val reconciler = TrustReconciler(index, reputations, projection.recompute, projection.backlog)
    private val store = NostrSemanticsStore(projection, relay = RelayUrlNormalizer.normalize("ws://localhost:7777"))

    private var t = 1_000_000L

    private fun next() = t++

    private var seq = 0

    private fun id() = (++seq).toString(16).padStart(64, '0')

    // The default names ONE service for BOTH dimensions — the single-provider norm.
    private fun list10040(
        author: String = observer,
        serviceKey: String = service,
        at: Long = next(),
        types: List<String> = listOf("30382:rank", "30382:followers"),
    ) = TrustProviderListEvent(id(), author, at, types.map { arrayOf(it, serviceKey, "wss://scores.example.com/") }.toTypedArray(), "", "")

    private fun card(
        signer: String = service,
        about: String = subject,
        rank: Int? = 87,
        followers: Int? = 120,
        at: Long = next(),
        eventId: String = id(),
    ): UserAssertionEvent {
        val tags =
            buildList {
                add(arrayOf("d", about))
                rank?.let { add(arrayOf("rank", it.toString())) }
                followers?.let { add(arrayOf("followers", it.toString())) }
            }.toTypedArray()
        return UserAssertionEvent(eventId, signer, at, tags, "", "")
    }

    @Test
    fun `rebuildAll re-derives everything from the event corpus`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())
            reputations.docs.clear()

            reconciler.rebuildAll()
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)
        }

    @Test
    fun `an empty provider map is not cached, so a late corpus still projects`() =
        runBlocking {
            // The engine is cold, or the 10040s have not been mirrored yet. Either
            // way, asking early must not poison the map: it is read once per
            // reconcile pass, and a cached emptiness leaves a relay unrankable
            // until it restarts. Observed live — 271 kind-10040s queryable at full
            // coverage while ten minutes of retries all read the same cached
            // nothing, because only a 10040 WRITE invalidates, and dedup drops a
            // 10040 the store already holds before any write happens.
            val coldIndex = InMemoryEventIndex()
            val coldReputations = InMemoryReputationIndex()
            val cold = TrustProjection(coldIndex, coldReputations)
            val coldReconciler = TrustReconciler(coldIndex, coldReputations, cold.recompute, cold.backlog)
            val coldStore = NostrSemanticsStore(cold, relay = RelayUrlNormalizer.normalize("ws://localhost:7777"))

            assertEquals(0, coldReconciler.reconcile().services, "nothing there yet")

            // Written through a DIFFERENT store over the same index, so nothing
            // invalidates the cold one's map — the dedup case, exactly.
            val other = NostrSemanticsStore(TrustProjection(coldIndex, InMemoryReputationIndex()), relay = RelayUrlNormalizer.normalize("ws://localhost:7777"))
            other.insert(list10040())
            other.insert(card())

            assertEquals(1, coldReconciler.reconcile().services, "the next pass must look again, not replay a cached empty map")
            coldStore.close()
            other.close()
        }

    @Test
    fun `reconcile re-derives a service whose scores were stored before its 10040`() =
        runBlocking {
            // The mirror's normal order: scores first, by a service nothing maps
            // yet, so putAll drops them. Then the 10040 arrives in a LATER run,
            // where it is a duplicate — no write, so no repair trigger fires.
            store.insert(card())
            assertNull(reputations.get(subject), "unmapped scores derive nothing")

            store.insert(list10040())
            reputations.docs.clear() // as if that run's derivation never happened
            assertNull(reputations.get(subject))

            val report = reconciler.reconcile()
            assertEquals(listOf(service), report.rebuilt, "the unprojected service is re-derived")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)
        }

    /**
     * The coverage a reconcile records is the state it LEAVES: a boot reconcile
     * that walks every unprojected service has made them all usable, and the
     * health page and `trust.coverage.*` gauges must say so now, not at the next
     * reconcile hours later.
     */
    @Test
    fun `coverage after a repairing reconcile counts the repaired services as projected`() =
        runBlocking {
            store.insert(card())
            store.insert(list10040())
            store.insert(list10040(author = observer2, serviceKey = service2))
            store.insert(card(signer = service2))
            reputations.docs.clear() // neither service carries a cell

            TrustCoverage.reset()
            val report = reconciler.reconcile()
            assertEquals(setOf(service, service2), report.rebuilt.toSet(), "both were walked")
            assertEquals(2, TrustCoverage.servicesNamed)
            assertEquals(2, TrustCoverage.servicesProjected, "the walked services are projected now")
            assertEquals(2, TrustCoverage.lensesResolvable, "and every lens resolves to one")
            TrustCoverage.reset()
        }

    @Test
    fun `reconcile leaves a healthy projection alone`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())

            val report = reconciler.reconcile()
            assertEquals(emptyList(), report.rebuilt, "nothing to fix")
            assertEquals(1, report.services, "but the service was examined")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)
        }

    @Test
    fun `reconcile catches a service whose cells sit under another key`() =
        runBlocking {
            // Cells exist, so "has a doc" would call this clean — but they are
            // keyed under a different service. Checking THIS service's cell is
            // what makes the difference.
            store.insert(list10040())
            store.insert(card())
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)

            reputations.docs.clear()
            reputations.updateCells(listOf(ReputationCells(subject, ServiceKey(service2), 87, 1.0)))

            val report = reconciler.reconcile()
            assertEquals(listOf(service), report.rebuilt)
            assertEquals(87, reputations.get(subject)?.influenceScores?.get(ServiceKey(service)))
        }

    @Test
    fun `reconcile ignores a mapped service we hold no scores for`() =
        runBlocking {
            store.insert(list10040())
            val report = reconciler.reconcile()
            assertEquals(0, report.services, "nothing stored for it, nothing to project")
            assertTrue(report.isClean())
        }

    @Test
    fun `reconcile is a no-op with no provider lists at all`() =
        runBlocking {
            store.insert(card())
            val report = reconciler.reconcile()
            assertEquals(0, report.services)
            assertTrue(report.isClean())
        }

    /**
     * A crashed trust write leaves the persisted backlog marker. A RESTARTED
     * process's reconcile must repair exactly what it names — including drift
     * the sampling can never see (subjects mid-corpus while the newest cards
     * are healthy).
     */
    @Test
    fun `reconcile heals the dirty marker a crashed write left behind`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card()) // healthy, and the newest card the sample will hit
            val lost = "e1".repeat(32)
            index.put(card(about = lost, at = 100).toDoc()) // stored BEHIND the projection: the crash shape
            reputations.put(ReputationDoc(ProjectionLedger.MARKER_KEY, serviceCells(lost to 1), emptyMap()))
            assertNull(reputations.get(lost))

            // A fresh projection + reconciler — the restart. The service samples
            // clean (its newest card is projected), so ONLY the marker heal can
            // repair the lost subject.
            val restarted = TrustProjection(index, reputations)
            val report = TrustReconciler(index, reputations, restarted.recompute, restarted.backlog).reconcile()
            assertEquals(serviceCells(service to 87), reputations.get(lost)?.influenceScores, "the marker-named subject is re-derived")
            assertNull(reputations.get(ProjectionLedger.MARKER_KEY), "marker cleared")
            assertTrue(report.isClean(), "nothing left for sampling to find")
        }

    /**
     * THE 2026-11-02 WIPE. A crash marker names a subject whose document is
     * healthy; the restarted store's engine is not serving its 10040s yet (the
     * cold read ProviderMap documents: it answers "none" while they are
     * stored). The drain must not re-derive against that emptiness: every
     * derivation comes out empty and `removeEmpties` deletes the document, so
     * the subject loses every provider's cell and gets back only those of
     * cards written after it — what search.brainstorm.world showed for
     * dd664d5e: 422 of 698 named providers' cells gone, all of them older
     * than 2026-11-02 07:40 UTC.
     */
    @Test
    fun `a drain never derives against a provider pass the engine has not served`() =
        runBlocking {
            store.insert(list10040())
            store.insert(list10040(author = observer2, serviceKey = service2))
            store.insert(card(rank = 70))
            store.insert(card(signer = service2, rank = 12))
            val healthy = serviceCells(service to 70, service2 to 12)
            assertEquals(healthy, reputations.get(subject)?.influenceScores)
            reputations.put(ReputationDoc(ProjectionLedger.MARKER_KEY, serviceCells(subject to 1), emptyMap()))

            var serving = false
            val cold =
                object : EventIndex by index {
                    override suspend fun search(query: EventQuery) = if (!serving && query.kinds == listOf(TrustProviderListEvent.KIND)) emptyList() else index.search(query)
                }
            val restarted = TrustProjection(cold, reputations)
            val _ = runCatching { restarted.backlog.drain(WriteGate.DIRECT) }
            assertEquals(healthy, reputations.get(subject)?.influenceScores, "the cold drain left the document alone")
            assertNotNull(reputations.get(ProjectionLedger.MARKER_KEY), "and kept the marker, so the work is not lost")

            serving = true
            restarted.backlog.drain(WriteGate.DIRECT)
            assertEquals(healthy, reputations.get(subject)?.influenceScores, "re-derived once the lists are served")
            assertNull(reputations.get(ProjectionLedger.MARKER_KEY), "marker cleared")
        }

    /** The other whole-document writers refuse a cold pass the same way: an audit-and-repair and the rebuild. */
    @Test
    fun `verify repair and rebuildAll refuse a provider pass the engine has not served`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card(rank = 70))
            val healthy = serviceCells(service to 70)
            val cold =
                object : EventIndex by index {
                    override suspend fun search(query: EventQuery) = if (query.kinds == listOf(TrustProviderListEvent.KIND)) emptyList() else index.search(query)
                }
            val restarted = TrustProjection(cold, reputations)
            val coldReconciler = TrustReconciler(cold, reputations, restarted.recompute, restarted.backlog)

            assertTrue(runCatching { coldReconciler.verify(repair = true) }.exceptionOrNull() is ProviderPassUnserved, "the audit refuses")
            assertEquals(healthy, reputations.get(subject)?.influenceScores, "and wrote nothing")
            assertTrue(runCatching { coldReconciler.rebuildAll() }.exceptionOrNull() is ProviderPassUnserved, "the rebuild refuses")
            assertEquals(healthy, reputations.get(subject)?.influenceScores, "and wrote nothing")
        }

    /**
     * A provider shared by two observers holds ONE cell, its own: there is no
     * per-observer copy to go missing any more, and the reconcile calls the
     * shared service clean on that one cell.
     */
    @Test
    fun `reconcile calls a shared provider clean on its one cell`() =
        runBlocking {
            store.insert(list10040(author = observer, serviceKey = service))
            store.insert(list10040(author = observer2, serviceKey = service))
            store.insert(card())
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)

            val report = reconciler.reconcile()
            assertTrue(report.isClean(), "one cell serves every observer naming the service")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)
        }

    /** A followers-only corpus IS projected (through the followers mapping) — no rebuild loop on every startup. */
    @Test
    fun `reconcile accepts a followers-only service as projected`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card(rank = null, followers = 42))
            assertEquals(serviceCells(service to 42.0), reputations.get(subject)?.followerCounts)

            val report = reconciler.reconcile()
            assertTrue(report.isClean(), "follower cells are projection too")
        }

    /**
     * A service's card lands whole whatever dimension it was named for (the
     * lens picks the dimension at read time), so a rank-mapped service whose
     * cards assert only followers projects follower cells — and the sampling
     * must call that clean, or every startup re-walks the service.
     */
    @Test
    fun `reconcile accepts a rank-mapped service whose cards assert only followers`() =
        runBlocking {
            store.insert(list10040(types = listOf("30382:rank")))
            store.insert(card(rank = null, followers = 42)) // signer is rank-mapped only; the card asserts only followers
            assertEquals(ReputationDoc(subject, emptyMap(), serviceCells(service to 42.0)), reputations.get(subject), "the card lands whole")

            val report = reconciler.reconcile()
            assertTrue(report.isClean(), "no sampled card asserts rank; the followers it asserts are projected — nothing to rebuild")
        }

    /** The never-triggered mirror order, follower-provider edition: reconcile must repair through the followers map. */
    @Test
    fun `reconcile re-derives an unprojected follower service`() =
        runBlocking {
            store.insert(card(signer = service2, rank = null, followers = 42))
            store.insert(list10040(serviceKey = service2, types = listOf("30382:followers")))
            reputations.docs.clear() // as if that run's derivation never happened

            val report = reconciler.reconcile()
            assertEquals(listOf(service2), report.rebuilt, "the unprojected follower service is re-derived")
            assertEquals(serviceCells(service2 to 42.0), reputations.get(subject)?.followerCounts)
        }

    /**
     * A parent whose subject has no stored cards left (its last card's removal
     * crashed before the recompute) is unreachable from any card walk. The
     * hammer must still remove it — from the REPUTATION corpus.
     */
    @Test
    fun `rebuildAll removes an orphan parent no card walk can reach`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())
            val orphan = "e2".repeat(32)
            reputations.put(ReputationDoc(orphan, serviceCells(service to 50), emptyMap()))
            // The projection's own bookkeeping must survive the sweep untouched.
            val marker = ReputationDoc(ProjectionLedger.MARKER_KEY, emptyMap(), serviceCells(service to 1.0))
            reputations.put(marker)

            reconciler.rebuildAll()
            assertNull(reputations.get(orphan), "no cards -> no parent")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores, "real subjects survive the sweep")
            assertEquals(marker, reputations.get(ProjectionLedger.MARKER_KEY), "the backlog marker is not a subject")
        }

    // ---- verify: the full derive-vs-stored audit ------------------------------

    @Test
    fun `verify calls a faithful projection clean`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())
            val audit = reconciler.verify()
            assertTrue(audit.isClean(), "stored doc matches the records")
            assertEquals(1, audit.subjectsChecked)
            assertEquals(1, audit.parentsChecked)
        }

    @Test
    fun `verify reports stale cells, missing docs and orphans, and repairs exactly them`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card()) // subject: the healthy baseline, then tampered stale
            val gone = "e3".repeat(32)
            store.insert(card(about = gone, rank = 60)) // will lose its doc entirely
            val orphan = "e4".repeat(32) // a doc with no records behind it

            reputations.put(ReputationDoc(subject, serviceCells(service to 1), serviceCells(service to 1.0))) // stale
            reputations.docs.remove(gone) // missing
            reputations.put(ReputationDoc(orphan, serviceCells(service to 99), emptyMap())) // orphan

            val audit = reconciler.verify()
            assertEquals(3, audit.driftCount)
            assertEquals(2, audit.subjectsChecked, "both scored subjects compared")
            val bySubject = audit.drift.associateBy { it.subject }
            assertEquals(
                87,
                bySubject
                    .getValue(subject)
                    .expected
                    ?.influenceScores
                    ?.get(ServiceKey(service)),
                "stale: records say 87",
            )
            assertEquals(
                1,
                bySubject
                    .getValue(subject)
                    .actual
                    ?.influenceScores
                    ?.get(ServiceKey(service)),
                "stale: doc says 1",
            )
            assertNull(bySubject.getValue(gone).actual, "missing: records score it, no doc")
            assertNull(bySubject.getValue(orphan).expected, "orphan: doc without records")

            val repaired = reconciler.verify(repair = true)
            assertEquals(3, repaired.driftCount, "the same drift, now repaired in place")
            assertTrue(reconciler.verify().isClean(), "repair converged")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)
            assertEquals(serviceCells(service to 60), reputations.get(gone)?.influenceScores)
            assertNull(reputations.get(orphan))
        }

    /** A fully retracted subject legitimately has NO doc — the audit must not call that drift. */
    @Test
    fun `verify accepts a retracted subject with no parent doc`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card(rank = 87, at = 100))
            store.insert(card(rank = null, followers = null, at = 200))
            assertTrue(reputations.get(subject)?.isEmpty() != false, "no cells left")
            val audit = reconciler.verify()
            assertTrue(audit.isClean(), "empty derivation == no doc, and an emptied parent is not drift")
            assertEquals(1, audit.subjectsChecked, "the retracted subject was still checked")
        }

    /** Deferred-mode queued work is LAG, not drift: verify drains it first and then finds nothing. */
    @Test
    fun `verify drains deferred work before judging`() =
        runBlocking {
            val reps = InMemoryReputationIndex()
            val idx = InMemoryEventIndex()
            val proj = TrustProjection(idx, reps)
            proj.backlog.drainInBackground { }
            val st = NostrSemanticsStore(proj, relay = RelayUrlNormalizer.normalize("ws://localhost:7777"))
            // The card first (by a service nobody names yet), then the list:
            // the walk that projects the card is the queued work.
            st.insert(card())
            st.insert(list10040())
            assertNull(reps.get(subject), "still queued")

            val audit = TrustReconciler(idx, reps, proj.recompute, proj.backlog).verify()
            assertTrue(audit.isClean(), "the queue was settled, not reported")
            assertEquals(serviceCells(service to 87), reps.get(subject)?.influenceScores)
        }

    /**
     * The 2026-11-03 report: a named service's card stored, its subject's
     * parent carrying other services' cells but NOT that one, so every ranked
     * read through that service's lens gated the author out.
     */
    @Test
    fun `verify finds a stored card whose cell is missing beside other cells`() =
        runBlocking {
            store.insert(list10040())
            store.insert(list10040(author = observer2, serviceKey = service2))
            store.insert(card(rank = 70))
            store.insert(card(signer = service2, rank = 12))
            reputations.put(ReputationDoc(subject, serviceCells(service2 to 12), serviceCells(service2 to 120.0)))

            val audit = reconciler.verify(repair = true)
            assertEquals(1, audit.driftCount)
            assertEquals(serviceCells(service to 70, service2 to 12), reputations.get(subject)?.influenceScores)
            assertTrue(reconciler.verify().isClean(), "repair converged")
        }

    /**
     * A stale version left stored beside its winner (a supersession sweep that
     * failed after the winner was written) must not speak for the address. The
     * newest version dropped `rank`, which the cell path reads as a retraction;
     * a derive that folded every version kept the stale rank, so verify called
     * the faithful cells drift and every repair wrote the retracted rank back.
     */
    @Test
    fun `a derive reads only the newest version, so a stale one cannot bring back a retracted rank`() =
        runBlocking {
            store.insert(list10040())
            val v1 = card(rank = 87, followers = 120)
            store.insert(v1)
            store.insert(card(rank = null, followers = 150)) // newer: rank retracted
            assertNull(reputations.get(subject)?.influenceScores?.get(ServiceKey(service)), "the cell path retracted the rank")
            index.put(v1.toDoc()) // the stale version, left stored

            val audit = reconciler.verify(repair = true)
            assertTrue(audit.isClean(), "verify called the faithful cell path drift: ${audit.drift.map { it.expected }}")
            assertNull(reputations.get(subject)?.influenceScores?.get(ServiceKey(service)), "repair wrote the stale rank back")

            reconciler.rebuildAll()
            assertNull(reputations.get(subject)?.influenceScores?.get(ServiceKey(service)), "rebuildAll wrote the stale rank back")
            assertEquals(serviceCells(service to 150.0), reputations.get(subject)?.followerCounts, "the newest version's followers stand")
        }

    /** A parent whose only card is by a service nobody names derives empty: it is drift, and repair drops it. */
    @Test
    fun `verify drops a parent that only an unnamed service's card stands behind`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())
            val unnamedOnly = "e5".repeat(32)
            store.insert(card(signer = service2, about = unnamedOnly, rank = 40))
            reputations.put(ReputationDoc(unnamedOnly, serviceCells(service2 to 40), emptyMap()))

            val audit = reconciler.verify(repair = true)
            assertEquals(listOf(unnamedOnly), audit.drift.map { it.subject })
            assertNull(audit.drift.single().expected, "nothing named scores it")
            assertNull(reputations.get(unnamedOnly), "repaired: the parent is dropped")
        }

    /**
     * THE FOLD DOES NOT DEPEND ON THE ORDER CARDS ARRIVE IN, and the derive never asks for a
     * chunk's cards whole (#257). A stale version beside its winner, one card a page, both ways
     * round: the winner's dropped rank stays dropped.
     */
    @Test
    fun `the derive folds cards page by page in any order and never reads them whole`() =
        runBlocking {
            store.insert(list10040())
            val stale = card(rank = 90, followers = 7, at = 10).toDoc()
            val winner = card(rank = null, followers = 8, at = 20).toDoc()
            for (order in listOf(listOf(stale, winner), listOf(winner, stale))) {
                val paged =
                    object : EventIndex by index {
                        override suspend fun search(query: EventQuery): List<EventDoc> {
                            check(query.kinds != listOf(UserAssertionEvent.KIND)) { "cards read whole: $query" }
                            return index.search(query)
                        }

                        override suspend fun visitHeaders(
                            query: EventQuery,
                            onPage: suspend (List<EventDoc>) -> Unit,
                        ) = order.forEach { onPage(listOf(it.header())) }
                    }
                val derived = TrustProjection(paged, InMemoryReputationIndex()).recompute.let { it.deriveBatch(listOf(subject), it.providerMap()) }.getValue(subject)
                assertEquals(emptyMap(), derived.influenceScores, "the winner dropped its rank")
                assertEquals(mapOf(ServiceKey(service) to 8.0), derived.followerCounts)
            }
        }

    /** A set that moved between pages is folded again FROM NOTHING, so a card since removed leaves no cell; one that never settles ends the derive. */
    @Test
    fun `the derive starts over when its cards move and gives up when they keep moving`() =
        runBlocking {
            store.insert(list10040())
            store.insert(list10040(author = "0d".repeat(32), serviceKey = service2))
            val removed = card(rank = 90).toDoc()
            val kept = card(signer = service2, rank = 40).toDoc()
            var walks = 0
            var moves = 1
            val moving =
                object : EventIndex by index {
                    override suspend fun visitHeaders(
                        query: EventQuery,
                        onPage: suspend (List<EventDoc>) -> Unit,
                    ) {
                        if (walks++ < moves) {
                            onPage(listOf(removed))
                            throw MatchSetMoved("moved")
                        }
                        onPage(listOf(kept))
                    }
                }
            val recompute = TrustProjection(moving, InMemoryReputationIndex()).recompute
            assertEquals(serviceCells(service2 to 40), recompute.deriveBatch(listOf(subject), recompute.providerMap()).getValue(subject).influenceScores)

            walks = 0
            moves = Int.MAX_VALUE
            assertTrue(runCatching { recompute.deriveBatch(listOf(subject), recompute.providerMap()) }.exceptionOrNull() is MatchSetMoved)
            assertEquals(3, walks)
        }

    /**
     * The derive's fetch NEVER carries the named services: they are per user,
     * so the set grows toward millions of keys, which no query can carry. The
     * per-card lookup in derive drops the unnamed ones instead.
     */
    @Test
    fun `the derive fetch carries no service list and still keeps only named cards`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())
            store.insert(card(signer = service2, rank = 5))
            val asked = ArrayList<EventQuery>()
            val watched =
                object : EventIndex by index {
                    override suspend fun visitHeaders(
                        query: EventQuery,
                        onPage: suspend (List<EventDoc>) -> Unit,
                    ) = index.visitHeaders(query, onPage).also { asked += query }
                }
            val derived = TrustProjection(watched, InMemoryReputationIndex()).recompute.let { it.deriveBatch(listOf(subject), it.providerMap()) }

            assertEquals(serviceCells(service to 87), derived.getValue(subject).influenceScores, "the unnamed card is dropped")
            assertTrue(asked.isNotEmpty())
            asked.forEach { assertTrue(it.authors.isEmpty(), "no service list in the query: ${it.authors}") }
        }

    /**
     * A whole service drifted makes every subject a suspect. The confirm must
     * hold the writer lock per slice, never for the whole batch (the 656 s
     * stall recomputeBatchGated was written for), and the repair must write
     * the derivation it judged rather than derive every subject again.
     */
    @Test
    fun `verify repairs in gate-sized slices and derives each suspect once`() =
        runBlocking {
            store.insert(list10040())
            val subjects = (1..TrustRecompute.GATE_SLICE * 2 + 7).map { "c" + it.toString(16).padStart(63, '0') }
            store.batchInsert(subjects.map { card(about = it, rank = 33) })
            reputations.docs.clear() // the whole service unprojected

            var inGate = false
            var holds = 0
            var largestWrite = 0
            var cardFetches = 0
            val guarded =
                object : ReputationIndex by reputations {
                    override suspend fun putAll(reputations: List<ReputationDoc>) {
                        check(inGate) { "projection write outside the writer lock" }
                        largestWrite = maxOf(largestWrite, reputations.size)
                        this@TrustReconcilerTest.reputations.putAll(reputations)
                    }
                }
            val counted =
                object : EventIndex by index {
                    override suspend fun visitHeaders(
                        query: EventQuery,
                        onPage: suspend (List<EventDoc>) -> Unit,
                    ) = index.visitHeaders(query, onPage).also { if (inGate) cardFetches += query.tags.getValue("d").size }
                }
            val proj = TrustProjection(counted, guarded)
            val gated =
                TrustReconciler(counted, guarded, proj.recompute, proj.backlog, gate = { body ->
                    inGate = true
                    holds++
                    try {
                        body()
                    } finally {
                        inGate = false
                    }
                })

            val audit = gated.verify(repair = true)
            assertEquals(subjects.size, audit.driftCount)
            assertEquals(3, holds, "one hold per slice of ${TrustRecompute.GATE_SLICE}")
            assertTrue(largestWrite <= TrustRecompute.GATE_SLICE, "no hold wrote more than a slice: $largestWrite")
            assertEquals(subjects.size, cardFetches, "each suspect derived once under the lock, not again to repair")
            assertTrue(reconciler.verify().isClean(), "repair converged")
        }

    // ---- sweepOrphanScores: the scores nobody's 10040 can ever attribute ------

    @Test
    fun `sweeps the cards of a service no 10040 names, and keeps the mapped one's`() =
        runBlocking {
            store.insert(list10040()) // names `service`, both dimensions
            store.insert(card()) // mapped: projects, must survive
            store.insert(card(signer = service2, about = "c1".repeat(32)))
            store.insert(card(signer = service2, about = "c2".repeat(32)))

            val report = reconciler.sweepOrphanScores()
            assertEquals(listOf(service2), report.orphans)
            assertEquals(2, report.scoresSwept)
            assertEquals(2, report.servicesSeen, "both signers were examined")
            assertEquals(0, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service2))), "the orphan corpus is gone")
            assertEquals(1, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service))), "the mapped service is untouched")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores, "an orphan carried no cell, so none was lost")
            assertTrue(reconciler.verify().isClean(), "the sweep leaves the projection consistent")
            assertTrue(reconciler.sweepOrphanScores().isClean(), "second run finds nothing")
        }

    /** Named for ONE dimension is named: a followers-only provider is not an orphan. */
    @Test
    fun `a service named for a single dimension is not swept`() =
        runBlocking {
            store.insert(list10040()) // keeps the attribution map non-empty
            store.insert(list10040(author = observer2, serviceKey = service2, types = listOf("30382:followers")))
            store.insert(card(signer = service2, about = "c1".repeat(32)))

            val report = reconciler.sweepOrphanScores()
            assertTrue(report.isClean())
            assertEquals(1, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service2))))
        }

    /**
     * Delegated for ANY 30382 metric is named. GrapeRank providers are appointed
     * under `30382:hops` and the like, and the search gate admits their cards on
     * exactly that entry; the sweep used to know only `rank` and `followers`, so
     * it deleted, irreversibly, the cards a reader's own 10040 asked for.
     */
    @Test
    fun `a service delegated for another 30382 metric is not swept`() =
        runBlocking {
            store.insert(list10040()) // keeps the attribution map non-empty
            store.insert(list10040(author = observer2, serviceKey = service2, types = listOf("30382:hops")))
            store.insert(card(signer = service2, about = "c1".repeat(32)))
            assertTrue(
                projection.recompute
                    .delegations()
                    .of(observer2)
                    .admits(UserAssertionEvent.KIND, service2),
                "the search gate admits service2's cards",
            )

            val dry = reconciler.sweepOrphanScores(dryRun = true)
            assertTrue(dry.orphans.isEmpty(), "the dry run must not list a delegated service")
            val report = reconciler.sweepOrphanScores()
            assertTrue(report.isClean())
            assertEquals(1, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service2))), "a delegated service's cards stand")
        }

    /** Only a non-rank metric is stored at all: the attribution is readable, so the sweep runs and keeps that service. */
    @Test
    fun `lists naming only another 30382 metric still sweep the unnamed signer`() =
        runBlocking {
            store.insert(list10040(types = listOf("30382:hops")))
            store.insert(card(about = "c1".repeat(32)))
            store.insert(card(signer = service2, about = "c2".repeat(32)))

            val report = reconciler.sweepOrphanScores()
            assertFalse(report.refused, "a 10040 delegating 30382 is readable attribution")
            assertEquals(listOf(service2), report.orphans)
            assertEquals(1, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service))), "the delegated service survives")
        }

    /**
     * The footgun this refuses: "nobody named it" and "no 10040 is readable yet"
     * produce the same candidate list, and the second is the mirror that stored
     * its scores before its provider lists — sweeping there deletes the whole
     * score corpus.
     */
    @Test
    fun `an unreadable attribution map refuses the sweep instead of deleting everything`() =
        runBlocking {
            store.insert(card())
            store.insert(card(signer = service2, about = "c1".repeat(32)))

            val report = reconciler.sweepOrphanScores()
            assertTrue(report.refused, "no 10040 stored -> nothing swept")
            assertFalse(report.isClean(), "a refusal examined nothing; it is not an all-clear")
            assertEquals(0, report.scoresSwept)
            assertEquals(2, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND))), "every card survives")
        }

    @Test
    fun `a dry run reports what it would free and writes nothing`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card())
            store.insert(card(signer = service2, about = "c1".repeat(32)))
            store.insert(card(signer = service2, about = "c2".repeat(32)))

            val report = reconciler.sweepOrphanScores(dryRun = true)
            assertTrue(report.dryRun)
            assertEquals(listOf(service2), report.orphans)
            assertEquals(2, report.scoresSwept, "the count it WOULD delete")
            assertEquals(3, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND))), "no writes")
        }

    /**
     * The race that must never delete a live provider's scores: a 10040 naming
     * the candidate lands after the snapshot. The re-check inside the writer
     * lock catches it at the page boundary.
     */
    @Test
    fun `a service claimed mid-sweep is dropped from the sweep`() =
        runBlocking {
            store.insert(list10040()) // the map is readable, so the sweep runs
            store.insert(card(signer = service2, about = "c1".repeat(32)))

            var claimed = false
            var inGate = false
            val guarded =
                object : EventIndex by index {
                    override suspend fun removeDocs(docs: List<EventDoc>) {
                        check(inGate) { "orphan deletion outside the writer lock" }
                        index.removeDocs(docs)
                    }
                }
            val racing =
                TrustReconciler(guarded, reputations, projection.recompute, projection.backlog, gate = { body ->
                    // A concurrent writer commits the 10040 just before the first
                    // page takes the lock — through the store, so the attribution
                    // cache is invalidated exactly as it would be live.
                    if (!claimed) {
                        claimed = true
                        store.insert(list10040(author = observer2, serviceKey = service2))
                    }
                    inGate = true
                    try {
                        body()
                    } finally {
                        inGate = false
                    }
                })

            val report = racing.sweepOrphanScores()
            assertEquals(listOf(service2), report.remapped)
            assertTrue(report.orphans.isEmpty(), "it was never swept")
            assertEquals(1, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service2))), "its cards stand")
        }

    /** The re-check under the lock reads every 30382 delegation too, not only rank and followers. */
    @Test
    fun `a service delegated mid-sweep for another 30382 metric is dropped from the sweep`() =
        runBlocking {
            store.insert(list10040())
            store.insert(card(signer = service2, about = "c1".repeat(32)))

            var claimed = false
            val racing =
                TrustReconciler(index, reputations, projection.recompute, projection.backlog, gate = { body ->
                    if (!claimed) {
                        claimed = true
                        store.insert(list10040(author = observer2, serviceKey = service2, types = listOf("30382:hops")))
                    }
                    body()
                })

            val report = racing.sweepOrphanScores()
            assertEquals(listOf(service2), report.remapped)
            assertEquals(1, index.count(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(service2))), "its cards stand")
        }

    /** Every mutating reconciler batch must run inside the gate (the store's writer lock). */
    @Test
    fun `reconcile and rebuildAll mutate only under the gate`() =
        runBlocking {
            store.insert(card()) // stored before its 10040 — reconcile will rebuild
            store.insert(list10040())
            reputations.docs.clear()

            var inGate = false
            var gated = 0
            val guarded =
                object : ReputationIndex by reputations {
                    override suspend fun putAll(reputations: List<ReputationDoc>) {
                        check(inGate) { "projection write outside the writer lock" }
                        this@TrustReconcilerTest.reputations.putAll(reputations)
                    }
                }
            val proj = TrustProjection(index, guarded)
            val gatedReconciler =
                TrustReconciler(index, guarded, proj.recompute, proj.backlog, gate = { body ->
                    inGate = true
                    gated++
                    try {
                        body()
                    } finally {
                        inGate = false
                    }
                })

            gatedReconciler.reconcile()
            gatedReconciler.rebuildAll()
            assertTrue(gated > 0, "the gate was exercised")
            assertEquals(serviceCells(service to 87), reputations.get(subject)?.influenceScores)
        }

    /**
     * THE SAMPLE MUST NOT BE DRAWN FROM THE PROJECTED END. `limit` serves
     * NEWEST_FIRST and the live write path projects a card inline as it
     * arrives, so a service whose recent cards are projected and whose history
     * is not used to pass the check every time — `.any` over three newest
     * cards asking a question whose answer is always yes.
     *
     * Staging: a service with 279,594 cards, a cell on ~1% of parents, judged
     * projected on every pass. An observer whose 10040 named it could not find
     * their own profile, and no health signal said anything was wrong.
     */
    @Test
    fun `a service projected only on its newest cards is found unprojected`() =
        runBlocking {
            val old = 1_000_000L
            val recent = old + TrustReconciler.SAMPLE_HORIZON_SECONDS + 10_000
            index.put(list10040().toDoc())
            // The history: cards nobody ever walked into cells.
            val stale = (1..6).map { "c$it".padStart(64, '0') }
            stale.forEach { index.put(card(about = it, at = old + it.hashCode().toLong() % 100).toDoc()) }
            // The recent card, projected inline the way a live write does.
            val fresh = "fe".repeat(32)
            index.put(card(about = fresh, at = recent).toDoc())
            reputations.put(ReputationDoc(fresh, serviceCells(service to 87), serviceCells(service to 120.0)))

            val r = TrustReconciler(index, reputations, projection.recompute, projection.backlog, nowSecs = { recent + 1 }).reconcile()
            assertTrue(service in r.rebuilt, "the service's history is unprojected; the newest card must not vouch for it")
            stale.forEach { assertNotNull(reputations.get(it), "every historical subject is projected by the rebuild: $it") }
        }

    /** A service too young to have history falls back to the newest sample — the old answer, for the case the bias never touched. */
    @Test
    fun `a young service with no old cards still reads as projected when it is`() =
        runBlocking {
            val at = 1_000_000L
            index.put(list10040().toDoc())
            index.put(card(about = subject, at = at).toDoc())
            reputations.put(ReputationDoc(subject, serviceCells(service to 87), serviceCells(service to 120.0)))

            val r = TrustReconciler(index, reputations, projection.recompute, projection.backlog, nowSecs = { at + 60 }).reconcile()
            assertTrue(r.rebuilt.isEmpty(), "nothing to rebuild: its only card is projected")
        }
}

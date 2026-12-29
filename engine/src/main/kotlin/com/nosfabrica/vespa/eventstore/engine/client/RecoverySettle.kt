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
package com.nosfabrica.vespa.eventstore.engine.client

/**
 * HOW LONG A REJOINED NODE IS STILL SUSPECT. Vespa can answer a search with coverage 100,
 * `full: true`, every node counted and nothing degraded, while documents are missing from it.
 *
 * Measured on a two-content-node Vespa 8.763.13 (2026-12-10), redundancy 1: a node stopped,
 * writes fed while it was out, the node started again. It came back with its documents `ready`
 * but `active: 0` (its own state API), and until the distributors activated its buckets every
 * search called itself complete over the other node alone: 31,432 of 50,220 documents for 19.5 s
 * in one trial, 50,164 of ~87,700 for 27.5 s in another, 57,058 of 62,720 for 0.5 s and 70,834 of
 * 75,220 for 0.25 s after a SIGKILL the sentinel restarted at once; a restart with no writes during
 * the outage showed no window. Nothing in the response marks it: the coverage block is byte for
 * byte a healthy one's, and `/metrics/v2/values` reports the per-node counts a minute late. A
 * read that writes from what it finds (dedup, NIP-09/62, supersession) would take that "not
 * found" as the truth.
 *
 * So the one thing a client can see is used: a NODE COMING BACK. [observe] sees every answer. One
 * with a node gone (a `Backend communication error`, or documents missing for any reason but a
 * timeout) is a hole, and the fewest nodes ([SearchCoverage.nodes]) any hole was answered by is
 * remembered. The first answer after it that is whole again (nothing missing; a match-phase cut
 * is still whole) over MORE nodes than that is a node rejoining, and [settling] says a
 * complete-looking answer may not be for [settleNanos] from then. A whole answer over no more
 * nodes closes the hole without a window: a `non-ideal-state` blip while buckets move or a
 * shortfall the engine named no reason for never took a node away, so it costs only the answer it
 * came on, and a timeout is not a hole at all. A `Backend communication error` that dropped a node
 * from the count does open one: from here it cannot be told from a node the sentinel restarted at
 * once, which is where the shortest windows were measured.
 *
 * It is a time bound, not a proof: a window longer than it (a node with far more buckets to
 * activate) is not caught. It needs a hole THIS process saw, so a process started after the node
 * was already back (inside the window itself) is not guarded; one started during the outage is.
 * Under grouped distribution, a hole answered by a small group and then a whole answer from a
 * larger one opens a window too: harmless, it only refuses strict reads for a while.
 *
 * A NODE GOING AWAY is as silent. From the moment the container drops a dead or hung node until the
 * cluster controller marks it down, a search calls itself complete over the nodes that are left:
 * coverage 100, `full: true`, no `degraded` block, half the documents. Measured on two content nodes
 * at redundancy 2 (2026-12-26): 5 to 10 s after a SIGKILL of the node's whole container, 0.2 s as a
 * killed `proton` came back, and all 20 s of a paused one. Only `coverage.nodes` is lower. So a
 * whole-looking answer over fewer nodes than the last whole one is [lost]: for [REPORTED_SETTLE_NANOS]
 * past the last hole Vespa itself reported (the first whole-looking answers were still 21 of 6,000
 * short, for up to 3 s), and with none reported until it searched as many documents as that one did
 * (the replicas took over) or [settleNanos] passed since it went (the cluster was made smaller).
 */
internal class RecoverySettle(
    private val settleNanos: Long,
    private val nanoTime: () -> Long = System::nanoTime,
) {
    private val lock = Any()

    /** The fewest nodes any hole since the last whole answer was answered by; [NO_HOLE] while none is open. */
    private var holeNodes: Int = NO_HOLE

    /** When the open hole was last seen: a whole answer asked before it was still in flight as the node went, and says nothing of its return. */
    private var holeAt = 0L

    /** When the last node rejoined; null until one has. */
    @Volatile private var rejoinedAt: Long? = null

    /** The last whole answer of one [scope][observe], and since when answers come from fewer nodes. */
    private class Whole(
        var nodes: Int,
        var documents: Long,
        var seenAt: Long,
        var lostAt: Long? = null,
        /** When it first was: a loss that is reported moves [lostAt] with every report. */
        var goneSince: Long? = null,
        var reported: Boolean = false,
        /** Whether [nodes] is what a node that went left behind, rather than the size it has always answered with. */
        var shrunk: Boolean = false,
        var most: Int = nodes,
    )

    private val wholes = HashMap<List<String>?, Whole>()

    /**
     * Vespa is moving documents to lower slots ([EngineGate]'s marker says so). While it does, searches miss the
     * ones on their way and call themselves complete, as after a rejoin, but for as long as the marker stands.
     */
    @Volatile var compacting = false

    fun now(): Long = nanoTime()

    /**
     * Every answer, before anything refuses it. [scope] is the content clusters asked, null for all;
     * [askedAt] is when it was asked, on [now]'s clock.
     */
    fun observe(
        coverage: SearchCoverage,
        errors: List<SearchError>,
        scope: List<String>? = null,
        askedAt: Long = nanoTime(),
    ) {
        if (settleNanos <= 0) return
        val reported = errors.any { it.backendCommunication } || (coverage.missingDocuments && coverage.setFlags.none { it in TIMEOUTS })
        // A timeout, a named reason this does not know, or nothing missing but no node either: neither a hole nor its end.
        val whole = !coverage.missingDocuments && errors.isEmpty()
        if (!reported && !whole) return
        synchronized(lock) {
            if (whole && holeNodes != NO_HOLE && coverage.nodes > holeNodes && askedAt - holeAt < 0) return
            val hole = markLost(coverage, reported, scope) || reported
            if (hole) {
                holeAt = nanoTime()
                holeNodes = if (holeNodes == NO_HOLE) coverage.nodes else minOf(holeNodes, coverage.nodes)
            } else if (holeNodes != NO_HOLE) {
                if (coverage.nodes > holeNodes) rejoinedAt = nanoTime()
                holeNodes = NO_HOLE
            }
        }
    }

    /**
     * Half a node's share of the documents gone since an answer moments ago, though every node
     * answered: a node shutting down is still counted for 0.1 s after it stopped searching (2,987 of
     * 6,000 on a `docker stop`). No delete is that fast. So is a node left alone by another, as that one comes
     * back: its documents are the other's to serve before it can (16,782 of 33,773 at redundancy 2, for
     * 0.6 s, coverage 100). A node that was always alone answers for itself. The share is that of the nodes
     * there were, or, once some have gone, of those left and the one that would come back.
     */
    private fun emptied(
        coverage: SearchCoverage,
        last: Whole,
    ): Boolean {
        if (last.most < 2 || !coverage.undegraded) return false
        val gone = last.documents - coverage.documents
        return gone >= MIN_EMPTIED && gone >= last.documents / (2L * minOf(last.most, last.nodes + 1)) && (last.goneSince ?: nanoTime()) - last.seenAt < EMPTIED_NANOS
    }

    /** Follows [scope]'s node count; true when [coverage] looks whole but a node is [lost] from it. */
    private fun markLost(
        coverage: SearchCoverage,
        reported: Boolean,
        scope: List<String>?,
    ): Boolean {
        val last = wholes[scope]
        if (reported) {
            if (last != null && coverage.nodes < last.nodes) {
                last.lostAt = nanoTime()
                if (last.goneSince == null) last.goneSince = last.lostAt
                last.reported = true
            }
            return false
        }
        // A match-phase cut counts only part of what it could have searched.
        val counted = coverage.undegraded
        if (last == null) {
            if (counted) wholes[scope] = Whole(coverage.nodes, coverage.documents, nanoTime())
            return false
        }
        val emptied = emptied(coverage, last)
        if (coverage.nodes < last.nodes || emptied) {
            val since = last.lostAt ?: nanoTime().also { last.lostAt = it }
            if (last.goneSince == null) last.goneSince = since
            // A node that comes back as the short wait ends has just emptied the ones that are left.
            val wait = if (coverage.nodes >= last.nodes || (last.reported && !emptied)) minOf(settleNanos, REPORTED_SETTLE_NANOS) else settleNanos
            // Past a reported hole the count proves nothing: writes landed since the last whole answer, and hid 21 missing of 6,000.
            if ((last.reported || !counted || coverage.documents < last.documents) && nanoTime() - since < wait) return true
        }
        // A smaller group of a grouped cluster is whole at once; only a node that went takes time to replace.
        if (coverage.nodes < last.nodes) last.shrunk = last.shrunk || last.lostAt?.let { nanoTime() - it >= SHRUNK_NANOS } == true
        last.lostAt = null
        last.goneSince = null
        last.reported = false
        // Cut answers count here too: the first page over a returned node can be one, and a smaller cluster may send nothing else.
        if (coverage.nodes > last.nodes && (last.shrunk || coverage.nodes > last.most)) {
            rejoinedAt = nanoTime()
            last.shrunk = false
        }
        last.most = maxOf(last.most, coverage.nodes)
        last.nodes = coverage.nodes
        if (counted) {
            last.seenAt = nanoTime()
            last.documents = coverage.documents
        }
        return false
    }

    /** Whether [coverage], which reports nothing missing, came from fewer nodes than hold the documents. */
    fun lost(
        coverage: SearchCoverage,
        scope: List<String>? = null,
    ): Boolean = synchronized(lock) { wholes[scope]?.let { it.lostAt != null && (coverage.nodes < it.nodes || emptied(coverage, it)) } ?: false }

    /** Whether a complete-looking answer may be short: a node rejoined moments ago, or documents are being moved. */
    fun settling(): Boolean {
        if (compacting) return true
        val at = rejoinedAt ?: return false
        return nanoTime() - at < settleNanos
    }

    internal companion object {
        private const val NO_HOLE = -1

        private const val MIN_EMPTIED = 1_000L

        private const val EMPTIED_NANOS = 6_000_000_000L

        private const val SHRUNK_NANOS = 1_000_000_000L

        private const val REPORTED_SETTLE_NANOS = 10_000_000_000L

        /** Degradations that are the query running out of time, not a node going: a slow query is not an outage. */
        val TIMEOUTS = setOf("timeout", "adaptive-timeout")
    }
}

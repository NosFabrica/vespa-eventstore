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
 */
internal class RecoverySettle(
    private val settleNanos: Long,
    private val nanoTime: () -> Long = System::nanoTime,
) {
    private val lock = Any()

    /** The fewest nodes any hole since the last whole answer was answered by; [NO_HOLE] while none is open. */
    private var holeNodes: Int = NO_HOLE

    /** When the last node rejoined; null until one has. */
    @Volatile private var rejoinedAt: Long? = null

    /** Every answer, before anything refuses it. */
    fun observe(
        coverage: SearchCoverage,
        errors: List<SearchError>,
    ) {
        if (settleNanos <= 0) return
        val hole = errors.any { it.backendCommunication } || (coverage.missingDocuments && coverage.setFlags.none { it in TIMEOUTS })
        // A timeout, a named reason this does not know, or nothing missing but no node either: neither a hole nor its end.
        val whole = !coverage.missingDocuments && errors.isEmpty()
        if (!hole && !whole) return
        synchronized(lock) {
            if (hole) {
                holeNodes = if (holeNodes == NO_HOLE) coverage.nodes else minOf(holeNodes, coverage.nodes)
            } else if (holeNodes != NO_HOLE) {
                if (coverage.nodes > holeNodes) rejoinedAt = nanoTime()
                holeNodes = NO_HOLE
            }
        }
    }

    fun settling(): Boolean {
        val at = rejoinedAt ?: return false
        return nanoTime() - at < settleNanos
    }

    internal companion object {
        private const val NO_HOLE = -1

        /** Degradations that are the query running out of time, not a node going: a slow query is not an outage. */
        val TIMEOUTS = setOf("timeout", "adaptive-timeout")
    }
}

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

import java.util.concurrent.ConcurrentHashMap

/**
 * WHICH WRITE PATH HOLDS AN ID, for the two paths that no longer exclude each
 * other: plain records under `writes` alone, and cards and provider lists under
 * the trust gate alone (`NostrSemanticsStore.lockedForTrustRecords`).
 *
 * The split is sound because an id fixes the kind, so the two paths never
 * write the same document. That holds for every id a relay has checked, but
 * this store never checks one (it holds unsigned rumors, and a caller may feed
 * events whose `id` was never hashed from their content). Two DIFFERENT events
 * with one id, one plain and one a card, used to meet under the one `writes`
 * mutex, where the second was answered `duplicate:`. Split, both dedup probes
 * can miss and both puts land on one document: the last one wins, an acked
 * note disappears, or a card's cell outlives its document.
 *
 * So each path CLAIMS its ids before its first dedup probe and releases them
 * after its writes have landed. A claim is refused when the OTHER path holds
 * the id; claims by the same path stack, since that path's own lock (or its
 * idempotent re-put of identical bytes) already orders them. Only the second
 * claimant is refused, and it answers a transient failure, not `duplicate:`:
 * the first may yet fail, and a refused event is re-offered and then meets
 * whatever landed. Atomic per id: the check and the claim are one `compute`.
 *
 * A TRUST LANE IS A PATH OF ITS OWN here (`WriteLocks.trustLanes`): an id fixes
 * the person its card scores and so its lane, and two different cards under one
 * id, in two lanes, would otherwise meet nowhere.
 *
 * Costs one map update per event at each end of a write; on traffic whose ids
 * are hashes, no claim is ever refused. In-process only, like every lock here
 * (`docs/multi-node-consistency.md`).
 */
internal class CrossPathIds {
    enum class Path { PLAIN, TRUST }

    /** Who holds one id, and how many claims deep; an id nobody holds is absent. */
    private class Holds(
        val path: Path,
        val lane: Int,
        val n: Int,
    )

    private val held = ConcurrentHashMap<String, Holds>()

    /** Ids currently claimed by either path (tests). */
    val size: Int get() = held.size

    /**
     * Run [body] holding [ids] for [path]. [body] gets the ids it could NOT
     * claim (the other path holds them) and must not write those; the rest are
     * released when it returns or throws.
     */
    suspend fun <T> holding(
        path: Path,
        ids: Collection<String>,
        /** Per id, in [ids]' order, the trust lane its event commits in; null when the path has one. */
        lanes: List<Int>? = null,
        body: suspend (refused: Set<String>) -> T,
    ): T {
        val claimed = ArrayList<String>(ids.size)
        var refused: MutableSet<String>? = null
        try {
            ids.forEachIndexed { i, id ->
                val lane = lanes?.get(i) ?: 0
                var ok = true
                held.compute(id) { _, cur ->
                    if (cur != null && (cur.path != path || cur.lane != lane)) {
                        ok = false
                        cur
                    } else {
                        Holds(path, lane, (cur?.n ?: 0) + 1)
                    }
                }
                if (ok) claimed += id else (refused ?: HashSet<String>().also { refused = it }) += id
            }
            return body(refused ?: emptySet())
        } finally {
            for (id in claimed) held.computeIfPresent(id) { _, cur -> if (cur.n == 1) null else Holds(cur.path, cur.lane, cur.n - 1) }
        }
    }
}

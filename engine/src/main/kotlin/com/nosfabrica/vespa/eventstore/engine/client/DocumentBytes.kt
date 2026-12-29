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

import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.currentCoroutineContext

/**
 * HOW LARGE THE DOCUMENTS A READ ASKS FOR ARE, so that a read is sized by bytes and not by rows.
 *
 * The query container holds a whole answer in its heap while it builds it, and exits when that
 * heap is full. No Vespa setting bounds an answer's bytes, and closing the connection does not
 * stop the work, so the only bound is what the client asks for. Rows do not give one: 500 notes
 * are 0.3 MB, 500 follow lists of 1,500 people 58 MB. Measured on a 1.5 GB container: 464 MB of
 * follow lists asked for at once were served, 928 MB killed it in one run of two.
 *
 * Nothing stored says how large an event is, so the size is LEARNED per set of kinds and summary
 * ([VespaQuery.sizeKey]) from the answers themselves. [fit] is how many documents one query may
 * ask for ([ANSWER_BYTES] of them), and [inFlight] bounds what all queries of this client ask
 * for together ([IN_FLIGHT_BYTES]). A key not met before is asked for [PROBE] documents first.
 *
 * AN AVERAGE, NOT A PROOF: a few events of many megabytes hidden among small ones are still read
 * in one answer. The relay's limits on an event's size are what bound that.
 */
internal class DocumentBytes(
    private val answerBytes: Long = ANSWER_BYTES,
    inFlightBytes: Long = IN_FLIGHT_BYTES,
    private val probe: Int = PROBE,
) {
    private class Seen(
        var average: Double,
        var documents: Int,
    )

    private val seen =
        object : LinkedHashMap<Int, Seen>(64, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Int, Seen>) = size > MAX_KEYS
        }

    private val budget = ByteBudget(inFlightBytes)

    /**
     * The most documents of [key] one query may ask for, never past [most]. It grows at most
     * [GROWTH] times what was seen: one small profile says little about the next 2,000 documents.
     */
    fun fit(
        key: Int,
        most: Int,
    ): Int =
        synchronized(seen) {
            val s = seen[key] ?: return minOf(probe, most)
            val bytes = (answerBytes / s.average).coerceIn(1.0, most.toDouble()).toInt()
            minOf(bytes, maxOf(probe.toLong(), s.documents.toLong() * GROWTH).coerceAtMost(most.toLong()).toInt())
        }

    /** Whether enough of [key] was seen that [fit] is its size alone, up to [most]: a reader may then plan ahead. */
    fun settled(
        key: Int,
        most: Int,
    ): Boolean = probe >= most || synchronized(seen) { seen[key]?.let { it.documents.toLong() * GROWTH >= most } == true }

    /**
     * An answer of [documents] for [key] was [bytes] long. Weighted by documents, so one huge
     * event in a small answer moves the average without making every later read of its kind tiny.
     */
    fun learn(
        key: Int,
        documents: Int,
        bytes: Long,
    ) {
        if (documents <= 0) return
        val each = maxOf(1.0, bytes.toDouble() / documents)
        synchronized(seen) {
            val s = seen[key]
            if (s == null) {
                seen[key] = Seen(each, documents)
            } else {
                s.average += (each - s.average) * documents / (documents + PROBE)
                s.documents = minOf(s.documents.toLong() + documents, MAX_DOCUMENTS.toLong()).toInt()
            }
        }
    }

    /**
     * [block], a query for [documents] of [key], once its expected bytes fit under what every
     * other such query in flight expects. A read under a writer lock does not wait: it would hold
     * every writer behind the clients' reads, and the lock already keeps those reads few.
     */
    suspend fun <T> inFlight(
        key: Int,
        documents: Int,
        block: suspend () -> T,
    ): T {
        if (currentCoroutineContext()[WriterLockHeld.Key] != null) return block()
        val each = synchronized(seen) { seen[key]?.average } ?: UNKNOWN_BYTES
        return budget.with((each * documents).toLong(), block)
    }

    companion object {
        /** What one answer is sized to: ~27,000 notes, ~140 follow lists of 1,500 people, five 3 MB events. */
        const val ANSWER_BYTES = 16L * 1024 * 1024

        /** What one client's document queries may expect together. Several processes on one Vespa each have their own. */
        const val IN_FLIGHT_BYTES = 128L * 1024 * 1024

        /** The first ask of a key not met before. */
        const val PROBE = 25

        private const val GROWTH = 8
        private const val MAX_DOCUMENTS = 1_000_000
        private const val MAX_KEYS = 1_024
        private const val UNKNOWN_BYTES = 64.0 * 1024
    }
}

/**
 * A semaphore of [total] bytes, first come first served. A request for more than all of it is
 * admitted alone rather than never.
 */
internal class ByteBudget(
    private val total: Long,
) {
    private class Waiter(
        val bytes: Long,
        val admitted: CompletableDeferred<Unit> = CompletableDeferred(),
    )

    private val waiting = ArrayDeque<Waiter>()
    private var used = 0L

    /** [block] while holding [bytes]. */
    suspend fun <T> with(
        bytes: Long,
        block: suspend () -> T,
    ): T {
        val taken = bytes.coerceIn(0, total)
        val waiter =
            synchronized(waiting) {
                if (waiting.isEmpty() && used + taken <= total) {
                    used += taken
                    null
                } else {
                    Waiter(taken).also(waiting::addLast)
                }
            }
        if (waiter != null) {
            try {
                waiter.admitted.await()
            } catch (e: Throwable) {
                // Cancelled: out of the queue, or, admitted meanwhile, handing back what it was given.
                val queued = synchronized(waiting) { waiting.remove(waiter) }
                release(if (queued) 0 else taken)
                throw e
            }
        }
        try {
            return block()
        } finally {
            release(taken)
        }
    }

    private fun release(bytes: Long) {
        synchronized(waiting) {
            used -= bytes
            while (true) {
                val next = waiting.firstOrNull()?.takeIf { used + it.bytes <= total } ?: break
                waiting.removeFirst()
                used += next.bytes
                next.admitted.complete(Unit)
            }
        }
    }
}

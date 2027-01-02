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

import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.doc.CellRemoval
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationCells
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext

/**
 * A commit's reputation cells, each card address once: the last thing that happened to it, as the
 * commit recorded it. A null value is a retraction.
 */
internal class CommitCells {
    private val lock = Any()
    private var cells = LinkedHashMap<Key, ReputationCells?>()

    data class Key(
        val subject: String,
        val service: ServiceKey,
    )

    fun update(updates: List<ReputationCells>) = synchronized(lock) { updates.forEach { cells[Key(it.subject, it.key)] = it } }

    fun remove(removals: List<CellRemoval>) = synchronized(lock) { removals.forEach { cells[Key(it.subject, it.key)] = null } }

    fun take(): Map<Key, ReputationCells?> = synchronized(lock) { cells.also { cells = LinkedHashMap() } }
}

/**
 * REPUTATION WRITTEN BEHIND THE COMMIT (`VESPA_TRUST_BEHIND`, docs/locking.md "Reputation behind the
 * commit"). A commit stores its cards under the trust gate and hands the cells here; this writes
 * them after the gate is released, so a commit no longer holds it for the cells or for clearing its
 * crash marker.
 *
 * ORDER. Commits are handed over while their gate (or lane) is held, so two about one address arrive
 * in the order they committed. One round runs at a time and takes everything waiting, the later
 * commit's cell winning: a cell is never in flight twice. Whatever reads or writes cells by another
 * route holds the whole gate and calls [settle] first (`NostrSemanticsStore.withWriteLock`), so it
 * sees every commit's cells and none lands on top of what it writes.
 *
 * CRASH SAFETY. Every commit has a marker document to ITSELF, one of [SLOTS], until its cells are
 * acked and its marker cleared. In a shared one, clearing a finished commit's entry for a person
 * could race a newer commit that counted on it. Running out of slots makes commits wait, which also
 * bounds how far ranking can fall behind: [SLOTS] commits.
 */
internal class CellsBehind(
    markers: List<String>,
    private val write: suspend (List<ReputationCells>, List<CellRemoval>) -> Unit,
    /** The round's cells are stored. Called before [settle] returns for them; what it returns clears their markers, later. */
    private val landed: (Commit) -> (suspend () -> Unit),
    /** The round failed: whatever [Commit] covers must be re-derived. Called before [settle] returns for them. */
    private val lost: (Commit, Throwable) -> Unit,
) {
    /** A marker document, held by one commit at a time. */
    class Slot(
        val marker: String,
    ) {
        /** Entries an earlier holder failed to clear: this one's clear takes them too. */
        @Volatile var stale: ProjectionWork = ProjectionWork.NONE
    }

    /** One commit's cells, and the [slot] that insures them; null for a part handed over mid-commit, which [done] answers. */
    class Commit(
        val cells: Map<CommitCells.Key, ReputationCells?>,
        val slot: Slot?,
        val covered: ProjectionWork,
        val persisted: ProjectionWork,
        val done: CompletableDeferred<Unit>? = null,
    )

    private val slots = Channel<Slot>(Channel.UNLIMITED).apply { markers.forEach { trySend(Slot(it)) } }
    private val lock = Any()
    private var waiting = ArrayList<Commit>()
    private var handed = 0L
    private var closed = false
    private val finished = MutableStateFlow(0L)
    private val wake = Channel<Unit>(Channel.CONFLATED)

    /** Commits handed over whose cells are not stored yet. */
    fun depth(): Long = synchronized(lock) { (handed - finished.value).coerceAtLeast(0) }

    suspend fun takeSlot(): Slot = slots.tryReceive().getOrNull() ?: IngestStats.timed(WAIT_STAGE) { slots.receive() }

    fun free(slot: Slot) {
        slots.trySend(slot)
    }

    /** Called with the commit's gate still held: this is what orders two commits of one address. */
    fun hand(commit: Commit) {
        val taken =
            synchronized(lock) {
                if (!closed) {
                    waiting += commit
                    handed++
                }
                !closed
            }
        // Closed: the marker keeps what it covers, for the next open.
        if (taken) wake.trySend(Unit) else commit.done?.completeExceptionally(IllegalStateException(CLOSED))
    }

    /** Returns once every commit handed over before the call is stored, or queued for a re-derive. */
    suspend fun settle() {
        val upTo = synchronized(lock) { handed }
        finished.first { it >= upTo }
    }

    fun start(scope: CoroutineScope) {
        scope.launch {
            try {
                for (signal in wake) round(scope)
            } finally {
                close()
            }
        }
    }

    private suspend fun round(scope: CoroutineScope) {
        val round = synchronized(lock) { waiting.also { waiting = ArrayList() } }
        if (round.isEmpty()) return
        val last = LinkedHashMap<CommitCells.Key, ReputationCells?>()
        round.forEach { last.putAll(it.cells) }
        try {
            // One try and short timeouts, as under the gate: a holder of it may be waiting in [settle].
            withContext(WriterLockHeld) {
                write(last.values.filterNotNull(), last.filterValues { it == null }.keys.map { CellRemoval(it.subject, it.service, influence = true, followers = true) })
            }
        } catch (e: CancellationException) {
            round.forEach { it.done?.completeExceptionally(e) }
            throw e
        } catch (t: Throwable) {
            round.forEach {
                lost(it, t)
                it.slot?.let(::free)
                it.done?.completeExceptionally(t)
            }
            finished.value += round.size
            return
        }
        val clears = round.mapNotNull { c -> c.slot?.let { it to landed(c) } }
        round.forEach { it.done?.complete(Unit) }
        finished.value += round.size
        // Beside the next round: nobody waits for a clear but a commit short of a slot.
        clears.forEach { (slot, clear) ->
            scope.launch(WriterLockHeld) {
                try {
                    clear()
                } finally {
                    free(slot)
                }
            }
        }
    }

    private fun close() {
        val dropped =
            synchronized(lock) {
                closed = true
                waiting.also { waiting = ArrayList() }
            }
        dropped.forEach { it.done?.completeExceptionally(IllegalStateException(CLOSED)) }
        finished.value = Long.MAX_VALUE
        slots.close(IllegalStateException(CLOSED))
    }

    companion object {
        /** Commits that may be unfinished at once. A boot reads one marker per slot. */
        const val SLOTS = 16

        /** A commit's wait for a free slot: ranking is [SLOTS] commits behind. */
        const val WAIT_STAGE = "proj.behind.wait"

        /** The cells, and the marker clears, written here: outside every lock, unlike `proj.write` and `proj.marker`. */
        const val WRITE_STAGE = "proj.behind.write"
        const val MARKER_STAGE = "proj.behind.marker"

        private const val CLOSED = "the store is closed"
    }
}

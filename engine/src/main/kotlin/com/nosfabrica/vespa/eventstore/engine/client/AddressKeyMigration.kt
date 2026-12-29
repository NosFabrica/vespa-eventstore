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

import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.ReputationDoc
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/** The store's [DocumentKeying.Stage], as a document every process on its Vespa reads. Not 64 hex, so no subject's. */
class KeyingMarker(
    private val reputations: ReputationIndex,
    private val index: VespaEventIndex,
    /** Whether a store with nothing in it starts at [DocumentKeying.Stage.ADDRESS]. */
    private val adoptsEmpty: Boolean,
) {
    @Volatile
    private var mayBeEmpty = adoptsEmpty

    /** Null until known: whether a store without a marker holds events at their address all the same. */
    @Volatile
    private var addressed: Boolean? = null

    suspend fun read(): DocumentKeying.Stage? = reputations.get(KEY)?.let { doc -> DocumentKeying.Stage.entries.lastOrNull { ServiceKey(it.key) in doc.influenceScores } }

    suspend fun write(stage: DocumentKeying.Stage) = reputations.put(ReputationDoc(KEY, mapOf(ServiceKey(stage.key) to 1)))

    /**
     * [read], having marked an empty store [DocumentKeying.Stage.ADDRESS] first when this process is about to write to it.
     * Not for a read: whether a store is empty is only known once all of it answers, and a read may be served before that.
     *
     * No marker is not proof of event ids: it may be lost, or the store was run with `VESPA_ADDRESS_KEYED=1` and no longer is.
     * Taken for event ids, every new version would land beside the old one. Such a store is [DocumentKeying.Stage.MOVING] to
     * this process, which is right whatever the mix, until [AddressKeyMigration] settles it.
     */
    suspend fun load(writing: Boolean): DocumentKeying.Stage? {
        read()?.let { return it }
        if (addressed == null) {
            try {
                addressed = index.holdsAddressKeys()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // A read is served as before by a store that cannot answer this yet; a write is not guessed at.
                if (writing) throw e
            }
        }
        if (addressed == true) return DocumentKeying.Stage.MOVING
        if (!mayBeEmpty || !writing) return null
        if (!index.isEmpty()) {
            mayBeEmpty = false
            // Another process may have marked it since, and it is that one's first events that are there.
            return read()
        }
        write(DocumentKeying.Stage.ADDRESS)
        return DocumentKeying.Stage.ADDRESS
    }

    companion object {
        const val KEY = "document-keying"
    }
}

/**
 * Moves a store whose replaceables are stored under their event ids to address keys ([DocumentKeying]), with every process
 * reading and writing it meanwhile. An address then has one document however often it is replaced, and Vespa has no
 * removed version to remember.
 *
 * Each stage is announced by the marker and given [noticeMillis] before anything relies on it. The move itself is
 * [VespaEventIndex.moveToAddresses], repeated until a pass meets nothing, since [DocumentKeying.Stage.ADDRESS] looks for a replaceable
 * at its address only. A run that stops anywhere is run again: the stored stage and the document ids say what is left.
 *
 * ONE at a time, across processes: two would each take the other's removal for a deletion, and undo the copy. So a run
 * holds a claim it renews, and stops when it cannot show the claim is still its own.
 *
 * A process on a version without [DocumentKeying] never sees the marker. It must be stopped first.
 */
class AddressKeyMigration(
    private val index: VespaEventIndex,
    private val keying: DocumentKeying,
    private val marker: KeyingMarker,
    private val reputations: ReputationIndex,
    private val noticeMillis: Long = NOTICE_MILLIS,
    private val settleMillis: Long = SETTLE_MILLIS,
    private val beatMillis: Long = BEAT_MILLIS,
    private val clock: () -> Long = { System.nanoTime() / 1_000_000 },
) {
    private val running = Mutex()

    /** Until address keys are what every process uses. [onProgress] gets the events moved so far, over every pass. */
    suspend fun run(onProgress: ((moved: Long) -> Unit)? = null): Long {
        check(running.tryLock()) { "this store is already being moved to address keys" }
        try {
            if (marker.read() == DocumentKeying.Stage.ADDRESS) return 0
            return claimed { proceed -> move(proceed, onProgress) }
        } finally {
            running.unlock()
        }
    }

    private suspend fun move(
        proceed: () -> Unit,
        onProgress: ((moved: Long) -> Unit)?,
    ): Long {
        val found = marker.read()
        // Another may have finished while this one waited for its claim. Never back from there: what every other process
        // takes to be at its address, one that starts now would write at its event id.
        if (found == DocumentKeying.Stage.ADDRESS) return 0
        if (found != DocumentKeying.Stage.MOVING) {
            marker.write(DocumentKeying.Stage.PREPARING)
            delay(noticeMillis)
            proceed()
            marker.write(DocumentKeying.Stage.MOVING)
        }
        // Found there or just written, it may have been so for no time at all.
        delay(noticeMillis)
        keying.refresh(strict = true)
        proceed()
        // After the notice, which outlasts any copy the dead mover had under way.
        takeBack()
        var total = 0L
        repeat(MAX_PASSES) {
            val before = total
            val (met, moved) = index.moveToAddresses(settleMillis, pending, proceed) { _, moved -> onProgress?.invoke(before + moved) }
            total += moved
            if (met == 0L) {
                proceed()
                marker.write(DocumentKeying.Stage.ADDRESS)
                return total
            }
        }
        error("events are still being stored under their event ids after $MAX_PASSES passes: is a process on an older version writing? Stop it and run this again")
    }

    /** Each page's event ids, in a document of its own while its copies are not known to stand. */
    private val pending =
        object : VespaEventIndex.PendingCopies {
            override suspend fun begin(
                slot: Int,
                ids: List<String>,
            ) = reputations.put(ReputationDoc(pendingKey(slot), ids.associate { ServiceKey(it) to 1 }))

            override suspend fun end(slot: Int) = reputations.remove(pendingKey(slot))
        }

    /** Settles what a mover that died had copied: an event deleted since must not stay as its copy. */
    private suspend fun takeBack() {
        repeat(VespaEventIndex.MOVE_PAGES) { slot ->
            val left = reputations.get(pendingKey(slot)) ?: return@repeat
            index.takeBackCopies(left.influenceScores.keys.map { it.hex })
            pending.end(slot)
        }
    }

    private suspend fun <T> claimed(block: suspend (proceed: () -> Unit) -> T): T {
        val held = reputations.get(CLAIM)
        if (held != null) {
            // Alive if it still beats, whatever its clock says.
            delay(beatMillis * BEATS_TO_LAPSE)
            check(reputations.get(CLAIM).let { it == null || it == held }) { "another process is moving this store to address keys" }
        }
        val token = UUID.randomUUID().toString()
        reputations.put(claim(token, 0))
        val renewed = AtomicLong(clock())
        val lost = AtomicBoolean(false)
        return coroutineScope {
            val beating =
                launch {
                    var beat = 0
                    while (true) {
                        delay(beatMillis)
                        val asked = clock()
                        try {
                            if (reputations.get(CLAIM)?.followerCounts?.containsKey(ServiceKey(token)) != true) {
                                lost.set(true)
                                return@launch
                            }
                            // Past 2^24 a float no longer counts by one; it only has to change.
                            beat = (beat + 1) % (1 shl 20)
                            reputations.put(claim(token, beat))
                            renewed.set(asked)
                        } catch (e: CancellationException) {
                            throw e
                        } catch (_: Exception) {
                            // Not renewed: [proceed] stops the move if that lasts.
                        }
                    }
                }
            try {
                block {
                    check(!lost.get() && clock() - renewed.get() < beatMillis * BEATS_TO_LAPSE / 2) { "this process lost its claim on the move to address keys; run it again" }
                }
            } finally {
                beating.cancel()
                withContext(NonCancellable) {
                    beating.join()
                    runCatching { if (reputations.get(CLAIM)?.followerCounts?.containsKey(ServiceKey(token)) == true) reputations.remove(CLAIM) }
                }
            }
        }
    }

    private fun claim(
        token: String,
        beat: Int,
    ) = ReputationDoc(CLAIM, emptyMap(), mapOf(ServiceKey(token) to beat.toDouble()))

    companion object {
        /** Beside [KeyingMarker.KEY], and gone when nobody is moving anything. */
        const val CLAIM = "document-keying-claim"

        /** One document for each page being copied; left behind only by a mover that died. */
        internal fun pendingKey(slot: Int) = "document-keying-pending-$slot"

        /** [DocumentKeying.LEASE_MILLIS], and the longest a write already begun may take ([VespaEventIndex.FEED_TIMEOUT], twice for its retry). */
        const val NOTICE_MILLIS = 90_000L

        /** How long a copy stands beside the original, so that a search running when it was made ends before the original goes. */
        const val SETTLE_MILLIS = 2_000L

        const val BEAT_MILLIS = 5_000L

        private const val BEATS_TO_LAPSE = 12

        private const val MAX_PASSES = 10
    }
}

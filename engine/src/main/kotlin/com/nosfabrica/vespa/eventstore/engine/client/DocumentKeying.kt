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
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.withContext
import java.security.MessageDigest
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * Which document id a replaceable or addressable event is stored under: its event id, its NIP-01 address, or, while
 * [AddressKeyMigration] moves a store from the first to the second, either.
 *
 * [load] reads the stage the STORE is in, off a marker every process on this Vespa reads, null when it has none; told that
 * a write is coming, it may first mark an empty store. A
 * process may act on what it read for [leaseMillis], so a migration that announces a stage and waits longer than that,
 * plus the longest single operation, knows nobody still acts on the one before. At [Stage.ADDRESS] nothing is read
 * again: no stage follows it.
 */
class DocumentKeying(
    initial: Stage,
    private val leaseMillis: Long = LEASE_MILLIS,
    private val clock: () -> Long = { System.nanoTime() / 1_000_000 },
    private val load: (suspend (writing: Boolean) -> Stage?)? = null,
) {
    enum class Stage(
        /** What the marker's document calls it. */
        val key: String,
    ) {
        /** Every event at its event id, a superseded version found by reading. */
        EVENT_ID("event-id"),

        /** Still written at the event id; read and removed at both. Here so that nobody is only looking there once [MOVING] writes elsewhere. */
        PREPARING("preparing"),

        /** Written at the address; read and removed at both. The stored ones are being moved. */
        MOVING("moving"),

        /** Replaceables at their address and nowhere else, newest-wins decided by the engine's conditional put. */
        ADDRESS("address"),
    }

    private class Read(
        val stage: Stage,
        /** Null until the marker has been read once. */
        val at: Long?,
        val marked: Boolean,
        /** Whether [load] was told of a write yet. */
        val writing: Boolean,
    )

    @Volatile
    private var read = Read(initial, at = null, marked = false, writing = false)

    private val refreshing = Mutex()

    /** Until when, after a marker that could not be read, a search does not ask again. */
    @Volatile
    private var quietUntil = Long.MIN_VALUE

    val stage: Stage get() = read.stage

    /** A stored event may be at its event id, at its address or, for a moment, at both. */
    val dual: Boolean get() = stage.let { it == Stage.PREPARING || it == Stage.MOVING }

    /** Replaceables are written at their address. */
    val writesAddresses: Boolean get() = stage >= Stage.MOVING

    /**
     * Read the marker again if the lease on the last answer is up. [strict], for whatever writes, or decides by document
     * id: a marker that cannot be read fails the call, since the stage may have moved on. A search finds an event under
     * either id, so it goes on with the stage it has: at once while another call is asking, and for [RETRY_MILLIS] after one
     * failed, or every search would wait in turn for a marker that does not answer. [writing] before a put.
     *
     * [load] runs as under a writer lock ([WriterLockHeld]): others wait for it, so a closed gate has to fail it, not park it.
     */
    suspend fun refresh(
        strict: Boolean,
        writing: Boolean = false,
    ) {
        val load = load ?: return
        // [load] may itself ask the index it is loading for.
        if (isCurrent(writing) || currentCoroutineContext()[LoadingKey] != null) return
        if (strict) {
            refreshing.lock()
        } else if (clock() < quietUntil || !refreshing.tryLock()) {
            return
        }
        try {
            if (isCurrent(writing)) return
            // Before the read: the lease runs from when the answer can still have been true.
            val asked = clock()
            val marker =
                try {
                    withContext(Loading + WriterLockHeld) { load(writing) }
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Exception) {
                    quietUntil = clock() + RETRY_MILLIS
                    if (strict) throw e
                    return
                }
            val before = read
            // Never back: a marker gone missing is a lost document, and the events have not moved back with it.
            val stage = if (marker == null || (before.marked && marker < before.stage)) before.stage else marker
            read = Read(stage, asked, before.marked || marker != null, before.writing || writing)
        } finally {
            refreshing.unlock()
        }
    }

    private object Loading : AbstractCoroutineContextElement(LoadingKey)

    private object LoadingKey : CoroutineContext.Key<Loading>

    /** Whether [refresh] would ask nothing. */
    internal fun isCurrent(writing: Boolean): Boolean {
        val r = read
        return (r.marked && r.stage == Stage.ADDRESS) || (r.at != null && clock() - r.at < leaseMillis && (r.writing || !writing))
    }

    companion object {
        const val LEASE_MILLIS = 10_000L

        const val RETRY_MILLIS = 1_000L

        /** The stage [addressKeyed] names, and no marker: a store whose keying nothing coordinates. */
        fun fixed(addressKeyed: Boolean) = DocumentKeying(if (addressKeyed) Stage.ADDRESS else Stage.EVENT_ID)
    }
}

/**
 * Past this many bytes an address is hashed into its document id. Vespa refuses an id over 65,536 bytes, and one is also
 * a url path, percent-encoded, wherever a write or a remove is a request of its own.
 */
private const val MAX_ADDRESS_BYTES = 4_096

/**
 * The document id of [EventDoc.addressOrNull]: the address itself, or `kind:pubkey:#` and the hash of the `d` tag when that
 * is too long to be an id. A `d` tag is whatever its author wrote, and a long one is a valid event.
 */
internal fun EventDoc.addressDocId(): String? {
    val address = addressOrNull() ?: return null
    // Three bytes to a char at most, so the short ones, nearly all, are not measured.
    if (address.length <= MAX_ADDRESS_BYTES / 3 || address.encodeToByteArray().size <= MAX_ADDRESS_BYTES) return address
    return "$kind:$pubkey:#" + MessageDigest.getInstance("SHA-256").digest(dTagOrEmpty().encodeToByteArray()).joinToString("") { "%02x".format(it) }
}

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
package com.nosfabrica.vespa.eventstore.engine

/**
 * One event's text on its way to a vector. [recallable] is whether it may be FOUND by meaning
 * ([PassageIndex.nearest]) or only compared ([PassageIndex.similarities]): see passage.sd.
 */
data class Passage(
    val id: String,
    val pubkey: String,
    val text: String,
    val recallable: Boolean,
    /** NIP-40, or [Long.MAX_VALUE]. */
    val expiresAt: Long = Long.MAX_VALUE,
)

/**
 * WHAT EVENTS ARE ABOUT: the `passage` document type, a vector per event, beside the event corpus
 * and derived from it. The engine embeds both sides, a passage as it is stored and a query as it is
 * asked, so the store never holds a vector and the two can never come from different models.
 *
 * Nothing here is authoritative. An id may have no passage (not embedded yet, or never), a passage
 * may outlive its event for a while, and a caller must be right in both cases.
 */
interface PassageIndex : AutoCloseable {
    /** Embed and store, replacing any passage under the same id. */
    suspend fun putAll(passages: List<Passage>)

    /** An id with no passage is a no-op. */
    suspend fun removeAll(ids: List<String>)

    /** Which of [ids] have a passage. */
    suspend fun existing(ids: List<String>): Set<String>

    /** The cosine of [text] to each of [ids] that has a passage; the others are absent. */
    suspend fun similarities(
        text: String,
        ids: List<String>,
    ): Map<String, Double>

    /** The [count] recallable passages closest to [text], approximately, with their cosines. */
    suspend fun nearest(
        text: String,
        count: Int,
    ): Map<String, Double>

    /** Every stored id, a page at a time, in the engine's order; [onPage] returns whether to continue. */
    suspend fun visitIds(onPage: suspend (List<String>) -> Boolean)
}

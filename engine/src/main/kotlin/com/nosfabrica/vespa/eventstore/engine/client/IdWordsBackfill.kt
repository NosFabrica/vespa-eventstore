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

import com.nosfabrica.vespa.eventstore.engine.metrics.IngestStats
import com.vitorpamplona.quartz.utils.Hex
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.delay
import java.util.concurrent.atomic.AtomicLong

/**
 * Gives every stored document its id words ([com.nosfabrica.vespa.eventstore.engine.query.IdWords]),
 * on a schema carrying both forms ([com.nosfabrica.vespa.eventstore.engine.app.IdForm.BOTH]).
 *
 * Vespa derives a field when its input is WRITTEN, so a document stored before the words were deployed
 * gets them by having its own id assigned to it again: a partial update of attributes, which leaves the
 * document store alone, conditioned on the document still holding that id, so a newer version landing
 * at an address-keyed docid keeps its own (its put derived them already).
 *
 * RESUMABLE BY CONSTRUCTION, with no marker to go stale: each page asks which of its documents have
 * their words and writes the rest, so a second walk over a finished corpus writes nothing. Done is
 * what [missing] says after a walk, not that the walk ended.
 */
internal class IdWordsBackfill(
    /** Every stored document's docid and event id, a page at a time. */
    private val pages: suspend (suspend (List<IdAt>) -> Boolean) -> Unit,
    /** Those of these ids whose documents have their words. */
    private val written: suspend (List<String>) -> Set<String>,
    /** Assigns each document its own id again. */
    private val assign: suspend (List<IdAt>) -> Unit,
    /** How many documents have no words. */
    private val missing: suspend () -> Long,
    /** Up to [FEW] of those documents. */
    private val without: suspend () -> List<IdAt>,
) {
    /** The document at [docId] holds the event [id]. */
    class IdAt(
        val docId: String,
        val id: String,
    )

    /** One walk, or none when nothing is missing. Returns how many documents still have no words. */
    suspend fun run(progress: IdWordsProgress): Long {
        val before = missing()
        progress.left.set(before)
        if (before == 0L) return 0
        if (before > FEW) walk(progress)
        // By document, not by id: an event two clusters hold for a moment has one copy with its words.
        if (missing() in 1..FEW) sweep(progress)
        return missing().also(progress.left::set)
    }

    /** The last few, asked for by what they lack: a walk of the whole store to find them would take hours. */
    private suspend fun sweep(progress: IdWordsProgress) {
        val asked = HashSet<String>()
        while (true) {
            // An id that is not hex never gets words: once nothing new comes back, that is all there is.
            val docs = without().filter { Hex.isHexKey(it.id) && asked.add(it.docId) }
            if (docs.isEmpty()) return
            assignRetrying(docs)
            progress.visited.addAndGet(docs.size.toLong())
            progress.moved.addAndGet(docs.size.toLong())
        }
    }

    private suspend fun walk(progress: IdWordsProgress) {
        pages { page ->
            IngestStats.timed("idwords.page") {
                val known = page.filter { Hex.isHexKey(it.id) }
                val have = if (known.isEmpty()) emptySet() else written(known.map { it.id })
                val rest = known.filterNot { it.id in have }
                if (rest.isNotEmpty()) assignRetrying(rest)
                progress.visited.addAndGet(page.size.toLong())
                progress.moved.addAndGet(rest.size.toLong())
            }
            true
        }
    }

    /** One refused write must not cost the walk, which cannot resume and starts over: hours, on a large store. */
    private suspend fun assignRetrying(docs: List<IdAt>) {
        for (pause in RETRY_PAUSES_MILLIS) {
            try {
                return assign(docs)
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                IngestStats.timed("idwords.retry.wait") { delay(pause) }
            }
        }
        assign(docs)
    }

    companion object {
        /** How many documents without words are asked for directly instead of walked to: one answer's worth. */
        const val FEW = 500

        private val RETRY_PAUSES_MILLIS = longArrayOf(1_000, 5_000, 30_000)
    }
}

/** Where the move of the stored ids to their words stands ([VespaEventIndex.backfillIdWords]). Counters only, read at any time. */
class IdWordsProgress {
    /** Documents looked at. */
    val visited = AtomicLong()

    /** Documents given their words. */
    val moved = AtomicLong()

    /** Documents without them, when last counted: before the walk and after it. -1 until then. */
    val left = AtomicLong(-1)

    /** One status line, blank until the move has started. */
    fun line(): String =
        when (val n = left.get()) {
            -1L -> ""
            0L -> "id words: every document has them; the longs schema can be deployed"
            else -> "id words: ${moved.get()} written, ${visited.get()} documents looked at, $n without when last counted"
        }
}

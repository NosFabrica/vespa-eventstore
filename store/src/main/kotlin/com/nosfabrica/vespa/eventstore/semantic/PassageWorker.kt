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
package com.nosfabrica.vespa.eventstore.semantic

import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.Passage
import com.nosfabrica.vespa.eventstore.engine.PassageIndex
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.metrics.Activity
import com.nosfabrica.vespa.eventstore.engine.metrics.withActivity
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.mapping.DEFAULT_MIN_RANK
import com.nosfabrica.vespa.eventstore.mapping.toDoc
import com.nosfabrica.vespa.eventstore.mapping.toEvent
import com.nosfabrica.vespa.eventstore.runtime.BackgroundFailures
import com.vitorpamplona.quartz.nip01Core.core.HexKey
import com.vitorpamplona.quartz.nip10Notes.TextNoteEvent
import com.vitorpamplona.quartz.nip23LongContent.LongFormContentEvent
import com.vitorpamplona.quartz.nip54Wiki.WikiArticleEvent
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import java.util.concurrent.atomic.AtomicInteger

/**
 * KEEPS THE PASSAGES IN STEP WITH THE EVENTS, always behind a write and never inside one: embedding
 * is ~16 ms of CPU an article, and a commit holds a lock.
 *
 * TWO PATHS. [stored] and [removed] queue what a write just did ([PassageProjection] calls them), and
 * a full queue DROPS, so a bulk import is never slowed. [reconcile] then makes the rest true: it
 * removes passages whose event is gone and embeds articles and wiki pages that lack one. It is also the
 * backfill of a store that existed before the model was turned on, the pickup of an author who became
 * trusted since, and the repair after a crash.
 *
 * NOTES ARE NOT BACKFILLED: hundreds of millions of them, for a vector that only reorders. A note
 * gets one when it arrives.
 *
 * ONLY TRUSTED AUTHORS, by any service: 89% of articles come from authors the gate would drop from
 * every page, and embedding them would also fill the nearest neighbours with them.
 */
internal class PassageWorker(
    private val events: EventIndex,
    private val passages: PassageIndex,
    private val reputations: ReputationIndex,
) {
    private class Change(
        val stored: Passage?,
        val removed: List<String>,
    )

    private val queue = Channel<Change>(QUEUE)
    private val depth = AtomicInteger()
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    /** Changes waiting; the `semantic.queued` gauge. */
    fun queued(): Int = depth.get()

    fun start() {
        scope.launch {
            while (isActive) attempt(BackgroundFailures.SEMANTIC_WORKER) { drain(queue.receive()) }
        }
        scope.launch {
            while (isActive) {
                delay(if (attempt(BackgroundFailures.SEMANTIC_RECONCILE) { reconcile() }) RECONCILE_MILLIS else RETRY_MILLIS)
            }
        }
    }

    fun stored(docs: List<EventDoc>) = docs.forEach { doc -> passageOf(doc)?.let { offer(Change(it, emptyList())) } }

    fun removed(ids: List<String>) {
        if (ids.isNotEmpty()) offer(Change(null, ids))
    }

    private fun offer(change: Change) {
        // Counted first: the consumer may take it before this returns.
        depth.incrementAndGet()
        if (!queue.trySend(change).isSuccess) depth.decrementAndGet()
    }

    /** [first] and whatever else is waiting, the LAST change to an id winning. A failed batch is [reconcile]'s. */
    private suspend fun drain(first: Change) {
        val byId = LinkedHashMap<String, Passage?>()
        var change: Change? = first
        while (change != null) {
            depth.decrementAndGet()
            change.stored?.let { byId[it.id] = it }
            change.removed.forEach { byId[it] = null }
            change = if (byId.size < BATCH) queue.tryReceive().getOrNull() else null
        }
        val gone = byId.filterValues { it == null }.keys.toList()
        // Most removed events never had one, and a lookup is far cheaper than a remove each.
        if (gone.isNotEmpty()) passages.removeAll(passages.existing(gone).toList())
        embed(byId.values.filterNotNull(), HashMap())
    }

    /** Everything queued right now, handled: what a test waits on instead of a clock. */
    internal suspend fun drainNow() {
        while (true) drain(queue.tryReceive().getOrNull() ?: return)
    }

    private suspend fun embed(
        batch: List<Passage>,
        trusted: HashMap<HexKey, Boolean>,
    ) {
        val wanted = batch.filter { p -> trusted.getOrPut(p.pubkey) { isTrusted(p.pubkey) } }
        if (wanted.isEmpty()) return
        passages.putAll(wanted)
        // Deleted while it was being embedded: its removal may already have been handled, and a
        // deleted event must not live on as a vector.
        val ids = wanted.map { it.id }
        val alive = events.existingIds(ids)
        val dead = ids.filterNot(alive::contains)
        if (dead.isNotEmpty()) passages.removeAll(dead)
    }

    private suspend fun isTrusted(pubkey: HexKey): Boolean =
        reputations
            .get(pubkey)
            ?.influenceScores
            ?.values
            ?.any { it >= DEFAULT_MIN_RANK } == true

    /** See the class KDoc. Idempotent, and safe beside a live writer or another process doing the same. */
    suspend fun reconcile() {
        passages.visitIds { ids ->
            ids.chunked(PAGE).forEach { chunk ->
                val dead = chunk - events.existingIds(chunk)
                if (dead.isNotEmpty()) passages.removeAll(dead)
            }
            true
        }
        // By author, because most articles are by authors nobody trusts and the walk of ids does
        // not say whose an id is: asking for the trusted ones' alone reads a ninth of them.
        val pages = EventQuery(kinds = PAGE_KINDS.toList(), ranking = EventYql.RANK_UNRANKED)
        val authors = events.scanAuthors(pages).filter { isTrusted(it) }
        val trusted = authors.associateWithTo(HashMap()) { true }
        authors.chunked(AUTHORS).forEach { some ->
            events.visitIds(pages.copy(authors = some)) { refs ->
                refs.map { it.id }.chunked(PAGE).forEach { ids ->
                    val missing = ids - passages.existing(ids)
                    if (missing.isNotEmpty()) {
                        // Through the event and back: a search answers without the columns the text is in.
                        val docs = events.search(EventQuery(ids = missing, ranking = EventYql.RANK_UNRANKED)).map { it.toEvent().toDoc() }
                        embed(docs.mapNotNull(::passageOf), trusted)
                    }
                }
                true
            }
        }
    }

    private suspend fun attempt(
        task: String,
        body: suspend () -> Unit,
    ): Boolean =
        try {
            withActivity(Activity.Embed) { body() }
            BackgroundFailures.succeeded(task)
            true
        } catch (e: CancellationException) {
            throw e
        } catch (t: Throwable) {
            BackgroundFailures.record(task, t)
            false
        }

    /** Stops both paths; what was queued is the next open's [reconcile]. */
    fun close() = scope.cancel()

    companion object {
        /** Kinds that may be found by meaning: event.sd's reference_kind(). */
        val PAGE_KINDS = setOf(LongFormContentEvent.KIND, WikiArticleEvent.KIND)

        /** A shorter note says too little for a vector to add to its words. */
        const val MIN_NOTE_CHARS = 200

        /** The model reads 256 tokens; four characters a token leaves it room in every alphabet. */
        const val MAX_CHARS = 1_500

        /** ~10 MB of text at most. */
        private const val QUEUE = 4_096
        private const val BATCH = 64
        private const val PAGE = 400
        private const val AUTHORS = 50
        private const val RECONCILE_MILLIS = 6 * 60 * 60 * 1000L
        private const val RETRY_MILLIS = 60_000L

        /** What of [doc] is embedded, or null when it gets no vector. */
        fun passageOf(doc: EventDoc): Passage? {
            val page = doc.kind in PAGE_KINDS
            if (!page && (doc.kind != TextNoteEvent.KIND || doc.content.length < MIN_NOTE_CHARS)) return null
            val text = with(doc.search) { listOfNotNull(primary, secondary, text) }.joinToString("\n").trim().take(MAX_CHARS)
            if (text.isEmpty()) return null
            return Passage(doc.id, doc.pubkey, text, recallable = page, expiresAt = doc.expiresAt() ?: Long.MAX_VALUE)
        }
    }
}

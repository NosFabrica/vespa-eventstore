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
package com.nosfabrica.vespa.eventstore.benchmark.harness

import com.nosfabrica.vespa.eventstore.engine.DocRef
import com.nosfabrica.vespa.eventstore.engine.DocsPage
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.LinkScore
import com.nosfabrica.vespa.eventstore.engine.LinkTarget
import com.nosfabrica.vespa.eventstore.engine.LinkWeights
import com.nosfabrica.vespa.eventstore.engine.Ranked
import com.nosfabrica.vespa.eventstore.engine.VersionCensus
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip01Core.store.RawEvent
import java.util.concurrent.atomic.AtomicLong

/**
 * An [EventIndex] decorator that counts every call the store makes to the engine.
 *
 * Against a real Vespa each of these is a network round-trip; against SQLite each
 * is a prepared-statement execution. Either way the COUNT is engine-independent —
 * it is a property of [NostrSemanticsStore]'s own logic — so it is the cleanest way
 * to see the store layer's I/O amplification (the code comments claim "3-5 index
 * round-trips per event"; this measures the real figure per corpus) and to prove
 * the bulk path collapses that fan-out. That makes it the right lens for
 * optimizing THIS framework, independent of which engine sits underneath.
 */
class CountingEventIndex(
    private val inner: EventIndex,
) : EventIndex {
    val gets = AtomicLong()
    val puts = AtomicLong() // documents written (putAll counts each doc)
    val putCalls = AtomicLong() // put/putAll invocations (round-trips, not docs)
    val removes = AtomicLong()
    val removeCalls = AtomicLong()
    val searches = AtomicLong()
    val counts = AtomicLong()

    /** All engine reads (get + search + count): the recall round-trips. */
    fun reads(): Long = gets.get() + searches.get() + counts.get()

    /** All engine writes (put + remove round-trips): the mutation round-trips. */
    fun writeCalls(): Long = putCalls.get() + removeCalls.get()

    fun total(): Long = reads() + writeCalls()

    fun reset() {
        listOf(gets, puts, putCalls, removes, removeCalls, searches, counts).forEach { it.set(0) }
    }

    // FORWARDED, all eight of them. This class exists to measure the STORE's
    // I/O amplification against the real client, and a port member it does not
    // override is answered by `EventIndex`'s default — which is a different
    // implementation with different round trips. `putIfNewer` is the sharp one:
    // its default decomposes into `search` + `put`/`removeDocs` through THIS
    // object, so every replaceable was counted as the default's three calls
    // rather than the client's one conditional put, and the number this harness
    // reports for a draft-churn corpus was measuring the port, not the engine.
    override suspend fun putIfNewer(doc: EventDoc): Boolean = inner.putIfNewer(doc)

    override suspend fun putAllIfNewer(docs: List<EventDoc>): Set<String> = inner.putAllIfNewer(docs)

    // The same trap: the default is `existingIds` + `putAll` through THIS object,
    // two calls where the client makes one round of test-and-set puts.
    override suspend fun putAllIfStored(docs: List<EventDoc>): Set<String> {
        putCalls.incrementAndGet()
        puts.addAndGet(docs.size.toLong())
        return inner.putAllIfStored(docs)
    }

    override suspend fun removeDocs(docs: List<EventDoc>) = inner.removeDocs(docs)

    override suspend fun existingIds(ids: List<String>): Set<String> = inner.existingIds(ids)

    override suspend fun rawSearch(query: EventQuery): List<RawEvent> = inner.rawSearch(query)

    override suspend fun rawStream(
        queries: List<EventQuery>,
        onEach: (RawEvent) -> Unit,
    ): Boolean = inner.rawStream(queries, onEach)

    override suspend fun searchIds(query: EventQuery): List<DocRef> {
        searches.incrementAndGet()
        return inner.searchIds(query)
    }

    override suspend fun scanAuthors(query: EventQuery): Set<String> = inner.scanAuthors(query)

    override suspend fun newestVersions(
        kind: Int,
        authors: List<String>,
    ): Map<String, DocRef> {
        searches.incrementAndGet()
        return inner.newestVersions(kind, authors)
    }

    override suspend fun versionCensus(
        kind: Int,
        authors: List<String>,
    ): Map<String, VersionCensus> {
        searches.incrementAndGet()
        return inner.versionCensus(kind, authors)
    }

    override suspend fun visitDocsPage(
        query: EventQuery,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage = inner.visitDocsPage(query, resumeFrom, maxDocs)

    override suspend fun distinctTagIndexValues(
        query: EventQuery,
        tagName: String,
    ): Set<String>? = inner.distinctTagIndexValues(query, tagName)

    override suspend fun get(id: String): EventDoc? {
        gets.incrementAndGet()
        return inner.get(id)
    }

    /** One get per id, as the engine sends them (bounded-concurrent document GETs). */
    override suspend fun stubs(ids: List<String>): List<EventDoc> {
        gets.addAndGet(ids.distinct().size.toLong())
        return inner.stubs(ids)
    }

    override suspend fun put(doc: EventDoc) {
        putCalls.incrementAndGet()
        puts.incrementAndGet()
        inner.put(doc)
    }

    override suspend fun putAll(docs: List<EventDoc>) {
        putCalls.incrementAndGet()
        puts.addAndGet(docs.size.toLong())
        inner.putAll(docs)
    }

    override suspend fun remove(id: String) {
        removeCalls.incrementAndGet()
        removes.incrementAndGet()
        inner.remove(id)
    }

    override suspend fun removeAll(ids: List<String>) {
        removeCalls.incrementAndGet()
        removes.addAndGet(ids.size.toLong())
        inner.removeAll(ids)
    }

    override suspend fun search(query: EventQuery): List<EventDoc> {
        searches.incrementAndGet()
        return inner.search(query)
    }

    // Counted as the search it is, and DELEGATED: riding the default would
    // route through search() above — same count, but null scores, so a
    // benchmark of a multi-filter REQ would measure the recency merge instead
    // of the relevance one the relay actually runs.
    override suspend fun searchRanked(query: EventQuery): List<Ranked<EventDoc>> {
        searches.incrementAndGet()
        return inner.searchRanked(query)
    }

    override suspend fun rawSearchRanked(query: EventQuery): List<Ranked<RawEvent>> {
        searches.incrementAndGet()
        return inner.rawSearchRanked(query)
    }

    override suspend fun count(query: EventQuery): Int {
        counts.incrementAndGet()
        return inner.count(query)
    }

    override suspend fun visitIds(
        query: EventQuery,
        withDTag: Boolean,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) {
        searches.incrementAndGet()
        inner.visitIds(query, withDTag, onPage)
    }

    override suspend fun visitHeaders(
        query: EventQuery,
        onPage: suspend (List<EventDoc>) -> Unit,
    ) {
        searches.incrementAndGet()
        inner.visitHeaders(query, onPage)
    }

    override suspend fun visitTags(
        query: EventQuery,
        onPage: suspend (List<List<List<String>>>) -> Boolean,
    ) {
        searches.incrementAndGet()
        inner.visitTags(query, onPage)
    }

    // Delegate (not ride the default) so the decorator matches the interface contract.
    override suspend fun countByAuthor(query: EventQuery): Map<String, Int> {
        searches.incrementAndGet()
        return inner.countByAuthor(query)
    }

    override suspend fun scoreLinks(
        targets: List<LinkTarget>,
        linkers: EventQuery,
        weights: LinkWeights,
    ): Map<String, LinkScore> {
        searches.incrementAndGet()
        return inner.scoreLinks(targets, linkers, weights)
    }

    override fun close() = inner.close()
}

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
import com.vitorpamplona.quartz.nip10Notes.TextNoteEvent

/**
 * Tells the [PassageWorker] what was written, as an [EventIndex] DECORATOR for the trust projection's
 * reason: supersession, kind 5, vanish and erase all come through here, so each takes its vector with
 * it and has no code for that. NIP-40 expiry does not (Vespa's own garbage collection deletes the
 * event), which is why `passage` carries the same expiry rule itself.
 *
 * It sits INSIDE `TrustProjection`, which the store recognises by type and must stay outermost. Every
 * member forwards, defaults included (PortDecoratorsTest); a change is announced only once the
 * engine has acknowledged it, and announcing never waits and never fails.
 */
internal class PassageProjection(
    private val inner: EventIndex,
    private val worker: PassageWorker,
) : EventIndex {
    override val supersedesViaPut: Boolean get() = inner.supersedesViaPut

    override suspend fun get(id: String): EventDoc? = inner.get(id)

    override suspend fun search(query: EventQuery): List<EventDoc> = inner.search(query)

    override suspend fun existingIds(ids: List<String>): Set<String> = inner.existingIds(ids)

    override suspend fun stubs(ids: List<String>): List<EventDoc> = inner.stubs(ids)

    override suspend fun rawSearch(query: EventQuery): List<RawEvent> = inner.rawSearch(query)

    override suspend fun rawStream(
        queries: List<EventQuery>,
        onEach: (RawEvent) -> Unit,
    ): Boolean = inner.rawStream(queries, onEach)

    override suspend fun searchRanked(query: EventQuery): List<Ranked<EventDoc>> = inner.searchRanked(query)

    override suspend fun rawSearchRanked(query: EventQuery): List<Ranked<RawEvent>> = inner.rawSearchRanked(query)

    override suspend fun visitIds(
        query: EventQuery,
        withDTag: Boolean,
        onPage: suspend (List<DocRef>) -> Boolean,
    ) = inner.visitIds(query, withDTag, onPage)

    override suspend fun distinctTagIndexValues(
        query: EventQuery,
        tagName: String,
    ): Set<String>? = inner.distinctTagIndexValues(query, tagName)

    override suspend fun visitTags(
        query: EventQuery,
        onPage: suspend (List<List<List<String>>>) -> Boolean,
    ) = inner.visitTags(query, onPage)

    override suspend fun visitDocsPage(
        query: EventQuery,
        resumeFrom: String?,
        maxDocs: Int,
    ): DocsPage = inner.visitDocsPage(query, resumeFrom, maxDocs)

    override suspend fun count(query: EventQuery): Int = inner.count(query)

    override suspend fun countByAuthor(query: EventQuery): Map<String, Int> = inner.countByAuthor(query)

    override suspend fun scoreLinks(
        targets: List<LinkTarget>,
        linkers: EventQuery,
        weights: LinkWeights,
    ): Map<String, LinkScore> = inner.scoreLinks(targets, linkers, weights)

    override suspend fun scanAuthors(query: EventQuery): Set<String> = inner.scanAuthors(query)

    override suspend fun newestVersions(
        kind: Int,
        authors: List<String>,
    ): Map<String, DocRef> = inner.newestVersions(kind, authors)

    override suspend fun versionCensus(
        kind: Int,
        authors: List<String>,
    ): Map<String, VersionCensus> = inner.versionCensus(kind, authors)

    override suspend fun put(doc: EventDoc) {
        inner.put(doc)
        worker.stored(listOf(doc))
    }

    override suspend fun putAll(docs: List<EventDoc>) {
        inner.putAll(docs)
        worker.stored(docs)
    }

    /** The version it replaced is left to [PassageWorker.reconcile]: its id is not known here. */
    override suspend fun putIfNewer(doc: EventDoc): Boolean = inner.putIfNewer(doc).also { if (it) worker.stored(listOf(doc)) }

    override suspend fun putAllIfStored(docs: List<EventDoc>): Set<String> = inner.putAllIfStored(docs).also { ids -> worker.stored(docs.filter { it.id in ids }) }

    override suspend fun remove(id: String) {
        inner.remove(id)
        worker.removed(listOf(id))
    }

    override suspend fun removeAll(ids: List<String>) {
        inner.removeAll(ids)
        worker.removed(ids)
    }

    override suspend fun removeDocs(docs: List<EventDoc>) {
        inner.removeDocs(docs)
        worker.removed(docs.filter { it.kind == TextNoteEvent.KIND || it.kind in PassageWorker.PAGE_KINDS }.map { it.id })
    }

    /** The worker first: it reads [inner]. */
    override fun close() {
        worker.close()
        inner.close()
    }
}

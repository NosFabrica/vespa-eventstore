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
package com.nosfabrica.vespa.eventstore.benchmark

import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.awaitCount
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.containerPid
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.onSmallVespa
import com.nosfabrica.vespa.eventstore.benchmark.SmallVespa.sha256
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.coroutineScope
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

/**
 * WHAT A CLIENT MAY ASK FOR NEVER FILLS THE QUERY CONTAINER, on a real Vespa of two content nodes.
 *
 * Nothing in Vespa bounds an answer's bytes, and the container exits when its heap is full, so
 * three ordinary requests killed it: a few readers of a page of follow lists, one grouping of the
 * tags of some long relay lists, and one batch of large notes. Each test fails without the client
 * cutting what it asks by bytes (`DocumentBytes`, `EventYql.buildDistinctTagValues`,
 * `VespaBatchFeed`), and holds the whole answer to what was stored.
 *
 * Tagged `integration`; skips without Docker.
 */
@Tag("integration")
class LargeAnswersIT {
    @Test
    fun `many readers of follow lists fit a small query container`() {
        onSmallVespa { vespa, queryUrl, _ ->
            VespaEventIndex(queryUrl).use { index ->
                val lists = (0 until LISTS).map { n -> event("follows $n", 3, List(FOLLOWS) { listOf("p", sha256("$n $it")) }) }
                lists.chunked(20).forEach { index.putAll(it) }
                awaitCount(index, EventQuery(kinds = listOf(3)), LISTS)
                val serving = containerPid(vespa)
                val pages = coroutineScope { List(READERS) { async(Dispatchers.IO) { read(index) } }.awaitAll() }
                assertEquals(setOf(lists.associate { it.id to FOLLOWS }), pages.toSet(), "every reader got every list, whole")
                assertEquals(serving, containerPid(vespa), "the query container was never restarted")
            }
        }
    }

    @Test
    fun `the relays of lists with many other tags fit a small query container`() {
        onSmallVespa { vespa, queryUrl, _ ->
            VespaEventIndex(queryUrl).use { index ->
                for (n in 0 until RELAY_LISTS) index.putAll(listOf(event("relays $n", 10002, List(10) { listOf("r", "wss://r${n * 10 + it}.test/") } + List(OTHER_TAGS) { listOf("x", sha256("$n $it")) })))
                awaitCount(index, EventQuery(kinds = listOf(10002)), RELAY_LISTS)
                val serving = containerPid(vespa)
                val relays = index.distinctTagIndexValues(EventQuery(kinds = listOf(10002)), "r")
                assertEquals(List(RELAY_LISTS * 10) { "wss://r$it.test/" }.toSet(), relays)
                assertEquals(serving, containerPid(vespa), "the query container was never restarted")
            }
        }
    }

    /** At the heap shipped: indexing a single 9 MB note fills a container of a third of it. */
    @Test
    fun `a batch of large notes fits the shipped query container`() {
        onSmallVespa(heap = "1536m") { vespa, queryUrl, _ ->
            VespaEventIndex(queryUrl).use { index ->
                val serving = containerPid(vespa)
                index.putAll((0 until NOTES).map { n -> event("note $n", 1, emptyList(), content = words(n)) })
                assertEquals(serving, containerPid(vespa), "the query container was never restarted")
                awaitCount(index, EventQuery(kinds = listOf(1)), NOTES)
            }
        }
    }

    /** One reader's page as a relay serves it, each list's length kept and the list let go: this JVM has 512 MB as well. */
    private suspend fun read(index: VespaEventIndex): Map<String, Int> {
        val page = HashMap<String, Int>()
        index.rawStream(listOf(EventQuery(kinds = listOf(3), limit = LISTS))) { page[it.id] = it.jsonTags.split("[\"p\"").size - 1 }
        return page
    }

    private fun event(
        name: String,
        kind: Int,
        tags: List<List<String>>,
        content: String = "",
    ): EventDoc {
        val author = sha256("author of $name")
        return EventDoc(id = sha256(name), pubkey = author, createdAt = 1_700_000_000L, kind = kind, tags = tags, content = content, sig = "e".repeat(128), owner = author, search = SearchFields(text = content.takeIf { it.isNotEmpty() }))
    }

    /** ~[NOTE_BYTES] of text a tokenizer has work with, no two notes alike. */
    private fun words(n: Int): String = buildString(NOTE_BYTES) { while (length < NOTE_BYTES) append(sha256("$n $length").chunked(8).joinToString(" ", postfix = " ")) }

    private companion object {
        const val LISTS = 300
        const val FOLLOWS = 1_500
        const val READERS = 8

        const val RELAY_LISTS = 40
        const val OTHER_TAGS = 20_000

        const val NOTES = 10
        const val NOTE_BYTES = 9_000_000
    }
}

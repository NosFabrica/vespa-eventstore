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
package com.nosfabrica.vespa.eventstore.engine.memory

import com.nosfabrica.vespa.eventstore.engine.Passage
import com.nosfabrica.vespa.eventstore.engine.PassageIndex
import java.util.concurrent.ConcurrentHashMap

/**
 * The in-memory reference [PassageIndex]. There is no model here, so what "similar" means is the
 * caller's [similarity] (query text, passage text); a test scripts it.
 */
class InMemoryPassageIndex(
    private val similarity: (String, String) -> Double,
) : PassageIndex {
    val passages = ConcurrentHashMap<String, Passage>()

    override suspend fun putAll(passages: List<Passage>) = passages.forEach { this.passages[it.id] = it }

    override suspend fun removeAll(ids: List<String>) = ids.forEach { passages.remove(it) }

    override suspend fun existing(ids: List<String>): Set<String> = ids.filterTo(HashSet()) { passages.containsKey(it) }

    override suspend fun similarities(
        text: String,
        ids: List<String>,
    ): Map<String, Double> = ids.mapNotNull { id -> passages[id]?.let { id to similarity(text, it.text) } }.toMap()

    override suspend fun nearest(
        text: String,
        count: Int,
    ): Map<String, Double> =
        passages.values
            .filter { it.recallable }
            .map { it.id to similarity(text, it.text) }
            .sortedByDescending { it.second }
            .take(count)
            .toMap()

    override suspend fun visitIds(onPage: suspend (List<String>) -> Boolean) {
        onPage(passages.keys.toList())
    }

    override fun close() {}
}

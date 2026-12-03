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

import com.nosfabrica.vespa.eventstore.engine.query.VespaQuery
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext
import kotlin.time.Duration

/**
 * HOW LONG THE ENGINE MAY WORK ON ONE QUERY, for every `/search/` request made under it: sent as the
 * query's own `timeout`, which wins over the query profile's ~11.5-day default. Soft timeout stays off
 * in the profile, so a query past it fails loudly on the engine's side instead of answering with part
 * of its matches, and the engine stops working on it there, where a caller that only stops waiting
 * leaves it running to the end.
 *
 * ```kotlin
 * withContext(EngineDeadline(20.seconds)) { store.query(filters) }
 * ```
 *
 * Per engine request, not per read: a read that pages (a walk, a streamed recall) gives each request the
 * whole of it. A query that sets `timeout` itself keeps its own. Without one, nothing changes.
 */
class EngineDeadline(
    val timeout: Duration,
) : AbstractCoroutineContextElement(EngineDeadline) {
    init {
        require(timeout.isPositive()) { "an engine deadline is positive, not $timeout" }
    }

    /** The query parameter Vespa reads it from, in whole milliseconds and never under one. */
    val param: String get() = "${timeout.inWholeMilliseconds.coerceAtLeast(1)}ms"

    companion object Key : CoroutineContext.Key<EngineDeadline> {
        /** The request parameter it is sent as. */
        const val PARAM = "timeout"
    }
}

/** This query carrying [deadline] as its `timeout`, unless it set one itself or there is none. */
internal fun VespaQuery.withDeadline(deadline: EngineDeadline?): VespaQuery = if (deadline == null || EngineDeadline.PARAM in params) this else copy(params = params + (EngineDeadline.PARAM to deadline.param))

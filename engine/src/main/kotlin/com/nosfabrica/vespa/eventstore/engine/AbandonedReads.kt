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

import kotlinx.coroutines.Job
import java.util.concurrent.atomic.AtomicInteger
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.CoroutineContext

/**
 * WHAT THE ENGINE STILL OWES A CALLER THAT LEFT. Vespa finishes a search whose caller has gone, and resetting its
 * HTTP/2 stream makes it work through every reset on the connection before it reads the next request there. Under
 * this element a cancelled read returns at once, as ever, but its request is left to be answered and dropped (reset
 * only after ten seconds), and [whenSettled] says when the engine is done, so a caller that rations the engine can
 * hold its place until then.
 *
 * ```kotlin
 * val abandoned = AbandonedReads()
 * try { withContext(abandoned) { store.rawQuery(filters, onEach) } } finally { abandoned.whenSettled { permit.release() } }
 * ```
 */
class AbandonedReads : AbstractCoroutineContextElement(AbandonedReads) {
    private val lock = Any()
    private val owed = ArrayList<Job>(0)

    /** For the store: [answer] ends when a request left behind does. */
    fun add(answer: Job) {
        synchronized(lock) { owed.add(answer) }
    }

    /** Runs [action] once every request left behind so far has ended: at once, on this thread, when there is none. */
    fun whenSettled(action: () -> Unit) {
        val waited = synchronized(lock) { owed.toList() }
        val left = AtomicInteger(waited.size + 1)
        val done = { if (left.decrementAndGet() == 0) action() }
        waited.forEach { job ->
            val _ = job.invokeOnCompletion { done() }
        }
        done()
    }

    companion object Key : CoroutineContext.Key<AbandonedReads>
}

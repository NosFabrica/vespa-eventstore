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
package com.nosfabrica.vespa.eventstore

import com.nosfabrica.vespa.eventstore.engine.MockVespaEngine
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.relay.filters.Filter
import com.vitorpamplona.quartz.nip01Core.store.IEventStore
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import java.io.IOException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

/**
 * A request an overloaded engine loses is never answered, on a connection whose PINGs still are.
 * Whoever waits for it must hear an IOException, a writer must let the lock go, and a write must
 * not be sent again. Before the bound each `withTimeout` here ran out instead.
 */
class LostRequestTest {
    private val mock = MockVespaEngine()
    private val index = VespaEventIndex(mock.url, answerWait = Duration.ofSeconds(1), lockedAnswerWait = Duration.ofMillis(500))
    private val store = NostrSemanticsStore(index)
    private val alice = "a1".repeat(32)
    private val bob = "b2".repeat(32)
    private var seq = 0

    /** Closed for the whole test: a request that waits on it is lost. */
    private val never = CountDownLatch(1)

    @AfterTest
    fun tearDown() {
        never.countDown()
        mock.stop()
        index.close()
    }

    private fun note(author: String): Event = Event((++seq).toString(16).padStart(64, '0'), author, 1_700_000_000L + seq, 1, emptyArray(), "note $seq", "")

    /** Lose the first [count] requests [which] picks, and count all it picks. */
    private fun lose(
        count: Int,
        which: (method: String, path: String) -> Boolean,
    ): AtomicInteger {
        val asked = AtomicInteger()
        mock.answerWhere = { method, path, _ ->
            if (which(method, path) && asked.incrementAndGet() <= count) never.await()
            null
        }
        return asked
    }

    @Test
    fun `a lookup lost under the writer lock fails its writer and lets the next one in`() =
        runBlocking<Unit> {
            assertEquals(IEventStore.InsertOutcome.Accepted, store.batchInsert(listOf(note(alice))).single())
            val asked = lose(1) { method, path -> method == "GET" && path.startsWith("/document/v1/") }

            val a = async(Dispatchers.IO) { runCatching { store.insert(note(alice)) } }
            withTimeout(10_000) { while (asked.get() < 1) delay(5) }
            val b = async(Dispatchers.IO) { store.batchInsert(listOf(note(bob), note(bob))) }

            assertTrue(withTimeout(10_000) { b.await() }.all { it == IEventStore.InsertOutcome.Accepted }, "the second writer got the lock")
            val failure = withTimeout(10_000) { a.await() }.exceptionOrNull()
            assertTrue(failure is IOException, "the first writer hears a transport failure, got $failure")
        }

    @Test
    fun `a lost read is asked again once and answered`() =
        runBlocking<Unit> {
            val stored = note(alice)
            store.insert(stored)
            val asked = lose(1) { _, path -> path == "/search/" }

            val found = withTimeout(10_000) { store.query<Event>(Filter(authors = listOf(alice))) }

            assertEquals(listOf(stored.id), found.map { it.id })
            assertEquals(2, asked.get(), "the lost ask and one more")
        }

    @Test
    fun `a read lost both times fails`() =
        runBlocking<Unit> {
            val asked = lose(Int.MAX_VALUE) { _, path -> path == "/search/" }

            val failure = withTimeout(10_000) { runCatching { store.query<Event>(Filter(authors = listOf(alice))) }.exceptionOrNull() }

            assertTrue(failure is IOException, "a transport failure, got $failure")
            assertEquals(2, asked.get(), "asked again once, not once per retry")
        }

    @Test
    fun `a lost batch of writes fails and is not sent again by any path`() =
        runBlocking<Unit> {
            index.putAll(docs())
            // The batch handler's POST or the per-document put it could fall back to.
            val writes = lose(Int.MAX_VALUE) { method, path -> method == "POST" && path != "/search/" }

            // Straight to the index, so outside any writer lock.
            val failure = withTimeout(10_000) { runCatching { index.putAll(docs()) }.exceptionOrNull() }

            assertTrue(failure is IOException, "a transport failure, got $failure")
            delay(300)
            assertEquals(1, writes.get(), "a write whose fate is unknown must not be replayed")
        }

    private fun docs(): List<EventDoc> = List(2) { note(alice) }.map { EventDoc(id = it.id, pubkey = it.pubKey, createdAt = it.createdAt, kind = it.kind, tags = emptyList(), content = it.content, sig = "") }
}

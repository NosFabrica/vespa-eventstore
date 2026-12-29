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

import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.app.SchemaDeployer
import com.nosfabrica.vespa.eventstore.engine.app.VespaApp
import com.nosfabrica.vespa.eventstore.engine.client.IdWordsProgress
import com.nosfabrica.vespa.eventstore.engine.client.VespaEventIndex
import com.nosfabrica.vespa.eventstore.engine.doc.EventDoc
import com.nosfabrica.vespa.eventstore.engine.memory.InMemoryEventIndex
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.Tag
import org.testcontainers.DockerClientFactory
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.wait.strategy.Wait
import java.time.Duration
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/**
 * A cluster holding documents moved from string ids to four longs ([IdForm]), step by step as
 * `docs/upgrading.md` has an operator do it. Only a real Vespa shows what the move turns on: that a
 * deployed field is not derived for documents already there, that assigning an id again derives it,
 * and that a string id match on a schema without the attribute answers nothing and no error.
 */
@Tag("integration")
class IdWordsMigrationIT {
    private val author = "a1".repeat(32)

    private fun doc(i: Int): EventDoc {
        // Every seventh shares its first word with the one before, so only the last word parts them.
        val id = Random(i).nextBytes(32).joinToString("") { "%02x".format(it) }
        val shared = if (i % 7 == 6) Random(i - 1).nextBytes(32).joinToString("") { "%02x".format(it) }.take(16) + id.drop(16) else id
        return EventDoc(id = shared, pubkey = author, createdAt = 1_000L + i / 3, kind = 3, tags = listOf(listOf("t", "x$i")), content = "c$i", sig = "e".repeat(128), owner = author)
    }

    @Test
    fun `a filled cluster moves its ids and reads the same throughout`() {
        assumeTrue(runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false), "Docker not available — skipping the id words IT")
        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(8080, 19071)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(19071).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val url = "http://${vespa.host}:${vespa.getMappedPort(8080)}"
                val deployer = SchemaDeployer("http://${vespa.host}:${vespa.getMappedPort(19071)}")

                fun packageIn(form: IdForm) = VespaApp.zipBytes(null, idForm = form)
                val reference = InMemoryEventIndex()

                deployer.deployIfAbsent(url, zip = packageIn(IdForm.STRING))
                val before = (0 until 700).map(::doc)
                runBlocking { reference.putAll(before) }
                VespaEventIndex(url).use { index ->
                    runBlocking {
                        index.putAll(before)
                        readsAgree("string", index, reference)
                        assertFailsWith<IllegalStateException>("a schema deriving no words has none to backfill") { index.backfillIdWords() }
                    }
                }
                assertEquals(IdForm.STRING, deployer.idFormToKeep(url))
                assertTrue("both first" in assertFailsWith<IllegalStateException> { deployer.checkShardChange(url, packageIn(IdForm.LONGS)) }.message.orEmpty())

                deployer.checkShardChange(url, packageIn(IdForm.BOTH))
                deployer.deploy(packageIn(IdForm.BOTH))
                VespaEventIndex(url).use { index ->
                    runBlocking {
                        awaiting("the words are declared") { runCatching { index.missingIdWords() }.getOrNull() == 700L }
                        val during = (700 until 800).map(::doc)
                        index.putAll(during)
                        reference.putAll(during)
                        assertEquals(700, index.missingIdWords(), "a write derives its own")
                        readsAgree("both", index, reference)
                        assertTrue("700 documents have no id words" in assertFailsWith<IllegalStateException> { deployer.checkShardChange(url, packageIn(IdForm.LONGS)) }.message.orEmpty())

                        val progress = IdWordsProgress()
                        assertEquals(0, index.backfillIdWords(progress))
                        assertEquals(700, progress.moved.get())
                        readsAgree("backfilled", index, reference)
                    }
                }

                // A client that has settled on string ids reads all through the deploy and the restart: it
                // may be refused, never told that what is stored is not.
                val running = VespaEventIndex(url)
                val stop = AtomicBoolean()
                val wrong = ConcurrentLinkedQueue<String>()
                val answered = AtomicInteger()
                val hammer =
                    thread {
                        val asked = before.take(40).map { it.id }
                        while (!stop.get()) {
                            runCatching { runBlocking { running.existingIds(asked) } }.onSuccess {
                                answered.incrementAndGet()
                                if (it != asked.toSet()) wrong += "${it.size} of 40 after ${answered.get()} answers"
                            }
                            Thread.sleep(5)
                        }
                    }
                awaiting("the running client reads") { answered.get() > 10 }
                assertTrue("ready first" in assertFailsWith<IllegalStateException> { deployer.checkShardChange(url, packageIn(IdForm.LONGS)) }.message.orEmpty())
                deployer.readyIdWords(url, { packageIn(IdForm.READY) })
                VespaEventIndex(url).use { index -> runBlocking { readsAgree("ready", index, reference) } }
                deployer.checkShardChange(url, packageIn(IdForm.LONGS))
                deployer.deploy(packageIn(IdForm.LONGS))
                VespaEventIndex(url).use { index ->
                    runBlocking {
                        val asked = before.take(9).map { it.id }
                        awaiting("the longs schema serves") { runCatching { index.existingIds(asked) == asked.toSet() }.getOrDefault(false) }
                        readsAgree("longs", index, reference)
                        assertTrue("brings the string ids back" in assertFailsWith<IllegalStateException> { deployer.checkShardChange(url, packageIn(IdForm.BOTH)) }.message.orEmpty())
                        assertEquals(IdForm.LONGS, deployer.idFormToKeep(url))

                        // The old process answers while it shuts down, and a lone node then says "none, 100% covered" until
                        // it has loaded: only a NEW process's full count says it is back. Bare indexes have no gate to wait it out.
                        fun proton() = vespa.execInContainer("pgrep", "-x", "vespa-proton-bi").stdout.trim()
                        val old = proton()
                        assertTrue(old.isNotEmpty(), "no searchnode process to restart")
                        vespa.execInContainer("bash", "-c", "pkill -f 'vespa-proton|proton-bin'")
                        awaiting("a new searchnode process") { proton().let { it.isNotEmpty() && it != old } }
                        awaiting("the content node is back without its string ids") { runCatching { index.existingIds(asked) == asked.toSet() && index.count(EventQuery(kinds = listOf(3))) == 800 }.getOrDefault(false) }
                        readsAgree("restarted", index, reference)
                        val after = (800 until 830).map(::doc)
                        index.putAll(after)
                        reference.putAll(after)
                        readsAgree("written after", index, reference)
                        val seen = answered.get()
                        awaiting("the running client reads again") { answered.get() > seen + 10 }
                    }
                }
                stop.set(true)
                hammer.join()
                running.close()
                assertEquals(emptyList(), wrong.take(5), "a running client never reads a stored event as missing")
            }
    }

    /** Few enough documents without words are asked for by what they lack, docids and all, instead of walked to. */
    @Test
    fun `the last few documents are moved without a walk`() {
        assumeTrue(runCatching { DockerClientFactory.instance().isDockerAvailable }.getOrDefault(false), "Docker not available — skipping the id words IT")
        GenericContainer("vespaengine/vespa:latest")
            .withExposedPorts(8080, 19071)
            .waitingFor(Wait.forHttp("/state/v1/health").forPort(19071).forStatusCode(200))
            .withStartupTimeout(Duration.ofMinutes(5))
            .use { vespa ->
                vespa.start()
                val url = "http://${vespa.host}:${vespa.getMappedPort(8080)}"
                val deployer = SchemaDeployer("http://${vespa.host}:${vespa.getMappedPort(19071)}")
                deployer.deployIfAbsent(url, zip = VespaApp.zipBytes(null, idForm = IdForm.STRING))
                val before = (0 until 60).map(::doc)
                val during = (60 until 100).map(::doc)
                VespaEventIndex(url).use { index -> runBlocking { index.putAll(before) } }
                deployer.deploy(VespaApp.zipBytes(null, idForm = IdForm.BOTH))
                VespaEventIndex(url).use { index ->
                    runBlocking {
                        awaiting("the words are declared") { runCatching { index.missingIdWords() }.getOrNull() == 60L }
                        index.putAll(during)
                        val progress = IdWordsProgress()
                        assertEquals(0, index.backfillIdWords(progress))
                        assertEquals(60, progress.visited.get(), "the other 40 were not walked past")
                        val reference = InMemoryEventIndex().also { it.putAll(before + during) }
                        readsAgree("moved", index, reference)
                    }
                }
            }
    }

    private suspend fun readsAgree(
        stage: String,
        index: VespaEventIndex,
        reference: InMemoryEventIndex,
    ) {
        val ids = reference.search(EventQuery()).map { it.id }
        val asked = ids.shuffled(Random(1)).take(200) + List(20) { Random(-1 - it).nextBytes(32).joinToString("") { b -> "%02x".format(b) } }
        assertEquals(reference.existingIds(asked), index.existingIds(asked), "$stage: existence")
        assertEquals(setOf(ids[5]), index.existingIds(listOf(ids[5])), "$stage: one id")
        for (
        q in
        listOf(
            EventQuery(ids = asked),
            EventQuery(ids = asked, limit = 20),
            EventQuery(idPrefix = ids[7].take(5)),
            EventQuery(idPrefix = ids[7].take(33)),
            EventQuery(authors = listOf(author), limit = 50),
            EventQuery(tags = mapOf("t" to listOf("x3", "x4"))),
        )
        ) {
            assertEquals(reference.search(q), index.search(q), "$stage: $q")
            assertEquals(reference.count(q), index.count(q), "$stage: count of $q")
        }
        assertEquals(reference.newestVersions(3, listOf(author)), index.newestVersions(3, listOf(author)), "$stage: newest")
        assertEquals(reference.versionCensus(3, listOf(author)), index.versionCensus(3, listOf(author)), "$stage: census")
    }

    private fun awaiting(
        what: String,
        holds: suspend () -> Boolean,
    ) {
        repeat(180) {
            if (runBlocking { holds() }) return
            Thread.sleep(1_000)
        }
        error("not within three minutes: $what")
    }
}

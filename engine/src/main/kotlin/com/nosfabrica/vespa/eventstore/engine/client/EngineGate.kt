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

import com.nosfabrica.vespa.eventstore.engine.WriterLockHeld
import com.nosfabrica.vespa.eventstore.engine.metrics.Activity
import com.nosfabrica.vespa.eventstore.engine.metrics.currentActivity
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineName
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import java.util.Locale

/**
 * What a client may ask of the engine right now, kept by one cheap query every few seconds: a
 * content node replaying its transaction log after a crash is left alone instead of being asked
 * for work it cannot carry yet.
 *
 * Three holds, each null while open ([State]):
 * - [State.corpus]: part of the corpus is not searchable, or a node came back moments ago
 *   ([RecoverySettle]). Strict reads and walks are not sent.
 * - [State.reads]: less than [EngineGateSettings.readFloor] percent is searchable. No read is sent.
 * - [State.writes]: [State.corpus], or a node's memory is over the line, or its feed is blocked.
 *
 * Everything is held until the first answer. A probe that times out proves neither state, so the
 * last one stands; an engine that refuses connections twice running is down.
 */
class EngineGate internal constructor(
    private val settings: EngineGateSettings,
    private val probe: suspend () -> SearchRoot,
    private val usage: suspend () -> EngineResources.Usage?,
    private val recovery: RecoverySettle,
    private val nowMillis: () -> Long = System::currentTimeMillis,
) {
    /** Why something is held. */
    enum class Reason { STARTING, UNREACHABLE, NODES_MISSING, SETTLING, MEMORY, FEED_BLOCKED }

    /** One hold: why, in words an operator can act on, and since when. */
    data class Hold(
        val reason: Reason,
        val detail: String,
        val sinceMillis: Long,
    )

    /** What is held right now; see the class. [reachable] is the percent of the corpus the last answer searched. */
    data class State(
        val reachable: Int,
        val nodes: Int,
        val corpus: Hold?,
        val reads: Hold?,
        val writes: Hold?,
    )

    private val lock = Any()
    private var seen: Seen? = null
    private var lastFailure: String? = null
    private var refusedConnections = 0
    private var mostNodes = 0
    private var lastUsage: EngineResources.Usage? = null
    private var usageAsked = false
    private val memoryHosts = HashSet<String>()

    private class Seen(
        val reachable: Int,
        val nodes: Int,
    )

    private val states =
        nowMillis().let { now ->
            val starting = Hold(Reason.STARTING, "no answer from the engine yet", now)
            MutableStateFlow(State(0, 0, starting, starting, starting))
        }

    val state: StateFlow<State> = states.asStateFlow()

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default + CoroutineName("engine-gate"))

    internal fun start() {
        scope.launch {
            while (true) {
                ask()
                delay(if (states.value.corpus == null) settings.openProbeMillis else settings.heldProbeMillis)
            }
        }
        // Its own loop: a metrics endpoint that hangs must not delay the coverage probe.
        scope.launch {
            while (true) {
                readUsage()
                delay(settings.openProbeMillis)
            }
        }
    }

    internal suspend fun ask() {
        try {
            val root = withTimeoutOrNull(PROBE_DEADLINE_MILLIS) { probe() }
            if (root == null) {
                note { lastFailure = "the probe query timed out" }
            } else {
                answered(root)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: IOException) {
            note {
                lastFailure = "${e.javaClass.simpleName}: ${e.message}"
                if (++refusedConnections >= CONNECTIONS_REFUSED) seen = Seen(0, 0)
            }
        } catch (e: Exception) {
            note { lastFailure = "${e.javaClass.simpleName}: ${e.message?.take(200)}" }
        }
    }

    internal suspend fun readUsage() {
        val read =
            try {
                usage()
            } catch (e: CancellationException) {
                throw e
            } catch (_: Exception) {
                null
            }
        note {
            usageAsked = true
            read?.let { fresh ->
                lastUsage = fresh
                fresh.nodes.filter { it.memory > 0.0 }.mapTo(memoryHosts) { it.host }
            }
        }
    }

    private fun answered(root: SearchRoot) {
        recovery.observe(root.coverage, root.errors)
        val coverage = root.coverage
        val lost = root.errors.any { it.backendCommunication }
        val timedOut = coverage.setFlags.any { it in RecoverySettle.TIMEOUTS }
        note {
            refusedConnections = 0
            when {
                // Vespa reports coverage 100 over no nodes when none answered.
                coverage.nodes == 0 && (lost || !timedOut) -> {
                    seen = Seen(0, 0)
                    lastFailure = root.errors.firstOrNull()?.let { "${it.summary} ${it.message.orEmpty()}".trim() }
                }

                lost || (coverage.missingDocuments && !timedOut) -> {
                    seen = Seen(coverage.coverage.coerceIn(0, 99), coverage.nodes)
                    lastFailure = null
                }

                root.errors.isNotEmpty() || coverage.missingDocuments -> {
                    lastFailure = root.errors.firstOrNull()?.summary ?: "the probe query timed out"
                }

                else -> {
                    seen = Seen(100, coverage.nodes)
                    mostNodes = maxOf(mostNodes, coverage.nodes)
                    lastFailure = null
                }
            }
        }
    }

    private inline fun note(change: () -> Unit) =
        synchronized(lock) {
            change()
            val was = states.value
            val corpus = corpusHold(was.corpus)
            val reachable = seen?.reachable ?: 0
            states.value =
                State(
                    reachable = reachable,
                    nodes = seen?.nodes ?: 0,
                    corpus = corpus,
                    // A settling node's documents are all counted reachable, so a client read goes through.
                    reads = corpus?.takeIf { reachable < settings.readFloor || seen == null }?.let { Hold(it.reason, it.detail, was.reads?.sinceMillis ?: nowMillis()) },
                    writes = (corpus ?: memoryHold(was.writes))?.let { Hold(it.reason, it.detail, was.writes?.sinceMillis ?: nowMillis()) },
                )
        }

    private fun corpusHold(was: Hold?): Hold? {
        val since = was?.sinceMillis ?: nowMillis()
        val seen = seen ?: return Hold(Reason.STARTING, lastFailure?.let { "no usable answer from the engine yet ($it)" } ?: "no answer from the engine yet", since)
        // The first memory reading is part of "ready": a node at the line must not be opened to first.
        val awaitingMemory = settings.memoryHold != null && !usageAsked
        return when {
            seen.nodes == 0 -> Hold(Reason.UNREACHABLE, "no content node is answering" + lastFailure?.let { " ($it)" }.orEmpty(), since)
            seen.reachable < 100 -> Hold(Reason.NODES_MISSING, missingDetail(seen), since)
            recovery.settling() -> Hold(Reason.SETTLING, "a content node came back moments ago and its documents may not all be searchable yet", since)
            awaitingMemory -> Hold(Reason.STARTING, "the content nodes' memory has not been read yet", since)
            else -> null
        }
    }

    private fun missingDetail(seen: Seen): String {
        val of = if (mostNodes > seen.nodes) " of $mostNodes" else ""
        val silent = lastUsage?.let { u -> (memoryHosts - u.nodes.filter { it.memory > 0.0 }.mapTo(HashSet()) { it.host }).sorted() }.orEmpty()
        val names = if (silent.isEmpty()) "" else "; no metrics from ${silent.joinToString()}"
        return "${seen.reachable}% of the corpus is searchable, ${seen.nodes}$of content node(s) answering$names"
    }

    private fun memoryHold(was: Hold?): Hold? {
        val nodes = lastUsage?.nodes ?: return null
        nodes.firstOrNull { it.feedBlocked }?.let { return Hold(Reason.FEED_BLOCKED, "the engine has blocked feed on ${it.host} (memory ${share(it.memory)}, disk ${share(it.disk)})", 0) }
        val holdAt = settings.memoryHold ?: return null
        val worst = nodes.maxByOrNull { it.memory } ?: return null
        val line = if (was?.reason == Reason.MEMORY || was?.reason == Reason.FEED_BLOCKED) settings.memoryResume else holdAt
        if (worst.memory < line) return null
        return Hold(Reason.MEMORY, "${worst.host} is at memory ${share(worst.memory)} (held from ${share(holdAt)}, resumes under ${share(settings.memoryResume)})", 0)
    }

    private fun share(value: Double) = String.format(Locale.ROOT, "%.3f", value)

    /** Suspends until the whole corpus is searchable and settled. */
    suspend fun awaitCorpus() {
        states.first { it.corpus == null }
    }

    /**
     * Lets one read through, or not. [whole] is a read a missing document makes wrong, which the
     * engine's answer would be refused for anyway. Held, a background read waits, unless it holds a
     * writer lock; any other fails at once, having sent nothing.
     */
    internal suspend fun admitRead(
        whole: Boolean,
        waits: Boolean = false,
    ) {
        fun hold(s: State) = if (whole) s.corpus else s.reads
        val held = hold(states.value) ?: return
        val background = waits || settings.readsWait || currentActivity() in BACKGROUND
        if (background && currentCoroutineContext()[WriterLockHeld.Key] == null) {
            states.first { hold(it) == null }
            return
        }
        throw PartialAnswer("not asked: ${held.detail}", PartialAnswer.NOT_READY)
    }

    /**
     * Throws [EngineRefusesWrites] while writes are held. [freesSpace] is a removal, which only the
     * corpus holds: a node short of memory is what a removal helps.
     */
    fun admitWrite(freesSpace: Boolean) {
        val now = states.value
        val held = (if (freesSpace) now.corpus else now.writes) ?: return
        throw EngineRefusesWrites("writes are held: ${held.detail}")
    }

    internal fun close() = scope.cancel()

    internal companion object {
        /** An id nothing can have: an attribute lookup that touches every node and matches nothing. */
        val PROBE_YQL = "select * from event where id in (\"${"0".repeat(64)}\") limit 0"

        const val PROBE_TIMEOUT = "3s"

        private const val PROBE_DEADLINE_MILLIS = 5_000L

        /** One refused connection may be a pooled one the engine closed. */
        private const val CONNECTIONS_REFUSED = 2

        /** Work nobody is waiting on, so it waits out a hold where a client read fails. */
        private val BACKGROUND = setOf(Activity.Drain, Activity.Reconcile, Activity.Sweep, Activity.GuardRefresh)
    }
}

/** When [EngineGate] holds what. */
class EngineGateSettings(
    /** Percent of the corpus that must be searchable for a read that accepts a partial answer. */
    val readFloor: Int = 50,
    /** Writes are held while any content node's memory is at or over this share; null never holds them for memory. */
    val memoryHold: Double? = 0.90,
    /** Held for memory, writes resume once every node is under this share. */
    val memoryResume: Double = 0.88,
    /** Held reads wait instead of failing: a process with no client of its own. */
    val readsWait: Boolean = false,
    internal val openProbeMillis: Long = 5_000,
    internal val heldProbeMillis: Long = 2_000,
) {
    init {
        require(readFloor in 0..100) { "readFloor $readFloor is not a percentage" }
        memoryHold?.let {
            require(it > 0.0 && it <= 1.0) { "memoryHold $it is not a share between 0 and 1" }
            require(memoryResume > 0.0 && memoryResume <= it) { "memoryResume $memoryResume is not between 0 and memoryHold $it" }
        }
    }
}

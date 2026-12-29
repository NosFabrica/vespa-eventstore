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
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import java.io.IOException
import java.util.Locale
import kotlin.random.Random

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
 * Everything is held until the first answer. One probe that times out proves neither state, so the
 * last one stands; [UNANSWERED_LIMIT] in a row, or every endpoint refusing connections twice
 * running, hold everything. Work that waited out a hold resumes spread over a while ([waitOut]).
 */
class EngineGate internal constructor(
    private val settings: EngineGateSettings,
    /** Asks one query endpoint, 0 until [endpoints]. */
    private val probe: suspend (Int) -> SearchRoot,
    private val usage: suspend () -> EngineResources.Usage?,
    private val recovery: RecoverySettle,
    private val nowMillis: () -> Long = System::currentTimeMillis,
    /** Query containers to try: one that is down says nothing of the content nodes while another answers. */
    private val endpoints: Int = 1,
    /** Whether the [COMPACTION_MARKER] is stored, asked of one endpoint after a whole answer; throws when unknown. */
    private val compacting: suspend (Int) -> Boolean = { false },
) {
    /** Why something is held; [words] name no host and no figure, so a client may read them. */
    enum class Reason(
        val words: String,
    ) {
        STARTING("the storage has not been checked yet"),
        UNREACHABLE("the storage is not answering"),
        UNANSWERED("the storage is too slow to answer"),
        NODES_MISSING("part of the storage is reloading"),
        SETTLING("part of the storage came back moments ago"),
        COMPACTING("the storage is being compacted"),
        MEMORY("the storage is short of memory"),
        FEED_BLOCKED("the storage is not accepting writes"),
    }

    /** One hold: why, in words an operator can act on ([detail] names hosts, so it is not for clients), and since when. */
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
        /** No memory reading for [MEMORY_STALE_MILLIS]: a node filling up would not be noticed. */
        val memoryUnread: Boolean = false,
    )

    private val lock = Any()
    private var seen: Seen? = null
    private var lastFailure: String? = null
    private var refusedConnections = 0
    private var unanswered = 0
    private var mostNodes = 0
    private var lastUsage: EngineResources.Usage? = null
    private var usageAsked = false
    private val memoryHosts = HashSet<String>()

    /** Nodes seen over the upper line and not yet under the lower one; a node that goes away keeps its place until the corpus is back. */
    private val overMemory = HashSet<String>()

    /** One probe at a time: the loop's, or one a walk asked for. */
    private val asking = Mutex()

    /** Probes begun, so that a walk's question is answered by any probe begun after it. */
    @Volatile private var begun = 0L

    /** Whether the last probe had a usable answer; under [asking]. */
    private var lastUsable = false

    /** Whole answers in a row without the marker, while [RecoverySettle.compacting]; under [asking]. */
    private var unmarked = 0

    /** The endpoint that answered last, asked first; under [asking]. */
    private var endpoint = 0

    private class Seen(
        val reachable: Int,
        val nodes: Int,
        /** Vespa called the answer whole, but a node is gone from it ([RecoverySettle.lost]). */
        val lost: Boolean = false,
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
                // A walk may find a hold first; from then on the pace is the held one.
                if (states.value.corpus == null) withTimeoutOrNull(settings.openProbeMillis) { states.first { it.corpus != null } }
                if (states.value.corpus != null) delay(settings.heldProbeMillis)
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
        asking.withLock { askOnce() }
    }

    /** One probe; false when it had no usable answer, which counts towards [UNANSWERED_LIMIT] only when [counted]. */
    private suspend fun askOnce(counted: Boolean = true): Boolean {
        begun++
        lastUsable = false
        var refused = 0
        var failure = PROBE_TIMED_OUT
        for (i in 0 until endpoints) {
            val at = (endpoint + i) % endpoints
            try {
                val askedAt = recovery.now()
                val root = withTimeoutOrNull(PROBE_DEADLINE_MILLIS) { probeWithMarker(at) }
                if (root != null) {
                    endpoint = at
                    lastUsable = answered(root, counted, askedAt)
                    return lastUsable
                }
                failure = PROBE_TIMED_OUT
            } catch (e: CancellationException) {
                throw e
            } catch (e: IOException) {
                refused++
                failure = "${e.javaClass.simpleName}: ${e.message}"
            } catch (e: Exception) {
                failure = "${e.javaClass.simpleName}: ${e.message?.take(200)}"
            }
            // Bounded, or a client of many hanging endpoints is not held within [COMPACTION_NOTICE_MILLIS]; the next ask goes on from here.
            if (i + 1 - refused == SLOW_ENDPOINTS_PER_ASK && i + 1 < endpoints) {
                endpoint = (at + 1) % endpoints
                break
            }
        }
        if (!counted) return false
        note {
            lastFailure = failure
            if (refused < endpoints) {
                unanswered++
            } else if (++refusedConnections >= CONNECTIONS_REFUSED) {
                seen = Seen(0, 0)
            }
        }
        return false
    }

    /**
     * One endpoint's answer, with the marker read into [recovery]. Asked side by side: a walk waits on this for every
     * page. The marker's answer counts only beside a whole one; one missing a node holds everything already, and could
     * be missing the marker.
     */
    private suspend fun probeWithMarker(at: Int): SearchRoot =
        coroutineScope {
            val marked = async { runCatching { compacting(at) } }
            val root = probe(at)
            if (root.errors.isEmpty() && !root.coverage.missingDocuments && root.coverage.nodes > 0) {
                readCompaction(marked.await().getOrThrow())
            } else {
                marked.cancel()
            }
            root
        }

    /**
     * Takes the marker's word for whether Vespa is compacting. A failure to read it fails the probe, so a process
     * that cannot see it ends up held as [Reason.UNANSWERED]. The marker is a document too and can be missed while
     * it moves, so [UNMARKED_LIMIT] answers without it end the hold, not one.
     */
    private fun readCompaction(marked: Boolean) {
        if (marked) {
            unmarked = 0
            recovery.compacting = true
        } else if (recovery.compacting && ++unmarked >= UNMARKED_LIMIT) {
            unmarked = 0
            recovery.compacting = false
        }
    }

    /**
     * One response of a document walk, read again from the same place until it was whole. A search says when a
     * node is missing; a walk answers 200 with that node's documents left out (measured on Vespa 8.763.13), and
     * so it does until a rejoined node's documents are active. So a response counts only when a probe begun
     * after it arrived finds nothing held; a node that died and came back between two probes is not seen.
     */
    internal suspend fun <T> wholePage(read: suspend () -> T): T {
        while (true) {
            admitRead(whole = true, waits = true)
            val page = read()
            if (stillWhole()) return page
        }
    }

    /** Whether a probe begun after this call finds the whole corpus searchable and settled. Concurrent callers share one. */
    internal suspend fun stillWhole(): Boolean {
        while (states.value.corpus == null) {
            val before = begun
            val usable = asking.withLock { if (begun > before) lastUsable else askOnce(counted = false) }
            if (usable) return states.value.corpus == null
            delay(settings.heldProbeMillis)
        }
        return false
    }

    /**
     * Throws [EngineRefusesWrites] unless a probe begun after this call finds the whole corpus searchable: for removals
     * already ANSWERED. With one copy of a document, Vespa answers 200 to its removal while the node that holds it is
     * gone, and the document is back when the node is (measured on 8.763.13: 2,306 of 6,303 in the 6 s after a stop).
     * Nothing in the answer says so. A caller told of a refusal sends it again; [admitWrite] holds those until then.
     *
     * Under a writer lock an engine too slow to answer the probe is given [EngineGateSettings.lockedProofMillis], not until it is known.
     */
    internal suspend fun proveRemoved() = prove("a removal is not certain")

    /**
     * The same question after a lookup that found NOTHING, and before a put that creates a document there: one on a node
     * that is gone is not found either, and what is put in its place is what Vespa keeps when the node is back, an older
     * version over a newer one, for good. Nothing said afterwards undoes that.
     */
    internal suspend fun proveAbsent() = prove("what is stored cannot be known")

    private suspend fun prove(unless: String) {
        val locked = currentCoroutineContext()[WriterLockHeld.Key] != null
        val whole = if (locked) withTimeoutOrNull(settings.lockedProofMillis) { stillWhole() } ?: false else stillWhole()
        if (!whole) throw EngineRefusesWrites("$unless: ${(states.value.corpus?.reason ?: Reason.UNANSWERED).words}")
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
            // A document with no node's memory in it is no reading.
            read?.takeIf { fresh -> fresh.nodes.any { it.memory > 0.0 || it.feedBlocked } }?.let { fresh ->
                lastUsage = fresh
                markMemory(fresh)
                fresh.nodes.filter { it.memory > 0.0 }.mapTo(memoryHosts) { it.host }
            }
        }
    }

    private fun markMemory(fresh: EngineResources.Usage) {
        val holdAt = settings.memoryHold ?: return
        for (node in fresh.nodes) {
            if (node.memory >= holdAt || node.feedBlocked) {
                overMemory += node.host
            } else if (node.memory > 0.0 && node.memory < settings.memoryResume) {
                overMemory -= node.host
            }
        }
    }

    /** Takes in one answer; false when it says nothing of the content nodes. */
    private fun answered(
        root: SearchRoot,
        counted: Boolean,
        askedAt: Long,
    ): Boolean {
        recovery.observe(root.coverage, root.errors, askedAt = askedAt)
        val coverage = root.coverage
        val lost = root.errors.any { it.backendCommunication }
        val timedOut = coverage.setFlags.any { it in RecoverySettle.TIMEOUTS }
        var usable = true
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

                root.errors.isNotEmpty() || coverage.missingDocuments || coverage.nodes == 0 -> {
                    usable = false
                    lastFailure = root.errors.firstOrNull()?.summary ?: PROBE_TIMED_OUT
                }

                else -> {
                    seen = Seen(100, coverage.nodes, recovery.lost(coverage))
                    mostNodes = maxOf(mostNodes, coverage.nodes)
                    lastFailure = null
                }
            }
            if (usable) {
                unanswered = 0
            } else if (counted) {
                unanswered++
            }
        }
        return usable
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
                    reads = corpus?.takeIf { reachable < settings.readFloor || seen == null || it.reason == Reason.UNANSWERED }?.let { Hold(it.reason, it.detail, was.reads?.sinceMillis ?: nowMillis()) },
                    writes = (corpus ?: memoryHold())?.let { Hold(it.reason, it.detail, was.writes?.sinceMillis ?: nowMillis()) },
                    memoryUnread = settings.memoryHold != null && usageAsked && (lastUsage?.let { nowMillis() - it.atMillis > MEMORY_STALE_MILLIS } ?: true),
                )
        }

    private fun corpusHold(was: Hold?): Hold? {
        val since = was?.sinceMillis ?: nowMillis()
        val seen = seen ?: return Hold(Reason.STARTING, lastFailure?.let { "no usable answer from the engine yet ($it)" } ?: "no answer from the engine yet", since)
        // The first memory reading is part of "ready": a node at the line must not be opened to first.
        val awaitingMemory = settings.memoryHold != null && !usageAsked
        return when {
            seen.nodes == 0 -> Hold(Reason.UNREACHABLE, "no content node is answering" + lastFailure?.let { " ($it)" }.orEmpty(), since)
            unanswered >= UNANSWERED_LIMIT -> Hold(Reason.UNANSWERED, "$unanswered probes in a row had no usable answer" + lastFailure?.let { " ($it)" }.orEmpty(), since)
            seen.reachable < 100 -> Hold(Reason.NODES_MISSING, missingDetail(seen), since)
            seen.lost -> Hold(Reason.NODES_MISSING, "${seen.nodes} of $mostNodes content node(s) answering; Vespa has not reported the others down yet", since)
            recovery.compacting -> Hold(Reason.COMPACTING, "Vespa is compacting its lid space, and searches miss the documents being moved; releaseAfterCompaction() ends it", since)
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

    /** Asked only while the whole corpus is searchable, so a node with no reading then has left the cluster. */
    private fun memoryHold(): Hold? {
        val nodes = lastUsage?.nodes ?: return null
        nodes.firstOrNull { it.feedBlocked }?.let { return Hold(Reason.FEED_BLOCKED, "the engine has blocked feed on ${it.host} (memory ${share(it.memory)}, disk ${share(it.disk)})", 0) }
        val holdAt = settings.memoryHold ?: return null
        overMemory.retainAll(nodes.filter { it.memory > 0.0 }.mapTo(HashSet()) { it.host })
        val worst = nodes.filter { it.host in overMemory }.maxByOrNull { it.memory } ?: return null
        return Hold(Reason.MEMORY, "${worst.host} is at memory ${share(worst.memory)} (held from ${share(holdAt)}, resumes under ${share(settings.memoryResume)})", 0)
    }

    private fun share(value: Double) = String.format(Locale.ROOT, "%.3f", value)

    /** Suspends until the whole corpus is searchable and settled; [heavy] as in [waitOut]. */
    suspend fun awaitCorpus(heavy: Boolean = false) = waitOut(heavy) { it.corpus }

    /** Suspends until writes are taken; [heavy] as in [waitOut]. */
    suspend fun awaitWrites(heavy: Boolean = false) = waitOut(heavy) { it.writes }

    /**
     * Suspends while [hold] stands. Everything that waited would otherwise resume in the same instant, on a node
     * whose caches are cold, so each waiter then takes a random share of a tenth of the hold, a minute at most, and
     * looks again. [heavy] is a job over the whole corpus: it lets the others go first and spreads up to five times
     * as far.
     */
    private suspend fun waitOut(
        heavy: Boolean,
        hold: (State) -> Hold?,
    ) {
        while (true) {
            val held = hold(states.value) ?: return
            states.first { hold(it) == null }
            val spread = ((nowMillis() - held.sinceMillis) / 10).coerceIn(0, SPREAD_MAX_MILLIS)
            delay(if (heavy) spread + Random.nextLong(4 * spread + 1) else Random.nextLong(spread + 1))
        }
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
            waitOut(heavy = currentActivity() in HEAVY, ::hold)
            return
        }
        throw PartialAnswer("not asked: ${held.reason.words}", PartialAnswer.NOT_READY)
    }

    /**
     * Throws [EngineRefusesWrites] while writes are held. [freesSpace] is a removal, which only the
     * corpus holds: a node short of memory is what a removal helps.
     */
    fun admitWrite(freesSpace: Boolean) {
        val now = states.value
        val held = (if (freesSpace) now.corpus else now.writes) ?: return
        throw EngineRefusesWrites("writes are held: ${held.reason.words}")
    }

    internal fun close() = scope.cancel()

    companion object {
        /**
         * The `reputation` document that says an operator has Vespa compacting: a document, because every process on
         * this Vespa has to hold, not only the one that asked. Not 64 hex, so no subject's.
         */
        const val COMPACTION_MARKER = "lid-space-compaction"

        internal const val COMPACTION_YQL = "select * from reputation where pubkey contains \"$COMPACTION_MARKER\""

        /**
         * How long after the marker is written every gate holds. One sees it on its next probe; one that cannot read it
         * holds as [Reason.UNANSWERED] after [UNANSWERED_LIMIT] asks, 5 s apart and of [SLOW_ENDPOINTS_PER_ASK] endpoints
         * at 5 s each at most: 45 s.
         */
        const val COMPACTION_NOTICE_MILLIS = 60_000L

        private const val UNMARKED_LIMIT = 3

        private const val SLOW_ENDPOINTS_PER_ASK = 2

        /** An author nothing can have: an attribute lookup that touches every node and matches nothing. */
        internal val PROBE_YQL = "select * from event where pubkey in (\"${"0".repeat(64)}\") limit 0"

        internal const val PROBE_TIMEOUT = "3s"

        private const val PROBE_DEADLINE_MILLIS = 5_000L

        /** One refused connection may be a pooled one the engine closed. */
        private const val CONNECTIONS_REFUSED = 2

        /** About 25 s of an engine that answers no id lookup in time: a node thrashing, not one slow query. */
        internal const val UNANSWERED_LIMIT = 3

        /** Four readings missed. */
        internal const val MEMORY_STALE_MILLIS = 60_000L

        private const val SPREAD_MAX_MILLIS = 60_000L

        private const val PROBE_TIMED_OUT = "the probe query timed out"

        /** Work nobody is waiting on, so it waits out a hold where a client read fails. */
        private val BACKGROUND = setOf(Activity.Drain, Activity.Reconcile, Activity.Sweep, Activity.GuardRefresh)

        private val HEAVY = setOf(Activity.Reconcile, Activity.Sweep)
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
    /** One probe at its deadline, and a second one: [EngineGate.proveRemoved], [EngineGate.proveAbsent]. */
    internal val lockedProofMillis: Long = 12_000,
) {
    init {
        require(readFloor in 0..100) { "readFloor $readFloor is not a percentage" }
        memoryHold?.let {
            require(it > 0.0 && it <= 1.0) { "memoryHold $it is not a share between 0 and 1" }
            require(memoryResume > 0.0 && memoryResume <= it) { "memoryResume $memoryResume is not between 0 and memoryHold $it" }
        }
    }
}

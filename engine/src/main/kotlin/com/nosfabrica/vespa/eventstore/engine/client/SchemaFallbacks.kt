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

import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.nosfabrica.vespa.eventstore.engine.query.FuzzyWordGroup
import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import com.nosfabrica.vespa.eventstore.engine.text.StemText
import java.util.concurrent.atomic.AtomicLong

/** Whether [this] recalls through one of the observer-gate profiles. */
internal fun EventQuery.usesGatedProfile(): Boolean = ranking == EventYql.RANK_RECENCY_GATED || ranking == EventYql.RANK_RECENCY_GATED_EXACT

/**
 * Compatibility nets for a serving schema older than this build. `deployIfAbsent`
 * never redeploys onto a serving cluster, so the schema may predate the
 * `recency` rank profile, the `recency_gated*` profiles, the near
 * (prefix/fuzzy) attribute fields, or the `dedup` document-summary. Each net
 * watches for the FIRST 400 naming its feature, flips a flag for the life of
 * this client, and reruns the query demoted to the pre-feature behavior —
 * instead of failing every REQ. A schema redeploy plus restart restores the
 * feature path.
 *
 * The demotions FAIL OPEN by design: a missing gated profile serves the feed
 * ungated (the pre-gate behavior), consistent with how every other missing
 * trust input degrades.
 */
internal class SchemaFallbacks(
    /** Milliseconds on a monotonic clock, for [selectAvailable]'s park; only ever subtracted. */
    private val clock: () -> Long = { System.nanoTime() / 1_000_000 },
) {
    companion object {
        /**
         * What the document API answers when the schema lacks a fed field —
         * verbatim from Vespa 29.3: `Field 'name_near' is not defined in
         * document type 'event'`. The YQL parser's wording for the same
         * schema gap is different (`does not exist`), which is why the read
         * and write predicates cannot share one string.
         */
        const val NOT_IN_DOCUMENT_TYPE = "is not defined in document type"

        /**
         * How long a refused `select` stays parked ([selectAvailable]): five minutes, as long as
         * VespaBatchFeed parks its batch path, so an engine without `select` costs one extra
         * request per interval and an upgraded one has it back within one.
         */
        const val SELECT_RETRY_AFTER_MS = 300_000L

        /**
         * How long id reads stay on the string id after a schema refused the words ([idMatches]):
         * the price of asking again is one refused query a minute.
         */
        const val ID_WORDS_RETRY_AFTER_MS = 60_000L

        /** How long past that the others wait for the one asking; `SchemaDeployer.ID_WORDS_SETTLE` allows for both. */
        const val ID_WORDS_PROBE_MS = 5_000L

        /** A park slot's value while nothing is parked (an `AtomicLong` has no null). */
        private const val NOT_PARKED = Long.MIN_VALUE

        /**
         * The query container's wording for a `searchChain` the package does not define —
         * verbatim from Vespa 8.763: `No search chain named 'lean' was found`.
         */
        const val NO_SEARCH_CHAIN = "No search chain named"

        /**
         * The YQL parser's wording for a column the serving schema lacks —
         * verbatim from Vespa 8: `Field 'name_near' does not exist.` The READ
         * side's anchor, and deliberately not [NOT_IN_DOCUMENT_TYPE]: the
         * document API and the query parser word the same gap differently, which
         * is why the two directions cannot share one string.
         */
        fun missingFieldPhrase(field: String): String = "Field '$field' does not exist"
    }

    @Volatile var recencyProfileAvailable = true
        private set

    @Volatile var gatedProfileAvailable = true
        private set

    @Volatile var nearFieldsAvailable = true
        private set

    @Volatile var bodyGramAvailable = true
        private set

    /** PROTOTYPE (#161): whether the serving schema has `search_text_edge` — both directions, like [nearFieldsAvailable]. */
    @Volatile var bodyEdgeAvailable = true
        private set

    /** Whether the serving schema has the stemmed body columns ([StemText.FIELDS]) — both directions. */
    @Volatile var stemFieldsAvailable = true
        private set

    @Volatile var dedupSummaryAvailable = true
        private set

    fun markDedupSummaryMissing() {
        dedupSummaryAvailable = false
    }

    /**
     * The `nip01` summary a full read is sent on as `select *` ([EventYql.onSummaryClass]).
     * Missing on a schema deployed before it: the first such read is refused 400, marks it,
     * and is sent again naming its fields, as every read is from then on.
     */
    @Volatile var eventSummaryAvailable = true
        private set

    fun markEventSummaryMissing() {
        eventSummaryAvailable = false
    }

    /**
     * Whether the engine takes Vespa's JSON `select` query (VespaEventIndex.queryBodyAsIs). A
     * `select` refused with a 400 whose YQL twin then answers PARKS it for [SELECT_RETRY_AFTER_MS]:
     * reads go as YQL, as they did before `select`, and the first read after the park tries it
     * again. Parked, not off for good: the refusal may be one container of a rolling upgrade that
     * still predates `select.fields` (Vespa 8.680.18), and a client that gave up then would pay
     * YQL's parse cost until it restarted.
     */
    val selectAvailable: Boolean get() = selectParkedUntil.get().let { it == NOT_PARKED || clock() - it >= 0 }

    /** When `select` may be tried again, on [clock]; [NOT_PARKED] until a refusal parks it. */
    private val selectParkedUntil = AtomicLong(NOT_PARKED)

    /**
     * Parks `select` ([selectAvailable]). True for the one call that parked it, so a refusal met by
     * many reads in flight at once is booked once per park, not once per read.
     */
    fun markSelectRefused(): Boolean {
        val current = selectParkedUntil.get()
        if (current != NOT_PARKED && clock() - current < 0) return false
        return selectParkedUntil.compareAndSet(current, clock() + SELECT_RETRY_AFTER_MS)
    }

    /**
     * Whether the package defines the `lean` search chain a `select` read is sent through
     * (VespaEventIndex.queryBodyAsIs). One deployed by an operator (`AUTO_DEPLOY=false`) or before
     * the chain existed answers 400 [NO_SEARCH_CHAIN]: the read is sent again on the default chain,
     * and the chain is parked for [SELECT_RETRY_AFTER_MS], as `select` is, so a redeploy that adds
     * it is picked up without a restart.
     */
    val leanChainAvailable: Boolean get() = leanChainParkedUntil.get().let { it == NOT_PARKED || clock() - it >= 0 }

    private val leanChainParkedUntil = AtomicLong(NOT_PARKED)

    /** Parks the lean chain ([leanChainAvailable]); true for the one call that parked it. */
    fun markLeanChainRefused(): Boolean {
        val current = leanChainParkedUntil.get()
        if (current != NOT_PARKED && clock() - current < 0) return false
        return leanChainParkedUntil.compareAndSet(current, clock() + SELECT_RETRY_AFTER_MS)
    }

    /** How a query names ids: by [IdWords.onWords], by [IdWords.onString], or as built. */
    enum class IdMatch(
        /** The field whose absence refuses it; null for the one no schema refuses. */
        val key: String?,
    ) {
        WORDS(IdWords.KEY),
        STRING(IdWords.STRING_KEY),
        BUILT(null),
    }

    /**
     * The ways to name ids, in the order to try them until the schema refuses one no more. The schema
     * is expected to change under a running client, so what it took last ([markIdMatch]) goes first
     * for [ID_WORDS_RETRY_AFTER_MS] only, and a refusal of that goes round again.
     *
     * [IdMatch.BUILT] LAST, after the words were refused a second time: a schema without the string id
     * answers it with no hits and no error. A schema that dropped it between two of these attempts
     * refuses the alias and then takes the words. What refuses both holds string ids alone, and
     * cannot drop them over documents before a deploy that adds the words (`SchemaDeployer`).
     */
    fun idMatches(): List<IdMatch> =
        when (if (idMatchParked()) idMatch else IdMatch.WORDS) {
            IdMatch.WORDS -> listOf(IdMatch.WORDS, IdMatch.STRING, IdMatch.WORDS, IdMatch.BUILT)
            IdMatch.STRING -> listOf(IdMatch.STRING, IdMatch.WORDS, IdMatch.STRING, IdMatch.WORDS, IdMatch.BUILT)
            IdMatch.BUILT -> listOf(IdMatch.BUILT)
        }

    @Volatile private var idMatch = IdMatch.WORDS

    private val idMatchParkedUntil = AtomicLong(0)

    /** The [idMatchParkedUntil] whose end one caller has taken on itself to ask past. */
    private val idMatchProbed = AtomicLong(0)

    /**
     * Whether to ask by [idMatch] still. When its time is up ONE caller asks by the words again, and
     * the others stay as they were until it knows, or for [ID_WORDS_PROBE_MS] at most: every id read
     * in flight used to pay the refusals, some under the writer lock.
     */
    private fun idMatchParked(): Boolean {
        val until = idMatchParkedUntil.get()
        val past = clock() - until
        if (past < 0) return true
        if (until == 0L || past >= ID_WORDS_PROBE_MS) return false
        val probed = idMatchProbed.get()
        return probed == until || !idMatchProbed.compareAndSet(probed, until)
    }

    /** The clock [markIdMatch] counts from, read before the schema is asked. */
    fun idMatchClock(): Long = clock()

    /**
     * The schema took [match], the [attempt]-th of [idMatches], asked at [asked]. Parked from when it
     * was ASKED: a slow query's answer says what the schema took then. What was parked and is taken
     * again is not parked anew, or it would never be asked past.
     */
    fun markIdMatch(
        match: IdMatch,
        attempt: Int,
        asked: Long,
    ) {
        if (attempt == 0 && (match != IdMatch.WORDS || idMatch == IdMatch.WORDS)) return
        idMatch = match
        idMatchParkedUntil.set(asked + ID_WORDS_RETRY_AFTER_MS)
    }

    fun refusesIdMatch(
        e: IllegalArgumentException,
        match: IdMatch,
    ): Boolean = match.key != null && e.message?.contains("400") == true && e.message?.contains(missingFieldPhrase(match.key)) == true

    fun isMissingEventSummary(e: IllegalArgumentException): Boolean = e.message?.contains("400") == true && e.message?.contains(EventYql.SUMMARY_EVENT) == true

    /**
     * The body-less summary [VespaEventIndex.visitHeaders] reads. Missing on a schema deployed
     * before it: the first such read is refused 400, parks it for [SELECT_RETRY_AFTER_MS], and
     * full documents are read meanwhile. Parked, not off for good: a mirror started before the
     * relay deployed the schema would otherwise read whole bodies, which is what the summary is
     * for ([EventQuery.headersOnly]), until it restarted.
     */
    val headerSummaryAvailable: Boolean get() = headerSummaryParkedUntil.get().let { it == NOT_PARKED || clock() - it >= 0 }

    private val headerSummaryParkedUntil = AtomicLong(NOT_PARKED)

    fun markHeaderSummaryMissing() = headerSummaryParkedUntil.set(clock() + SELECT_RETRY_AFTER_MS)

    fun isMissingHeaderSummary(e: IllegalArgumentException): Boolean = e.message?.contains("400") == true && e.message?.contains(EventYql.SUMMARY_HEADER) == true

    /** The attribute-only `idtime` summary the id-first fetch resolves pages with (VespaEventIndex.recallSummaries). */
    @Volatile var idTimeSummaryAvailable = true
        private set

    fun markIdTimeSummaryMissing() {
        idTimeSummaryAvailable = false
    }

    fun isMissingIdTimeSummary(e: IllegalArgumentException): Boolean = e.message?.contains("400") == true && e.message?.contains(EventYql.SUMMARY_IDTIME) == true

    fun markNearFieldsMissing() {
        nearFieldsAvailable = false
    }

    /**
     * Whether this failure is a schema predating the near columns REFUSING A
     * FEED. Not the read side's predicate: the YQL parser says `Field 'x' does
     * not exist` while the document API says `is not defined in document type`.
     * One flag serves both directions — it is the same schema, so whichever path
     * discovers the gap spares the other a failed round trip.
     *
     * The phrase is matched EXACTLY, not just the field name, unlike the read
     * side. A false positive here strips the near columns off every subsequent
     * write for the life of the process, so a data-shaped 400 merely mentioning
     * the field ("invalid value for field 'name_near'") would silently and
     * permanently degrade search. Measured against Vespa 29.3.
     */
    fun isMissingNearField(message: String?): Boolean =
        message != null &&
            message.contains("400") &&
            message.contains(NOT_IN_DOCUMENT_TYPE) &&
            FuzzyWordGroup.ALL_NEAR_FIELDS.any { message.contains(it) }

    /**
     * Whether this feed refusal names a FED column the serving schema lacks —
     * the near tier, the prototype edge column or the stemmed body columns —
     * and, if so, stop feeding it for the life of the client. The near
     * predicate's exact-phrase rule applies to all three: a false positive
     * silently strips a column off every later write. Each has its own flag
     * because each is its own schema generation: a schema with the near tier
     * but not the edge column must keep the near tier, and so on.
     */
    fun isMissingFedColumn(message: String?): Boolean {
        if (isMissingNearField(message)) {
            markNearFieldsMissing()
            return true
        }
        if (message != null && message.contains("400") && message.contains(NOT_IN_DOCUMENT_TYPE) && message.contains(FuzzyWordGroup.EDGE_FIELD)) {
            bodyEdgeAvailable = false
            return true
        }
        if (message != null && message.contains("400") && message.contains(NOT_IN_DOCUMENT_TYPE) && StemText.FIELDS.any { message.contains(it) }) {
            stemFieldsAvailable = false
            return true
        }
        return false
    }

    /** Whether this 400 names the missing `dedup` summary class — proof the attempt used it. */
    fun isMissingDedupSummary(e: IllegalArgumentException): Boolean = e.message?.contains("400") == true && e.message?.contains(EventYql.SUMMARY_DEDUP) == true

    /** [q] rebuilt for a schema without the `recency` profile — a no-op while the profile serves. */
    fun demoteRecency(q: EventQuery): EventQuery = if (!recencyProfileAvailable && EventYql.usesRecencyProfile(q)) q.copy(ranking = EventYql.RANK_UNRANKED) else q

    /**
     * [q] rebuilt for a schema without the gated profiles — a no-op while they
     * serve. Both demotions drop the gate (fail open, the pre-gate behavior);
     * they differ in what preserves the query's ORDER.
     *
     * TERMLESS recall demotes to a RANKING-FREE query, NOT
     * [EventYql.RANK_UNRANKED]: the fallback must regain the recency profile
     * and the count-probe planner a plain query would have (both key on
     * `ranking == null`), or every legacy-schema feed query would run as a
     * bare unranked scan.
     *
     * A `sort:recent` SEARCH cannot take that demotion: ranking-free WITH terms
     * selects the relevance profiles, and the page would come back as the
     * top-`limit` by relevance — re-sorted by date client-side, so it reads
     * chronological while silently being the wrong `limit` events.
     * [EventYql.RANK_UNRANKED] keeps the recall and the `order by created_at
     * desc` the token asked for; the planner opt-out it implies costs nothing
     * here, since a term-bearing query is not a bare recency scan either way.
     */
    fun demoteGated(q: EventQuery): EventQuery =
        when {
            gatedProfileAvailable || !q.usesGatedProfile() -> q
            q.search.isNullOrBlank() && q.phrases.isEmpty() -> q.copy(ranking = null)
            else -> q.copy(ranking = EventYql.RANK_UNRANKED)
        }

    /** [q] rebuilt for a schema without the near attribute fields — a no-op while they serve. */
    fun demoteNear(q: EventQuery): EventQuery = if (!nearFieldsAvailable && q.nearMatching) q.copy(nearMatching = false) else q

    /** [q] rebuilt for a schema without `search_text_gram` — a no-op while it serves. */
    fun demoteBodyGram(q: EventQuery): EventQuery = if (!bodyGramAvailable && q.bodyGramMatching) q.copy(bodyGramMatching = false) else q

    /** [q] answering its body partial words with the phrase again, for a schema without `search_text_edge` (PROTOTYPE, #161). */
    fun demoteBodyEdge(q: EventQuery): EventQuery = if (!bodyEdgeAvailable && q.bodyEdgeMatching) q.copy(bodyEdgeMatching = false) else q

    /** [q] without its `language:` stem clause, for a schema without the stemmed body columns — a no-op while they serve. */
    fun demoteStem(q: EventQuery): EventQuery = if (!stemFieldsAvailable && q.stemLanguage != null) q.copy(stemLanguage = null) else q

    /**
     * Every column demotion. They are SEPARATE schema generations — every schema
     * carrying the near columns predates `search_text_gram`, and the edge and
     * stemmed columns came later still — so a schema can lack any of them, and
     * demoting them together would strip name/title prefix reach from a schema
     * that still has it.
     */
    private fun demoteSchema(q: EventQuery): EventQuery = demoteStem(demoteBodyEdge(demoteBodyGram(demoteNear(q))))

    /**
     * Run [attempt] with the rank-profile nets: a 400 naming the `recency` or
     * `recency_gated*` profile flips the matching flag and reruns the demoted
     * query. Any other failure propagates untouched.
     */
    suspend fun <T> withProfileFallback(
        q: EventQuery,
        attempt: suspend (EventQuery) -> T,
    ): T =
        try {
            // demoteGated FIRST: it strips the ranking, which is what lets
            // demoteRecency (and the profile selection it guards) see the
            // fallback as the plain query it now is.
            attempt(demoteRecency(demoteGated(q)))
        } catch (e: IllegalArgumentException) {
            // The search path's status guard is a require(), hence
            // IllegalArgument. No flag re-read: a demoted attempt is unranked
            // and can never 400 naming the profile, so the message alone proves
            // the attempt used it, while re-reading the flag would race a
            // concurrent query's flip into a spurious failure. The two nets
            // can't cross-fire — a gated query never satisfies
            // usesRecencyProfile, and a plain recency 400 never says
            // "recency_gated".
            val is400 = e.message?.contains("400") == true
            when {
                is400 && q.usesGatedProfile() && e.message?.contains(EventYql.RANK_RECENCY_GATED) == true -> {
                    gatedProfileAvailable = false
                    attempt(demoteRecency(demoteGated(q)))
                }

                is400 && EventYql.usesRecencyProfile(q) && e.message?.contains(EventYql.RANK_RECENCY) == true -> {
                    recencyProfileAvailable = false
                    attempt(demoteRecency(q))
                }

                else -> {
                    throw e
                }
            }
        }

    /**
     * Run [attempt] with the near-fields net: a 400 naming one of
     * [FuzzyWordGroup.ALL_NEAR_FIELDS] flips [nearFieldsAvailable] and reruns
     * the demoted query. Only queries carrying a search term can hit this, but
     * the net wraps every path that routes a term.
     */
    suspend fun <T> withNearFallback(
        q: EventQuery,
        attempt: suspend (EventQuery) -> T,
    ): T {
        // FOUR demotions are reachable, so the net retries four times: the near
        // columns, `search_text_gram`, the prototype `search_text_edge` and the
        // stemmed columns are independent schema generations and a schema old
        // enough lacks all of them. Each pass can only ever flip a flag that was
        // still set, and flipping one strips its clauses from the next attempt,
        // so the loop cannot spin — a given column can be named at most once.
        repeat(4) {
            try {
                return attempt(demoteSchema(q))
            } catch (e: IllegalArgumentException) {
                if (!flipMissingColumn(q, e)) throw e
            }
        }
        return attempt(demoteSchema(q))
    }

    /**
     * Flip the availability flag for whichever compatibility column a 400 names,
     * answering whether this net should retry.
     *
     * Keyed on the QUERY's intent ([EventQuery.nearMatching] /
     * [EventQuery.bodyGramMatching]) and the message, never on the flags: the
     * message already proves the attempt ran WITH those clauses, since a demoted
     * attempt cannot 400 naming a field it never sent, while re-reading a flag
     * would race a concurrent query's flip into a spurious failure (the same
     * reasoning as withProfileFallback).
     *
     * ANCHORED on the parser's exact wording, not on the field name alone, and
     * that anchor is load-bearing. Vespa ECHOES THE QUERY in some 400s —
     * MEASURED on Vespa 8 (2026-08-15), a stray syntax error answers
     * `no viable alternative at input '(name_near contains ({prefix:true}"x"))
     * and'`, which contains both "400" and a near-field name while saying
     * nothing about a missing column. On a bare `contains` check that flips
     * [nearFieldsAvailable] for the LIFE OF THE CLIENT, so one malformed query
     * would silently end prefix and typo recall until the process restarts. The
     * write side's [isMissingNearField] has always required its own literal
     * phrase for exactly this reason; this is the read side's equivalent.
     */
    private fun flipMissingColumn(
        q: EventQuery,
        e: IllegalArgumentException,
    ): Boolean {
        val message = e.message
        if (q.search.isNullOrBlank() || message?.contains("400") != true) return false

        fun names(unknown: List<String>) = unknown.any { message.contains(missingFieldPhrase(it)) }
        if (q.nearMatching && names(FuzzyWordGroup.ALL_NEAR_FIELDS)) {
            nearFieldsAvailable = false
            return true
        }
        if (q.bodyGramMatching && names(FuzzyWordGroup.PHRASE_GRAM_FIELDS)) {
            bodyGramAvailable = false
            return true
        }
        // A demoted edge query answers with the phrase again, which can then
        // demote on a round of its own if the schema predates that column too.
        if (q.bodyEdgeMatching && names(listOf(FuzzyWordGroup.EDGE_FIELD))) {
            bodyEdgeAvailable = false
            return true
        }
        if (q.stemLanguage != null && names(StemText.FIELDS)) {
            stemFieldsAvailable = false
            return true
        }
        return false
    }
}

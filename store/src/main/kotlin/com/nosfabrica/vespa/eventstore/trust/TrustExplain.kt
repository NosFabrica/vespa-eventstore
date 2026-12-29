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
package com.nosfabrica.vespa.eventstore.trust

import com.nosfabrica.vespa.eventstore.AcceptPartial
import com.nosfabrica.vespa.eventstore.PartialServed
import com.nosfabrica.vespa.eventstore.engine.EventIndex
import com.nosfabrica.vespa.eventstore.engine.ReputationIndex
import com.nosfabrica.vespa.eventstore.engine.ServedDegraded
import com.nosfabrica.vespa.eventstore.engine.doc.ServiceKey
import com.nosfabrica.vespa.eventstore.engine.query.EventQuery
import com.vitorpamplona.quartz.nip85TrustedAssertions.list.TrustProviderListEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.withContext

/**
 * WHY THIS PUBKEY SEES WHAT IT SEES — every fact behind one ranked read, in
 * one call.
 *
 * Answering "an observer cannot find their own profile" took a dozen
 * hand-written YQL queries against the document API, one of which was silently
 * broken and produced four confident false negatives, and another of which hit
 * `grouping.defaultMaxGroups` (TEN) and under-reported 1,060 services as 10.
 * Both traps are avoided here for the same reason: this asks through
 * [EventIndex], which sets the grouping ceilings and refuses partial answers,
 * rather than through a curl an operator assembles under pressure.
 *
 * Read-only. Every field is a fact, not a verdict — [Explanation.summary] says
 * which fact is the reason, and says nothing when none of them is.
 *
 * WHILE A NODE IS DOWN, under the caller's [AcceptPartial]: the engine reads
 * take what the cluster can still search, the lens comes from the pass a
 * served read would use ([TrustRecompute.servingProviderMap]), and the answer
 * says it is partial ([Explanation.partial], and the caller's [PartialServed]). Strict, it refused for the whole
 * outage, which is exactly when an operator asks why ranked pages are empty.
 * The reputation parent is a document get, never a search, so its cells are
 * exact either way; a COUNT of zero lists or cards may be the missing node.
 */
internal class TrustExplain(
    private val index: EventIndex,
    private val reputations: ReputationIndex,
    private val recompute: TrustRecompute,
    private val nowSecs: () -> Long = { System.currentTimeMillis() / 1000 },
) {
    class Explanation(
        val pubkey: String,
        val profiles: Int,
        val providerLists: Int,
        val rankService: String?,
        val followersService: String?,
        val cardsAbout: Int,
        val parentExists: Boolean,
        val influenceCells: Int,
        val followerCells: Int,
        val rankCellFromLens: Int?,
        val followersCellFromLens: Double?,
        /**
         * The lens the STORED 10040 gives, read fresh — beside [rankService] /
         * [followersService], which come from the cached provider pass every
         * read uses. They disagree when the pass has not caught up with a list
         * another process stored (#145); the explanation used to report that
         * as "names no 30382 service", blaming the reader's list.
         */
        val storedRankService: String? = rankService,
        val storedFollowersService: String? = followersService,
        /** Seconds since the cached pass was issued; null while none is cached. */
        val passAgeSecs: Long? = null,
        /**
         * Whether any fact here was read from PART of the corpus (a node down,
         * the read under [AcceptPartial]): a zero among [profiles],
         * [providerLists] and [cardsAbout] may then be documents on the node
         * that did not answer, and the lens may come from the lists that did.
         */
        val partial: Boolean = false,
    ) {
        /** Whether the cached pass resolves this observer differently than their stored 10040 does. */
        val passDisagrees: Boolean
            get() = providerLists > 0 && (rankService != storedRankService || followersService != storedFollowersService)

        /**
         * The first fact that would empty this observer's ranked page, or a
         * clean line. Ordered the way the read fails: no lens beats no cell,
         * and no cell beats no cards.
         */
        val summary: String
            get() =
                when {
                    providerLists == 0 && partial -> {
                        "no kind-10040 among the lists the cluster could still search: this observer may have none, " +
                            "or theirs may be on the node that is down"
                    }

                    providerLists == 0 -> {
                        "no kind-10040: this observer has no lens, so a ranked read has nothing to resolve"
                    }

                    passDisagrees -> {
                        "the cached provider pass (${passAgeSecs?.let { "${it}s old" } ?: "not cached"}) resolves " +
                            "rank=${rankService?.take(16) ?: "-"}, followers=${followersService?.take(16) ?: "-"} but the stored " +
                            "kind-10040 names rank=${storedRankService?.take(16) ?: "-"}, followers=${storedFollowersService?.take(16) ?: "-"} " +
                            "— reads use the cached one until the pass refreshes"
                    }

                    rankService == null && followersService == null -> {
                        "kind-10040 names no 30382 service"
                    }

                    rankCellFromLens == null && followersCellFromLens == null && !parentExists -> {
                        "no reputation parent: nothing has ever scored this subject"
                    }

                    rankCellFromLens == null && followersCellFromLens == null -> {
                        "parent carries $influenceCells cell(s) but NONE from this observer's own lens " +
                            "(${(rankService ?: followersService)?.take(16)}...) — that service's cards are unprojected"
                    }

                    else -> {
                        "lens resolves and the parent carries its cell; a ranked read should return this subject"
                    }
                }

        fun line(): String =
            "trust-explain ${pubkey.take(16)}...: profiles=$profiles lists=$providerLists " +
                "lens(rank=${rankService?.take(16) ?: "-"}, followers=${followersService?.take(16) ?: "-"}) " +
                "pass=${passAgeSecs?.let { "${it}s" } ?: "-"} " +
                "cardsAbout=$cardsAbout parent=$parentExists cells=$influenceCells/$followerCells " +
                "fromLens(rank=${rankCellFromLens ?: "-"}, followers=${followersCellFromLens ?: "-"}) — $summary" +
                (if (partial) " [partial: read while part of the corpus was unreachable]" else "")
    }

    suspend fun explain(pubkey: String): Explanation {
        val acceptsPartial = currentCoroutineContext()[AcceptPartial] != null
        // Its own tracker, so [Explanation.partial] covers this call's reads and no other.
        val degraded = ServedDegraded()
        val explanation = withContext(degraded) { explainUnder(pubkey, acceptsPartial) { degraded.seen } }
        // Told to the caller's [PartialServed] too, as a served read tells it.
        if (explanation.partial) currentCoroutineContext()[PartialServed]?.served = true
        return explanation
    }

    private suspend fun explainUnder(
        pubkey: String,
        acceptsPartial: Boolean,
        servedPartial: () -> Boolean,
    ): Explanation {
        fun read(q: EventQuery) = if (acceptsPartial) q.copy(acceptsPartial = true) else q
        val profiles = index.search(read(EventQuery(kinds = listOf(0), authors = listOf(pubkey), limit = 1, headersOnly = true))).size
        // Live lists only, as the pass reads them: an expired 10040 not yet swept
        // would otherwise read as a pass that disagrees with it, which no
        // refresh can ever fix.
        val lists = index.search(read(EventQuery(kinds = listOf(TrustProviderListEvent.KIND), authors = listOf(pubkey), notExpiredAt = nowSecs(), limit = 1, headersOnly = true)))
        // The pass a served read resolves through: strict when it can be built, else (under
        // AcceptPartial, a node down, the cache cold) the one read from the lists that answered.
        val providers = if (acceptsPartial) recompute.servingProviderMap() else recompute.providerMap()
        val lens = providers.lensOf(pubkey)
        val stored = ProviderMap.providersOf(lists).lensOf(pubkey)
        val cards = index.search(read(EventQuery(kinds = listOf(UserAssertionEvent.KIND), tags = mapOf("d" to listOf(pubkey)), limit = MAX_CARDS, headersOnly = true))).size
        val parent = reputations.get(pubkey)
        return Explanation(
            pubkey = pubkey,
            profiles = profiles,
            providerLists = lists.size,
            rankService = lens.rank,
            followersService = lens.followers,
            cardsAbout = cards,
            parentExists = parent != null,
            influenceCells = parent?.influenceScores?.size ?: 0,
            followerCells = parent?.followerCounts?.size ?: 0,
            rankCellFromLens = lens.rank?.let { parent?.influenceScores?.get(ServiceKey(it)) },
            followersCellFromLens = lens.followers?.let { parent?.followerCounts?.get(ServiceKey(it)) },
            storedRankService = stored.rank,
            storedFollowersService = stored.followers,
            passAgeSecs = recompute.providerAgeSecs(),
            partial = providers.partial || servedPartial(),
        )
    }

    /** [lens]'s answer: the chain's facts, cheap enough to read per sign-in. */
    class Lens(
        val hasProviderList: Boolean,
        val rankService: String?,
        val followersService: String?,
        val storedRankService: String?,
        val storedFollowersService: String?,
        val rankServiceHasCards: Boolean?,
        val passAgeSecs: Long?,
    )

    /**
     * The LIGHT half of [explain]: the observer's stored list, both lenses
     * (cached pass and stored list), and whether the rank service has signed
     * anything here — three reads, each at most one document, where [explain]
     * also counts profiles and cards ABOUT the subject (up to [MAX_CARDS] full
     * documents) and reads its reputation parent. A sign-in notice runs this per
     * AUTH; the explanation is an operator's page.
     */
    suspend fun lens(pubkey: String): Lens {
        val lists = index.search(EventQuery(kinds = listOf(TrustProviderListEvent.KIND), authors = listOf(pubkey), notExpiredAt = nowSecs(), limit = 1, headersOnly = true))
        val cached = recompute.providerMap().lensOf(pubkey)
        val stored = ProviderMap.providersOf(lists).lensOf(pubkey)
        // The service the reads WILL use once the pass catches up: the stored
        // list's first rank provider, which is what [ProviderMap] resolves.
        val service = stored.rank ?: cached.rank
        val hasCards = service?.let { index.search(EventQuery(kinds = listOf(UserAssertionEvent.KIND), authors = listOf(it), limit = 1, headersOnly = true)).isNotEmpty() }
        return Lens(
            hasProviderList = lists.isNotEmpty(),
            rankService = cached.rank,
            followersService = cached.followers,
            storedRankService = stored.rank,
            storedFollowersService = stored.followers,
            rankServiceHasCards = hasCards,
            passAgeSecs = recompute.providerAgeSecs(),
        )
    }

    private companion object {
        /** Enough to say whether cards exist and roughly how many; this is a diagnostic, not a walk. */
        const val MAX_CARDS = 1000
    }
}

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
package com.nosfabrica.vespa.eventstore.engine.query
import com.nosfabrica.vespa.eventstore.engine.app.VespaApp
import com.nosfabrica.vespa.eventstore.engine.text.IndexableChars
import com.nosfabrica.vespa.eventstore.engine.text.NearText
import com.nosfabrica.vespa.eventstore.engine.text.StemText
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import java.io.ByteArrayInputStream
import java.util.zip.ZipInputStream
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class EventYqlTest {
    /**
     * THE TWO FORMS ARE ONE QUERY. Every text-free shape's JSON `select` where-node, rendered back
     * to YQL in [EventYql]'s own spelling, is exactly the where clause [EventYql.build] writes, so
     * a clause added to one and not the other fails here; SelectQueryIT reads the same shapes both
     * ways against a real Vespa. A read with free text, weights or an id prefix has no `select` form.
     */
    @Test
    fun `a text-free read's select form is its yql where clause`() {
        val a = "a1".repeat(32)
        val b = "B2".repeat(32)
        val shapes =
            listOf(
                EventQuery(limit = 10),
                EventQuery(kinds = listOf(1), limit = 10),
                EventQuery(kinds = listOf(1, 7, 30023), authors = listOf(a, b, a), limit = 50),
                EventQuery(ids = listOf(a, "not-hex", b)),
                EventQuery(owners = listOf(a), kinds = listOf(1059), limit = 20),
                EventQuery(kinds = listOf(1), tags = mapOf("t" to listOf("bitcoin")), limit = 10),
                EventQuery(kinds = listOf(1), tags = mapOf("t" to listOf("bitcoin", "nostr"), "p" to listOf(a)), limit = 10),
                EventQuery(tagsAll = mapOf("t" to listOf("a", "b")), tags = mapOf("e" to listOf(b)), limit = 10),
                EventQuery(tagsAll = mapOf("t" to listOf("only")), limit = 10),
                EventQuery(tags = mapOf("t" to listOf("x\u0001y", "z")), limit = 10),
                EventQuery(tags = mapOf("t" to listOf("a\uD83Db", "z", "\uD83D\uDD25")), limit = 10),
                EventQuery(kinds = listOf(1), since = 100, until = 200, notExpiredAt = 150, limit = 10),
                EventQuery(kinds = listOf(1), expiresBefore = 300),
                EventQuery(kinds = listOf(1), ranking = EventYql.RANK_RECENCY_GATED, observer = a, rankKey = a, minRank = 2.0, limit = 10),
            )
        for (q in shapes) {
            val vq = EventYql.build(q)!!
            val form = assertNotNull(vq.select, "text-free: $q")
            val where =
                vq.yql
                    .substringAfter(" from event where ")
                    .substringBefore(" order by ")
                    .substringBefore(" limit ")
            assertEquals(where, renderWhere(Json.parseToJsonElement(assertNotNull(form.where, "rendered: $q"))), "where: $q")
            assertEquals(vq.yql.contains(" order by created_at desc"), form.newestFirst, "order: $q")
            assertEquals(q.limit, form.limit, "limit: $q")
            assertEquals(EventYql.SUMMARY_FIELD_LIST, form.fields)
        }
        assertNull(EventYql.build(EventQuery(kinds = listOf(1), search = "bitcoin", limit = 10))!!.select)
        assertNull(EventYql.build(EventQuery(kinds = listOf(1), notSearch = listOf("spam"), limit = 10))!!.select)
        assertNull(EventYql.build(EventQuery(authorWeights = mapOf(a to 5), limit = 10))!!.select)
        assertNull(EventYql.build(EventQuery(idPrefix = "ab", limit = 10))!!.select)
        // A tag value's quote, backslash, tab, LF and CR are escaped, so the engine reads the value typed.
        val awkward = "a\"b\\c\td\ne\rf"
        val node = Json.parseToJsonElement(assertNotNull(EventYql.build(EventQuery(tags = mapOf("t" to listOf(awkward)), limit = 1))!!.select!!.where))
        assertEquals(
            "t:$awkward",
            node.jsonObject["contains"]!!
                .jsonArray[1]
                .jsonPrimitive.content,
        )
        // The summary rewrites carry the form along: every field of `nip01`, or the two attributes.
        val read = EventYql.build(EventQuery(kinds = listOf(1), limit = 10))!!
        assertNull(EventYql.onSummaryClass(read, eventSummary = true).select!!.fields)
        assertEquals(EventYql.ID_TIME_FIELDS, EventYql.idTimeOnly(read).select!!.fields)
    }

    /**
     * [EventYql]'s YQL spelling of a `select` where-node: the root's `and` is the clause list
     * (joined bare), a clause that is itself an `and` (tagsAll) is parenthesized, and a tag term
     * standing as a clause is parenthesized, as tagClause writes it; inside a group it is not.
     */
    private fun renderWhere(node: JsonElement): String {
        if (node is JsonPrimitive) return node.content
        val (op, arg) = node.jsonObject.entries.single()
        return if (op == "and") arg.jsonArray.joinToString(" and ") { renderClause(it, inGroup = false) } else renderClause(node, inGroup = false)
    }

    private fun renderClause(
        node: JsonElement,
        inGroup: Boolean,
    ): String {
        val (op, arg) = node.jsonObject.entries.single()
        val args = arg.jsonArray

        fun lit(e: JsonElement) = (e as JsonPrimitive).let { if (it.isString) "\"${it.content}\"" else it.content }
        return when (op) {
            "and" -> {
                "(" + args.joinToString(" and ") { renderClause(it, inGroup = true) } + ")"
            }

            "in" -> {
                "${args[0].jsonPrimitive.content} in (${args.drop(1).joinToString(", ", transform = ::lit)})"
            }

            "contains" -> {
                "${args[0].jsonPrimitive.content} contains ${lit(args[1])}".let { if (inGroup) it else "($it)" }
            }

            "range" -> {
                args[1]
                    .jsonObject.entries
                    .single()
                    .let { (cmp, v) -> "${args[0].jsonPrimitive.content} $cmp ${v.jsonPrimitive.content}" }
            }

            else -> {
                error("unknown select operator $op")
            }
        }
    }

    /**
     * A read with no free text names its language, so the query container skips detecting it; one
     * with search terms, phrases or exclusions does not, because there the language picks the
     * stemming. Every builder that writes filter clauses follows the same rule.
     */
    @Test
    fun `only a text-free read names its language`() {
        val key = "a1".repeat(32)
        val textFree =
            listOf(
                EventQuery(kinds = listOf(1), tags = mapOf("t" to listOf("bitcoin")), limit = 10),
                EventQuery(authors = listOf(key), limit = 10),
                EventQuery(ids = listOf(key)),
            )
        for (q in textFree) {
            assertEquals(EventYql.TEXT_FREE_LANGUAGE, EventYql.build(q)!!.params[EventYql.LANGUAGE], "read: $q")
            assertEquals(EventYql.TEXT_FREE_LANGUAGE, EventYql.buildCount(q)!!.params[EventYql.LANGUAGE], "count: $q")
        }
        assertEquals(EventYql.TEXT_FREE_LANGUAGE, EventYql.buildExistence(listOf(key))!!.params[EventYql.LANGUAGE])
        val withText =
            listOf(
                EventQuery(kinds = listOf(1), search = "bitcoin", limit = 10),
                EventQuery(kinds = listOf(1), phrases = listOf("proof of work"), limit = 10),
                EventQuery(kinds = listOf(1), notSearch = listOf("spam"), limit = 10),
            )
        for (q in withText) {
            assertNull(EventYql.build(q)!!.params[EventYql.LANGUAGE], "read: $q")
            assertNull(EventYql.buildCount(q)!!.params[EventYql.LANGUAGE], "count: $q")
        }
    }

    @Test
    fun `a multi-word search carries the typed words as a rank-only body phrase`() {
        // event.sd's body_phrase() needs the typed words ADJACENT in the query
        // tree, and the word groups interleave synthetic joined pairs between
        // them; the rank() item restores the run without changing recall.
        val lens = "c".repeat(64)

        fun search(
            text: String,
            kinds: List<Int> = emptyList(),
        ) = EventYql.build(EventQuery(search = text, kinds = kinds, observer = lens, minRank = 0.0))!!
        val multi = search("book of daniel")
        assertEquals(EventYql.RANK_SEARCH, multi.ranking)
        assertTrue(multi.yql.contains("rank(("), multi.yql)
        assertTrue(multi.yql.contains("""{label:"body_phrase",defaultIndex:"search_text",grammar:"phrase"}userInput(@bp)"""), multi.yql)
        assertEquals("book of daniel", multi.params["bp"])
        assertEquals("3", multi.params["ranking.features.query(phrase_terms)"])
        // The threshold is the phrase's TOKENS, not its words: "don't" is two.
        assertEquals("3", search("don't trust").params["ranking.features.query(phrase_terms)"])

        // One word has no order to keep, and a body-less kind has no body.
        val single = search("daniel")
        assertFalse(single.yql.contains("body_phrase"), single.yql)
        assertFalse("bp" in single.params)
        assertFalse(search("book of daniel", listOf(EventYql.BODYLESS_KINDS.first())).yql.contains("body_phrase"))

        // A phrase Vespa refuses (one word six times in a row: a 400 for the
        // whole REQ) gets no rank-only item rather than a failed search.
        assertFalse(search("x no no no no no no").yql.contains("body_phrase"))

        // Only the `search` profile reads it. Anywhere else it is a search_text
        // term that moves bm25 (an unlensed `text` page reordered) or a
        // positional iterator a count or an id walk pays for nothing.
        val text = EventYql.build(EventQuery(search = "book of daniel"))!!
        assertEquals(EventYql.RANK_TEXT, text.ranking)
        assertFalse(text.yql.contains("body_phrase"), text.yql)
        assertFalse(EventYql.buildCount(EventQuery(search = "book of daniel", observer = lens, minRank = 0.0))!!.yql.contains("body_phrase"))
        assertFalse(EventYql.buildIdTime(EventQuery(search = "book of daniel", kinds = listOf(1)))!!.yql.contains("body_phrase"))
    }

    @Test
    fun `a multi-word search carries the phrase band's title and name phrases and weighted joined term`() {
        // event.sd's phrase_match(): the phrase in a body, a title, a name, or joined
        // ("pico8") anywhere on the phrase surface — all rank-only, all on the
        // `search` profile only, all beside the body phrase in one rank().
        val lens = "c".repeat(64)

        fun search(
            text: String,
            kinds: List<Int> = emptyList(),
        ) = EventYql.build(EventQuery(search = text, kinds = kinds, observer = lens, minRank = 0.0))!!
        val pico = search("Pico 8")
        val title = """({label:"title_phrase",defaultIndex:"search_primary",grammar:"phrase"}userInput(@bp))"""
        val joined = """(${EventYql.PHRASE_SURFACE} contains ({label:"joined_phrase",weight:${EventYql.JOINED_PHRASE_WEIGHT}}@wj))"""
        val name = """({label:"name_phrase",defaultIndex:"${EventYql.NAME_SURFACE}",grammar:"phrase"}userInput(@bp))"""
        assertTrue(pico.yql.contains(title), pico.yql)
        assertTrue(pico.yql.contains(name), pico.yql)
        assertTrue(pico.yql.contains(joined), pico.yql)
        assertEquals("Pico8", pico.params["wj"])
        assertEquals("2", pico.params["ranking.features.query(phrase_terms)"])

        // A title exists where a body does not: the body-less kinds keep the
        // title phrase and the joined term, and only lose the body phrase.
        val bodyless = search("Pico 8", listOf(EventYql.BODYLESS_KINDS.first()))
        assertFalse(bodyless.yql.contains("body_phrase"), bodyless.yql)
        assertTrue(bodyless.yql.contains(title), bodyless.yql)
        assertTrue(bodyless.yql.contains(joined), bodyless.yql)

        // A joined word Vespa would cut in two is never sent: a `contains` term
        // is not tokenized, so "don'ttrust" could not match what a body holds.
        val punctuated = search("don't trust")
        assertTrue(punctuated.yql.contains(title), punctuated.yql)
        assertFalse(punctuated.yql.contains("joined_phrase"), punctuated.yql)

        // 3+ words also send the phrase with ONE adjacent pair joined, each as a
        // weighted positional phrase, and the share event.sd's pair_phrase_in()
        // reads; two words have only the fully joined term.
        val paper = search("bitcoin white paper")
        val pairItem = Regex("""\(phrase_surface contains \(\{label:"pair_phrase",weight:${EventYql.PAIR_PHRASE_WEIGHT}\}phrase\(([^)]*)\)\)\)""")
        val pairs = pairItem.findAll(paper.yql).map { m -> m.groupValues[1].split(", ").map { paper.params.getValue(it.removePrefix("@")) } }.toList()
        assertEquals(listOf(listOf("bitcoinwhite", "paper"), listOf("bitcoin", "whitepaper")), pairs)
        val heavy = EventYql.JOINED_PHRASE_WEIGHT + 2.0 * EventYql.PAIR_PHRASE_WEIGHT
        assertEquals(0.5 * EventYql.PAIR_PHRASE_WEIGHT / heavy, paper.params.getValue("ranking.features.query(pair_share)").toDouble(), 1e-12)
        assertFalse(pico.yql.contains("pair_phrase"), pico.yql)
        assertNull(pico.params["ranking.features.query(pair_share)"])

        // A last word still being typed is no phrase: "Vitor P" is a name half
        // typed, not "vitor" then the token "p". A digit is a whole word, as is
        // a word past the prefix floor.
        val typing = search("Vitor P")
        for (label in listOf("body_phrase", "title_phrase", "name_phrase", "joined_phrase")) assertFalse(typing.yql.contains(label), typing.yql)
        assertNull(typing.params["ranking.features.query(phrase_terms)"])
        assertTrue(search("Vitor Pam").yql.contains(title))
        assertTrue(search("web 3").yql.contains(title))

        // One word has no phrase; other profiles and reads carry none of it.
        assertFalse(search("pico").yql.contains("title_phrase"))
        assertFalse(EventYql.build(EventQuery(search = "Pico 8"))!!.yql.contains("joined_phrase"))
        assertFalse(EventYql.buildCount(EventQuery(search = "Pico 8", observer = lens, minRank = 0.0))!!.yql.contains("title_phrase"))
    }

    @Test
    fun `phraseTokens counts what Vespa's tokenizer cuts, erring only high`() {
        // Each row read off Vespa's own query tokenization (2026-10-23).
        assertEquals(3, EventYql.phraseTokens("book of daniel"))
        assertEquals(3, EventYql.phraseTokens("don't trust")) // don t trust
        assertEquals(3, EventYql.phraseTokens("e-cash wallet")) // e cash wallet
        assertEquals(3, EventYql.phraseTokens("21.5 million")) // 21 5 million
        assertEquals(3, EventYql.phraseTokens("foo_bar baz")) // foo bar baz
        assertEquals(2, EventYql.phraseTokens("#nostr tips")) // nostr tips
        // A run of letters, digits and marks is one token in any script.
        assertEquals(2, EventYql.phraseTokens("web3 wallet"))
        assertEquals(2, EventYql.phraseTokens("bitcoin比特币 x"))
        assertEquals(2, EventYql.phraseTokens("café crème"))
        assertEquals(2, EventYql.phraseTokens("नमस्ते दुनिया"))
        // An emoji is a token of its own; a symbol is never under-counted.
        assertEquals(2, EventYql.phraseTokens("🔥 bitcoin"))
        assertTrue(EventYql.phraseTokens("❤️ nostr") >= 2)
    }

    /**
     * THE ID WALK NEVER RANKS ON A MATCH-PHASE PROFILE — the load-bearing fact
     * under the whole partial-answer ladder, and nothing pinned it. A plain walk
     * is `unranked`; a LENSED one is `recency_gated_exact` (the next test), which
     * declares no match-phase either, so the argument below covers both.
     *
     * `unranked` is Vespa's built-in no-scoring profile and `event.sd` declares
     * `match-phase` on `recency` and `recency_gated` alone, so a SCHEMA cut
     * cannot reach an id walk — measured against a real Vespa at 120,000
     * matches, six times the 20,000 max-hits that cut `recency` to 19%
     * coverage on the identical window, and it came back at 100%.
     *
     * That was not the only cut there is: Vespa's query-time sorting degrader
     * reaches `unranked` through the `order by` alone, and the walk opts out
     * of it separately (the next test). This one pins the profile; the next
     * pins the flag; the halving budget in `VespaEventIndex` is insurance
     * behind both.
     */
    @Test
    fun `the id walk ranks unranked, whatever an ungated query asks for`() {
        val shapes =
            listOf(
                EventQuery(kinds = listOf(1)),
                EventQuery(kinds = listOf(1), limit = 100_000),
                EventQuery(authors = listOf("a1".repeat(32)), since = 1, until = 2),
                EventQuery(kinds = listOf(30382), authors = listOf("b2".repeat(32))),
                EventQuery(kinds = listOf(1), minRank = 50.0),
                // A gated profile with no observer is pure recency: nothing to gate.
                EventQuery(kinds = listOf(1), ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0),
                // include:spam's floor of 0 admits every author: nothing to gate.
                EventQuery(kinds = listOf(1), ranking = EventYql.RANK_DESC, observer = "c".repeat(64), minRank = 0.0),
                // sort:text reads no lens.
                EventQuery(kinds = listOf(1), ranking = EventYql.RANK_TEXT, observer = "c".repeat(64), minRank = 2.0),
            )
        shapes.forEach { q ->
            assertEquals(EventYql.RANK_UNRANKED, EventYql.buildIdTime(q, withDTag = false)!!.ranking, "id walk of $q")
            assertEquals(EventYql.RANK_UNRANKED, EventYql.buildIdTime(q, withDTag = true)!!.ranking, "d-tag id walk of $q")
        }
    }

    /**
     * A LENSED WALK GATES. The walk is how a query's whole id set leaves the
     * engine — a NIP-77 snapshot above all — and on `unranked` an observer-gated
     * read walked every author its lens drops. It runs on the gated FULL-SCAN
     * profile (no match-phase to cut the walk), carries the lens and the floor,
     * keeps the `order by` the cursor pages on, and ships no text features the
     * standalone profile never declares.
     */
    @Test
    fun `a lensed id walk runs on the gated full-scan profile, with its lens`() {
        val service = "5e".repeat(32)
        listOf(EventYql.RANK_RECENCY_GATED, EventYql.RANK_RECENCY_GATED_EXACT, EventYql.RANK_DESC, EventYql.RANK_ASC, EventYql.RANK_FOLLOWERS).forEach { profile ->
            val q = EventQuery(kinds = listOf(1), ranking = profile, observer = "c".repeat(64), rankKey = service, followersKey = service, minRank = 50.0, limit = 1000)
            listOf(false, true).forEach { withDTag ->
                val walk = assertNotNull(EventYql.buildIdTime(q, withDTag = withDTag))
                assertEquals(EventYql.RANK_RECENCY_GATED_EXACT, walk.ranking, "$profile, withDTag=$withDTag")
                assertEquals("{$service:1.0}", walk.params["ranking.features.query(user_q)"])
                assertEquals("50.0", walk.params["ranking.features.query(min_rank)"])
                assertTrue(walk.yql.endsWith(" order by created_at desc limit 1000"), walk.yql)
                assertEquals(EventYql.SORT_DEGRADING_OFF, walk.params[EventYql.SORT_DEGRADING])
            }
        }
        // An unresolved lens is "trusts nobody", as in every other gated read.
        val unresolved = assertNotNull(EventYql.buildIdTime(EventQuery(kinds = listOf(1), ranking = EventYql.RANK_RECENCY_GATED, observer = "c".repeat(64), minRank = 2.0)))
        assertEquals("{}", unresolved.params["ranking.features.query(user_q)"])
        assertTrue(EventYql.walksGated(EventQuery(ranking = EventYql.RANK_RECENCY_GATED, observer = "c".repeat(64), minRank = 2.0)))
        assertFalse(EventYql.walksGated(EventQuery(ranking = EventYql.RANK_RECENCY_GATED, observer = "c".repeat(64), minRank = 2.0, search = "pizza")), "a searching read is not a walk")
        assertFalse(EventYql.walksGated(EventQuery(ranking = EventYql.RANK_RECENCY_GATED, observer = "c".repeat(64), minRank = 0.0)), "a floor of 0 gates nobody")
    }

    /**
     * A WALK'S ID QUERY KEEPS THE READ'S PARTIAL ALLOWANCE. A streamed read walks its tail with
     * these queries; one built without the allowance refused, mid-page, an answer the same read
     * accepts through the list path. A snapshot never sets it, so it stays strict.
     */
    @Test
    fun `buildIdTime carries acceptsPartial`() {
        val q = EventQuery(kinds = listOf(30382), authors = listOf("c".repeat(64)))
        assertTrue(assertNotNull(EventYql.buildIdTime(q.copy(acceptsPartial = true))).acceptsPartial)
        assertFalse(assertNotNull(EventYql.buildIdTime(q)).acceptsPartial)
    }

    /**
     * WHO IS GATED — one rule, read by the page, the walk, the snapshot and a
     * relay's live gate alike, so the four cannot disagree about an author.
     */
    @Test
    fun `gateFloor is the floor a lens enforces, and null where nothing is gated`() {
        val o = "c".repeat(64)
        val gated =
            mapOf(
                "recency gated" to EventQuery(ranking = EventYql.RANK_RECENCY_GATED, observer = o, minRank = 2.0),
                "recency gated exact" to EventQuery(ranking = EventYql.RANK_RECENCY_GATED_EXACT, observer = o, minRank = 2.0),
                "sort:rank" to EventQuery(ranking = EventYql.RANK_DESC, observer = o, minRank = 2.0),
                "sort:rank:asc" to EventQuery(ranking = EventYql.RANK_ASC, observer = o, minRank = 2.0),
                "sort:followers" to EventQuery(ranking = EventYql.RANK_FOLLOWERS, observer = o, minRank = 2.0),
                "the default search profile" to EventQuery(search = "pizza", observer = o, minRank = 2.0),
            )
        gated.forEach { (name, q) -> assertEquals(2.0, EventYql.gateFloor(q), name) }
        val ungated =
            mapOf(
                "no observer" to EventQuery(ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0),
                "a non-hex observer" to EventQuery(ranking = EventYql.RANK_RECENCY_GATED, observer = "npub1", minRank = 2.0),
                "no floor" to EventQuery(ranking = EventYql.RANK_DESC, observer = o),
                "include:spam's floor of 0" to EventQuery(search = "pizza", observer = o, minRank = 0.0),
                "sort:text" to EventQuery(search = "pizza", ranking = EventYql.RANK_TEXT, observer = o, minRank = 2.0),
                "plain recall" to EventQuery(kinds = listOf(1), observer = o, minRank = 2.0),
            )
        ungated.forEach { (name, q) -> assertNull(EventYql.gateFloor(q), name) }
    }

    /**
     * WHAT READS NO LENS IS THE SAME REQUEST FOR EVERY CALLER. The store resolves a lens only where
     * [EventYql.readsLens] holds, so wherever it does not, every builder must send exactly the request
     * it would send with no observer and no resolved lens — else that skipped resolution would change
     * an answer. A matrix of query shapes, each built with a lens and without one; and the other way
     * round, the predicate is not vacuous: a gated read and a search are lens reads.
     */
    @Test
    fun `a query that reads no lens compiles the same whoever the observer is`() {
        val o = "c".repeat(64)
        val shapes =
            buildList {
                for (ranking in listOf(null, EventYql.RANK_UNRANKED, EventYql.RANK_RECENCY, EventYql.RANK_RECENCY_GATED, EventYql.RANK_RECENCY_GATED_EXACT, EventYql.RANK_DESC, EventYql.RANK_ASC, EventYql.RANK_FOLLOWERS, EventYql.RANK_TEXT, EventYql.RANK_SEARCH)) {
                    for (search in listOf(null, "", "pizza")) {
                        for (phrases in listOf(emptyList(), listOf("pizza pie"))) {
                            for (minRank in listOf(null, 0.0, 2.0)) {
                                for (limit in listOf(null, 5)) {
                                    // A recent `until` and an old one: the recency profile keys on it.
                                    for (until in listOf(null, 1_000L)) {
                                        add(EventQuery(kinds = listOf(1, 9735), until = until, ranking = ranking, search = search, phrases = phrases, notSearch = listOf("spam"), minRank = minRank, limit = limit, includeSpam = minRank == 0.0))
                                    }
                                }
                            }
                        }
                    }
                }
            }
        val keys = listOf("e:" + "d".repeat(64))
        val builders: List<Pair<String, (EventQuery) -> Any?>> =
            listOf(
                "build" to EventYql::build,
                "buildIdTime" to { q -> EventYql.buildIdTime(q) },
                "buildIdTime(withDTag)" to { q -> EventYql.buildIdTime(q, withDTag = true) },
                "buildCount" to EventYql::buildCount,
                "countProfileOf" to EventYql::countProfileOf,
                "buildDistinctAuthors" to EventYql::buildDistinctAuthors,
                "buildDistinctTagValues" to EventYql::buildDistinctTagValues,
                "buildLinkPeople" to { q -> EventYql.buildLinkPeople(keys, q) },
                "buildLinkZaps" to { q -> EventYql.buildLinkZaps(keys, q) },
                "memberProfileOf" to EventYql::memberProfileOf,
                "usesGatedMatchPhase" to EventYql::usesGatedMatchPhase,
            )
        var unread = 0
        for (bare in shapes) {
            val lensed = bare.copy(observer = o, rankKey = "5e".repeat(32), followersKey = "5f".repeat(32))
            if (EventYql.readsLens(lensed)) continue
            unread++
            for ((name, build) in builders) assertEquals(build(bare), build(lensed), "$name differs under a lens it does not read: $bare")
        }
        assertEquals(12, unread, "the matrix exercises the unread side")
        val o2 = EventQuery(kinds = listOf(1), observer = o, rankKey = "5e".repeat(32))
        assertTrue(EventYql.readsLens(o2.copy(ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0)), "the observer gate")
        assertTrue(EventYql.readsLens(o2.copy(search = "pizza")), "a search ranks through the lens")
        assertTrue(EventYql.readsLens(o2.copy(phrases = listOf("pizza pie"))), "a phrase is a search")
        assertTrue(EventYql.readsLens(o2.copy(ranking = EventYql.RANK_DESC)), "a trust sort")
        assertFalse(EventYql.readsLens(o2), "plain recall with the floor waived")
        assertFalse(EventYql.readsLens(o2.copy(notSearch = listOf("spam"))), "exclusions alone are recall")
    }

    /** A limit'd walk is the page only where the page is the newest N. */
    @Test
    fun `walksInOrder holds for recency reads and not for rankings`() {
        val o = "c".repeat(64)
        assertTrue(EventYql.walksInOrder(EventQuery(kinds = listOf(1))))
        assertTrue(EventYql.walksInOrder(EventQuery(ranking = EventYql.RANK_RECENCY_GATED, observer = o, minRank = 2.0)))
        assertFalse(EventYql.walksInOrder(EventQuery(ranking = EventYql.RANK_DESC, observer = o, minRank = 2.0)), "a trust sort's first N are its most trusted")
        assertFalse(EventYql.walksInOrder(EventQuery(search = "pizza")), "a search's are its most relevant")
    }

    /**
     * THE ID WALK TURNS THE ENGINE'S OWN CUT OFF, AND NOTHING ELSE DOES.
     *
     * Vespa degrades any query whose primary sort key is a single-value
     * numeric fast-search attribute, on every profile — `unranked` included —
     * unless the request says `sorting.degrading=false`. Staging measured the
     * walk's 30-day page at 3% coverage without it and 100% with it
     * ([EventYql.SORT_DEGRADING] carries the table). The client refuses every
     * cut on `unranked`, so a walk that forgot the flag would not fail here: it
     * would refuse, halve six times and read the document store, which is
     * what 15 to 19 scans an hour looked like.
     *
     * The EXACT string is asserted, on both projections, because a misspelt
     * parameter name is silently ignored by Vespa and looks exactly like this
     * fix on every unit test but this one.
     *
     * And it travels WITH the sort, nowhere else: the plain recall keeps the
     * same `order by` on `unranked` by decision (the constant's doc says
     * why), the recency profiles keep their schema cut, and the unsorted
     * shapes have nothing to opt out of.
     */
    @Test
    fun `the id walk opts out of the sorting degrader, and nothing else does`() {
        val now = 1_800_000_000L
        val walked = EventQuery(kinds = listOf(1), since = now - 2_592_000, until = now)
        listOf(false, true).forEach { withDTag ->
            val q = assertNotNull(EventYql.buildIdTime(walked, withDTag = withDTag))
            assertEquals(EventYql.SORT_DEGRADING_OFF, q.params[EventYql.SORT_DEGRADING], "id walk, withDTag=$withDTag")
            assertEquals("false", q.params["sorting.degrading"], "the wire name, spelt out: withDTag=$withDTag")
            assertTrue(q.yql.endsWith(" order by created_at desc"), "the flag rides with the sort it disarms: ${q.yql}")
        }

        val unsent =
            mapOf(
                "unranked recall, unbounded" to EventYql.build(EventQuery(kinds = listOf(1))),
                "unranked recall, deep until" to EventYql.build(EventQuery(kinds = listOf(1), limit = 50, until = now - 7_776_000, nowSecs = now)),
                "recency recall" to EventYql.build(EventQuery(kinds = listOf(1), limit = 50, nowSecs = now)),
                "text search" to EventYql.build(EventQuery(kinds = listOf(1), search = "bitcoin", limit = 50)),
                "count" to EventYql.buildCount(EventQuery(kinds = listOf(1))),
                "distinct authors" to EventYql.buildDistinctAuthors(EventQuery(kinds = listOf(1))),
                "existence" to EventYql.buildExistence(listOf("ab".repeat(32))),
            )
        unsent.forEach { (name, q) ->
            assertNull(assertNotNull(q, name).params[EventYql.SORT_DEGRADING], "$name must not carry the walk's flag")
        }
        assertEquals(EventYql.RANK_RECENCY, unsent.getValue("recency recall")!!.ranking, "the recency control must actually be recency")
        assertEquals(EventYql.RANK_UNRANKED, unsent.getValue("unranked recall, deep until")!!.ranking, "the deep-until control must actually be unranked")
    }

    /**
     * THE SHAPE MUST NAME THE CLAUSES THE QUERY ACTUALLY CARRIED.
     *
     * It used to be recovered from the yql by substring search, against a table
     * of markers that were guesses at the emitted syntax — and three of them
     * ("id contains", "pubkey contains", "kind =") matched nothing this builder
     * has ever written, because `hexIn` always emits `in (…)`. So an id recall,
     * a single-author recall and a multi-value tag recall (the OR form compiles
     * to `tag_index in (…)`, and only the AND/single form says `contains`) all
     * recorded as shapeless — leaving the degraded-read tally silent about
     * exactly the shapes an operator diagnoses a cut match set from.
     *
     * These four are the ones the markers missed. Asserted through `build`,
     * because the property is what the BUILDER carries out, not what a helper
     * computes.
     */
    @Test
    fun `the query's shape names the clauses the old marker table could not see`() {
        assertEquals("ids", EventYql.build(EventQuery(ids = listOf("a1".repeat(32))))!!.shape, "an id recall is id-shaped")
        assertEquals("authors", EventYql.build(EventQuery(authors = listOf("b2".repeat(32))))!!.shape, "one author is still an author clause")
        assertEquals(
            "kinds,tags",
            EventYql.build(EventQuery(kinds = listOf(1), tags = mapOf("e" to listOf("c3".repeat(32), "d4".repeat(32)))))!!.shape,
            "a multi-value tag compiles to `in (…)` and must still read as a tag clause",
        )
        assertEquals("ids", EventYql.buildExistence(listOf("e5".repeat(32)))!!.shape, "the dedup probe is the id shape too")
    }

    /** Values never reach the shape — it is a counter key, and a yql holds what somebody searched for. */
    @Test
    fun `the shape carries clause kinds and never their values`() {
        val q = EventYql.build(EventQuery(kinds = listOf(1), authors = listOf("f6".repeat(32)), search = "bitcoin", since = 10, until = 20))!!
        assertEquals("kinds,authors,search,since,until", q.shape)
        assertFalse("bitcoin" in q.shape, "a search term must never reach a counter key")
        assertFalse("f6" in q.shape, "nor a pubkey")
    }

    /** No clause worth naming is a shape of its own, not an empty string. */
    @Test
    fun `an unconstrained query is plain`() {
        assertEquals(SHAPE_PLAIN, EventYql.build(EventQuery())!!.shape)
    }

    private val hexA = "a".repeat(64)
    private val hexB = "b".repeat(64)
    private val hexC = "c".repeat(64)

    @Test
    fun `no constraints is a match-all ordered by recency`() {
        val q = EventYql.build(EventQuery())!!
        assertEquals("select ${EventYql.SUMMARY_FIELDS} from event where true order by created_at desc", q.yql)
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        // Nothing but the match-thread opt-out (plain recall is the shape the
        // cluster's thread ceiling is NOT meant for, EventYql.MATCH_THREADS) and
        // the named language of a read with no text (EventYql.LANGUAGE).
        assertEquals(mapOf(EventYql.LANGUAGE to EventYql.TEXT_FREE_LANGUAGE, EventYql.MATCH_THREADS to EventYql.SINGLE_MATCH_THREAD), q.params)
    }

    @Test
    fun `full filter maps every field`() {
        val q =
            EventYql.build(
                EventQuery(
                    kinds = listOf(0, 30382),
                    authors = listOf(hexA),
                    tags = mapOf("p" to listOf(hexB)),
                    since = 100,
                    until = 200,
                    limit = 50,
                ),
            )!!
        assertEquals(
            "select ${EventYql.SUMMARY_FIELDS} from event where kind in (0, 30382) and pubkey in (\"$hexA\") " +
                "and (tag_index contains \"p:$hexB\") and created_at >= 100 and created_at <= 200 " +
                "order by created_at desc limit 50",
            q.yql,
        )
    }

    @Test
    fun `a weighted recall goes out as dotProduct, carrying each key's number`() {
        val q =
            EventYql.build(
                EventQuery(
                    kinds = listOf(0),
                    authorWeights = mapOf(hexA to 87, hexB to 0),
                    ranking = EventYql.RANK_SPLICED_MEMBER,
                ),
            )!!
        // dotProduct, NOT weightedSet: measured against a real Vespa, both
        // recall exactly these keys on a single-value fast-search attribute and
        // only dotProduct sets rawScore — with weightedSet every matched
        // document reads 0 and the per-key number is lost. A ZERO weight is
        // kept: it recalls its document and scores it zero, which is what a
        // publisher who wrote 0 said.
        assertEquals(
            "select ${EventYql.SUMMARY_FIELDS} from event where kind in (0) " +
                "and dotProduct(pubkey, {\"$hexA\": 87, \"$hexB\": 0})",
            q.yql,
        )
        assertEquals(EventYql.RANK_SPLICED_MEMBER, q.ranking)
    }

    @Test
    fun `a weighted recall of ids keys the id attribute, and invalid keys cannot match`() {
        val ids = EventYql.build(EventQuery(idWeights = mapOf(hexA to 40), ranking = EventYql.RANK_SPLICED_MEMBER))!!
        assertTrue(ids.yql.contains("dotProduct(id, {\"$hexA\": 40})"), ids.yql)

        // Same unsatisfiability rule the unweighted key clauses follow: a
        // constraint whose every key is invalid can match nothing, and that is
        // a null query rather than an unconstrained one.
        assertNull(EventYql.build(EventQuery(authorWeights = mapOf("not-hex" to 50))))
    }

    @Test
    fun `existence queries are summary-free — dedup class, no order, no limit`() {
        val q = EventYql.buildExistence(listOf(hexA.uppercase(), hexB, hexB, "invalid"))!!
        // Order and limit are deliberately absent: membership is unordered, and
        // an existence answer must be complete. Ids normalize (lowercase, dedup)
        // exactly as hexIn does for build().
        assertEquals("select id from event where id in (\"$hexA\", \"$hexB\")", q.yql)
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        assertEquals(EventYql.SUMMARY_DEDUP, q.params["presentation.summary"])
        assertNull(EventYql.buildExistence(listOf("not-hex", "")), "no valid id = unsatisfiable, never a wire query")
        assertNull(EventYql.buildExistence(emptyList()))
    }

    @Test
    fun `search words go out-of-band and switch the default ranking on`() {
        val q = EventYql.build(EventQuery(kinds = listOf(0), search = "vitor pamplona"))!!
        assertTrue(q.yql.startsWith("select ${EventYql.SUMMARY_FIELDS} from event where kind in (0) and (((("), q.yql)
        assertEquals("vitor", q.params["w0"])
        assertEquals("pamplona", q.params["w1"])
        assertEquals("vitorpamplona", q.params["wj"], "two words get the joined-CamelCase variant")
        assertFalse("wp0" in q.params, "adjacent pairs only appear from three words up")
        assertEquals("2.0", q.params["ranking.features.query(w_gram)"], "no short word: normal gram weight")
        assertEquals(EventYql.RANK_TEXT, q.ranking, "no observer: search defaults to pure text")
        assertFalse("order by" in q.yql, "ranked queries must not force recency order")
    }

    @Test
    fun `multi-word queries AND the word groups and the joined variant satisfies them all`() {
        // Every word must be present somewhere on the doc — "vitor pamplona"
        // must stop recalling every vitor and every pamplona. Each word's own
        // group keeps its full matcher set (exact/prefix/fuzzy/grams), so a
        // typo'd word still counts as present.
        val two = EventYql.build(EventQuery(search = "vitor pamplona"))!!
        assertTrue(") and (({defaultIndex:\"name\",label:\"mtch_exact\"}userInput(@w1))" in two.yql, two.yql)
        // The joined variant covers both words at once, so it ORs against the
        // whole conjunction — ((w0-group and w1-group) or wj-group) — and its
        // group is emitted exactly once (duplicates would inflate matchCount).
        assertTrue(") or (({defaultIndex:\"name\",label:\"mtch_exact\"}userInput(@wj))" in two.yql, two.yql)
        val wjExact = Regex(Regex.escape("({defaultIndex:\"name\",label:\"mtch_exact\"}userInput(@wj))"))
        assertEquals(1, wjExact.findAll(two.yql).count(), "the joined variant is hoisted, not repeated per word")

        // A pair concatenation stands in for exactly ITS two words: it rides
        // inside both adjacent words' requirements and nowhere else.
        val three = EventYql.build(EventQuery(search = "john carvalho dev"))!!
        val wp0Exact = Regex(Regex.escape("({defaultIndex:\"name\",label:\"mtch_exact\"}userInput(@wp0))"))
        assertEquals(2, wp0Exact.findAll(three.yql).count(), "a pair covers its two words, not the third")
        assertEquals(1, wjExact.findAll(three.yql).count())
    }

    @Test
    fun `words nothing indexes cannot be required, and an emoji is not one of them`() {
        // Tokenization erases "₿" (a currency sign) from every matcher's view
        // — userInput emits no term, a query of only such terms is an HTTP 400
        // (NullItem). Under the AND'd word groups an empty requirement would
        // surrender the whole conjunction, so the builder drops the word —
        // mirroring what indexing did to the doc side.
        val q = EventYql.build(EventQuery(search = "vitor ₿"))!!
        assertEquals("vitor", q.params["w0"])
        assertFalse("w1" in q.params, "the symbol word must not become a requirement")
        assertFalse("wj" in q.params, "one matchable word left: no joined variant")
        // A query that is ONLY such words asked for something no index holds.
        assertNull(EventYql.build(EventQuery(search = "₿ ∞ # //")))
        // Non-ASCII LETTERS are matchable — the filter is not an ASCII gate.
        assertEquals("中村", EventYql.build(EventQuery(search = "中村 ₿"))!!.params["w0"])
        // An EMOJI is indexed (Vespa 8.763 holds every So code point as a term),
        // so it is required like a word — exact clauses only: the near and gram
        // fields hold letters and digits, and would only spend a walk on it.
        val bolt = EventYql.build(EventQuery(search = "zap ⚡"))!!
        assertEquals("⚡", bolt.params["w1"])
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w1))" in bolt.yql, bolt.yql)
        assertFalse("fw1" in bolt.params, "no near clauses for a word with no letter")
        val alone = EventYql.build(EventQuery(search = "🔥"))!!
        assertEquals("🔥", alone.params["w0"])
        assertFalse("contains ({prefix:true}@fw0)" in alone.yql, alone.yql)
    }

    @Test
    fun `quoted phrases emit required phrase clauses and rank like search text`() {
        val q = EventYql.build(EventQuery(search = "cat", phrases = listOf("new york", "e-cash")))!!
        // One self-contained REQUIRED phrase term per entry — exact and
        // adjacent, none of the loose words' prefix/fuzzy/gram reach.
        assertTrue("""({defaultIndex:"default",grammar:"phrase"}userInput(@p0))""" in q.yql, q.yql)
        assertTrue("""({defaultIndex:"default",grammar:"phrase"}userInput(@p1))""" in q.yql, q.yql)
        assertEquals("new york", q.params["p0"])
        assertEquals("e-cash", q.params["p1"])
        // Exact-only, proven by reference count: each phrase parameter appears
        // in exactly its one pinned clause — no fuzzy/prefix/gram matcher may
        // cite it anywhere else. (A bare `fuzzy(@p` absence check would also
        // pass if phrases were wrongly routed through the word groups, which
        // name their params @w…, so it proves nothing.)
        assertEquals(1, Regex(Regex.escape("@p0")).findAll(q.yql).count())
        assertEquals(1, Regex(Regex.escape("@p1")).findAll(q.yql).count())

        // A phrase-only query is a SEARCH: relevance-ranked, never recency recall.
        val alone = EventYql.build(EventQuery(phrases = listOf("new york")))!!
        assertEquals(EventYql.RANK_TEXT, alone.ranking)
        assertFalse("order by" in alone.yql, "ranked queries must not force recency order")
        assertEquals(EventYql.RANK_SEARCH, EventYql.build(EventQuery(phrases = listOf("new york"), observer = hexA))!!.ranking)
    }

    @Test
    fun `an all-erased phrase is an unsatisfiable requirement`() {
        // Same rule as loose words ("₿" alone), OPPOSITE of notSearch: a
        // REQUIRED phrase no index can hold provably matches nothing —
        // dropping it instead would silently flip the query into match-all.
        assertNull(EventYql.build(EventQuery(phrases = listOf("₿"))))
        assertNull(EventYql.build(EventQuery(search = "vitor", phrases = listOf("₿ //"))))
        // A partially-erased phrase rides raw: Vespa's tokenizer drops what
        // indexing dropped, so the emitted phrase equals what docs hold.
        assertEquals("new ₿ york", EventYql.build(EventQuery(phrases = listOf("new ₿ york")))!!.params["p0"])
        // An emoji-only phrase is a real requirement: the engine indexes it.
        assertEquals("⚡⚡", EventYql.build(EventQuery(phrases = listOf("⚡⚡")))!!.params["p0"])
    }

    /**
     * Each quoted phrase and each exclusion is a clause of its own, so thousands of them built a
     * query without bound beside the capped words. They are cut to [PhraseRuns.MAX_PHRASES]
     * phrases of [PhraseRuns.MAX_PHRASE_TOKENS] tokens, and [PhraseRuns.MAX_EXCLUSIONS]
     * exclusions of no more than that, the first ones kept.
     */
    @Test
    fun `phrases and exclusions are capped in number and length, keeping the first`() {
        fun size(q: VespaQuery) = q.yql.length + q.params.entries.sumOf { it.key.length + it.value.length }
        val phrases = (0 until 5_000).map { "p$it q$it" }
        val exclusions = (0 until 5_000).map { "x$it" }
        val q = EventYql.build(EventQuery(search = "bitcoin", phrases = phrases, notSearch = exclusions, limit = 50))!!
        assertTrue(size(q) < 64 * 1024, "5,000 phrases and 5,000 exclusions built ${size(q)} chars")
        assertEquals("p0 q0", q.params["p0"])
        assertNotNull(q.params["p${PhraseRuns.MAX_PHRASES - 1}"])
        assertNull(q.params["p${PhraseRuns.MAX_PHRASES}"])
        assertEquals("x0", q.params["n0"])
        assertNotNull(q.params["n${PhraseRuns.MAX_EXCLUSIONS - 1}"])
        assertNull(q.params["n${PhraseRuns.MAX_EXCLUSIONS}"])
        assertEquals((1 + PhraseRuns.MAX_PHRASES).toString(), q.params["ranking.features.query(n_words)"])

        // A long phrase is cut at a token: a looser requirement, still in order.
        val sentence = (1..1_000).joinToString(" ") { "t$it" }
        val cut = EventYql.build(EventQuery(phrases = listOf(sentence)))!!
        assertEquals((1..PhraseRuns.MAX_PHRASE_TOKENS).joinToString(" ") { "t$it" } + " ", cut.params["p0"])
        // A long exclusion is DROPPED, never cut: cut, it would exclude more than was typed.
        val long = (1..PhraseRuns.MAX_PHRASE_TOKENS + 1).joinToString("-") { "t$it" }
        val dropped = EventYql.build(EventQuery(search = "bitcoin", notSearch = listOf(long, "spam")))!!
        assertEquals("spam", dropped.params["n0"])
        assertNull(dropped.params["n1"])
        // One huge piece of text costs no more than the caps allow.
        val huge = EventYql.build(EventQuery(phrases = listOf("z".repeat(200_000)), notSearch = listOf("y".repeat(200_000))))!!
        assertTrue(size(huge) < 8 * 1024, "built ${size(huge)} chars")
    }

    @Test
    fun `notSearch words emit negated exact clauses with out-of-band params`() {
        val q = EventYql.build(EventQuery(search = "cat", notSearch = listOf("dog", "e-cash")))!!
        // One self-contained negation per word, against the default fieldset —
        // NOT the fuzzy word group: exclusion must never out-reach what the
        // user literally typed, so no prefix/fuzzy/gram matcher may appear on
        // an @n parameter (phrase keeps "e-cash" one adjacent unit).
        assertTrue("""!(({defaultIndex:"default",grammar:"phrase"}userInput(@n0)))""" in q.yql, q.yql)
        assertTrue("""!(({defaultIndex:"default",grammar:"phrase"}userInput(@n1)))""" in q.yql, q.yql)
        assertEquals("dog", q.params["n0"])
        assertEquals("e-cash", q.params["n1"])
        // Exact-only, proven by reference count (see the phrase test's note):
        // each excluded word appears in exactly its one pinned negation.
        assertEquals(1, Regex(Regex.escape("@n0")).findAll(q.yql).count())
        assertEquals(1, Regex(Regex.escape("@n1")).findAll(q.yql).count())
        assertEquals(EventYql.RANK_TEXT, q.ranking, "the positive term still drives ranking; exclusions are pure filters")
    }

    @Test
    fun `an exclusion-only query subtracts from an explicit match-all and stays unranked`() {
        // YQL's ! is AND-NOT sugar: a negation needs a positive side, so a
        // notSearch-only query (the store's pure "-word" search) gets a
        // spelled-out `true` — and with no search term it is plain recall,
        // newest first, not a ranked search with nothing to score.
        val q = EventYql.build(EventQuery(notSearch = listOf("spam")))!!
        assertTrue(q.yql.contains("where true and !(("), q.yql)
        assertEquals("spam", q.params["n0"])
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        assertTrue("order by created_at desc" in q.yql)
    }

    @Test
    fun `a tokenization-erased exclusion is a no-op, not a dead clause`() {
        // The positive-side rule's mirror image with the opposite outcome:
        // "₿" is in no index, so requiring it is unsatisfiable (null) but
        // EXCLUDING it is vacuous — nothing holds it, nothing is dropped.
        val q = EventYql.build(EventQuery(notSearch = listOf("₿")))!!
        assertFalse("userInput(@n" in q.yql, q.yql)
        assertTrue(q.yql.contains("where true "), "the erased exclusion leaves plain recall untouched")
        // "-🔥" is NOT erased: the engine holds the emoji, so it excludes —
        // and "-❤️" loses its variation selector, so it drops every heart.
        val fire = EventYql.build(EventQuery(notSearch = listOf("🔥", "❤️")))!!
        assertEquals("🔥", fire.params["n0"])
        assertEquals("❤", fire.params["n1"])
    }

    /**
     * The tag-value mirror of the erased-word rules above. A value the engine
     * cannot STORE can never sit in tag_index — the store refuses the whole
     * event carrying it — so it is unmatchable, not an escaping problem, and
     * must never reach the YQL literal raw (quote() has no escape for it).
     */
    @Test
    fun `an unstorable tag value is unmatchable, never rendered raw`() {
        val bad = "sl\u0001ug"

        // OR drops it and keeps the rest, exactly as hexIn drops invalid hex.
        val kept = EventYql.build(EventQuery(tags = mapOf("d" to listOf(bad, "good"))))!!
        assertTrue("tag_index contains \"d:good\"" in kept.yql, kept.yql)
        assertFalse('\u0001' in kept.yql, "no raw control character in the literal: ${kept.yql}")

        // Nothing usable left: the filter provably matches nothing.
        assertNull(EventYql.build(EventQuery(tags = mapOf("d" to listOf(bad)))))

        // AND cannot drop: every value must be present, so one unmatchable
        // value sinks the conjunction. Dropping it would WIDEN the query to
        // documents that lack the term entirely.
        assertNull(EventYql.build(EventQuery(tagsAll = mapOf("d" to listOf(bad, "good")))))
    }

    /**
     * A LONE surrogate has no UTF-8 form: the request writer sent it as `?`, so `#t:["\uD83D"]`
     * read the events tagged `?`. No document can hold one (VespaText.isStorable refuses it), so
     * the value matches nothing, in the YQL and in the JSON select form alike.
     */
    @Test
    fun `a tag value with a lone surrogate is unmatchable in both forms`() {
        for (lone in listOf("\uD83D", "\uDD25", "a\uD83Db", "\uDD25\uD83D", "x\uD83D")) {
            assertNull(EventYql.build(EventQuery(tags = mapOf("t" to listOf(lone)), limit = 10)), lone)
            assertNull(EventYql.build(EventQuery(tagsAll = mapOf("t" to listOf(lone, "x")), limit = 10)), lone)
        }
        val q = EventYql.build(EventQuery(tags = mapOf("t" to listOf("a\uD83Db", "x")), limit = 10))!!
        assertTrue("tag_index contains \"t:x\"" in q.yql, q.yql)
        val where = assertNotNull(assertNotNull(q.select).where)
        assertTrue("\"t:x\"" in where, where)
        for (text in listOf(q.yql, where)) assertTrue(text.none(Char::isSurrogate) && "t:a" !in text, text)
        // A real pair is one character, and stays matchable.
        val fire = EventYql.build(EventQuery(tags = mapOf("t" to listOf("\uD83D\uDD25")), limit = 10))!!
        assertTrue("t:\uD83D\uDD25" in fire.yql && "t:\uD83D\uDD25" in fire.select!!.where!!, fire.yql)
    }

    @Test
    fun `a search word with a lone surrogate sends none`() {
        val q = EventYql.build(EventQuery(search = "a\uD83Db \uDD25zap"))!!
        assertEquals(listOf("a", "b", "zap"), listOf(q.params["w0"], q.params["w1"], q.params["w2"]))
        assertTrue(q.params.values.none { v -> v.any(Char::isSurrogate) }, q.params.toString())
        assertNull(EventYql.build(EventQuery(search = "\uD83D")), "a word of nothing but one is no match")
    }

    /**
     * DEL and the C1 block ARE storable — mojibake'd Latin-1 lands there
     * constantly and documents really carry it — so those queries must still
     * be built. They need no escape: not a quote, backslash, or line break.
     */
    @Test
    fun `del and c1 tag values stay matchable`() {
        val q = EventYql.build(EventQuery(tags = mapOf("d" to listOf("caf\u009e", "x\u007f"))))!!
        assertTrue("d:caf\u009e" in q.yql, q.yql)
        assertTrue("d:x\u007f" in q.yql, q.yql)
    }

    /** Tab, LF and CR survive storage AND have escapes, so they stay matchable — escaped, not dropped. */
    @Test
    fun `the three storable c0 characters are escaped, not dropped`() {
        val q = EventYql.build(EventQuery(tags = mapOf("d" to listOf("a\tb\nc\rd"))))!!
        assertTrue("""d:a\tb\nc\rd""" in q.yql, q.yql)
    }

    @Test
    fun `an observer switches the search default to the trust profile`() {
        val text = EventYql.build(EventQuery(search = "vitor"))!!
        assertEquals(EventYql.RANK_TEXT, text.ranking, "no observer: pure text")
        assertFalse("query(user_q)" in text.params.keys.joinToString(), "no observer: no trust feature")

        val trust = EventYql.build(EventQuery(search = "vitor", observer = hexA, rankKey = hexA))!!
        assertEquals(EventYql.RANK_SEARCH, trust.ranking, "observer present: blended trust profile")
        assertEquals("{$hexA:1.0}", trust.params["ranking.features.query(user_q)"])
    }

    /**
     * The tensors are keyed by SERVICE: the lens the query carries is the
     * observer's resolved provider per dimension, never the observer's own
     * key. An observer whose list resolves to nothing ranks through an EMPTY
     * tensor — every trust score 0, the gate closed — not through their pubkey.
     */
    @Test
    fun `the trust tensors carry the resolved service keys, not the observer`() {
        val resolved = EventYql.build(EventQuery(search = "vitor", observer = hexA, rankKey = hexB, followersKey = hexC))!!
        assertEquals("{$hexB:1.0}", resolved.params["ranking.features.query(user_q)"])
        assertEquals("{$hexC:1.0}", resolved.params["ranking.features.query(followers_q)"])

        val unresolved = EventYql.build(EventQuery(search = "vitor", observer = hexA))!!
        assertEquals(EventYql.RANK_SEARCH, unresolved.ranking, "still the trust profile: the gate must stay closed for an unranked lens")
        assertEquals("{}", unresolved.params["ranking.features.query(user_q)"])
        assertEquals("{}", unresolved.params["ranking.features.query(followers_q)"])
    }

    @Test
    fun `min_rank is emitted only with an observer to gate against`() {
        val noObserver = EventYql.build(EventQuery(search = "vitor", minRank = 2.0))!!
        assertNull(noObserver.params["ranking.features.query(min_rank)"], "no observer: an unguarded floor would drop everything")

        val withObserver = EventYql.build(EventQuery(search = "vitor", observer = hexA, minRank = 2.0))!!
        assertEquals("2.0", withObserver.params["ranking.features.query(min_rank)"])
    }

    @Test
    fun `the query instant rides along wherever text is ranked, and nowhere else`() {
        // Recency ranking reads query(now_secs) rather than Vespa's own `now`
        // so a score is a function of the REQUEST: pinnable in a test,
        // identical across content nodes, replayable after a report.
        val text = EventYql.build(EventQuery(search = "vitor"))!!
        assertNotNull(text.params["ranking.features.query(now_secs)"], "a ranked text query carries the instant it was asked at")

        val pinned = EventYql.build(EventQuery(search = "vitor", nowSecs = 1_800_000_000L))!!
        assertEquals("1800000000", pinned.params["ranking.features.query(now_secs)"], "an explicit instant wins over the wall clock")

        // The profiles that rank BY created_at read no text signal at all, so
        // an instant would be a feature they never declare.
        val recency = EventYql.build(EventQuery(kinds = listOf(1), limit = 50))!!
        assertEquals(EventYql.RANK_RECENCY, recency.ranking)
        assertNull(recency.params["ranking.features.query(now_secs)"])

        val gated = EventYql.build(EventQuery(search = "vitor", ranking = EventYql.RANK_RECENCY_GATED, observer = hexA, limit = 50))!!
        assertNull(gated.params["ranking.features.query(now_secs)"], "sort:recent strips the text features, the instant among them")
    }

    @Test
    fun `profile selection reads the request clock, not the machine's`() {
        // The match-phase recency profile is only sound when the wanted window
        // is near the newest end of the corpus, so a deep-past `until` falls to
        // the planner path. Which `until` counts as deep-past is a question
        // about NOW — and now is the request's, not the machine's, so a pinned
        // clock decides it. Same rule the recency RANKING follows; a query
        // whose plan and score disagreed about the date would be neither.
        val deepPast = 1_600_000_000L
        val wall = EventQuery(kinds = listOf(1), limit = 50, until = deepPast)
        assertEquals(EventYql.RANK_UNRANKED, EventYql.build(wall)!!.ranking, "years-old anchor: not the match-phase profile")

        val pinned = wall.copy(nowSecs = deepPast + 60)
        assertEquals(EventYql.RANK_RECENCY, EventYql.build(pinned)!!.ranking, "asked AT that instant, the same anchor is current")
    }

    @Test
    fun `a recency weight rides the default search profile only, under any harness override`() {
        val notes = EventQuery(kinds = listOf(1), search = "bitcoin", observer = hexA, minRank = 2.0, recencyWeight = 30.0)
        val sent = EventYql.build(notes)!!
        assertEquals(EventYql.RANK_SEARCH, sent.ranking)
        assertEquals("30.0", sent.params["ranking.features.query(w_recency)"])

        // Unset, the profile's shipped default stands: nothing is sent.
        assertNull(EventYql.build(notes.copy(recencyWeight = null))!!.params["ranking.features.query(w_recency)"])
        // Profiles that never read recency_mult() are not sent an input they do not declare.
        for (other in listOf(notes.copy(observer = null), notes.copy(ranking = EventYql.RANK_DESC), notes.copy(ranking = EventYql.RANK_RECENCY_GATED))) {
            val built = EventYql.build(other)!!
            assertNull(built.params["ranking.features.query(w_recency)"], "${built.ranking} must not carry w_recency")
        }
        // A sweep still has the last word.
        assertEquals("1.0", EventYql.build(notes.copy(rankFeatures = mapOf("w_recency" to 1.0)))!!.params["ranking.features.query(w_recency)"])
    }

    @Test
    fun `a sentence matches any of its words, and only on the default search profile`() {
        val q = EventQuery(search = "how do lightning nodes work", observer = hexA, minRank = 2.0, question = true, semanticIds = mapOf(hexB to 80, "junk" to 9))
        val sent = EventYql.build(q)!!
        assertEquals(EventYql.RANK_SEARCH, sent.ranking)
        assertEquals("1.0", sent.params["ranking.features.query(question)"])
        assertEquals("how do lightning nodes work", sent.params["ws"])
        for (field in listOf("search_primary", "search_secondary", "search_text", "search_location")) {
            assertTrue("""{defaultIndex:"$field",grammar:"weakAnd",targetHits:1000}userInput(@ws)""" in sent.yql, field)
        }
        assertTrue("""or dotProduct(id, {"$hexB": 80})""" in sent.yql, "an id found by meaning matches too, and a malformed one is dropped")
        // The every-word half reads profile columns only: no trigram, typo or prefix work on titles and bodies.
        for (gone in listOf("search_text_gram", "search_primary_near", "search_primary_gram", "search_secondary_tokens")) assertFalse(gone in sent.yql, gone)
        assertTrue("name_near contains" in sent.yql)

        // Everywhere else the flag changes nothing: not one byte of the request.
        for (other in listOf(q.copy(observer = null), q.copy(ranking = EventYql.RANK_DESC), q.copy(ranking = EventYql.RANK_RECENCY_GATED))) {
            assertEquals(EventYql.build(other.copy(question = false, semanticIds = emptyMap())), EventYql.build(other), "${other.ranking}")
        }
        assertEquals(EventYql.buildCount(q.copy(question = false)), EventYql.buildCount(q), "a count keeps the every-word rule")
    }

    @Test
    fun `the topical intent rides the default search profile only, and only when it moves anything`() {
        val coffee = EventQuery(search = "coffee", observer = hexA, minRank = 2.0, topical = 1.0)
        val sent = EventYql.build(coffee)!!
        assertEquals(EventYql.RANK_SEARCH, sent.ranking)
        assertEquals("1.0", sent.params["ranking.features.query(topical)"])

        // 0 and unset are the shipped default: nothing is sent.
        for (inert in listOf(coffee.copy(topical = null), coffee.copy(topical = 0.0))) {
            assertNull(EventYql.build(inert)!!.params["ranking.features.query(topical)"])
        }
        // Profiles without topical_perfect_drop() are not sent it.
        for (other in listOf(coffee.copy(observer = null), coffee.copy(ranking = EventYql.RANK_DESC), coffee.copy(ranking = EventYql.RANK_RECENCY_GATED))) {
            val built = EventYql.build(other)!!
            assertNull(built.params["ranking.features.query(topical)"], "${built.ranking} must not carry topical")
        }
    }

    @Test
    fun `rank feature overrides land on the request, and their names are validated`() {
        val swept =
            EventYql.build(
                EventQuery(search = "vitor", observer = hexA, minRank = 2.0, rankFeatures = mapOf("w_recency" to 1.0, "min_rank" to 0.0)),
            )!!
        assertEquals("1.0", swept.params["ranking.features.query(w_recency)"])
        assertEquals("0.0", swept.params["ranking.features.query(min_rank)"], "a sweep may also move a feature the builder just set")

        // A caller-shaped parameter NAME must not be the one thing this
        // builder passes through unescaped.
        assertFailsWith<IllegalArgumentException> {
            EventYql.build(EventQuery(search = "vitor", rankFeatures = mapOf("w_recency) or true or query(x" to 1.0)))
        }
    }

    @Test
    fun `word groups carry the per-field exact clauses, labels, and gram nets`() {
        val q = EventYql.build(EventQuery(search = "pamplona"))!!
        // Primary-role fields: labeled exact clause against the INDEX field via
        // userInput — this is what feeds matchCount(), i.e. the exact tier.
        assertTrue("({defaultIndex:\"name\",label:\"mtch_exact\"}userInput(@w0))" in q.yql, q.yql)
        assertTrue("({defaultIndex:\"display_name\",label:\"mtch_exact\"}userInput(@w0))" in q.yql)
        assertTrue("({defaultIndex:\"search_primary\",label:\"mtch_exact\"}userInput(@w0))" in q.yql)
        // Affiliation role: exact clause labeled mtch_affil.
        assertTrue("({defaultIndex:\"about\",label:\"mtch_affil\"}userInput(@w0))" in q.yql)
        // Recall role: unlabeled.
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w0))" in q.yql)
        assertTrue("({defaultIndex:\"search_location\"}userInput(@w0))" in q.yql)
        // AND nets against the discriminative about_gram and search_secondary_gram.
        assertTrue("(about_gram contains \"pam\" and about_gram contains \"amp\"" in q.yql)
        assertTrue("(search_secondary_gram contains \"pam\" and search_secondary_gram contains \"amp\"" in q.yql)
    }

    // ------------------------------------------------------------------
    // The near tier: prefix/fuzzy must be DIRECT terms against the *_parts/
    // *_tokens ATTRIBUTE fields. The old annotated-userInput forms parse, run,
    // and silently behave as plain exact matches (Brainstorm's 2026-07-30
    // root-cause, verified against a real Vespa) — asserting the SHAPE is the
    // point; a test that only checked "does a prefix clause exist" would have
    // passed throughout the outage.
    // ------------------------------------------------------------------

    @Test
    fun `prefix is a direct term on the near fields, never a userInput annotation`() {
        val q = EventYql.build(EventQuery(search = "odell"))!!
        assertTrue("(name_near contains ({prefix:true}@fw0))" in q.yql, q.yql)
        assertTrue("(search_primary_near contains ({prefix:true}@fw0))" in q.yql)
        // Hashtag/summary tokens get prefix reach too ("bitco" -> #bitcoin)…
        assertTrue("(search_secondary_tokens contains ({prefix:true}@fw0))" in q.yql)
        // …and so do the identity/affiliation segments ("vitorpamp" ->
        // amethyst@vitorpamplona.com): the docs a finished word reaches
        // through nip05/lud16/website/about must stay reachable while the
        // word is still being typed (the as-you-type ladder report).
        assertTrue("(affil_tokens contains ({prefix:true}@fw0))" in q.yql)
        // The form that parses, runs, and does nothing.
        assertFalse("prefix:true}userInput" in q.yql)
    }

    @Test
    fun `fuzzy is a direct term on the near fields, never a userInput annotation`() {
        val q = EventYql.build(EventQuery(search = "odelling"))!!
        assertTrue("(name_near contains ({maxEditDistance:1,prefixLength:2}fuzzy(@fw0)))" in q.yql, q.yql)
        assertTrue("(search_primary_near contains ({maxEditDistance:1,prefixLength:2}fuzzy(@fw0)))" in q.yql)
        assertFalse("fuzzy:{maxEditDistance" in q.yql)
        // …but never fuzzy: a typo'd hashtag or domain is not worth walking those dictionaries.
        assertFalse("search_secondary_tokens contains ({maxEditDistance" in q.yql)
        assertFalse("affil_tokens contains ({maxEditDistance" in q.yql)
    }

    @Test
    fun `near clauses carry the FOLDED word out-of-band, exact clauses the original`() {
        // The near attributes match raw bytes (no linguistic folding), so the
        // near params must be diacritic-folded to reach "josé"; the exact
        // clauses keep the typed form for the index fields' own linguistics.
        val q = EventYql.build(EventQuery(search = "José"))!!
        assertEquals("José", q.params["w0"])
        assertEquals("jose", q.params["fw0"])
        assertTrue("({prefix:true}@fw0)" in q.yql)
    }

    /**
     * A search's YQL grew by every word and by every character of a word (one trigram per
     * character on each of five gram fields): 10,000 words built 38 MB of YQL and 40,007
     * parameters, one 100,000-character word 17 MB, and the relay admits 262,144-character
     * messages. A search is cut to [IndexableChars.MAX_SEARCH_WORDS] words of at most
     * [IndexableChars.MAX_WORD_CHARS] characters, so the worst one stays bounded.
     */
    @Test
    fun `a search is cut to a bounded number of words of bounded length`() {
        fun size(q: VespaQuery) = q.yql.length + q.params.entries.sumOf { it.key.length + it.value.length }
        val many = (0 until 10_000).joinToString(" ") { "w${it}x${"abcdefgh".substring(it % 4)}" }
        val wide = EventYql.build(EventQuery(search = many, limit = 50))!!
        assertTrue(size(wide) < 256 * 1024, "10,000 words built ${size(wide)} chars")
        assertEquals("w0xabcdefgh", wide.params["w0"], "the FIRST words are kept")
        assertNotNull(wide.params["w${IndexableChars.MAX_SEARCH_WORDS - 1}"])
        assertNull(wide.params["w${IndexableChars.MAX_SEARCH_WORDS}"])
        assertEquals(IndexableChars.MAX_SEARCH_WORDS.toString(), wide.params["ranking.features.query(n_words)"])

        // The worst words the caps allow: every one as long as a word may be, no two alike —
        // all letters (the most trigrams), or a token at every other character.
        val r = Random(7)
        val worst = (0 until 100).joinToString(" ") { (0 until 1_000).map { 'a' + r.nextInt(26) }.joinToString("") }
        val big = EventYql.build(EventQuery(search = worst, limit = 50))!!
        assertTrue(size(big) < 256 * 1024, "100 words of 1,000 letters built ${size(big)} chars")
        val dotted = (0 until 100).joinToString(" ") { (0 until 500).joinToString(".") { "${'a' + r.nextInt(26)}" } }
        val dense = EventYql.build(EventQuery(search = dotted, limit = 50))!!
        assertTrue(size(dense) < 256 * 1024, "100 words of 500 tokens built ${size(dense)} chars")

        val long = "q".repeat(100_000)
        val one = EventYql.build(EventQuery(search = long, limit = 50))!!
        assertTrue(size(one) < 64 * 1024, "one 100,000-char word built ${size(one)} chars")
        assertEquals(IndexableChars.MAX_WORD_CHARS, one.params["w0"]!!.length)
        // Cut at a code point, never between the halves of a surrogate pair.
        val emoji = "a".repeat(IndexableChars.MAX_WORD_CHARS - 1) + "🔥".repeat(10)
        assertEquals("a".repeat(IndexableChars.MAX_WORD_CHARS - 1), EventYql.build(EventQuery(search = emoji))!!.params["w0"])
    }

    @Test
    fun `a word longer than any near element gets no prefix or typo clause`() {
        // NearText drops elements over MAX_ELEMENT_LEN, so a prefix of a longer word, or a word
        // further than the typo budget from one, can match nothing and still walks the dictionary.
        val long = EventYql.build(EventQuery(search = "k".repeat(1_000)))!!
        for (field in FuzzyWordGroup.ALL_NEAR_FIELDS) assertFalse("$field contains" in long.yql, field)
        assertNull(long.params["fw0"], "no folded twin is sent for clauses that are not there")
        val edge = "k".repeat(NearText.MAX_ELEMENT_LEN)
        val atEdge = EventYql.build(EventQuery(search = edge))!!
        assertTrue("(name_near contains ({prefix:true}@fw0))" in atEdge.yql, "a word as long as an element can still prefix it")
        assertTrue("fuzzy(@fw0)" in atEdge.yql)
        val past = EventYql.build(EventQuery(search = edge + "kk"))!!
        assertFalse("prefix:true}@fw0" in past.yql, "no element is long enough to start with it")
        assertTrue("fuzzy(@fw0)" in past.yql, "an element two edits shorter can still be its typo")
        assertFalse("fuzzy(@fw0)" in EventYql.build(EventQuery(search = edge + "kkkk"))!!.yql)
    }

    @Test
    fun `near terms never target the index-only fields`() {
        // about/website/nip05/lud16 and the secondary tiers have no attribute
        // sibling: a prefix or fuzzy term against them is an ERROR (HTTP 400),
        // not a no-op.
        val q = EventYql.build(EventQuery(search = "something"))!!
        for (field in listOf("name", "display_name", "about", "nip05", "lud16", "website", "search_primary", "search_secondary", "search_text")) {
            assertFalse("$field contains ({prefix:true}" in q.yql, field)
            assertFalse("$field contains ({maxEditDistance" in q.yql, field)
        }
    }

    // ------------------------------------------------------------------
    // The body's partial-word reach (search_text_gram). The body is the only
    // indexed column of most conversational kinds and has no near attribute —
    // an attribute there would be filled by every document and models at more
    // than this schema's entire attribute budget (docs/attribute-memory.md).
    // It is a gram field matched by PHRASE, and the phrase is the whole point:
    // VERIFIED on Vespa 8 (2026-08-15) the AND form of "vitor" matched a
    // document reading "Take a vitamin and open the editor", the phrase form
    // did not. A test that only checked "does a gram clause exist" would pass
    // with the false positives intact.
    // ------------------------------------------------------------------

    @Test
    fun `the body gram net is a PHRASE, never an AND of independent trigrams`() {
        val q = EventYql.build(EventQuery(search = "testin"))!!
        assertTrue("(search_text_gram contains phrase(\"tes\", \"est\", \"sti\", \"tin\"))" in q.yql, q.yql)
        // The AND shape the other gram fields use would readmit the false positives.
        assertFalse("search_text_gram contains \"tes\" and" in q.yql, q.yql)
    }

    @Test
    fun `the body phrase floor is two trigrams, so a four-character word reaches it`() {
        // Precision no longer needs the AND net's 5-character floor: a phrase is
        // an exact-substring test at any length, so only selectivity remains.
        val four = EventYql.build(EventQuery(search = "bitc"))!!
        assertTrue("(search_text_gram contains phrase(\"bit\", \"itc\"))" in four.yql, four.yql)
        // …but one trigram is a scan, not a query.
        assertFalse("search_text_gram contains phrase" in EventYql.build(EventQuery(search = "bit"))!!.yql)
        // The AND nets keep their own, higher floor — unchanged by this.
        assertFalse("about_gram contains" in four.yql, "MIN_AND_GRAMS_TEXT still needs 3 trigrams")
    }

    @Test
    fun `a search over body-less kinds only gets no body phrase`() {
        // #161: on kind 0 the phrase matched 0 documents in 1.77 s, because the
        // kind filter is checked only after every position check. Its search_text
        // is always empty (the guard lives in SearchExtractorsTest).
        val profiles = EventYql.build(EventQuery(kinds = listOf(0), search = "tarantella"))!!
        assertFalse("search_text_gram" in profiles.yql, profiles.yql)
        // Only the phrase goes: the word keeps every other clause, the exact
        // body clause included (cheap, and the safety net for a stale entry).
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w0))" in profiles.yql, profiles.yql)
        assertTrue("about_gram contains \"tar\"" in profiles.yql, profiles.yql)

        val phrase = "search_text_gram contains phrase("
        assertTrue(phrase in EventYql.build(EventQuery(kinds = listOf(1), search = "tarantella"))!!.yql)
        assertTrue(phrase in EventYql.build(EventQuery(search = "tarantella"))!!.yql, "no kinds is every kind")
        assertTrue(phrase in EventYql.build(EventQuery(kinds = listOf(0, 1), search = "tarantella"))!!.yql, "one body kind is enough")
    }

    @Test
    fun `the body phrase is decided per compiled query, so a re-aimed copy gets its own answer`() {
        // The store's reference expansion re-aims a kind 0 search at pointer
        // kinds with copy(kinds = …). A kind 1985 label has a body, so its
        // companion must not inherit the profile query's omission.
        val profiles = EventQuery(kinds = listOf(0), search = "tarantella")
        val labels = profiles.copy(kinds = listOf(1985))
        assertTrue("search_text_gram contains phrase(" in EventYql.build(labels)!!.yql)
    }

    @Test
    fun `the edge prototype swaps the body phrase for one term, only where it can serve the word`() {
        val q = EventYql.build(EventQuery(kinds = listOf(1), search = "Tarantella", bodyEdgeMatching = true))!!
        assertTrue("(search_text_edge contains @ew0)" in q.yql, q.yql)
        assertEquals("tarantella", q.params["ew0"])
        assertFalse("search_text_gram" in q.yql, q.yql)
        // A CJK word has no word start to take a prefix of: it keeps the phrase.
        val cjk = EventYql.build(EventQuery(search = "比特币是", bodyEdgeMatching = true))!!
        assertFalse("search_text_edge" in cjk.yql, cjk.yql)
        assertTrue("search_text_gram contains phrase(" in cjk.yql, cjk.yql)
        // Body-less kinds get neither; off by default, today's phrase is untouched.
        assertFalse("search_text_edge" in EventYql.build(EventQuery(kinds = listOf(0), search = "tarantella", bodyEdgeMatching = true))!!.yql)
        assertFalse("search_text_edge" in EventYql.build(EventQuery(search = "tarantella"))!!.yql)
    }

    @Test
    fun `a three-character CJK word reaches the body on one trigram, a Latin one does not`() {
        // Dense scripts take a one-trigram floor (MIN_PHRASE_GRAMS_DENSE): one term, no phrase.
        assertTrue("(search_text_gram contains \"新幹線\")" in EventYql.build(EventQuery(search = "新幹線"))!!.yql)
        assertTrue("(search_text_gram contains \"ラーメ\")" in EventYql.build(EventQuery(search = "ラーメ"))!!.yql)
        // Latin keeps the two-trigram floor: "the" or "ing" is in most bodies.
        assertFalse("search_text_gram" in EventYql.build(EventQuery(search = "bit"))!!.yql)
        // Two CJK characters are no trigram at all.
        assertFalse("search_text_gram" in EventYql.build(EventQuery(search = "東京"))!!.yql)
        // A mixed word is not dense: "abc東" keeps the Latin floor and gets its phrase at 4.
        assertTrue("search_text_gram contains phrase(" in EventYql.build(EventQuery(search = "ab東京"))!!.yql)
    }

    @Test
    fun `the body trigrams fold like Vespa's normalize - Latin accents go, a voiced kana's mark stays`() {
        // Vespa's `normalize` drops the Combining Diacritical Marks block and nothing else.
        assertTrue("phrase(\"laz\", \"aza\", \"zar\", \"aro\")" in EventYql.build(EventQuery(search = "Lázaro"))!!.yql)
        // ダ is タ + U+3099 after NFD, and the document side keeps the mark: so must the query.
        val kana = EventYql.build(EventQuery(search = "ヨルダン"))!!.yql
        assertTrue("phrase(\"ヨルタ\", \"ルタ\u3099\", \"タ\u3099ン\")" in kana, kana)
    }

    @Test
    fun `a language hint adds the word's stem against that language's stemmed column, and only then`() {
        val hinted = EventYql.build(EventQuery(kinds = listOf(1), search = "notícias", stemLanguage = "pt"))!!
        assertTrue("(search_text_pt contains @sw0)" in hinted.yql, hinted.yql)
        assertEquals(StemText.stemQuery("pt", "notícias"), hinted.params["sw0"])
        assertFalse("search_text_pt" in EventYql.build(EventQuery(kinds = listOf(1), search = "notícias"))!!.yql)
        // Where no kind can hold a body there is nothing to stem against.
        assertFalse("search_text_pt" in EventYql.build(EventQuery(kinds = listOf(0), search = "notícias", stemLanguage = "pt"))!!.yql)
    }

    @Test
    fun `a word with inner punctuation gets no body phrase, because a dropped gram breaks adjacency`() {
        // Trigrams straddling the punctuation are not alphanumeric and are
        // filtered; keeping the survivors as a phrase would demand an adjacency
        // no document can satisfy, so the clause is omitted entirely and the
        // word rides its exact clause instead.
        val q = EventYql.build(EventQuery(search = "seed-phrase"))!!
        assertFalse("search_text_gram contains phrase" in q.yql, q.yql)
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w0))" in q.yql)
    }

    @Test
    fun `a word whose trigrams Vespa would refuse as a phrase gets no body phrase`() {
        // Vespa answers a phrase repeating one term more than five times in a
        // row, or more than ten times anywhere, with an HTTP 400 for the WHOLE
        // query. Eight o's is six "ooo" grams in a row: no phrase, and the word
        // keeps its other clauses.
        val eight = EventYql.build(EventQuery(search = "noooooooo"))!!
        assertFalse("search_text_gram contains phrase" in eight.yql, eight.yql)
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w0))" in eight.yql)
        assertTrue("about_gram contains \"ooo\"" in eight.yql, "the AND net is not a phrase, so it keeps the word")
        // Seven o's is five "ooo" in a row — Vespa accepts it, so the net stays.
        val seven = EventYql.build(EventQuery(search = "nooooooo"))!!
        assertTrue("search_text_gram contains phrase(\"noo\", \"ooo\", \"ooo\", \"ooo\", \"ooo\", \"ooo\")" in seven.yql, seven.yql)
        // Alternating grams never run, but they COUNT: 22 characters of
        // "haha…" is ten "hah" (accepted), 24 is eleven (refused).
        assertTrue("search_text_gram contains phrase" in EventYql.build(EventQuery(search = "ha".repeat(11)))!!.yql)
        val eleven = EventYql.build(EventQuery(search = "ha".repeat(12)))!!
        assertFalse("search_text_gram contains phrase" in eleven.yql, eleven.yql)
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w0))" in eleven.yql)
    }

    @Test
    fun `typed phrases and exclusions repeating a word in a row are cut to the limit`() {
        val q =
            EventYql.build(
                EventQuery(
                    search = "cat",
                    phrases = listOf("no no no no no no no", "no no no no no"),
                    notSearch = listOf("no-no-no-no-no-no", "No nó NO no no no."),
                ),
            )!!
        assertEquals("no no no no no", q.params["p0"], "six and seven cut to five, separators with them")
        assertEquals("no no no no no", q.params["p1"], "five is within the limit and rides untouched")
        assertEquals("no-no-no-no-no", q.params["n0"])
        // Case and accents fold like the index folds them; the text kept is the user's.
        assertEquals("No nó NO no no.", q.params["n1"])
        assertFalse(q.params.keys.any { "c" in it && (it.startsWith("p") || it.startsWith("n")) }, "a cut is still one piece: ${q.params.keys}")
    }

    @Test
    fun `a phrase saying one word more than ten times is split into required pieces`() {
        // Eleven "the"s, never two in a row: the 11th starts a new piece, and
        // every piece is REQUIRED — adjacency kept inside each, given up only
        // across the split.
        val sentence = (1..11).joinToString(" ") { "the w$it" }
        val q = EventYql.build(EventQuery(phrases = listOf(sentence), notSearch = listOf(sentence.replace(' ', '-'))))!!
        assertEquals((1..10).joinToString(" ") { "the w$it" }, q.params["p0"])
        assertEquals("the w11", q.params["p0c1"])
        assertTrue("""({defaultIndex:"default",grammar:"phrase"}userInput(@p0)) and ({defaultIndex:"default",grammar:"phrase"}userInput(@p0c1))""" in q.yql, q.yql)
        // The exclusion drops a document only when it holds EVERY piece.
        assertEquals("the-w11", q.params["n0c1"])
        assertTrue("""!(({defaultIndex:"default",grammar:"phrase"}userInput(@n0)) and ({defaultIndex:"default",grammar:"phrase"}userInput(@n0c1)))""" in q.yql, q.yql)
        // perfect_match counts matchCount items: two pieces are two.
        assertEquals("2", q.params["ranking.features.query(n_words)"])
    }

    @Test
    fun `terms count as Vespa reads them - emoji, combining marks, compatibility forms`() {
        // Under-counting is the dangerous direction: each of these passed the
        // first tokenizer (letters/digits, accent fold) and was still a 400.
        // Every emoji is a word of its own to Vespa.
        assertEquals(listOf("gm ☕☕☕☕☕"), PhraseRuns.pieces("gm ☕☕☕☕☕☕"))
        assertEquals(listOf("lol😂😂😂😂😂"), PhraseRuns.pieces("lol😂😂😂😂😂😂😂"))
        // Marks stay inside a word: "नमस्ते" is one term, six times.
        val namaste = List(6) { "नमस्ते" }.joinToString(" ")
        assertEquals(listOf(List(5) { "नमस्ते" }.joinToString(" ")), PhraseRuns.pieces(namaste))
        // NFD-encoded accents, full-width and mathematical forms fold together.
        assertEquals(1, PhraseRuns.pieces(List(6) { "cafe\u0301" }.joinToString(" ")).size)
        assertTrue(
            PhraseRuns
                .pieces(List(6) { "cafe\u0301" }.joinToString(" "))
                .single()
                .split(" ")
                .size == 5,
        )
        assertEquals("no ｎｏ no 𝐧𝐨 NO", PhraseRuns.pieces("no ｎｏ no 𝐧𝐨 NO nó").single())
    }

    @Test
    fun `the prefix star and the variation selector are stripped from words`() {
        // A trailing star is Vespa prefix syntax, and an index field answers it
        // with an HTTP 400 for the whole query; prefix reach already comes from
        // the near clauses, so the star is only ever a failure.
        val q = EventYql.build(EventQuery(search = "bitcoin* ＊nostr ❤️"))!!
        assertEquals("bitcoin", q.params["w0"])
        assertEquals("nostr", q.params["w1"])
        assertEquals("❤", q.params["w2"], "the selector is its own indexed term: left in, a plain heart never matches")
        assertNull(EventYql.build(EventQuery(search = "* ＊")), "only syntax is still no match")
        // A star INSIDE a word separates, as the document's tokenizer did.
        val inner = EventYql.build(EventQuery(search = "f*ck"))!!
        assertEquals(listOf("f", "ck"), listOf(inner.params["w0"], inner.params["w1"]))
        // A selector glued to a digit or letter is part of the indexed word.
        assertEquals("1️⃣", EventYql.build(EventQuery(search = "1️⃣"))!!.params["w0"])
        assertEquals("⚡️zap", EventYql.build(EventQuery(search = "⚡️zap"))!!.params["w0"])
        // An emoji beside a long word does not weight the trigrams up.
        assertEquals("2.0", EventYql.build(EventQuery(search = "extraordinary 🔥"))!!.params["ranking.features.query(w_gram)"])
    }

    @Test
    fun `quote characters inside a positive word are stripped before it is sent`() {
        // Upstream lifts only an ASCII quote at a word boundary; Vespa reads
        // thirteen code points as one, and would parse what follows as a phrase.
        // They become SPACES, not nothing: the document tokenized x"no as x, no.
        val q = EventYql.build(EventQuery(search = "x\"no-no-no-no-no-no “ha-ha-ha-ha-ha-ha”"))!!
        assertEquals("x", q.params["w0"])
        assertEquals("no-no-no-no-no-no", q.params["w1"])
        assertEquals("ha-ha-ha-ha-ha-ha", q.params["w2"])
        // …but a search that is ONLY quotes still matches nothing, never everything.
        assertNull(EventYql.build(EventQuery(search = "“ ”")))
    }

    /**
     * Each word reaches the default grammar's `userInput()`, which PARSES it — measured on the
     * local Vespa (2026-11-25, 31,654 notes): `created_at:>0` matched every note, `-bar` every
     * note (a NOT over nothing), `kind:1` every kind 1, `kind:` was an HTTP 400, and
     * `bitcoin!50` re-weighted the term. Quartz lifts only extension keys spelled a-z, and a star
     * or quote inside a word becomes a space, so `foo*-bar` used to send a `-bar` word.
     */
    @Test
    fun `a search word carries no Vespa query syntax into userInput`() {
        fun sent(search: String): List<String> {
            val q = assertNotNull(EventYql.build(EventQuery(search = search)), search)
            return q.params
                .filterKeys { it.matches(Regex("w\\d+|wp\\d+|wj")) }
                .values
                .toList()
        }
        val searches =
            listOf(
                "created_at:>0",
                "-bar",
                "foo*-bar",
                "kind:1",
                "kind:",
                "name:vitor",
                "bitcoin!50",
                "bitcoin!",
                "#-bar",
                "zzqq(-bar",
                "a;b",
                "a<b",
                "x[y]",
                "--bar",
                "+-bar",
                "－bar",
                "kind：1",
                "bitcoin！",
                "created_at:[0;99]",
                "nostr:npub1abc pico-8",
            )
        for (search in searches) {
            for (word in sent(search)) {
                assertTrue(word.none { it in ":!()[];<>\"*：！（）［］；＜＞" }, "'$search' sent '$word'")
                word.forEachIndexed { i, c ->
                    if (c in "-+－＋") assertTrue(i > 0 && word[i - 1].isLetterOrDigit(), "'$search' sent a sign that opens a term: '$word'")
                }
            }
        }

        fun words(search: String) =
            EventYql
                .build(EventQuery(search = search))!!
                .params
                .filterKeys { it.matches(Regex("w\\d+")) }
                .toSortedMap()
                .values
                .toList()
        // The words are still the document's tokens: what the index split on, the query splits on.
        assertEquals(listOf("kind", "1"), words("kind:1"))
        assertEquals(listOf("bar"), words("-bar"))
        assertEquals(listOf("foo", "bar"), words("foo*-bar"))
        assertEquals(listOf("created_at", "0"), words("created_at:>0"))
        assertEquals(listOf("bitcoin"), words("bitcoin!50").take(1))
        // An in-word hyphen is not a sign: "pico-8" is still one word, as typed.
        assertEquals(listOf("pico-8"), words("pico-8"))
        // A search that is only syntax still matches nothing, never everything.
        assertNull(EventYql.build(EventQuery(search = "-: !( )")))
    }

    @Test
    fun `only a phrase Vespa would refuse is rewritten`() {
        val ok = "one no no no no no two"
        assertEquals(listOf(ok), PhraseRuns.pieces(ok), "text that fits is itself, alone")
        assertEquals(listOf("a b b b b b c"), PhraseRuns.pieces("a b b b b b b b c"))
        assertTrue(PhraseRuns.fits(List(5) { "ooo" }))
        assertFalse(PhraseRuns.fits(listOf("noo") + List(6) { "ooo" }))
        assertTrue(PhraseRuns.fits(List(10) { listOf("hah", "aha") }.flatten()))
        assertFalse(PhraseRuns.fits(List(11) { listOf("hah", "aha") }.flatten()))
        // A cut and a split together: the run is cut first, so its five count
        // toward the ten, and the piece breaks where the 11th "x" arrives.
        assertEquals(
            listOf("x x x x x" + " y x".repeat(5) + " y", "x y"),
            PhraseRuns.pieces("x x x x x x x" + " y x".repeat(6) + " y"),
        )
    }

    @Test
    fun `bodyGramMatching off drops the body phrase and nothing else`() {
        // The compatibility demotion for a schema predating search_text_gram.
        // It must NOT take the near columns with it: those shipped earlier, so a
        // schema can carry them while lacking this one.
        val q = EventYql.build(EventQuery(search = "testin", bodyGramMatching = false))!!
        assertFalse("search_text_gram" in q.yql, q.yql)
        assertTrue("(name_near contains ({prefix:true}@fw0))" in q.yql)
        assertTrue("({defaultIndex:\"search_text\"}userInput(@w0))" in q.yql)
    }

    @Test
    fun `typo budget is length-gated and capped, and only the top distance is emitted`() {
        // <4: no fuzzy at all.
        assertFalse("fuzzy(" in EventYql.build(EventQuery(search = "ode"))!!.yql)
        // 4-8: one edit.
        assertTrue("maxEditDistance:1" in EventYql.build(EventQuery(search = "odel"))!!.yql)
        // 9-12: two edits — and maxEditDistance:2 subsumes 1, so no duplicate tier.
        val two = EventYql.build(EventQuery(search = "odellington"))!!
        assertTrue("maxEditDistance:2" in two.yql)
        assertFalse("maxEditDistance:1" in two.yql, "per-tier clauses are duplicate matching work")
        // >=13: the ceiling (MAX_TYPO_EDITS = 3), even for absurd lengths.
        assertTrue("maxEditDistance:3" in EventYql.build(EventQuery(search = "decentralization"))!!.yql)
        val absurd = EventYql.build(EventQuery(search = "a".repeat(60)))!!
        assertTrue("maxEditDistance:3" in absurd.yql)
        assertFalse("maxEditDistance:4" in absurd.yql)
    }

    @Test
    fun `prefix floor is 3 for latin and 2 for non-ascii`() {
        assertFalse("prefix:true" in EventYql.build(EventQuery(search = "od"))!!.yql)
        assertTrue("prefix:true" in EventYql.build(EventQuery(search = "ode"))!!.yql)
        // A 2-character CJK query is as specific as a 5-6 character Latin one;
        // the Latin floor made such names unreachable.
        assertTrue("prefix:true" in EventYql.build(EventQuery(search = "中村"))!!.yql)
    }

    @Test
    fun `name-side grams are a bounded AND infix net, never the unbounded OR`() {
        // The OR net (anything sharing a single trigram: "ode" -> "model") is
        // gone. In its place, an AND of every trigram — a near-substring test
        // — restores "dell" -> ODELL with a bound, from 2 trigrams (4 chars).
        val short = EventYql.build(EventQuery(search = "ode"))!!
        assertFalse("name_gram contains" in short.yql, "1 trigram is a bare substring probe")
        val dell = EventYql.build(EventQuery(search = "dell"))!!
        assertTrue("(name_gram contains \"del\" and name_gram contains \"ell\")" in dell.yql, dell.yql)
        assertTrue("(display_name_gram contains \"del\" and display_name_gram contains \"ell\")" in dell.yql)
        assertTrue("(search_primary_gram contains \"del\" and search_primary_gram contains \"ell\")" in dell.yql)
        assertFalse("name_gram contains \"del\" or" in dell.yql, "no OR form anywhere")
        // The long-text nets keep the higher floor: at 1-2 trigrams they
        // degenerate into substring tests — "ode" reached a bio reading
        // "hosted by ODELL". >=3 only (word >= 5).
        assertFalse("about_gram contains" in dell.yql)
        assertFalse("about_gram contains" in EventYql.build(EventQuery(search = "odel"))!!.yql)
        assertTrue("about_gram contains" in EventYql.build(EventQuery(search = "odell"))!!.yql)
    }

    @Test
    fun `an AND gram net asks for each trigram once, the phrase net keeps every position`() {
        // "hahaha…" is 28 trigrams and 2 distinct: ANDing a term with itself
        // matches nothing more, and five nets paid it 28 times each.
        val haha = EventYql.build(EventQuery(search = "ha".repeat(15)))!!
        for (field in listOf("name_gram", "display_name_gram", "search_primary_gram", "about_gram", "search_secondary_gram")) {
            assertEquals(2, Regex("(?<![a-z_])$field contains").findAll(haha.yql).count(), field)
        }
        // The floor still counts every trigram, so which words get a net is unchanged.
        assertTrue("name_gram contains \"aaa\")" in EventYql.build(EventQuery(search = "aaaa"))!!.yql)
        // A phrase needs its repeats: each trigram sits at its own position.
        val phrase = EventYql.build(EventQuery(search = "hahaha"))!!
        assertTrue("search_text_gram contains phrase(\"hah\", \"aha\", \"hah\", \"aha\"))" in phrase.yql, phrase.yql)
    }

    @Test
    fun `synthetic concatenations get prefix but not fuzzy`() {
        // The joined/pair variants are built from words nobody typed, and they
        // are long — they would draw the TOP typo budget, the single most
        // expensive matcher, six times over on a 3-word query. Prefix on them
        // is cheap and does the useful work ("vitor pamplona" -> @vitorpamplona).
        val q = EventYql.build(EventQuery(search = "satoshi nakamoto bitcoin"))!!
        assertTrue("prefix:true}@fwj" in q.yql)
        assertTrue("prefix:true}@fwp0" in q.yql)
        for (v in listOf("@fwj", "@fwp0", "@fwp1")) {
            assertFalse("fuzzy($v)" in q.yql, v)
        }
        // One fuzzy clause per real word per near field, nothing more.
        val fields = 2 // name_near, search_primary_near
        assertEquals(3 * fields, Regex("fuzzy\\(").findAll(q.yql).count())
    }

    @Test
    fun `nearMatching off drops every near clause — the pre-schema demotion`() {
        // Against a serving schema that predates the near-tier fields,
        // any YQL naming them is HTTP 400 on every search. The demoted query
        // must carry no reference to them at all.
        val q = EventYql.build(EventQuery(search = "odell pamplona", nearMatching = false))!!
        assertFalse("name_near" in q.yql)
        assertFalse("search_primary_near" in q.yql)
        assertFalse("search_secondary_tokens" in q.yql)
        assertFalse("affil_tokens" in q.yql)
        assertFalse("prefix:true" in q.yql)
        assertFalse("fuzzy(" in q.yql)
        // The exact clauses and gram nets stay — those fields predate the near
        // tier on every deployed schema. Recall degrades, it doesn't die.
        assertTrue("({defaultIndex:\"name\",label:\"mtch_exact\"}userInput(@w0))" in q.yql)
        assertTrue("name_gram contains" in q.yql)
        assertTrue("about_gram contains" in q.yql)
    }

    @Test
    fun `fuzzy budget is length-gated`() {
        val short = EventYql.build(EventQuery(search = "bob"))!!
        assertFalse("fuzzy" in short.yql, "under 4 chars: exact and prefix only")
        assertEquals("8.0", short.params["ranking.features.query(w_gram)"], "short word leans on the gram net")
        assertFalse("wj" in short.params, "a single word has no joined variant")

        val long = EventYql.build(EventQuery(search = "vertexlab"))!!
        assertTrue("maxEditDistance:2,prefixLength:2}fuzzy(" in long.yql, "9+ chars: two edits")
    }

    @Test
    fun `three or more words add adjacent-pair variants and no word is dropped`() {
        val q = EventYql.build(EventQuery(search = "john carvalho dev one two three seven eight"))!!
        assertEquals("johncarvalho", q.params["wp0"])
        assertEquals("carvalhodev", q.params["wp1"])
        // Every word the caller typed reaches the query — the builder imposes no
        // word cap, so the joined variant spans the whole term.
        assertEquals("eight", q.params["w7"])
        assertFalse("w8" in q.params, "exactly as many word params as words")
        assertEquals("johncarvalhodevonetwothreeseveneight", q.params["wj"], "the joined variant covers every word")
        assertEquals("seveneight", q.params["wp6"], "adjacent pairs run to the last word")
    }

    private fun groupingQueries() =
        listOf(
            EventYql.buildDistinctAuthors(EventQuery())!!,
            EventYql.buildCount(EventQuery())!!,
            EventYql.buildNewestVersions(0, listOf("ab".repeat(32)))!!,
        )

    /**
     * A caller's grouping rides the shared aggregation shape — ceilings off,
     * unranked, no `order by` — over a WHERE compiled from the query, and the
     * reputation source takes no filter. One grouping per read: a `|` outside
     * a quoted regex is refused, one inside is the regex's.
     */
    @Test
    fun `a caller's grouping compiles its filter and refuses what it cannot send`() {
        val q = EventYql.buildGrouping(EventQuery(kinds = listOf(9735), since = 100, until = 200), "all(group(time.date(created_at)) each(output(count())))")!!
        assertEquals(
            "select * from event where kind in (9735) and created_at >= 100 and created_at <= 200 limit 0 | all(group(time.date(created_at)) each(output(count())))",
            q.yql,
        )
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        assertEquals(EventYql.UNLIMITED_GROUPS, q.params["grouping.defaultMaxGroups"])
        assertEquals(
            "select * from reputation where true limit 0 | all(output(count()))",
            EventYql.buildGrouping(EventQuery(), "all(output(count()))", EventYql.REPUTATION_SOURCE)!!.yql,
        )
        val regex = "all(group(tag_index) filter(regex(\"^(?:r:a|r:b)$\", tag_index)) each(output(count())))"
        assertTrue(EventYql.buildGrouping(EventQuery(), regex)!!.yql.endsWith(regex), "a quoted | is the regex's")
        assertFailsWith<IllegalArgumentException> { EventYql.buildGrouping(EventQuery(), "all(output(count())) | all(output(count()))") }
        assertFailsWith<IllegalArgumentException> { EventYql.buildGrouping(EventQuery(), "group(kind)") }
        assertFailsWith<IllegalArgumentException> { EventYql.buildGrouping(EventQuery(kinds = listOf(1)), "all(output(count()))", EventYql.REPUTATION_SOURCE) }
        assertFailsWith<IllegalArgumentException> { EventYql.buildGrouping(EventQuery(), "all(output(count()))", "event; drop") }
        assertNull(EventYql.buildGrouping(EventQuery(ids = listOf("nothex")), "all(output(count()))"), "a query that matches nothing sends nothing")
    }

    /**
     * The newest-version probe reads ATTRIBUTES ONLY and is one grouping: no
     * hits, no summary, unranked (a recency profile's match phase would cut the
     * very versions it is asked about), and every author's newest second kept
     * whole so the reader can break a tie to the lowest id.
     */
    @Test
    fun `newest versions is an attribute-only grouping keeping one second per author`() {
        val author = "ab".repeat(32)
        val q = EventYql.buildNewestVersions(3, listOf(author))!!
        assertTrue(q.yql.startsWith("select * from event where kind in (3) and pubkey in (\"$author\") limit 0 | "), q.yql)
        assertTrue(
            q.yql.endsWith(
                "all(group(pubkey) each(all(group(created_at) max(1) order(-max(created_at)) each(all(group(id) each(output(count())))))))",
            ),
            q.yql,
        )
        assertEquals(EventYql.RANK_UNRANKED, q.ranking)
        assertNull(q.params["presentation.summary"], "no hit is produced, so no summary is named")
        assertNull(EventYql.buildNewestVersions(3, emptyList()), "no authors asks about nobody, never about every author")
        assertNull(EventYql.buildNewestVersions(3, listOf("not hex")), "no usable author key matches nothing")
    }

    /** Aggregations must answer over the whole match set: Vespa defaults to TEN groups without these. */
    @Test
    fun `grouping queries disable the per-request group ceilings`() {
        for (q in groupingQueries()) {
            assertEquals(EventYql.UNLIMITED_GROUPS, q.params["grouping.defaultMaxGroups"])
            assertEquals(EventYql.UNLIMITED_GROUPS, q.params["grouping.defaultMaxHits"])
        }
        assertFalse("max(" in EventYql.buildDistinctAuthors(EventQuery())!!.yql, "no group cap in the pipeline")
    }

    /**
     * Regression: Vespa's `GroupingQueryParser.validate` rejects ANY request that
     * carries `grouping.globalMaxGroups` — "must be specified in a query profile"
     * — with a 400. Sending it made every aggregation fail against a real Vespa
     * (the parity IT's `count` checks) while the mock engine, which ignores query
     * parameters, stayed green. It belongs in the bundled query profile only.
     */
    @Test
    fun `grouping queries never send the global ceiling as a query parameter`() {
        for (q in groupingQueries()) {
            assertFalse(EventYql.GLOBAL_MAX_GROUPS in q.params, "${EventYql.GLOBAL_MAX_GROUPS} is a 400 when sent with the request")
        }
    }

    /**
     * …and the query profile — the only place Vespa accepts it — must actually
     * disable it. Read out of the bundled zip, i.e. the bytes that get deployed,
     * so an app package that drops the profile fails here and not in the parity IT.
     */
    @Test
    fun `the deployed query profile disables the global group ceiling`() {
        val profile =
            ZipInputStream(ByteArrayInputStream(VespaApp.zipBytes())).use { zip ->
                generateSequence { zip.nextEntry }
                    .firstOrNull { it.name == "search/query-profiles/default.xml" }
                    ?.let { zip.readBytes().decodeToString() }
            }
        assertNotNull(profile, "the application package ships no default query profile")
        assertTrue(
            """<field name="${EventYql.GLOBAL_MAX_GROUPS}">${EventYql.UNLIMITED_GROUPS}</field>""" in profile,
            "the max()-less aggregation pipelines are rejected outright while this ceiling is on",
        )
    }

    @Test
    fun `ranking override without a term is a trust-ordered match-all`() {
        val q = EventYql.build(EventQuery(ranking = EventYql.RANK_DESC, minRank = 2.0, observer = hexA, rankKey = hexA))!!
        assertEquals("select ${EventYql.SUMMARY_FIELDS} from event where true", q.yql)
        assertEquals(EventYql.RANK_DESC, q.ranking)
        assertEquals("{$hexA:1.0}", q.params["ranking.features.query(user_q)"])
        assertEquals("2.0", q.params["ranking.features.query(min_rank)"])
        assertFalse("order by" in q.yql, "a rank profile owns the order")
    }

    @Test
    fun `the observer gate profile carries the lens and floor, and owns the order`() {
        val q = EventYql.build(EventQuery(kinds = listOf(1), limit = 50, ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0, observer = hexA, rankKey = hexA))!!
        assertEquals(EventYql.RANK_RECENCY_GATED, q.ranking, "small recent limit: the match-phase variant")
        assertEquals("{$hexA:1.0}", q.params["ranking.features.query(user_q)"])
        assertEquals("2.0", q.params["ranking.features.query(min_rank)"])
        assertFalse("order by" in q.yql, "the profile's created_at score is the order")
    }

    /**
     * The store's `sort:recent`: the gated profile carrying SEARCH TERMS. The
     * word clauses recall exactly as they would on a relevance profile — only
     * the order changes — and the shape still rides the match-phase cut, whose
     * created_at ordering is what the profile scores by anyway.
     */
    @Test
    fun `the gate profile takes search terms — the sort recent shape`() {
        val q = EventYql.build(EventQuery(kinds = listOf(1), limit = 50, search = "vitor", ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0, observer = hexA, rankKey = hexA))!!
        assertEquals(EventYql.RANK_RECENCY_GATED, q.ranking)
        assertEquals("vitor", q.params["w0"], "the term recalls like any search")
        assertEquals("{$hexA:1.0}", q.params["ranking.features.query(user_q)"])
        assertEquals("2.0", q.params["ranking.features.query(min_rank)"])
        assertFalse("order by" in q.yql, "the profile's created_at score is the order")
        assertNull(q.params["ranking.features.query(w_gram)"], "a profile that reads no text signal is sent no text weights")
        assertNull(q.params["ranking.features.query(n_words)"])
    }

    @Test
    fun `gated recall demotes to the exact profile when the match-phase cut is unsound`() {
        fun gated(
            limit: Int? = null,
            until: Long? = null,
        ) = EventYql.build(EventQuery(kinds = listOf(1), limit = limit, until = until, ranking = EventYql.RANK_RECENCY_GATED, minRank = 2.0, observer = hexA, rankKey = hexA))!!

        assertEquals(EventYql.RANK_RECENCY_GATED, gated(limit = 50).ranking, "the hot feed shape rides the cut")
        assertEquals(EventYql.RANK_RECENCY_GATED_EXACT, gated(limit = null).ranking, "unlimited: the cut would lose old hits")
        assertEquals(EventYql.RANK_RECENCY_GATED_EXACT, gated(limit = 50_000).ranking, "limit past the headroom")
        val ancient = System.currentTimeMillis() / 1000 - 90 * 86_400L
        assertEquals(EventYql.RANK_RECENCY_GATED_EXACT, gated(limit = 50, until = ancient).ranking, "deep pagination anchors below the cut")
        // Both variants still carry the lens and the floor.
        val exact = gated(limit = null)
        assertEquals("{$hexA:1.0}", exact.params["ranking.features.query(user_q)"])
        assertEquals("2.0", exact.params["ranking.features.query(min_rank)"])
    }

    @Test
    fun `observer is ranking context only — never emitted for unranked recall`() {
        val unranked = EventYql.build(EventQuery(kinds = listOf(1), observer = hexA))!!
        assertEquals(
            mapOf(EventYql.LANGUAGE to EventYql.TEXT_FREE_LANGUAGE, EventYql.MATCH_THREADS to EventYql.SINGLE_MATCH_THREAD),
            unranked.params,
            "no term, no profile: pure NIP-01 recall, and no ranking context at all",
        )
        assertEquals(EventYql.RANK_UNRANKED, unranked.ranking)

        val ranked = EventYql.build(EventQuery(search = "vitor", observer = hexA, rankKey = hexA))!!
        assertEquals("{$hexA:1.0}", ranked.params["ranking.features.query(user_q)"])
    }

    /**
     * WHICH SHAPES SPEND THE CLUSTER'S MATCH-THREAD HEADROOM. The ceiling lives
     * in services.xml and a query can only ask for a value under it, so "how
     * many threads" is decided here, by shape: a relevance search takes the
     * ceiling (the parameter is absent, so the config's value stands) and
     * everything else asks for one.
     *
     * The match-phase profiles are the load-bearing half of that list — their
     * per-node `max-hits` cut is a number this client MIRRORS
     * ([EventYql.MATCH_PHASE_MAX_HITS]) to decide which limits it may serve, so
     * they must not be the query that finds out whether Vespa applies the cut
     * per node or per thread.
     */
    @Test
    fun `only a relevance search spends the match-thread headroom`() {
        fun threads(q: EventQuery) = EventYql.build(q)!!.params[EventYql.MATCH_THREADS]

        // Ranked text: no parameter, so the cluster ceiling applies.
        assertNull(threads(EventQuery(search = "bitcoin")), "text relevance")
        assertNull(threads(EventQuery(search = "bitcoin", observer = hexA)), "trust relevance")
        assertNull(threads(EventQuery(phrases = listOf("bitcoin standard"))), "a phrase is search text")
        assertNull(threads(EventQuery(search = "bitcoin", ranking = EventYql.RANK_DESC)), "sort:rank")
        assertNull(
            threads(EventQuery(search = "bitcoin", ranking = EventYql.RANK_RECENCY_GATED_EXACT)),
            "the full-scan gated variant gates and scores every match — no cut to mirror",
        )

        // Everything else asks for one thread.
        val one = EventYql.SINGLE_MATCH_THREAD
        assertEquals(one, threads(EventQuery(kinds = listOf(1), limit = 50)), "plain recall")
        assertEquals(one, threads(EventQuery(kinds = listOf(1))), "unbounded recall")
        assertEquals(
            one,
            threads(EventQuery(kinds = listOf(1), limit = 50, observer = hexA, ranking = EventYql.RANK_RECENCY_GATED)),
            "the match-phase gate, whose cut this client mirrors",
        )

        // The splice's lookups: a relevance profile, but a match set the query
        // named itself, so there is nothing to spread across threads.
        assertEquals(one, threads(EventQuery(ids = listOf(hexB), observer = hexA)), "by id")
        assertEquals(
            one,
            threads(EventQuery(idWeights = mapOf(hexB to 80), ranking = EventYql.RANK_SPLICED_MEMBER, observer = hexA)),
            "a Trusted List of events, each member carrying its own confidence",
        )
        assertEquals(
            one,
            threads(EventQuery(kinds = listOf(0), authorWeights = mapOf(hexB to 80), ranking = EventYql.RANK_SPLICED_MEMBER, observer = hexA)),
            "a Trusted List of people",
        )
    }

    @Test
    fun `the aggregation and projection builders stay single-threaded`() {
        val one = EventYql.SINGLE_MATCH_THREAD
        assertEquals(one, EventYql.buildCount(EventQuery(kinds = listOf(1)))!!.params[EventYql.MATCH_THREADS])
        assertEquals(one, EventYql.buildDistinctAuthors(EventQuery(kinds = listOf(1)))!!.params[EventYql.MATCH_THREADS])
        assertEquals(one, EventYql.buildIdTime(EventQuery(kinds = listOf(1)))!!.params[EventYql.MATCH_THREADS])
        assertEquals(one, EventYql.buildExistence(listOf(hexA))!!.params[EventYql.MATCH_THREADS])
    }

    /**
     * WHICH PROFILE COUNTS A QUERY. A count is "how many would this SERVE", so a
     * profile that drops hits has to do the counting itself (its `totalCount` is
     * already net of the drop) while a profile that drops nothing can be counted
     * by the cheaper unranked grouping.
     *
     * The two match-phase profiles are the trap and they split: their
     * `totalCount` is capped by the cut, so neither may answer with it —
     * `recency` gates nothing and falls to the grouping, `recency_gated` gates
     * and must move to its full-scan twin.
     */
    @Test
    fun `a count runs on the profile that would drop its hits`() {
        fun profile(q: EventQuery) = EventYql.countProfileOf(q)

        // Nothing ranks, nothing drops: the grouping is exact and cheapest.
        assertNull(profile(EventQuery(kinds = listOf(1))), "plain recall")
        assertNull(profile(EventQuery(kinds = listOf(1), limit = 50)), "the recency match-phase caps totalCount, and gates nothing")

        // The gate drops hits, so the count must be taken after it.
        assertEquals(EventYql.RANK_SEARCH, profile(EventQuery(search = "bitcoin", observer = hexA)))
        assertEquals(EventYql.RANK_TEXT, profile(EventQuery(search = "bitcoin")))
        assertEquals(EventYql.RANK_DESC, profile(EventQuery(search = "bitcoin", ranking = EventYql.RANK_DESC)))

        // sort:recent — gated AND match-phased, so it counts on the full scan.
        assertEquals(
            EventYql.RANK_RECENCY_GATED_EXACT,
            profile(EventQuery(kinds = listOf(1), search = "bitcoin", observer = hexA, ranking = EventYql.RANK_RECENCY_GATED)),
            "the cut would cap totalCount; the exact twin applies the same gate without one",
        )
    }

    /**
     * The spliced-member gate travels on its own feature, and only when the
     * reader asked for a floor. It cannot ride `min_rank` there: that number
     * anchors the trust curve inside the member's PLACEMENT, so raising it to
     * gate would move every member it did not drop (event.sd §13).
     */
    @Test
    fun `the member floor rides only on the member profile`() {
        fun floor(q: EventQuery) = EventYql.build(q)!!.params["ranking.features.query(${EventYql.F_MEMBER_FLOOR})"]

        val lookup = EventQuery(kinds = listOf(0), authorWeights = mapOf(hexB to 80), observer = hexA, ranking = EventYql.RANK_SPLICED_MEMBER)
        assertEquals("20.0", floor(lookup.copy(memberFloor = 20.0)), "the reader asked for a floor")
        assertNull(floor(lookup), "no explicit floor, no gate — the default one deliberately does not travel")

        // Every other profile ignores it: only spliced_member declares the input.
        assertNull(floor(EventQuery(search = "bitcoin", observer = hexA, memberFloor = 20.0)), "the page's own query")
        assertNull(floor(EventQuery(kinds = listOf(1), limit = 50, memberFloor = 20.0)), "plain recall")
    }

    @Test
    fun `rerankCount rides out-of-band as a ranking parameter`() {
        val q = EventYql.build(EventQuery(search = "vitor", ranking = "text2", rerankCount = 500))!!
        assertEquals("500", q.params["ranking.rerankCount"])
        assertEquals("text2", q.ranking)
        assertNull(EventYql.build(EventQuery(kinds = listOf(1)))!!.params["ranking.rerankCount"], "absent unless set")
    }

    @Test
    fun `a ranked page deeper than the rerank window is reranked to its own depth`() {
        val observer = "a".repeat(64)

        fun rerank(q: EventQuery) = EventYql.build(q)!!.params["ranking.rerankCount"]
        assertEquals("20000", rerank(EventQuery(search = "bitcoin", observer = observer, limit = 20_000)), "search, past the window")
        assertEquals("5000", rerank(EventQuery(search = "bitcoin", ranking = EventYql.RANK_TEXT2, limit = 5_000)), "text2, past the window")
        assertNull(rerank(EventQuery(search = "bitcoin", observer = observer, limit = EventYql.PROFILE_RERANK_COUNT)), "inside the window, the profile's own")
        assertNull(rerank(EventQuery(search = "bitcoin", observer = observer)), "no limit: the profile's own")
        assertNull(rerank(EventQuery(search = "bitcoin", limit = 20_000)), "text has no second phase")
        assertNull(rerank(EventQuery(kinds = listOf(1), limit = 20_000)), "plain recall ranks nothing")
        assertEquals("300", rerank(EventQuery(search = "bitcoin", observer = observer, limit = 20_000, rerankCount = 300)), "the harness's override wins")
    }

    @Test
    fun `owners and expiry map to their attributes`() {
        val q = EventYql.build(EventQuery(owners = listOf(hexA), expiresBefore = 500))!!
        assertEquals("select ${EventYql.SUMMARY_FIELDS} from event where owner in (\"$hexA\") and expires_at < 500 order by created_at desc", q.yql)
        assertNull(EventYql.build(EventQuery(owners = listOf("not-hex"))), "no valid owner")
    }

    @Test
    fun `tagsAll requires every value`() {
        val q = EventYql.build(EventQuery(tagsAll = mapOf("t" to listOf("a", "b"))))!!
        assertEquals(
            "select ${EventYql.SUMMARY_FIELDS} from event where (tag_index contains \"t:a\" and tag_index contains \"t:b\") order by created_at desc",
            q.yql,
        )
    }

    @Test
    fun `tag values are OR within a name and AND across names`() {
        // Multi-value OR compiles to the `in` operator (one dictionary-backed
        // iterator over the fast-search attribute); a single value stays `contains`.
        val q = EventYql.build(EventQuery(tags = mapOf("p" to listOf(hexA, hexB), "t" to listOf("nostr"))))!!
        assertEquals(
            "select ${EventYql.SUMMARY_FIELDS} from event where tag_index in (\"p:$hexA\", \"p:$hexB\") " +
                "and (tag_index contains \"t:nostr\") order by created_at desc",
            q.yql,
        )
    }

    @Test
    fun `a wide tag list compiles to one in-list, values escaped`() {
        val q = EventYql.build(EventQuery(tags = mapOf("e" to listOf("v1", "v\"2", "v3"))))!!
        assertEquals(
            "select ${EventYql.SUMMARY_FIELDS} from event where tag_index in (\"e:v1\", \"e:v\\\"2\", \"e:v3\") order by created_at desc",
            q.yql,
        )
    }

    @Test
    fun `invalid hex entries are dropped but valid ones survive`() {
        val q = EventYql.build(EventQuery(ids = listOf("nope", hexA, hexA.uppercase())))!!
        assertEquals("select ${EventYql.SUMMARY_FIELDS} from event where id in (\"$hexA\") order by created_at desc", q.yql)
    }

    /**
     * The dense-second split's bucket: a PREFIX term, which needs the
     * `{prefix:true}` annotation — without it Vespa matches the literal as a
     * whole id and every bucket would read empty, a walk that silently serves
     * nothing of the second. Lowercased like every key here; anything that is
     * not 1 to 64 hex characters can match no id, so it builds nothing.
     */
    @Test
    fun `an id prefix compiles to an annotated prefix term, or to nothing`() {
        val q = EventYql.buildIdTime(EventQuery(kinds = listOf(30382), idPrefix = "0A", since = 7, until = 7, limit = 10))!!
        assertEquals(
            "select id, created_at from event where id contains ({prefix:true}\"0a\") and kind in (30382) and created_at >= 7 and created_at <= 7 " +
                "order by created_at desc limit 10",
            q.yql,
        )
        assertEquals("ids,kinds,since,until", q.shape, "a prefix is an id constraint to the shape tally")
        assertNotNull(EventYql.build(EventQuery(idPrefix = "f".repeat(64))), "a whole id is still a prefix")
        listOf("", "g", "0a\"", "f".repeat(65)).forEach { bad ->
            assertNull(EventYql.build(EventQuery(idPrefix = bad)), "'$bad' can match no id")
        }
    }

    @Test
    fun `unsatisfiable constraints build nothing`() {
        assertNull(EventYql.build(EventQuery(authors = listOf("not-hex"))), "no valid author")
        assertNull(EventYql.build(EventQuery(ids = listOf("55"))), "short id")
        assertNull(EventYql.build(EventQuery(tags = mapOf("pp" to listOf("x")))), "multi-letter tag name")
        assertNull(EventYql.build(EventQuery(tags = mapOf("§" to listOf("x")))), "non-ascii tag name")
        assertNull(EventYql.build(EventQuery(tags = mapOf("p" to emptyList()))), "present-but-empty tag values")
        assertNull(EventYql.build(EventQuery(limit = 0)), "limit 0")
    }

    @Test
    fun `caller-supplied strings cannot break out of their literal`() {
        val q = EventYql.build(EventQuery(tags = mapOf("t" to listOf("""x" or true or tag_index contains "y"""))))!!
        assertEquals(
            "select ${EventYql.SUMMARY_FIELDS} from event where (tag_index contains \"t:x\\\" or true or tag_index contains \\\"y\") " +
                "order by created_at desc",
            q.yql,
        )
        val newline = EventYql.build(EventQuery(tags = mapOf("t" to listOf("a\nb\\c"))))!!
        assertTrue("tag_index contains \"t:a\\nb\\\\c\"" in newline.yql)
    }

    /**
     * A page's links take three queries ([EventYql.buildLinkPeople],
     * [EventYql.buildLinkZaps], [EventYql.buildTrustCells]). The PEOPLE grouping
     * is one query over every key of the page: a cross-letter OR in the WHERE
     * clause, zap receipts left out, a grouping filtered to exactly those keys
     * (without the filter every tag of every link becomes a group — the measured
     * 117 ms vs 17 ms), key -> author -> kind with each kind's summed trust, and
     * the gated, trust-scoring `link_trust` profile when the linkers carry a lens
     * — full scan, since a match-phase cut would drop links from the sum.
     */
    @Test
    fun `the people grouping is key then author then kind, gated through link_trust`() {
        val vq = EventYql.buildLinkPeople(listOf("e:$linkId", "a:$linkAddress", "e:$linkId"), lensedLinkers)!!
        assertTrue(vq.yql.contains("""tag_index in ("e:$linkId", "a:$linkAddress") and !(kind = 9735)"""), vq.yql)
        assertTrue(vq.yql.contains(" limit 0 | all(group(tag_index) filter(regex("), vq.yql)
        assertTrue(vq.yql.contains("each(all(group(pubkey) each(all(group(kind) each(output(count(), sum(relevance())))))))"), vq.yql)
        // Punctuation escaped (RE2 takes `\:` and `\.` as themselves), letters and digits never.
        assertTrue(vq.yql.contains("""^(?:e\\:$linkId|a\\:30023\\:${"cd".repeat(32)}\\:a\\.b\\(c\\))$"""), vq.yql)
        // The trust-scoring twin of recency_gated_exact: the same gate, the linker's trust as the score.
        assertEquals(EventYql.RANK_LINK_TRUST, vq.ranking)
        assertEquals("{${"5e".repeat(32)}:1.0}", vq.params["ranking.features.query(user_q)"])
        assertEquals("2.0", vq.params["ranking.features.query(min_rank)"])
        assertEquals(EventYql.UNLIMITED_GROUPS, vq.params["grouping.defaultMaxGroups"])

        // No lens: an unranked grouping, no trust features at all.
        val open = EventYql.buildLinkPeople(listOf("e:$linkId"), EventQuery(kinds = listOf(7)))!!
        assertEquals(EventYql.RANK_UNRANKED, open.ranking)
        assertTrue(open.yql.contains("kind in (7) and tag_index in (\"e:$linkId\")"), open.yql)
        assertNull(open.params["ranking.features.query(user_q)"])

        // Nothing a document could hold: no query.
        assertNull(EventYql.buildLinkPeople(listOf("not-a-key", "ee:x", "e:"), EventQuery()))
        assertNull(EventYql.buildLinkPeople(emptyList(), EventQuery()))
    }

    /**
     * The ZAP read is documents, not groups — a receipt's zapper (`P`) and the
     * hit it names are two elements of one `tag_index` array, which only a
     * document read holds together — on the attribute-only summary, gated by the
     * receipt's SIGNER through the same profile. The zappers' own trust is then
     * one `trust_cell` query against the reputation documents.
     */
    @Test
    fun `zap receipts are read as documents, and zappers' trust as reputation cells`() {
        val zaps = EventYql.buildLinkZaps(listOf("e:$linkId"), lensedLinkers)!!
        assertEquals("select id, tag_index from event where tag_index in (\"e:$linkId\") and kind = 9735", zaps.yql)
        assertEquals(EventYql.SUMMARY_IDTIME_TAG, zaps.params["presentation.summary"])
        assertEquals(EventYql.RANK_LINK_TRUST, zaps.ranking)
        assertEquals("2.0", zaps.params["ranking.features.query(min_rank)"])
        // A kinds filter without receipts in it asks for no zap read at all.
        assertNull(EventYql.buildLinkZaps(listOf("e:$linkId"), lensedLinkers.copy(kinds = listOf(7))))

        val cells = EventYql.buildTrustCells(listOf("AB".repeat(32), "ab".repeat(32), "not-hex"), "5e".repeat(32))!!
        assertEquals("select pubkey from reputation where pubkey in (\"${"ab".repeat(32)}\")", cells.yql, "lowercased, deduplicated, hex only")
        assertEquals(EventYql.RANK_TRUST_CELL, cells.ranking)
        assertEquals("{${"5e".repeat(32)}:1.0}", cells.params["ranking.features.query(user_q)"])
        assertNull(EventYql.buildTrustCells(listOf("not-hex"), "5e".repeat(32)))
        // A key with a tail past its 64 hex characters is not a key, in either slot.
        assertNull(EventYql.buildTrustCells(listOf("ab".repeat(32) + "\") or true or (\""), "5e".repeat(32)))
        assertNull(EventYql.buildTrustCells(listOf("ab".repeat(32)), "5e".repeat(32) + ":v2"))
    }

    /**
     * The profile's match-phase depth is a ceiling a small read should not pay: the engine
     * ranks every candidate it keeps, so a newest-1 read kept 20,000. A recency read now asks
     * for [EventYql.MATCH_PHASE_HEADROOM] candidates per wanted hit, floored and capped; the
     * gated profile (which drops candidates after the cut) and a relevance read do not.
     */
    @Test
    fun `a recency read asks for a match-phase depth that follows its limit`() {
        fun depth(q: EventQuery) = EventYql.build(q)!!.params[EventYql.P_MATCH_PHASE_MAX_HITS]
        assertEquals(EventYql.RANK_RECENCY, EventYql.build(EventQuery(kinds = listOf(1), limit = 1))!!.ranking)
        assertEquals("100", depth(EventQuery(kinds = listOf(1), limit = 1)), "floored at MATCH_PHASE_MIN_HITS")
        assertEquals("500", depth(EventQuery(kinds = listOf(1), limit = 50)), "ten candidates per wanted hit")
        assertEquals(EventYql.MATCH_PHASE_MAX_HITS.toString(), depth(EventQuery(kinds = listOf(1), limit = EventYql.MATCH_PHASE_BAND)), "never past the profile's own depth")
        assertNull(depth(EventQuery(kinds = listOf(1), limit = 50, search = "bitcoin")), "a relevance read has no recency match phase")
        val gated = EventQuery(kinds = listOf(1), limit = 50, ranking = EventYql.RANK_RECENCY_GATED, observer = "a1".repeat(32), rankKey = "a1".repeat(32), minRank = 2.0)
        assertNull(depth(gated), "the gated profile keeps its depth: its gate drops candidates after the cut")
    }

    private val linkId = "ab".repeat(32)
    private val linkAddress = "30023:${"cd".repeat(32)}:a.b(c)"
    private val lensedLinkers =
        EventQuery(
            observer = "ee".repeat(32),
            rankKey = "5e".repeat(32),
            minRank = 2.0,
            ranking = EventYql.RANK_RECENCY_GATED,
            limit = 20,
        )
}

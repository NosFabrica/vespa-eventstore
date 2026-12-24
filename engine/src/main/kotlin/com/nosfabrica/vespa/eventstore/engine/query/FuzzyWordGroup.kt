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

import com.nosfabrica.vespa.eventstore.engine.text.EdgeText
import com.nosfabrica.vespa.eventstore.engine.text.IndexableChars
import com.nosfabrica.vespa.eventstore.engine.text.NearText
import com.nosfabrica.vespa.eventstore.engine.text.StemText

/**
 * Per-word recall over the schema's search fields and match ladder — the
 * drift-prone half of [EventYql], isolated here; MockVespaEngine's parser
 * guards against drift.
 *
 * One match group per query word, AND'd: EVERY word must land somewhere on
 * the doc. Within its group a word matches loosely (any field, through
 * exact/prefix/fuzzy/trigram alike); ranking sorts the full-coverage results
 * out. Two synthetic groups keep concatenated handles reachable: a joined
 * variant for 2+ words ("John Carvalho" finds @johncarvalho), OR'd against
 * the whole conjunction since it satisfies every word at once; and
 * adjacent-pair concatenations for 3+ words, each standing in for its two words.
 *
 * Injection safety: words go out-of-band as query parameters, never inlined —
 * @w0..@wN AS TYPED (exact clauses; index fields fold linguistically) and
 * @f0..@fN [NearText.fold]-folded (near clauses; ATTRIBUTE fields match
 * raw bytes, so the fold must match the feed's or "jose" never reaches
 * "josé"). Trigram literals are filtered to alphanumerics — safe to embed.
 *
 * PREFIX / FUZZY must be DIRECT terms against ATTRIBUTE fields (*_parts /
 * *_tokens), never annotations on `userInput()`: userInput silently DROPS
 * prefix/fuzzy annotations (a no-op, no error), and the direct form against
 * an `index` field is rejected outright (HTTP 400). The INDEX fields stay
 * exact-only; their prefix reach lives on the attribute siblings
 * ([PREFIX_ONLY_FIELDS]).
 */
internal object FuzzyWordGroup {
    /**
     * The attribute fields prefix AND fuzzy terms match against (fed by
     * NearText). Both granularities are load-bearing and both are still fed —
     * parts splits at every word start ("meme" finds "BitcoinMemeTreasury"),
     * tokens keeps whole tokens plus joined variants ("vitorp" prefixes
     * "vitorpamplona") — they just share one column per tier
     * ([NearText.mergeNear]).
     */
    val NEAR_FIELDS = listOf("name_near", "search_primary_near")

    /**
     * Prefix-ONLY attribute fields: hashtag/summary tokens ("bitco" ->
     * #bitcoin) and the identity/affiliation segments of nip05/lud16/website/
     * about. The affil column keeps recall CONTINUOUS while a name is being
     * typed — docs the finished word reaches must not vanish for its prefixes
     * (SearchPrefixLadderIT). No fuzzy on either: this text builds a much
     * larger dictionary than names, and a typo'd hashtag or domain isn't
     * worth the walk. Scored by the schema's WEAK tier, not the near tier.
     */
    val PREFIX_ONLY_FIELDS = listOf("search_secondary_tokens", "affil_tokens")

    /** Every attribute field the near/weak clauses can reference — the client's compatibility net matches 400s against these names. */
    val ALL_NEAR_FIELDS = NEAR_FIELDS + PREFIX_ONLY_FIELDS

    /**
     * Hard ceiling on typos: a hit needing more edits is not matched at all.
     * Vespa's maxEditDistance enforces it at MATCH time, so an over-budget doc
     * never enters the candidate set — it is not merely ranked low.
     */
    const val MAX_TYPO_EDITS = 3

    /**
     * How much of a word the trigram nets read ([gramHead]): as long as the longest near
     * element ([NearText.MAX_ELEMENT_LEN]), the length past which this engine already treats a
     * "name" as data noise.
     */
    const val MAX_GRAM_CHARS = NearText.MAX_ELEMENT_LEN

    /**
     * Minimum word length for a prefix clause: 1-2 Latin characters would
     * sweep a large corpus slice for no precision gain, and 3 matches the
     * trigram floor.
     */
    const val MIN_PREFIX_LEN = 3

    /**
     * ...but 3 is a LATIN heuristic: a 2-character CJK query ("中村") is as
     * specific as 5-6 Latin characters. Any word with a non-ASCII character
     * gets the lower floor; those dictionaries are sparse enough to stay cheap.
     */
    const val MIN_PREFIX_LEN_NON_ASCII = 2

    /**
     * Minimum AND'd trigrams for the NAME-side infix nets (word >= 4 chars).
     * AND-of-trigrams is a near-substring test — "dell" (del ∧ ell) reaches
     * ODELL without the old OR net's noise. 2 keeps "dell"-length infixes
     * reachable; hits score in the WEAK tier, under every anchored match.
     */
    const val MIN_AND_GRAMS_NAME = 2

    /**
     * Minimum AND'd trigrams for the long-TEXT nets (word >= 5 chars): long
     * fields hold far more trigrams, so fewer degenerates into a bare
     * substring test. Short words still reach those fields via their exact clause.
     */
    const val MIN_AND_GRAMS_TEXT = 3

    /**
     * Minimum trigrams for a PHRASE gram clause ([PHRASE_GRAM_FIELDS]) — two, so
     * a 4-character word qualifies.
     *
     * Lower than [MIN_AND_GRAMS_TEXT] because the two floors guard different
     * things. ANDing few trigrams degenerates into a bare substring test, so its
     * floor buys PRECISION. A phrase is an exact-substring test at any length —
     * two trigrams as a phrase is still "these six characters, in this order" —
     * so nothing degenerates and the only remaining concern is SELECTIVITY. Two
     * is where the posting-list walk stays worth it; a single trigram matches so
     * much of a body corpus that it is not a query, it is a scan.
     *
     * VERIFIED on Vespa 8 (2026-08-15): `phrase("bit","itc")` — the 4-character
     * word "bitc" — matches a document reading "Bitcoin fixes this". That is the
     * as-you-type keystroke the AND-net's 5-character floor could never serve.
     *
     * It is also where CJK BODY reach begins, which is new. Vespa does not
     * segment an unbroken CJK run, so the exact column can never reach a word
     * inside one (verified: an exact query for a 5-character Chinese phrase
     * present in a body returns nothing) — the gap README called permanent.
     * Trigrams need no segmentation, so this net reaches it, and for CJK four
     * characters is a real word rather than a fragment. No special case exists
     * or is needed: the same two-trigram floor serves both scripts, it just
     * means "4 characters" in one and "a whole word" in the other.
     */
    const val MIN_PHRASE_GRAMS = 2

    /**
     * [MIN_PHRASE_GRAMS] for a word written in a DENSE script (Han, kana, Hangul):
     * ONE trigram, so a 3-character word reaches the body.
     *
     * The two-trigram floor exists because a single trigram is not selective: in
     * Latin text "the" or "ing" sits in most bodies. That argument is about the
     * alphabet, and a CJK alphabet runs to thousands of characters, so one CJK
     * trigram is as rare as a whole word. And for these scripts three characters
     * IS a whole word: 東京都, 新幹線, 中華街. Below the floor no clause was
     * emitted at all, and since Vespa does not segment an unbroken CJK run, the
     * exact column could not reach the word either. MEASURED on a 404k-event slice
     * of the live relay (2026-10-18), 3-character searches found 8% of the Chinese
     * and 4% of the Japanese notes holding the word; a single-trigram match finds
     * all of the Chinese ones. Two-character words (東京, 会社) still yield no
     * trigram and stay unreachable: that needs a second gram size in the index.
     */
    const val MIN_PHRASE_GRAMS_DENSE = 1

    /**
     * The per-word groups AND'd into one parenthesized clause, filling
     * [params] with the out-of-band words.
     *
     * Each adjacent-pair concatenation covers exactly ITS two words, so it is
     * OR'd into both words' requirements and nowhere else. The joined variant
     * covers EVERY word at once, so it hoists out of the conjunction and is
     * emitted ONCE — duplicates would inflate matchCount (the exact tier's
     * text score). The pair groups' two-way ride is the accepted residual:
     * bounded, since synthetic groups are exact+prefix only, the shape needs
     * 3+ words, and only docs matching the concatenation see it.
     */
    fun clause(
        words: List<String>,
        params: MutableMap<String, String>,
        nearFields: Boolean = true,
        bodyGram: Boolean = true,
        bodyEdge: Boolean = false,
        stemLanguage: String? = null,
        profileOnly: Boolean = false,
    ): String {
        fun wordGroup(
            name: String,
            word: String,
            synthetic: Boolean,
        ) = wordGroup(name, word, params, synthetic, nearFields, bodyGram, bodyEdge, stemLanguage.takeIf { !synthetic }, profileOnly)

        val own =
            words.mapIndexed { i, word ->
                params["w$i"] = word
                wordGroup("w$i", word, synthetic = false)
            }
        if (words.size == 1) return "(${own[0]})"
        val coverers = List(words.size) { ArrayList<String>() }
        if (words.size >= 3) {
            for (i in 0 until words.size - 1) {
                val pair = words[i] + words[i + 1]
                params["wp$i"] = pair
                val group = wordGroup("wp$i", pair, synthetic = true)
                coverers[i] += group
                coverers[i + 1] += group
            }
        }
        val required =
            words.indices.joinToString(" and ") { i ->
                if (coverers[i].isEmpty()) own[i] else "(${(listOf(own[i]) + coverers[i]).joinToString(" or ")})"
            }
        val joined = words.joinToString("")
        params["wj"] = joined
        val joinedGroup = wordGroup("wj", joined, synthetic = true)
        return "(($required) or $joinedGroup)"
    }

    /** True when the shortest word is short enough to lean harder on the trigram net (drives query(w_gram)). */
    fun leansOnGrams(words: List<String>): Boolean = words.minOf { it.length } <= 3

    /**
     * One word's match clauses: exact per search field, direct prefix/fuzzy
     * against the near attributes, the prefix-only clause, the AND-gram nets.
     *
     * [synthetic] marks the concatenations built in [clause]: exact + prefix
     * but NO fuzzy (a 20+ char concatenation would draw the top typo budget —
     * the most expensive matcher — for a token nobody typed) and no trigrams
     * (the concatenation's grams are a superset of the words' own: noise, no
     * reach).
     *
     * [nearFields] off drops every clause referencing the near/weak attribute
     * fields — the compatibility demotion for a schema that predates them,
     * where any reference is HTTP 400 (see SchemaFallbacks.withNearFallback).
     * [bodyGram] off is the same demotion for [PHRASE_GRAM_FIELDS], which
     * shipped later still. The AND gram nets are NOT gated: those *_gram fields
     * exist on every deployed schema.
     *
     * [profileOnly] keeps the clauses a profile can answer and drops the generic
     * tier's: what [QuestionClause] leaves of the every-word rule.
     */
    private fun wordGroup(
        name: String,
        literal: String,
        params: MutableMap<String, String>,
        synthetic: Boolean,
        nearFields: Boolean,
        bodyGram: Boolean,
        bodyEdge: Boolean,
        stemLanguage: String?,
        profileOnly: Boolean,
    ): String {
        val clauses = ArrayList<String>()
        for (field in if (profileOnly) PROFILE_FIELDS else SEARCH_FIELDS) clauses += exactClause(field, "@$name", roleOf(field))
        // A word with no letter or digit ("⚡", "🔥🔥") is exact-only: the near
        // attributes and the gram fields hold letters and digits alone, so a
        // prefix, typo or n-gram clause for it could match nothing and would
        // still cost its dictionary walk.
        if (!IndexableChars.hasLetterOrDigit(literal)) return "(${clauses.joinToString(" or ")})"
        if (nearFields) {
            // The folded twin rides out-of-band too. Floors and budgets use
            // the FOLDED form — the string the attribute dictionaries hold.
            val folded = NearText.fold(literal)
            val near = nearClauses("@f$name", folded, allowFuzzy = !synthetic, profileOnly = profileOnly)
            if (near.isNotEmpty()) {
                params["f$name"] = folded
                clauses += near
            }
        }
        if (!synthetic) {
            val gramWord = gramHead(literal)
            for (gramField in if (profileOnly) PROFILE_GRAM_FIELDS else INFIX_GRAM_FIELDS + TEXT_GRAM_FIELDS) {
                andGramClause(gramWord, gramField, if (gramField in TEXT_GRAM_FIELDS) MIN_AND_GRAMS_TEXT else MIN_AND_GRAMS_NAME)?.let { clauses += it }
            }
            // PROTOTYPE (#161): with [bodyEdge], a word the edge column can serve
            // is ONE term against it; only the words it cannot (unspaced scripts,
            // inner punctuation) still pay the phrase. Same gate as the phrase —
            // [bodyGram] is off exactly where a body cannot match.
            val edge = if (bodyGram && bodyEdge) EdgeText.queryTerm(literal) else null
            if (edge != null) {
                params["e$name"] = edge
                clauses += "($EDGE_FIELD contains @e$name)"
            } else if (bodyGram) {
                for (gramField in PHRASE_GRAM_FIELDS) {
                    phraseGramClause(gramWord, gramField)?.let { clauses += it }
                }
            }
            // The word's STEM in the stemmed body column of the language the search
            // says it is in (EventQuery.stemLanguage): "notícia" reaching "notícias".
            // A body-rung hit (event.sd, tier_body_match), so an exact hit, which also
            // earns bm25(search_text), still ranks above it.
            if (stemLanguage != null) {
                StemText.stemQuery(stemLanguage, literal)?.let { stem ->
                    params["s$name"] = stem
                    clauses += "(${StemText.field(stemLanguage)} contains @s$name)"
                }
            }
        }
        return "(${clauses.joinToString(" or ")})"
    }

    /**
     * The part of a word its gram nets read: the first [MAX_GRAM_CHARS] chars, cut at a code point.
     *
     * A gram net costs one term per character on every gram field — five AND nets and the body
     * phrase — so a word the search caps let through at its full length
     * ([IndexableChars.MAX_WORD_CHARS]) built ~50 KB of YQL alone, and 32 of them 1.5 MB.
     * The head's trigrams are a subset of the word's, so the net only gets LOOSER (every
     * document the whole word's net reaches, this one reaches too), and a run of 62 trigrams
     * ANDed, or as a phrase, is as specific as a partial-word match needs to be. Words up to
     * the cap, which is every name and nearly every word, are untouched.
     */
    private fun gramHead(word: String): String {
        if (word.length <= MAX_GRAM_CHARS) return word
        val end = if (Character.isHighSurrogate(word[MAX_GRAM_CHARS - 1])) MAX_GRAM_CHARS - 1 else MAX_GRAM_CHARS
        return word.substring(0, end)
    }

    /**
     * The EXACT clause for one (field, word) via userInput() — feeds
     * matchCount(field), the schema's exact tier; labels feed
     * itemRawScore(mtch_*). Prefix/fuzzy are per-word, not per-field, and go
     * to the merged attribute fields via [nearClauses].
     */
    private fun exactClause(
        field: String,
        param: String,
        role: Role,
    ): String {
        val label =
            when (role) {
                Role.PRIMARY -> ",label:\"mtch_exact\""
                Role.AFFILIATION -> ",label:\"mtch_affil\""
                Role.RECALL -> ""
            }
        return "({defaultIndex:\"$field\"$label}userInput($param))"
    }

    /**
     * The direct prefix + fuzzy terms for one FOLDED word, emitted ONCE per
     * word (the attribute fields already merge their sources). These feed the
     * schema's near tier — how an exact hit still ranks above a prefix or
     * typo hit. prefixLength:2 bounds the fuzzy matcher's dictionary walk.
     * Only the TOP edit budget is emitted: maxEditDistance:N subsumes every
     * smaller N, so per-tier clauses would be duplicate matching work.
     *
     * Nothing for a word no element can answer: [NearText] drops elements
     * longer than [NearText.MAX_ELEMENT_LEN] chars, so no element STARTS with
     * a longer word, and none lies within the typo budget of a word more than
     * that budget longer (code points, which is what an edit counts, are never
     * more than chars). Such a clause matches nothing and still walks its
     * dictionary — on a pasted URL or a concatenation of many words.
     */
    private fun nearClauses(
        param: String,
        folded: String,
        allowFuzzy: Boolean,
        profileOnly: Boolean,
    ): List<String> {
        val clauses = ArrayList<String>()
        // Prefix goes to every near/weak attribute alike; only fuzzy is
        // restricted to [NEAR_FIELDS] (hence [PREFIX_ONLY_FIELDS]' name).
        if (folded.length >= minPrefixLen(folded) && folded.length <= NearText.MAX_ELEMENT_LEN) {
            for (field in if (profileOnly) PROFILE_NEAR_FIELDS else ALL_NEAR_FIELDS) clauses += "($field contains ({prefix:true}$param))"
        }
        val edits = if (allowFuzzy) wordMaxEdits(folded) else 0
        if (edits > 0 && folded.codePointCount(0, folded.length) <= NearText.MAX_ELEMENT_LEN + edits) {
            for (field in if (profileOnly) PROFILE_NEAR_FIELDS.filter(NEAR_FIELDS::contains) else NEAR_FIELDS) clauses += "($field contains ({maxEditDistance:$edits,prefixLength:2}fuzzy($param)))"
        }
        return clauses
    }

    private fun minPrefixLen(word: String): Int = if (word.all { it.code < 128 }) MIN_PREFIX_LEN else MIN_PREFIX_LEN_NON_ASCII

    /**
     * AND of the word's trigrams against a gram field — every trigram must be
     * present, a bounded near-substring test. [minGrams] separates the tight
     * name-side infix nets ([MIN_AND_GRAMS_NAME]) from the long-text nets
     * ([MIN_AND_GRAMS_TEXT]); below the floor no clause is emitted at all.
     */
    private fun andGramClause(
        word: String,
        gramField: String,
        minGrams: Int,
    ): String? {
        // Lowercase: the *_gram fields are lowercase-indexed — uppercased
        // trigrams from "Vitor" would silently never match.
        val grams = trigrams(word.lowercase())
        if (grams.size < minGrams) return null
        // Each trigram ONCE: a term ANDed with itself matches nothing more, and
        // "hahaha…" (30 chars) was 28 terms on each of five nets for 2 distinct
        // trigrams. The floor above still counts every one, so which words get a
        // net is unchanged. Not in [phraseGramClause]: a phrase needs a repeat
        // at its own position.
        return grams.distinct().joinToString(" and ", prefix = "(", postfix = ")") { "$gramField contains \"$it\"" }
    }

    /**
     * A word's trigrams as a PHRASE against a gram field — an exact-substring
     * test, because Vespa's gram tokenizer emits trigrams at CONSECUTIVE
     * positions and a phrase requires them consecutively.
     *
     * This is the whole difference between this net and [andGramClause], and it
     * is a correctness difference, not a tuning one. ANDing the trigrams
     * independently discards position and asks only whether each appears
     * somewhere in the field, which on a long body degenerates: VERIFIED on
     * Vespa 8 (2026-08-15), the AND form of "vitor" matched a document reading
     * "Take a vitamin and open the editor" (`vit` from vitamin, `ito`/`tor` from
     * editor) while the phrase form matched only the document that contains the
     * word. Measured on bodies not containing the query word, the AND net's
     * false-positive rate climbs 0.5% -> 4.0% as the body grows 100 -> 2000
     * words (5-character words); the phrase form measures 0.0% at every length.
     *
     * FOLDED through [NearText.foldLikeNormalize], not merely lowercased, and paired
     * with `normalize` in the field's indexing expression — see the field in
     * event.sd for the measurement. A gram field does NOT accent-fold the way a
     * normal index field does, so without the pair "lazar" cannot reach a body
     * reading "Lázaro" even though the whole word "lazaro" can, which makes
     * partial-word search worse than whole-word search on accented text. The
     * two sides must move together: normalize without folding breaks the
     * accented spelling, folding without normalize breaks the ascii one.
     *
     * [NearText.foldLikeNormalize], not [NearText.fold]: `normalize` is accent-only,
     * so the NFKD fold the near attributes use would expand full-width forms and
     * ligatures the document side leaves intact, and the two ends could never
     * meet on that text.
     *
     * NOT shared with [andGramClause], deliberately: the other gram fields are
     * matched with unfolded trigrams against an unfolded index, which is at
     * least self-consistent, and folding only one end of those would break them.
     *
     * BAILS OUT rather than dropping a trigram. [trigrams] filters non-alnum
     * grams, which is harmless for an AND (fewer conjuncts, looser) but wrong
     * for a phrase: dropping a middle gram makes the survivors non-adjacent, so
     * the clause demands an adjacency the document cannot have and silently
     * matches nothing. A word with punctuation inside it therefore gets no
     * phrase clause at all and rides its exact clause, which is what tokenized
     * the document that way in the first place.
     *
     * Bails out, too, on a word whose trigrams Vespa would refuse as a phrase
     * ([PhraseRuns]: "noooooooo" is six "ooo" in a row, a 24-character
     * "hahaha…" eleven "hah"), an HTTP 400 for the WHOLE query. Not cut or
     * split like a typed phrase: dropping a middle gram breaks adjacency
     * exactly as above, and a word split into pieces is a looser substring
     * test than this net exists to be. The word keeps its exact, near and
     * AND-gram clauses.
     */
    private fun phraseGramClause(
        word: String,
        gramField: String,
    ): String? {
        val lower = NearText.foldLikeNormalize(word)
        val all = (0..lower.length - 3).map { lower.substring(it, it + 3) }
        val floor = if (isDenseScript(lower)) MIN_PHRASE_GRAMS_DENSE else MIN_PHRASE_GRAMS
        if (all.size < floor || all.any { gram -> !gram.all(::isGramChar) } || (all.size > PhraseRuns.MAX_RUN && !PhraseRuns.fits(all))) return null
        if (all.size == 1) return "($gramField contains \"${all[0]}\")"
        return all.joinToString(", ", prefix = "($gramField contains phrase(", postfix = "))") { "\"$it\"" }
    }

    /**
     * What Vespa's gram tokenizer keeps inside a gram: letters, digits, and the
     * combining marks [NearText.foldLikeNormalize] leaves in place (a voiced kana's
     * U+3099, a Devanagari vowel sign). VERIFIED (2026-10-18): the document side
     * of "ヨルダン" answers to the gram "ルタ\u3099", mark included.
     */
    private fun isGramChar(c: Char): Boolean =
        c.isLetterOrDigit() ||
            Character.getType(c).let { it == Character.NON_SPACING_MARK.toInt() || it == Character.COMBINING_SPACING_MARK.toInt() }

    /**
     * True when [folded] is written in Han, kana or Hangul alone (marks and the
     * prolonged-sound sign ー allowed): the scripts [MIN_PHRASE_GRAMS_DENSE] is for.
     */
    private fun isDenseScript(folded: String): Boolean {
        var dense = false
        var i = 0
        while (i < folded.length) {
            val cp = folded.codePointAt(i)
            when (Character.UnicodeScript.of(cp)) {
                Character.UnicodeScript.HAN,
                Character.UnicodeScript.HIRAGANA,
                Character.UnicodeScript.KATAKANA,
                Character.UnicodeScript.HANGUL,
                -> dense = true

                // Combining marks inherit their base's script; ー is COMMON.
                Character.UnicodeScript.INHERITED, Character.UnicodeScript.COMMON -> if (!Character.isLetter(cp) && Character.getType(cp) != Character.NON_SPACING_MARK.toInt()) return false

                else -> return false
            }
            i += Character.charCount(cp)
        }
        return dense
    }

    /** Alphanumeric-only trigrams — safe to embed in YQL without escaping. */
    private fun trigrams(word: String): List<String> =
        (0..word.length - 3)
            .map { word.substring(it, it + 3) }
            .filter { gram -> gram.all(Char::isLetterOrDigit) }

    /**
     * Per-word typo budget, capped at [MAX_TYPO_EDITS] and length-gated: an
     * edit budget is only meaningful as a FRACTION of the word (~22-25% per
     * tier, where Meilisearch sits) — 3 edits on a 6-letter word matches a
     * different word, not a typo. Does NOT govern prefix matching: an
     * unfinished word is not typos; prefix is bounded by [minPrefixLen] and
     * start-anchoring.
     */
    private fun wordMaxEdits(word: String): Int =
        minOf(
            MAX_TYPO_EDITS,
            when {
                word.length >= 13 -> 3
                word.length >= 9 -> 2
                word.length >= 4 -> 1
                else -> 0
            },
        )

    private enum class Role { PRIMARY, AFFILIATION, RECALL }

    /**
     * Field roles for the exact clause's label: PRIMARY = name-tier fields
     * (mtch_exact), AFFILIATION = bio/website (mtch_affil), RECALL = the
     * rest, unlabeled.
     */
    private fun roleOf(field: String): Role =
        when (field) {
            "name", "display_name", "nip05", "lud16", "search_primary" -> Role.PRIMARY
            "about", "website" -> Role.AFFILIATION
            else -> Role.RECALL
        }

    /**
     * Every column an exact clause searches — the recall surface. NOT private:
     * VespaAppTest reads it back against the shipped schema, so a column added
     * here without a `fieldset default` entry and a `real_match()` term fails
     * the build. A searchable column with no rung is DELETED by
     * text_score_cutoff, not merely ranked low.
     */
    val SEARCH_FIELDS =
        listOf("name", "display_name", "about", "nip05", "lud16", "website", "search_primary", "search_secondary", "search_text", "search_location")

    /** The columns of [SEARCH_FIELDS] that describe a profile: the every-word half of [QuestionClause]. */
    private val PROFILE_FIELDS = listOf("name", "display_name", "about", "nip05", "lud16", "website")

    /** [ALL_NEAR_FIELDS]' profile half. */
    private val PROFILE_NEAR_FIELDS = listOf("name_near", "affil_tokens")

    /** The profile half of [INFIX_GRAM_FIELDS] and [TEXT_GRAM_FIELDS]. */
    private val PROFILE_GRAM_FIELDS = listOf("name_gram", "display_name_gram", "about_gram")

    /**
     * Name-side gram fields, matched ONLY by the tight AND net (the unbounded OR
     * net recalled "model" for "ode"). matchCount feeds the weak tier via
     * infix_gram_match().
     */
    private val INFIX_GRAM_FIELDS = listOf("name_gram", "display_name_gram", "search_primary_gram")

    private val TEXT_GRAM_FIELDS = listOf("about_gram", "search_secondary_gram")

    /**
     * Gram fields matched by PHRASE rather than by the AND net — the body's
     * partial-word reach, and the only reach it has (there is no
     * `search_text_near`; see the field's comment in event.sd for why an
     * attribute is unaffordable on a column filled by every document).
     *
     * NOT private: [SchemaFallbacks] matches 400s against these names, the same
     * way it does for [ALL_NEAR_FIELDS]. Unlike the other gram fields, this one
     * does NOT exist on every deployed schema — it shipped 2026-08-15 — so a
     * reference to it is an HTTP 400 against an older serving schema and needs
     * the same compatibility demotion the near columns get.
     */
    val PHRASE_GRAM_FIELDS = listOf("search_text_gram")

    /** PROTOTYPE (#161): the body's fed word prefixes ([EdgeText]), matched by one exact term. */
    const val EDGE_FIELD = "search_text_edge"

    /**
     * True when a query over [kinds] can reach a document carrying a body —
     * the condition for emitting [PHRASE_GRAM_FIELDS]. No kinds is every kind;
     * the body-less set is [EventYql.BODYLESS_KINDS].
     *
     * Judged per COMPILED query, from that query's own kinds, never once per
     * filter: the store re-aims a search at pointer kinds (labels, lists,
     * assertions — `SearchReferenceExpansion.companions`) with `copy(kinds = …)`,
     * and a flag settled on the `kinds:[0]` original would ride into a label
     * companion that does have a body.
     */
    fun bodyReachable(kinds: Collection<Int>): Boolean = kinds.isEmpty() || kinds.any { it !in EventYql.BODYLESS_KINDS }
}

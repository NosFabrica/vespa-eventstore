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

import com.vitorpamplona.quartz.utils.Hex

/**
 * An event id as the four `long` attributes event.sd keeps it in ([FIELDS]), and the wire rewrite
 * that asks for ids through them.
 *
 * WHY. The id is 32 bytes, unique to its document, and as a 64-character string attribute it cost
 * about 104 bytes a document in RAM, over a third of it the characters. Four longs hold the same 32
 * bytes in about 59 (docs/attribute-memory.md §4.2). The schema derives them from the fed `id`
 * (`hexdecode`), so no writer sends them and none can get them wrong; `id` itself stays in the
 * document store, for the reads that read documents anyway.
 *
 * [EventYql] keeps building with the hex ids it is given, and [onWords] turns the finished query into
 * the four-long form just before it is sent (`VespaEventIndex.queryBody`), the one place every read
 * passes. A schema that still matches ids as strings answers that form with a 400 naming [KEY], and
 * is asked by string ([onString], then as built:
 * [com.nosfabrica.vespa.eventstore.engine.client.SchemaFallbacks.idMatches]).
 *
 * MATCHED ON 128 BITS: the first word through its dictionary, the LAST as a filter over what the
 * first left. One word would not do: two events sharing 64 bits of id take 2^32 hashes to make, and
 * a query for one would then answer with both. Two sharing 128 take 2^64. The last rather than the
 * second, which is as strong, so that ids a test or a tool counts up (`000…01`, `000…02`) are told
 * apart too. What comes back is always the whole id.
 *
 * A LIST IS MATCHED LOOSELY: `first in (…) and last in (…)` is a cross product, so an event with the
 * first word of one id asked for and the last word of another matches too. Such a hit is not only one
 * too many: under a page size it takes the place of a real one. Hashes do this once in 2^43 events
 * made for it, counted-up ids at once. So the client checks each hit against [asked], and asks again
 * by [onWordPairs] when one was not asked for; an answer without ids to check (a count, a grouping) is
 * asked that way from the start. Pairs always would be right too, at 30 ms for 500 ids against 6.5.
 * Over [MAX_PAIRS] ids the engine refuses them, and the client drops what was not asked for instead.
 *
 * `8000000000000000` IS A WORD LIKE ANY OTHER to an id, and to Vespa it is `long`'s "no value": left
 * out of a summary (so a word missing beside the others is that one, [hexOrEmpty]), and found by `in`
 * alone, never by `=` or in a `range`. Hence no `=` on a word here. A weight cannot find it, and one id
 * in 2^64 begins with it.
 *
 * A WEIGHT ([EventQuery.idWeights]) is the exception: `dotProduct` keys it on the first word alone. Two
 * ids of one list that share it are both recalled, with one weight between them, which takes a list
 * whose author ground 2^32 hashes to swap confidences inside their own list.
 */
object IdWords {
    /** The four words, most significant first. */
    val FIELDS: List<String> = listOf("id_hi", "id_1", "id_2", "id_3")

    /**
     * The name a query matches the first word by: an ALIAS of `id_hi`, declared only by the schema
     * that no longer matches ids as strings. It is what makes the two schemas tell themselves apart
     * out loud. A schema carrying the words beside the string id (`IdForm.BOTH`) has documents whose
     * words are not written yet, so asking it by `id_hi` would find nothing for them, and say so with
     * a clean, empty answer; asked by a name it does not have, it answers 400.
     */
    const val KEY = "id_key"

    /**
     * The same for the string id: its alias in the schema carrying BOTH forms, and in no other. The
     * schema that drops the string id answers `id in ("…")` with no hits and no error from the moment
     * it is deployed, so a client still asking by string would read every event as not stored; asked
     * by this name, it is refused, and turns to the words.
     */
    const val STRING_KEY = "id_string"

    /** Ids one query can name in pairs: three items each, under Vespa's 10,000 a query (`max-query-items`) with room for its other clauses. */
    const val MAX_PAIRS = 2_500

    /** Hex characters in one word. */
    private const val WORD = 16

    private const val HEX_ID = 64

    /** The word [KEY]'s matches are filtered by. */
    private const val LAST = 3

    /** Word [i] of the 64-hex [id], as Vespa's `hexdecode` reads it: the two's complement of its 16 digits. */
    fun word(
        id: CharSequence,
        i: Int,
    ): Long = java.lang.Long.parseUnsignedLong(id, i * WORD, (i + 1) * WORD, 16)

    /** The 64-hex id a hit's four words spell, null being one Vespa left out; "" for a hit with none of them, which carries no id. */
    fun hexOrEmpty(
        w0: Long?,
        w1: Long?,
        w2: Long?,
        w3: Long?,
    ): String = if (w0 == null && w1 == null && w2 == null && w3 == null) "" else hex(w0 ?: NO_VALUE, w1 ?: NO_VALUE, w2 ?: NO_VALUE, w3 ?: NO_VALUE)

    /** What Vespa keeps for a `long` without a value, and leaves out of a summary. */
    private const val NO_VALUE = Long.MIN_VALUE

    /** The 64-hex id four words spell. */
    fun hex(
        w0: Long,
        w1: Long,
        w2: Long,
        w3: Long,
    ): String {
        val out = ByteArray(HEX_ID)
        hexInto(w0, w1, w2, w3, out)
        return String(out, Charsets.ISO_8859_1)
    }

    /** [hex]'s 64 characters into [out], for a caller decoding many. */
    internal fun hexInto(
        w0: Long,
        w1: Long,
        w2: Long,
        w3: Long,
        out: ByteArray,
    ) {
        put(w0, out, 0)
        put(w1, out, WORD)
        put(w2, out, 2 * WORD)
        put(w3, out, 3 * WORD)
    }

    private fun put(
        word: Long,
        out: ByteArray,
        at: Int,
    ) {
        for (i in 0 until WORD) out[at + i] = DIGITS[(word ushr (60 - 4 * i)).toInt() and 0xf]
    }

    private val DIGITS = "0123456789abcdef".toByteArray(Charsets.ISO_8859_1)

    /**
     * [vq] matching ids by their words, or null when it names no id at all, so there is nothing to
     * rewrite and nothing for an older schema to refuse. Only the clauses [EventYql] writes are read,
     * and only where the text between their quotes is 64-hex. A tag value or a search word holding
     * the same characters cannot be taken for one: inside a literal every quote is escaped, and these
     * clauses open with a bare one.
     */
    fun onWords(vq: VespaQuery): VespaQuery? {
        val yql = rewrite(vq.yql, By.WORDS) ?: return null
        return vq.copy(yql = yql, select = vq.select?.rewritten(::selectOnWords))
    }

    /** [onWords] matching each id's two words TOGETHER, so nothing but the ids asked for: exact, and slower on a list. As YQL alone. [onWords] itself over [MAX_PAIRS] ids. */
    fun onWordPairs(vq: VespaQuery): VespaQuery? {
        var ids = 0
        val yql = rewrite(vq.yql, By.PAIRS) { ids += it.size } ?: return null
        return if (ids > MAX_PAIRS) onWords(vq) else vq.copy(yql = yql, select = null)
    }

    /** The ids each id clause of [vq] names: a hit has to be in every one of them. Empty when none names more than one id, which its words match exactly. */
    fun asked(vq: VespaQuery): List<Set<String>> {
        val lists = ArrayList<Set<String>>()
        if (IN !in vq.yql && DOT !in vq.yql) return lists
        rewrite(vq.yql, By.NONE) { ids -> if (ids.size > 1) lists += ids.toHashSet() }
        return lists
    }

    /** [vq] matching ids as strings, by [STRING_KEY]; null when it names no id. */
    fun onString(vq: VespaQuery): VespaQuery? {
        val yql = rewrite(vq.yql, By.STRING) ?: return null
        return vq.copy(yql = yql, select = vq.select?.rewritten(::selectOnString))
    }

    private const val IN = "id in (\""
    private const val DOT = "dotProduct(id, {\""
    private const val PREFIX = "id contains ({prefix:true}\""

    private enum class By {
        WORDS,
        PAIRS,
        STRING,

        /** Only read what the clauses name: nothing is written. */
        NONE,
    }

    /** Whether [vq] may name an id: false is certain, and costs a look over the text. */
    fun mayName(vq: VespaQuery): Boolean = IN in vq.yql || DOT in vq.yql || PREFIX in vq.yql || EventYql.VERSION_PIPELINES.any { vq.yql.endsWith(it) }

    private fun rewrite(
        yql: String,
        by: By,
        onClause: (List<String>) -> Unit = {},
    ): String? {
        val words = by != By.STRING
        val grouped = regrouped(yql, words)
        val text = grouped ?: yql
        val out = StringBuilder(text.length + 64)
        var from = 0
        // Where each clause opens next, looked for again only once passed: one walk over the text
        // each, however many literals end in the same words.
        val opens = arrayOf(IN, DOT, PREFIX)
        val nextAt = IntArray(opens.size) { text.indexOf(opens[it]) }

        fun nextClause(past: Int): Int {
            var first = -1
            for (n in opens.indices) {
                if (nextAt[n] in 0 until past) nextAt[n] = text.indexOf(opens[n], past)
                if (nextAt[n] >= 0 && (first < 0 || nextAt[n] < first)) first = nextAt[n]
            }
            return first
        }
        var at = nextClause(0)
        while (at >= 0) {
            val end =
                clause(text, at, by == By.PAIRS, onClause) { clause, end ->
                    if (by == By.NONE) return@clause
                    out.append(text, from, at)
                    // The name is the first `id` of every clause read: `id in`, `dotProduct(id,`, `id contains`.
                    if (words) out.append(clause()) else out.append(text.substring(at, end).replaceFirst("id", STRING_KEY))
                }
            if (end > 0) from = end
            at = nextClause(maxOf(end, at + 1))
        }
        if (from == 0) return grouped
        return out.append(text, from, text.length).toString()
    }

    /** Hands [emit] the word form of the clause at [at] and where it ends, which it returns; 0 when it is no id clause. */
    private inline fun clause(
        text: String,
        at: Int,
        pairs: Boolean,
        onClause: (List<String>) -> Unit,
        emit: (() -> String, Int) -> Unit,
    ): Int {
        // `…id in (` of another column's name is not this one.
        if (at > 0 && (text[at - 1].isLetterOrDigit() || text[at - 1] == '_')) return 0
        val ids = ArrayList<String>()
        when {
            text.startsWith(IN, at) -> {
                val end = quoted(text, at + IN.length - 1, ", ", ids)
                if (end == 0 || text.getOrNull(end) != ')') return 0
                onClause(ids)
                emit({ if (pairs) inPairs(ids) else "(${matching(ids)})" }, end + 1)
                return end + 1
            }

            text.startsWith(DOT, at) -> {
                var i = at + DOT.length - 1
                val weights = StringBuilder()
                while (true) {
                    val one = quoted(text, i, null, ids)
                    if (one == 0 || !text.startsWith(": ", one)) return 0
                    val stop = text.indexOfAny(charArrayOf(',', '}'), one)
                    if (stop < 0) return 0
                    if (weights.isNotEmpty()) weights.append(", ")
                    weights
                        .append('"')
                        .append(word(ids.last(), 0))
                        .append('"')
                        .append(text, one, stop)
                    if (text[stop] == '}') {
                        if (text.getOrNull(stop + 1) != ')') return 0
                        onClause(ids)
                        emit({ "(dotProduct($KEY, {$weights}) and ${if (pairs) inPairs(ids) else wordIn(FIELDS[LAST], ids, LAST)})" }, stop + 2)
                        return stop + 2
                    }
                    i = stop + 2
                }
            }

            else -> {
                val start = at + PREFIX.length
                val quote = text.indexOf('"', start)
                if (quote < 0 || text.getOrNull(quote + 1) != ')') return 0
                val prefix = text.substring(start, quote)
                if (prefix.isEmpty() || prefix.length > HEX_ID || !prefix.all { it in '0'..'9' || it in 'a'..'f' }) return 0
                emit({ startingWith(prefix) }, quote + 2)
                return quote + 2
            }
        }
    }

    /**
     * Reads `"<64-hex>"` at [at], and every further one [separator] joins to it, into [ids]; where the
     * last one ends, or 0 when what is quoted is not an id.
     */
    private fun quoted(
        text: String,
        at: Int,
        separator: String?,
        ids: MutableList<String>,
    ): Int {
        var i = at
        while (true) {
            val end = i + HEX_ID + 1
            if (end >= text.length || text[i] != '"' || text[end] != '"') return 0
            val id = text.substring(i + 1, end)
            if (!Hex.isHexKey(id)) return 0
            ids += id
            i = end + 1
            if (separator == null || !text.startsWith(separator, i)) return i
            i += separator.length
        }
    }

    private fun matching(ids: List<String>): String = "${wordIn(KEY, ids, 0)} and ${wordIn(FIELDS[LAST], ids, LAST)}"

    private fun inPairs(ids: List<String>): String = ids.joinToString(" or ", "(", ")") { "($KEY in (${word(it, 0)}L) and ${FIELDS[LAST]} in (${word(it, LAST)}L))" }

    private fun wordIn(
        field: String,
        ids: List<String>,
        i: Int,
    ): String {
        val out = StringBuilder(field.length + 6 + ids.size * 23).append(field).append(" in (")
        ids.forEachIndexed { n, id -> (if (n > 0) out.append(", ") else out).append(word(id, i)).append('L') }
        return out.append(')').toString()
    }

    /**
     * Every id starting with [prefix]: each whole word it covers equal, and the word it ends in
     * between the prefix padded with zeros and with `f`s. The two ends share their top digit and so
     * their sign, which is what lets an unsigned range be asked of a signed column.
     */
    private fun startingWith(prefix: String): String {
        val whole = prefix.length / WORD
        val clauses = ArrayList<String>()
        for (i in 0 until whole) clauses += "${fieldFor(i)} in (${word(prefix, i)}L)"
        val rest = prefix.substring(whole * WORD)
        if (rest.isNotEmpty()) {
            val field = fieldFor(whole)
            val from = word(rest.padEnd(WORD, '0'), 0)
            val range = "range($field, ${from}L, ${word(rest.padEnd(WORD, 'f'), 0)}L)"
            clauses += if (from == NO_VALUE) "($range or $field in (${from}L))" else range
        }
        return clauses.joinToString(" and ", "(", ")")
    }

    private fun fieldFor(i: Int): String = if (i == 0) KEY else FIELDS[i]

    /** `group(id)` where [EventYql.buildNewestVersions] and [EventYql.buildVersionCensus] nest it, and the same groups by word. */
    internal const val GROUP_ID = "all(group(id) each(output(count())))"

    private val GROUP_WORDS = FIELDS.foldRight("output(count())") { field, inner -> "all(group($field) each($inner))" }

    /**
     * A grouping has no clause an older schema would refuse, so it carries one that takes nothing away:
     * `=` finds no document by this word (see the class), and asking costs a lookup.
     */
    private const val HAS_WORDS = " and !($KEY = ${Long.MIN_VALUE}L)"

    /** The same for the string id. The grouping keeps the field's own name, which is what its groups are labelled by in the answer. */
    private const val HAS_STRING = " and !($STRING_KEY contains \"-\")"

    private const val PIPELINE = " limit 0 | "

    /** The newest-version groupings with their ids grouped by word, or refused by a schema without [STRING_KEY]; null for any other query, a caller's own pipeline included. */
    private fun regrouped(
        yql: String,
        words: Boolean,
    ): String? {
        val pipeline = EventYql.VERSION_PIPELINES.firstOrNull { yql.endsWith(PIPELINE + it) } ?: return null
        val where = yql.length - pipeline.length - PIPELINE.length
        val head = yql.substring(0, where)
        return if (words) head + HAS_WORDS + PIPELINE + pipeline.replace(GROUP_ID, GROUP_WORDS) else head + HAS_STRING + PIPELINE + pipeline
    }

    private const val SELECT_IN = "{\"in\":[\"id\",\""

    /** [SelectForm.where] matching ids by their words. A quote inside a JSON string is escaped, so this text is only ever the clause. */
    internal fun selectOnWords(where: String): String {
        val at = where.indexOf(SELECT_IN)
        if (at < 0) return where
        val ids = ArrayList<String>()
        val end = quoted(where, at + SELECT_IN.length - 1, ",", ids)
        if (end == 0 || !where.startsWith("]}", end)) return where
        val out = StringBuilder(where.length)
        out.append(where, 0, at).append("{\"and\":[")
        jsonIn(out, KEY, ids, 0)
        jsonIn(out.append(','), FIELDS[LAST], ids, LAST)
        return out.append("]}").append(where, end + 2, where.length).toString()
    }

    /** [SelectForm.where] matching ids by [STRING_KEY]. */
    internal fun selectOnString(where: String): String = where.replaceFirst(SELECT_IN, SELECT_IN.replace("id", STRING_KEY))

    private fun jsonIn(
        out: StringBuilder,
        field: String,
        ids: List<String>,
        i: Int,
    ) {
        out.append("{\"in\":[\"").append(field).append('"')
        ids.forEach { out.append(',').append(word(it, i)) }
        out.append("]}")
    }
}

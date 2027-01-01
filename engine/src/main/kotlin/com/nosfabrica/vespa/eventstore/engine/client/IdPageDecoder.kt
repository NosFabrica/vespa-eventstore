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

import com.nosfabrica.vespa.eventstore.engine.DocRef
import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import okio.Buffer

/**
 * A page of (id, created_at) decoded off the response's own segments, each hit straight into a [DocRef].
 *
 * A snapshot walk reads 20,000 ids a page, and an audit reads every id it compares: through kotlinx
 * each cost about 1,230 bytes of garbage (the hit's docid and source, a whole [VespaSummary], a boxed
 * long per id word), which was most of what the sync allocated. Here it is the id and its [DocRef],
 * about 180, and a full page decodes in half the time (12.3 ms against 23.7).
 *
 * NOT A SECOND JSON PARSER, as [FastSearchDecoder] is not: anything but the shape Vespa writes for
 * the `idtime` summary returns null (an escape, a non-ASCII string it would have to keep, errors, a
 * degradation report), and [payload][decode] is left unread for kotlinx. `IdPageDecoderTest` holds the
 * two to one answer.
 */
internal object IdPageDecoder {
    /**
     * [payload] as kotlinx would read it, its hits carrying [SearchHit.ref] in place of fields and no
     * relevance, which no reader of ids wants and a gated walk writes on every hit; null when it is
     * not this shape.
     */
    fun decode(payload: Buffer): SearchEnvelope? =
        payload.readUnsafe().use { cursor ->
            try {
                Reader(cursor).envelope()
            } catch (_: NotThisShape) {
                null
            }
        }

    private object NotThisShape : RuntimeException(null, null, false, false) {
        private fun readResolve(): Any = NotThisShape
    }

    private class Reader(
        private val cursor: Buffer.UnsafeCursor,
    ) {
        private var data: ByteArray = EMPTY
        private var at = 0
        private var end = 0
        private var finished = false

        /** The string read last, in [token] up to [length], which may be past what it holds. */
        private val token = ByteArray(TOKEN)
        private var length = 0

        init {
            advance()
        }

        fun envelope(): SearchEnvelope {
            var root = SearchRoot()
            var timing: VespaTiming? = null
            obj {
                when {
                    keyIs(ROOT) -> root = root()
                    keyIs(TIMING) -> timing = timing()
                    else -> skipValue()
                }
            }
            ws()
            if (peek() != END) throw NotThisShape
            return SearchEnvelope(root, timing)
        }

        private fun root(): SearchRoot {
            var children: List<SearchHit> = emptyList()
            var coverage = SearchCoverage()
            var fields = SearchRootFields()
            obj {
                when {
                    keyIs(CHILDREN) -> children = ArrayList<SearchHit>().also { out -> array { out += hit() } }

                    keyIs(COVERAGE) -> coverage = coverage()

                    keyIs(FIELDS) -> fields = rootFields()

                    // Errors, like a degradation report, are worth decoding exactly as before.
                    keyIs(ERRORS) -> array { throw NotThisShape }

                    else -> skipValue()
                }
            }
            return SearchRoot(children, coverage, fields)
        }

        private fun coverage(): SearchCoverage {
            var full = true
            var coverage = 100
            var nodes = 1
            var documents = 0L
            obj {
                when {
                    keyIs(FULL) -> full = bool()
                    keyIs(COVERAGE) -> coverage = int()
                    keyIs(NODES) -> nodes = int()
                    keyIs(DOCUMENTS) -> documents = long()
                    keyIs(DEGRADED) -> throw NotThisShape
                    else -> skipValue()
                }
            }
            return SearchCoverage(full = full, coverage = coverage, nodes = nodes, documents = documents)
        }

        private fun rootFields(): SearchRootFields {
            var totalCount = 0
            obj { if (keyIs(TOTAL_COUNT)) totalCount = int() else skipValue() }
            return SearchRootFields(totalCount)
        }

        private fun timing(): VespaTiming {
            var query = 0.0
            var summary = 0.0
            var search = 0.0
            obj {
                when {
                    keyIs(QUERY_TIME) -> query = double()
                    keyIs(SUMMARY_TIME) -> summary = double()
                    keyIs(SEARCH_TIME) -> search = double()
                    else -> skipValue()
                }
            }
            return VespaTiming(query, summary, search)
        }

        private fun hit(): SearchHit {
            var ref: DocRef? = null
            obj { if (keyIs(FIELDS)) ref = ref() else skipValue() }
            return SearchHit(ref = ref)
        }

        private fun ref(): DocRef {
            var id = ""
            var words = false
            // One left out beside the others is Vespa's "no value" ([IdWords.hexOrEmpty]).
            var w0 = Long.MIN_VALUE
            var w1 = Long.MIN_VALUE
            var w2 = Long.MIN_VALUE
            var w3 = Long.MIN_VALUE
            var createdAt = 0L
            obj {
                when {
                    keyIs(ID_HI) -> {
                        w0 = long()
                        words = true
                    }

                    keyIs(ID_1) -> {
                        w1 = long()
                        words = true
                    }

                    keyIs(ID_2) -> {
                        w2 = long()
                        words = true
                    }

                    keyIs(ID_3) -> {
                        w3 = long()
                        words = true
                    }

                    keyIs(CREATED_AT) -> {
                        createdAt = long()
                    }

                    keyIs(ID) -> {
                        id = id()
                    }

                    // Vespa's own, on every hit of a `select *`, which is how a walk asks (EventYql.onSummaryClass).
                    keyIs(SDDOCNAME) -> {
                        skipValue()
                    }

                    // Any other field belongs to a summary this does not read.
                    else -> {
                        throw NotThisShape
                    }
                }
            }
            if (id.isEmpty() && words) {
                IdWords.hexInto(w0, w1, w2, w3, token)
                id = String(token, 0, HEX_ID, Charsets.ISO_8859_1)
            }
            return DocRef(id, createdAt)
        }

        // ---- structure -------------------------------------------------------

        private inline fun obj(member: () -> Unit) {
            ws()
            expect('{')
            ws()
            if (peek() == '}'.code) {
                at++
                return
            }
            while (true) {
                ws()
                string()
                ws()
                expect(':')
                ws()
                member()
                ws()
                when (next()) {
                    ','.code -> continue
                    '}'.code -> return
                    else -> throw NotThisShape
                }
            }
        }

        private inline fun array(element: () -> Unit) {
            ws()
            expect('[')
            ws()
            if (peek() == ']'.code) {
                at++
                return
            }
            while (true) {
                ws()
                element()
                ws()
                when (next()) {
                    ','.code -> continue
                    ']'.code -> return
                    else -> throw NotThisShape
                }
            }
        }

        private fun keyIs(name: ByteArray): Boolean {
            if (length != name.size) return false
            for (i in name.indices) if (token[i] != name[i]) return false
            return true
        }

        private fun skipValue() {
            when (peek()) {
                '"'.code -> string()
                '{'.code -> obj { skipValue() }
                '['.code -> array { skipValue() }
                else -> literal()
            }
        }

        // ---- values ----------------------------------------------------------

        /** A string into [token]: what does not fit is read past, and [length] then says more than it holds. */
        private fun string() {
            expect('"')
            var n = 0
            // Scanned a segment at a time: this is most of a page's bytes.
            while (at < end || advance()) {
                val bytes = data
                val last = end
                var i = at
                while (i < last) {
                    val c = bytes[i].toInt()
                    if (c == '"'.code) {
                        at = i + 1
                        length = n
                        return
                    }
                    // An escape, or a character past ASCII (negative here): kotlinx decides what it reads as.
                    if (c < ' '.code || c == '\\'.code || c > '~'.code) throw NotThisShape
                    if (n < TOKEN) token[n] = bytes[i]
                    n++
                    i++
                }
                at = i
            }
            throw NotThisShape
        }

        private fun id(): String {
            string()
            if (length > TOKEN) throw NotThisShape
            return String(token, 0, length, Charsets.ISO_8859_1)
        }

        /** A number or a word into [token], up to where the structure resumes. */
        private fun literal() {
            var n = 0
            scan@ while (at < end || advance()) {
                val bytes = data
                val last = end
                var i = at
                while (i < last) {
                    val c = bytes[i].toInt()
                    if (c == ','.code || c == '}'.code || c == ']'.code || c <= ' '.code) {
                        at = i
                        break@scan
                    }
                    if (n == TOKEN) throw NotThisShape
                    token[n++] = bytes[i]
                    i++
                }
                at = i
            }
            if (n == 0) throw NotThisShape
            length = n
        }

        private fun bool(): Boolean {
            literal()
            return when {
                keyIs(TRUE) -> true
                keyIs(FALSE) -> false
                else -> throw NotThisShape
            }
        }

        /** A whole number, accumulated negatively, whose range is the wider one. */
        private fun long(): Long {
            literal()
            val negative = token[0] == '-'.code.toByte()
            val digits = if (negative) 1 else 0
            if (length == digits || length - digits > 19) throw NotThisShape
            var v = 0L
            for (i in digits until length) {
                val d = token[i] - '0'.code
                if (d !in 0..9) throw NotThisShape
                // Only the 19th digit can overflow.
                if (i - digits == 18 && (v < Long.MIN_VALUE / 10 || (v == Long.MIN_VALUE / 10 && d > 8))) throw NotThisShape
                v = v * 10 - d
            }
            if (negative) return v
            if (v == Long.MIN_VALUE) throw NotThisShape
            return -v
        }

        private fun int(): Int {
            val v = long()
            if (v < Int.MIN_VALUE || v > Int.MAX_VALUE) throw NotThisShape
            return v.toInt()
        }

        private fun double(): Double {
            literal()
            for (i in 0 until length) if (token[i].toInt().toChar() !in "0123456789+-.eE") throw NotThisShape
            return String(token, 0, length, Charsets.ISO_8859_1).toDoubleOrNull() ?: throw NotThisShape
        }

        // ---- bytes -----------------------------------------------------------

        private fun ws() {
            while (true) {
                val c = peek()
                if (c != ' '.code && c != '\n'.code && c != '\r'.code && c != '\t'.code) return
                at++
            }
        }

        /** The byte at the read position, or [END]. */
        private fun peek(): Int = if (at < end || advance()) data[at].toInt() and 0xff else END

        private fun next(): Int = peek().also { if (it != END) at++ }

        private fun expect(c: Char) {
            if (next() != c.code) throw NotThisShape
        }

        /** On to the next segment; false at the end, where it may be asked again. */
        private fun advance(): Boolean {
            while (!finished) {
                // The cursor throws when moved on from its end.
                if (cursor.next() == -1) {
                    finished = true
                    break
                }
                data = cursor.data!!
                at = cursor.start
                end = cursor.end
                if (at < end) return true
            }
            at = end
            return false
        }
    }

    private const val END = -1
    private const val HEX_ID = 64

    /** Longer than any key, id or number of this shape. */
    private const val TOKEN = HEX_ID
    private val EMPTY = ByteArray(0)

    private val ROOT = "root".toByteArray()
    private val TIMING = "timing".toByteArray()
    private val CHILDREN = "children".toByteArray()
    private val COVERAGE = "coverage".toByteArray()
    private val FIELDS = "fields".toByteArray()
    private val ERRORS = "errors".toByteArray()
    private val FULL = "full".toByteArray()
    private val NODES = "nodes".toByteArray()
    private val DOCUMENTS = "documents".toByteArray()
    private val DEGRADED = "degraded".toByteArray()
    private val TOTAL_COUNT = "totalCount".toByteArray()
    private val QUERY_TIME = "querytime".toByteArray()
    private val SUMMARY_TIME = "summaryfetchtime".toByteArray()
    private val SEARCH_TIME = "searchtime".toByteArray()
    private val SDDOCNAME = "sddocname".toByteArray()
    private val ID = "id".toByteArray()
    private val ID_HI = "id_hi".toByteArray()
    private val ID_1 = "id_1".toByteArray()
    private val ID_2 = "id_2".toByteArray()
    private val ID_3 = "id_3".toByteArray()
    private val CREATED_AT = "created_at".toByteArray()
    private val TRUE = "true".toByteArray()
    private val FALSE = "false".toByteArray()
}

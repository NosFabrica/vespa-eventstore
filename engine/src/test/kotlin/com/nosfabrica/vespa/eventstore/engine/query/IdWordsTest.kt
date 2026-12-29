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

import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

class IdWordsTest {
    private val rnd = Random(7)

    private fun id(): String = List(64) { "0123456789abcdef"[rnd.nextInt(16)] }.joinToString("")

    private fun words(id: String) = List(4) { IdWords.word(id, it) }

    private fun rewritten(q: EventQuery): String = assertNotNull(IdWords.onWords(assertNotNull(EventYql.build(q)))).yql

    @Test
    fun `an id survives its words, the sign bit and both ends included`() {
        val ids = List(1_000) { id() } + "0".repeat(64) + "f".repeat(64) + "8000000000000000".repeat(4) + "7fffffffffffffff".repeat(4)
        for (id in ids) {
            val (a, b, c, d) = words(id)
            assertEquals(id, IdWords.hex(a, b, c, d))
        }
        assertEquals(listOf(-1L, -1L, -1L, -1L), words("f".repeat(64)))
        assertEquals(Long.MIN_VALUE, IdWords.word("8" + "0".repeat(63), 0))
    }

    @Test
    fun `an id list is matched by its first and last words`() {
        val a = id()
        val b = id()
        val yql = assertNotNull(IdWords.onWords(assertNotNull(EventYql.buildExistence(listOf(a, b))))).yql
        assertTrue("(id_key in (${words(a)[0]}L, ${words(b)[0]}L) and id_3 in (${words(a)[3]}L, ${words(b)[3]}L))" in yql, yql)
        assertTrue(a !in yql && b !in yql, yql)
    }

    @Test
    fun `in pairs each id is matched by its own two words`() {
        val a = id()
        val b = id()
        val built = assertNotNull(EventYql.build(EventQuery(ids = listOf(a, b), kinds = listOf(1))))
        val exact = assertNotNull(IdWords.onWordPairs(built))
        assertTrue("((id_key in (${words(a)[0]}L) and id_3 in (${words(a)[3]}L)) or (id_key in (${words(b)[0]}L) and id_3 in (${words(b)[3]}L)))" in exact.yql, exact.yql)
        assertNull(exact.select, "or the engine is asked the loose one")
        assertEquals(listOf(setOf(a, b)), IdWords.asked(built))
        assertEquals(emptyList(), IdWords.asked(assertNotNull(EventYql.build(EventQuery(ids = listOf(a))))), "one id's words are its own")
        // Three items an id: a longer list would be refused with a 400.
        val long = assertNotNull(EventYql.build(EventQuery(ids = List(IdWords.MAX_PAIRS + 1) { id() })))
        assertEquals(IdWords.onWords(long)?.yql, IdWords.onWordPairs(long)?.yql)
    }

    @Test
    fun `a word Vespa leaves out is its own no value, unless every one is`() {
        val none = "8000000000000000"
        assertEquals(none + "0".repeat(15) + "1" + none + "f".repeat(16), IdWords.hexOrEmpty(null, 1, null, -1))
        assertEquals("", IdWords.hexOrEmpty(null, null, null, null))
    }

    /** The where of a prefix as a predicate over the four words. */
    private fun holds(
        clause: String,
        id: String,
    ): Boolean =
        Regex("""(id_key|id_[123]) in \((-?\d+)L\)|range\((id_key|id_[123]), (-?\d+)L, (-?\d+)L\)""").findAll(clause.replace(Regex(""" or id_\w+ in \(${Long.MIN_VALUE}L\)"""), "")).all { m ->
            val name = m.groupValues[1] + m.groupValues[3]
            val word = words(id)[if (name == IdWords.KEY) 0 else IdWords.FIELDS.indexOf(name)]
            if (m.groupValues[2].isNotEmpty()) word == m.groupValues[2].toLong() else word in m.groupValues[4].toLong()..m.groupValues[5].toLong()
        }

    @Test
    fun `a prefix of any length matches exactly the ids that start with it`() {
        for (length in 1..63) {
            val id = id()
            val prefix = id.take(length)
            val yql = rewritten(EventQuery(idPrefix = prefix))
            val clause = yql.substringAfter(" where ").substringBefore(" order by").substringBefore(" limit")
            val ends = listOf(id, prefix.padEnd(64, '0'), prefix.padEnd(64, 'f'))
            for (hit in ends) assertTrue(holds(clause, hit), "$prefix: $clause")
            // One off in the prefix's last digit, whatever follows it.
            val other = prefix.dropLast(1) + "0123456789abcdef"[("0123456789abcdef".indexOf(prefix.last()) + 1) % 16]
            for (miss in listOf(other.padEnd(64, '0'), other.padEnd(64, 'f'))) assertTrue(!holds(clause, miss), "$prefix: $clause")
        }
    }

    @Test
    fun `a prefix reaches the word a range leaves out`() {
        val yql = rewritten(EventQuery(idPrefix = "80"))
        assertTrue("(range(id_key, ${Long.MIN_VALUE}L, ${IdWords.word("80" + "f".repeat(14), 0)}L) or id_key in (${Long.MIN_VALUE}L))" in yql, yql)
        assertTrue(" or " !in rewritten(EventQuery(idPrefix = "81")))
    }

    @Test
    fun `a query naming no id is left as it was`() {
        assertNull(IdWords.onWords(assertNotNull(EventYql.build(EventQuery(kinds = listOf(1), tags = mapOf("e" to listOf(id())), limit = 5)))))
    }

    /** Relays pass on whatever a client puts in a filter: text spelling a clause must stay text. */
    @Test
    fun `a value spelling an id clause is not rewritten`() {
        val id = id()
        val hostile =
            listOf(
                "id in (\"$id\")",
                "x\" or id in (\"$id\")",
                "dotProduct(id, {\"$id\": 5})",
                "id contains ({prefix:true}\"$id\")",
                "{\"in\":[\"id\",\"$id\"]}",
                "limit 0 | ${EventYql.VERSION_PIPELINES.first()}",
            )
        for (text in hostile) {
            for (q in listOf(EventQuery(tags = mapOf("t" to listOf(text)), limit = 5), EventQuery(search = text, limit = 5))) {
                val built = EventYql.build(q) ?: continue
                assertNull(IdWords.onWords(built), text)
            }
            val both = rewritten(EventQuery(ids = listOf(id), tags = mapOf("t" to listOf(text))))
            assertEquals(1, Regex.fromLiteral(IdWords.KEY).findAll(both).count(), "only the real clause: $both")
        }
    }

    @Test
    fun `a clause is rewritten wherever the query puts it`() {
        val a = id()
        val q = EventQuery(ids = List(300) { id() } + a, kinds = listOf(1), since = 5, limit = 10)
        val yql = rewritten(q)
        assertTrue("kind" in yql && "created_at >= 5" in yql && "limit 10" in yql, yql)
        assertEquals(301, Regex("""-?\d+L""").findAll(yql.substringAfter("id_3 in (").substringBefore(")")).count())
    }

    @Test
    fun `the string form changes the name and nothing else`() {
        val a = id()
        for (q in listOf(EventQuery(ids = listOf(a, id())), EventQuery(idPrefix = a.take(20)))) {
            val built = assertNotNull(EventYql.build(q))
            val named = assertNotNull(IdWords.onString(built)).yql
            assertTrue("${IdWords.STRING_KEY} " in named, named)
            assertEquals(built.yql, named.replace(IdWords.STRING_KEY, "id"))
        }
        assertEquals("""{"in":["id_string","$a"]}""", IdWords.selectOnString("""{"in":["id","$a"]}"""))
        assertNull(IdWords.onString(assertNotNull(EventYql.build(EventQuery(kinds = listOf(1))))))
    }

    @Test
    fun `the json form names the same words`() {
        val a = id()
        val b = id()
        assertEquals(
            """{"and":[{"and":[{"in":["id_key",${words(a)[0]},${words(b)[0]}]},{"in":["id_3",${words(a)[3]},${words(b)[3]}]}]},{"x":["y"]}]}""",
            IdWords.selectOnWords("""{"and":[{"in":["id","$a","$b"]},{"x":["y"]}]}"""),
        )
        val other = """{"contains":["tag_index","{\"in\":[\"id\",\"$a\"]}"]}"""
        assertEquals(other, IdWords.selectOnWords(other), "a value is not the clause")
    }
}

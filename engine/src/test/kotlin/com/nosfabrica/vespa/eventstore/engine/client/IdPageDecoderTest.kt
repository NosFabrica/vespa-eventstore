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

import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import okio.Buffer
import java.lang.management.ManagementFactory
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertNotNull
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** [IdPageDecoder] answers what kotlinx answers, or nothing, and leaves the payload for kotlinx either way. */
class IdPageDecoderTest {
    /** What the walk and the checks before it read of an answer. */
    private fun SearchEnvelope.canon(): String =
        buildString {
            append("timing=").append(timing?.let { "${it.querytime}/${it.summaryfetchtime}/${it.searchtime}" })
            append(" total=").append(root.fields.totalCount)
            with(root.coverage) { append(" cov=$full/$coverage/$nodes/$documents/$degraded errors=${root.errors.size}") }
            root.children.forEach { append("\n${it.id} ${it.ref?.createdAt ?: it.fields?.createdAt} ${it.relevance}") }
        }

    private fun kotlinx(text: String): SearchEnvelope = VESPA_JSON.decodeFromString(SearchEnvelope.serializer(), text)

    /** [text] in segments cut at random, as a socket delivers them. */
    private fun Random.segmented(text: String): Buffer {
        val out = Buffer()
        var at = 0
        while (at < text.length) {
            val end = minOf(text.length, at + 1 + nextInt(if (nextBoolean()) 7 else 3_000))
            // Writing a whole Buffer moves its segments; a small one may be merged, never a large one.
            out.write(Buffer().writeUtf8(text.substring(at, end)).snapshot())
            at = end
        }
        return out
    }

    private fun Random.hit(): String {
        val id = nextBytes(32).joinToString("") { "%02x".format(it) }
        val words = IdWords.FIELDS.mapIndexedNotNull { i, f -> if (nextInt(20) == 0) null else "\"$f\":${IdWords.word(id, i)}" }
        val fields = if (nextInt(4) == 0) listOf("\"id\":\"$id\"") else words
        val relevance = listOf("0.0", "1.0", "1.7E9", "\"-Infinity\"", "0.123456789")[nextInt(5)]
        return """{"id":"index:content/0/$id","relevance":$relevance,"source":"content","fields":{${(fields + "\"created_at\":${nextLong(-5, 2_000_000_000)}").shuffled(this).joinToString(",")}}}"""
    }

    private fun page(hits: List<String>) =
        """{"timing":{"querytime":0.013,"summaryfetchtime":0.003,"searchtime":1.8E-2},"root":{"id":"toplevel","relevance":1.0,"fields":{"totalCount":${hits.size}},""" +
            """"coverage":{"coverage":100,"documents":248002,"full":true,"nodes":1,"results":1,"resultsFull":1},"errors":[],"children":[${hits.joinToString(",")}]}}"""

    @Test
    fun `id pages decode as kotlinx decodes them, wherever the segments are cut`() {
        repeat(600) { seed ->
            val rnd = Random(seed)
            val compact = page(List(rnd.nextInt(60)) { rnd.hit() })
            val text = if (seed % 3 == 0) compact.replace(",", " ,\n\t").replace(":{", " : {") else compact
            val payload = rnd.segmented(text)
            val read = assertNotNull(IdPageDecoder.decode(payload), text)
            assertEquals(kotlinx(text).canon(), read.canon(), text)
            assertEquals(text, payload.readUtf8(), "the payload is left as it was")
        }
    }

    /** What the walk's own query got back from Vespa 8 (`select *` on the `idtime` summary), as sent. */
    @Test
    fun `a real id page is read, not handed over`() {
        val text =
            """{"root":{"id":"toplevel","relevance":1.0,"fields":{"totalCount":215889},"coverage":{"coverage":100,"documents":248002,"full":true,"nodes":1,"results":1,"resultsFull":1},""" +
                """"children":[{"id":"index:content/0/30669fef1b3fa237bb00b0ba","relevance":0.0,"source":"content","fields":{"sddocname":"event","id_hi":-6726928470485242916,"id_1":3828428980993890953,"id_2":-1608642901785241340,"id_3":6957395308789220424,"created_at":1798756908}},""" +
                """{"id":"index:content/0/4e227c3b815031195347c7fe","relevance":0.0,"source":"content","fields":{"sddocname":"event","id_hi":-3013791135627389529,"id_1":-1617062338459991398,"id_2":-5443216864382826541,"id_3":-5049688444748607937,"created_at":1798756241}}]}}"""
        val read = assertNotNull(IdPageDecoder.decode(Buffer().writeUtf8(text)))
        assertEquals(kotlinx(text).canon(), read.canon())
        assertEquals(
            "a2a526326743ebdc35214fdfd3f39a89e9acf3cdc4a31904608da22be659c448",
            read.root.children
                .first()
                .id,
        )
    }

    @Test
    fun `a word that is Vespa's no value, or the widest of its range, reads as itself`() {
        for (id in listOf("0".repeat(64), "f".repeat(64), "8000000000000000".repeat(4), "7fffffffffffffff".repeat(4))) {
            val text = page(listOf("""{"fields":{${IdWords.FIELDS.withIndex().joinToString(",") { (i, f) -> "\"$f\":${IdWords.word(id, i)}" }},"created_at":7}}"""))
            assertEquals(
                listOf<String?>(id),
                IdPageDecoder
                    .decode(Buffer().writeUtf8(text))
                    ?.root
                    ?.children
                    ?.map { it.id },
            )
        }
    }

    @Test
    fun `a page cut short is not answered`() {
        val text = page(List(3) { Random(it).hit() })
        for (cut in 0 until text.length) assertNull(IdPageDecoder.decode(Buffer().writeUtf8(text.take(cut))), text.take(cut))
        assertNull(IdPageDecoder.decode(Buffer().writeUtf8("$text {}")))
    }

    @Test
    fun `what it does not read it leaves to kotlinx`() {
        val handedOver =
            mapOf(
                "a degradation report" to """{"root":{"coverage":{"coverage":50,"degraded":{"match-phase":true}},"children":[]}}""",
                "errors" to """{"root":{"errors":[{"code":12,"summary":"Timed out"}],"children":[]}}""",
                "a field of another summary" to page(listOf("""{"fields":{"id":"ab","kind":1,"created_at":5}}""")),
                "an escaped key" to page(listOf("""{"fields":{"\u0069d":"ab"}}""")),
                "a null" to page(listOf("""{"fields":{"id_hi":null}}""")),
                "a fraction" to page(listOf("""{"fields":{"id":"ab","created_at":5.0}}""")),
                "a word past a long" to page(listOf("""{"fields":{"id_hi":9223372036854775808}}""")),
                "an id too long" to page(listOf("""{"fields":{"id":"${"a".repeat(65)}"}}""")),
            )
        for ((what, text) in handedOver) assertNull(IdPageDecoder.decode(Buffer().writeUtf8(text)), what)
    }

    /** The garbage of a walk is what fills a sync's heap: the id, its ref and its hit, and nothing that outlives the decode. */
    @Test
    fun `an id costs no more than the id`() {
        val rnd = Random(1)
        val hits = 20_000
        val payload = Buffer().writeUtf8(page(List(hits) { rnd.hit() }))
        IdPageDecoder.decode(payload)
        val threads = ManagementFactory.getThreadMXBean() as com.sun.management.ThreadMXBean
        val before = threads.currentThreadAllocatedBytes
        assertEquals(
            hits,
            IdPageDecoder
                .decode(payload)
                ?.root
                ?.children
                ?.size,
        )
        val each = (threads.currentThreadAllocatedBytes - before) / hits
        assertTrue(each < 300, "$each bytes an id")
        println("IdPageDecoder: $each bytes an id, kotlinx's stream ${kotlinxBytes(payload, threads) / hits}")
    }

    private fun kotlinxBytes(
        payload: Buffer,
        threads: com.sun.management.ThreadMXBean,
    ): Long {
        val resp = VespaHttp.HttpResp(200, payload.clone())
        val before = threads.currentThreadAllocatedBytes
        resp.decodeSearch()
        return threads.currentThreadAllocatedBytes - before
    }
}

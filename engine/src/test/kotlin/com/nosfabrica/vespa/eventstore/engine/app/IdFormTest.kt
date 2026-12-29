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
package com.nosfabrica.vespa.eventstore.engine.app

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class IdFormTest {
    private fun schema(form: IdForm): String = SchemaDeployer.files(VespaApp.zipBytes(null, idForm = form)).getValue(VespaApp.EVENT_SCHEMA).decodeToString()

    private fun declared(form: IdForm): List<String> = schema(form).lines().map { it.trim() }.filterNot { it.startsWith("#") }

    @Test
    fun `each form is read back as itself`() {
        for (form in IdForm.entries) assertEquals(form, IdForm.of(schema(form)))
    }

    @Test
    fun `the shipped schema keeps the id in four longs and nowhere else in memory`() {
        val lines = declared(IdForm.LONGS)
        val id = lines.dropWhile { it != "field id type string {" }.drop(1).takeWhile { it != "}" }
        assertEquals("indexing: summary", id.first())
        for (word in listOf("id_hi", "id_1", "id_2", "id_3")) assertEquals(1, lines.count { it == "field $word type long {" }, word)
        assertTrue("alias: id_key" in lines)
    }

    @Test
    fun `the string form has no trace of the words and the steps between have both`() {
        val string = declared(IdForm.STRING)
        assertFalse(string.any { "id_hi" in it || "id_1" in it })
        assertEquals(3, string.count { "rawScore(id)" in it })
        val both = declared(IdForm.BOTH)
        assertTrue("alias: id_string" in both && "alias: id_string" !in string && "alias: id_string" !in declared(IdForm.LONGS))
        val ready = declared(IdForm.READY)
        assertTrue("field id_hi type long {" in both && "alias: id_key" !in both)
        assertEquals(both, ready - "alias: id_key", "the clients' switch and nothing else")
        for (lines in listOf(both, ready)) assertEquals(3, lines.count { it == "summary id_hi {}" })
        for (lines in listOf(string, both, ready)) {
            assertTrue("dictionary { hash }" in lines.dropWhile { it != "field id type string {" }.take(7), "the string id is matched")
        }
    }

    @Test
    fun `a schema whose id passages moved fails the deploy`() {
        assertFailsWith<IllegalStateException> { IdForm.BOTH.on(schema(IdForm.LONGS).replace("rawScore(id_hi)", "0")) }
    }

    @Test
    fun `a form is named in any case and nothing else is one`() {
        assertEquals(IdForm.BOTH, IdForm.parse(" Both "))
        assertEquals(null, IdForm.parse("long"))
    }
}

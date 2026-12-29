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

import com.nosfabrica.vespa.eventstore.engine.app.VespaApp
import java.util.zip.ZipInputStream
import kotlin.test.Test
import kotlin.test.assertEquals

/** [BucketMove.derive] writes again what has an input of a derived field, so a derived field it does not know of is lost in a move. */
class BucketMoveSchemaTest {
    @Test
    fun `a move knows every input of the event schema's derived fields`() {
        val schema =
            ZipInputStream(VespaApp.zipBytes(null).inputStream()).use { zip ->
                check(generateSequence { zip.nextEntry }.any { it.name == "schemas/event.sd" })
                zip.readBytes().decodeToString()
            }
        // A field at one level of indent is outside `document`, and says there what it is derived from.
        val inputs = Regex("(?m)^    field \\w+ type [^\n]*\n\\s*indexing: input (\\w+)").findAll(schema).map { it.groupValues[1] }.toSet()
        assertEquals(inputs, BucketMove.DERIVED_FROM.toSet())
        assertEquals(Regex("(?m)^    field ").findAll(schema).count(), Regex("(?m)^    field \\w+ type [^\n]*\n\\s*indexing: input ").findAll(schema).count(), "a derived field this test cannot read")
    }
}

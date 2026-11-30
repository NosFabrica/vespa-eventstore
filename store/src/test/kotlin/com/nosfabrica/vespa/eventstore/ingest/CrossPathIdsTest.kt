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
package com.nosfabrica.vespa.eventstore.ingest

import com.nosfabrica.vespa.eventstore.ingest.CrossPathIds.Path
import kotlinx.coroutines.runBlocking
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

/** The claim rules `CardCommitLockTest` relies on, one at a time. */
class CrossPathIdsTest {
    private val ids = CrossPathIds()

    @Test
    fun `the same path stacks, the other path is refused, and both release`() =
        runBlocking {
            ids.holding(Path.PLAIN, listOf("a", "b")) { outer ->
                assertEquals(emptySet(), outer)
                // A second plain batch carrying the same event: its own lock orders it, so it is not refused.
                ids.holding(Path.PLAIN, listOf("a")) { assertEquals(emptySet(), it) }
                ids.holding(Path.TRUST, listOf("a", "c")) { assertEquals(setOf("a"), it, "only the id the other path holds") }
                // The inner plain claim on "a" is released; the outer one still holds it.
                ids.holding(Path.TRUST, listOf("a")) { assertEquals(setOf("a"), it) }
            }
            assertEquals(0, ids.size, "every claim released")
            ids.holding(Path.TRUST, listOf("a")) { assertEquals(emptySet(), it, "free once the plain path let go") }
        }

    @Test
    fun `a body that throws releases its claims, and a refused id was never claimed`() =
        runBlocking {
            ids.holding(Path.TRUST, listOf("x")) {
                assertFailsWith<IllegalStateException> {
                    ids.holding(Path.PLAIN, listOf("x", "y")) { refused ->
                        assertEquals(setOf("x"), refused)
                        error("the write failed")
                    }
                }
                // "y" was released by the throw; "x" is still the trust path's alone.
                ids.holding(Path.TRUST, listOf("y")) { assertEquals(emptySet(), it) }
            }
            assertEquals(0, ids.size)
        }
}

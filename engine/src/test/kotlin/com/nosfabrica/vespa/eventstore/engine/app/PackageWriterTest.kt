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

import java.io.ByteArrayOutputStream
import java.io.File
import java.io.PrintStream
import java.nio.file.Files
import java.security.MessageDigest
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class PackageWriterTest {
    private val dir = Files.createTempDirectory("package-writer").toFile()

    @AfterTest
    fun clean() {
        dir.deleteRecursively()
    }

    /** [PackageWriter] as a script runs it: its exit status, and what it said. */
    private fun write(vararg args: String): Triple<Int, String, String> {
        val out = ByteArrayOutputStream()
        val err = ByteArrayOutputStream()
        val status = PackageWriter.run(arrayOf(*args), PrintStream(out), PrintStream(err))
        return Triple(status, out.toString(), err.toString())
    }

    private fun filesUnder(root: File): Map<String, ByteArray> = root.walkTopDown().filter { it.isFile }.associate { it.relativeTo(root).invariantSeparatorsPath to it.readBytes() }

    private fun assertSamePackage(
        wanted: Map<String, ByteArray>,
        written: Map<String, ByteArray>,
    ) {
        assertEquals(wanted.keys, written.keys)
        for ((name, bytes) in wanted) assertContentEquals(bytes, written.getValue(name), name)
    }

    @Test
    fun `every form is written whole, as a zip and as a directory`() {
        for (form in IdForm.entries) {
            val name = form.name.lowercase()
            val wanted = SchemaDeployer.files(VespaApp.zipBytes(null, idForm = form))
            val zip = File(dir, "new/$name.zip")
            val tree = File(dir, "new/$name")
            for (target in listOf(zip, tree)) {
                val (status, said, wrong) = write("--id-form", name, "--out", target.path)
                assertEquals(0, status, wrong)
                assertTrue("event ids as $name" in said, said)
                val sum = MessageDigest.getInstance("SHA-256").digest(wanted.getValue(VespaApp.EVENT_SCHEMA)).toHexString()
                assertTrue("$sum  ${VespaApp.EVENT_SCHEMA}" in said, said)
            }
            assertSamePackage(wanted, SchemaDeployer.files(zip.readBytes()))
            assertSamePackage(wanted, filesUnder(tree))
            assertEquals(form, IdForm.of(File(tree, VespaApp.EVENT_SCHEMA).readText()))
        }
    }

    @Test
    fun `the access log is off unless asked for`() {
        write("--id-form", "string", "--out", File(dir, "off").path)
        assertEquals(0, write("--id-form", "string", "--access-log", "default", "--out", File(dir, "on").path).first)
        assertSamePackage(SchemaDeployer.files(VespaApp.zipBytes("default", idForm = IdForm.STRING)), filesUnder(File(dir, "on")))
        assertFalse(File(dir, "off/services.xml").readText() == File(dir, "on/services.xml").readText())
    }

    @Test
    fun `a bad argument writes nothing and says which`() {
        val target = File(dir, "app")
        val out = arrayOf("--out", target.path)
        for ((args, reason) in listOf(
            arrayOf(*out) to "--id-form is required",
            arrayOf("--id-form", "long", *out) to "'long' is not one of string, both, ready, longs",
            arrayOf("--id-form", *out) to "--id-form needs a value",
            arrayOf("--id-form", "both", "--id-form", "longs", *out) to "given twice",
            arrayOf("--id-form", "both", "--access-log", "json", *out) to "'json' is not one of default, disabled",
            arrayOf("--id-form", "both", "--bogus", *out) to "unexpected argument '--bogus'",
            arrayOf("--id-form", "both") to "--out is required",
        )) {
            val (status, _, said) = write(*args)
            assertEquals(1, status, said)
            assertTrue(reason in said, said)
            assertFalse(target.exists(), said)
        }
    }

    @Test
    fun `a directory holding anything is refused and left as it was, a zip is replaced`() {
        val old = File(dir, "app/schemas/dropped.sd").apply { parentFile.mkdirs() }
        old.writeText("schema dropped {}")
        val (status, _, said) = write("--id-form", "both", "--out", File(dir, "app").path)
        assertEquals(1, status)
        assertTrue("not empty" in said, said)
        assertEquals(setOf("schemas/dropped.sd"), filesUnder(File(dir, "app")).keys)

        val file = File(dir, "plain").apply { writeText("kept") }
        assertEquals(1, write("--id-form", "both", "--out", file.path).first)
        assertEquals("kept", file.readText())

        assertEquals(0, write("--id-form", "both", "--out", File(dir, "empty").apply { mkdirs() }.path).first)

        val zip = File(dir, "app.zip").apply { writeText("not a zip") }
        assertEquals(0, write("--id-form", "both", "--out", zip.path).first)
        assertSamePackage(SchemaDeployer.files(VespaApp.zipBytes(null, idForm = IdForm.BOTH)), SchemaDeployer.files(zip.readBytes()))
    }
}

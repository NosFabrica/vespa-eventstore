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

import java.io.File
import java.io.IOException
import java.io.PrintStream
import java.security.MessageDigest
import kotlin.system.exitProcess

/**
 * The application package ([VespaApp.zipBytes]) as a command, for a deployment that deploys its own:
 * it writes the package with event ids in the [IdForm] asked for, for a script to lay its
 * `services.xml` and hosts over, judge with [DeployGuard] and POST. The jar's own `vespa-app.zip` is
 * the [IdForm.LONGS] one alone, which over documents not moved to it reads every one as not stored.
 * The exact command is in `docs/scaling.md`, "Workflow".
 *
 * `--id-form` HAS NO DEFAULT, and [IdForm.ENV] is not read: a script that forgot it would get the
 * longs and find out from the guard, or not at all. `--access-log` is [VespaApp.ACCESS_LOG_ENV]'s
 * value, off when left out, as in every package the store deploys.
 *
 * `--out` ending in `.zip` is a zip, replaced if there is one; anything else is a directory, which
 * must be new or empty: a schema an earlier release wrote and this one dropped would be deployed too.
 *
 * Prints the form and the SHA-256 of each schema, not of the zip, whose bytes carry the time it was
 * written. The form is not recorded in the package: [IdForm.of] reads it off `event.sd`, which a
 * separate record could contradict.
 *
 * Exit status: 0 written, 1 anything else (the reason on stderr).
 */
object PackageWriter {
    @JvmStatic
    fun main(args: Array<String>) {
        exitProcess(run(args, System.out, System.err))
    }

    /** [main] without the exit, for tests: the status it would exit with. */
    fun run(
        args: Array<String>,
        out: PrintStream,
        err: PrintStream,
    ): Int {
        val given = HashMap<String, String>()
        var i = 0
        while (i < args.size) {
            val option = args[i++]
            if (option !in OPTIONS) return usage(err, "unexpected argument '$option'")
            val value = args.getOrNull(i++)
            if (value.isNullOrBlank() || value.startsWith("--")) return usage(err, "$option needs a value")
            if (given.put(option, value) != null) return usage(err, "$option is given twice")
        }
        val form = given[ID_FORM] ?: return usage(err, "$ID_FORM is required")
        val path = given[OUT] ?: return usage(err, "$OUT is required")
        val idForm = IdForm.parse(form) ?: return usage(err, "$ID_FORM '$form' is not one of ${formNames(", ")}")
        val accessLog = given[ACCESS_LOG]
        if (accessLog != null && accessLog.trim().lowercase() !in VespaApp.ACCESS_LOG_VALUES) {
            return usage(err, "$ACCESS_LOG '$accessLog' is not one of ${VespaApp.ACCESS_LOG_VALUES.sorted().joinToString(", ")}")
        }

        return try {
            val zip = VespaApp.zipBytes(accessLog, idForm = idForm)
            val files = SchemaDeployer.files(zip)
            write(File(path), zip, files)
            out.println("package writer: wrote $path with event ids as ${idForm.name.lowercase()}")
            files.filterKeys { it.startsWith("schemas/") }.toSortedMap().forEach { (name, bytes) -> out.println("package writer: sha256 ${sha256(bytes)}  $name") }
            0
        } catch (e: IOException) {
            failed(err, path, e)
        } catch (e: IllegalStateException) {
            failed(err, path, e)
        }
    }

    private fun write(
        target: File,
        zip: ByteArray,
        files: Map<String, ByteArray>,
    ) {
        if (target.name.endsWith(".zip", ignoreCase = true)) {
            target.absoluteFile.parentFile?.mkdirs()
            target.writeBytes(zip)
            return
        }
        if (target.exists()) {
            check(target.isDirectory) { "it is a file, and only a name ending in .zip is written as one" }
            check(target.list()?.isEmpty() == true) { "the directory is not empty, and what is in it would be deployed too" }
        }
        for ((name, bytes) in files) {
            val file = File(target, name)
            file.parentFile.mkdirs()
            file.writeBytes(bytes)
        }
    }

    private fun sha256(bytes: ByteArray): String = MessageDigest.getInstance("SHA-256").digest(bytes).toHexString()

    private fun failed(
        err: PrintStream,
        path: String,
        e: Exception,
    ): Int {
        err.println("package writer: cannot write the package to $path: ${e.message}")
        return 1
    }

    private fun usage(
        err: PrintStream,
        problem: String,
    ): Int {
        err.println("package writer: $problem")
        err.println("usage: PackageWriter $ID_FORM ${formNames("|")} [$ACCESS_LOG ${VespaApp.ACCESS_LOG_VALUES.sorted().joinToString("|")}] $OUT <new directory or .zip>")
        return 1
    }

    private fun formNames(separator: String): String = IdForm.entries.joinToString(separator) { it.name.lowercase() }

    private const val ID_FORM = "--id-form"
    private const val ACCESS_LOG = "--access-log"
    private const val OUT = "--out"
    private val OPTIONS = setOf(ID_FORM, ACCESS_LOG, OUT)
}

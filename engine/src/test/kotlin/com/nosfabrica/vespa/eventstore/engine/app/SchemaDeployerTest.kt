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

import com.nosfabrica.vespa.eventstore.engine.client.SchemaFallbacks
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.AfterTest
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

/** [SchemaDeployer] against a config server and container faked with the JDK's own HTTP server. */
class SchemaDeployerTest {
    private val pkg = VespaApp.zipBytes(null)

    /** What the fake config server holds ACTIVE, path to bytes. */
    @Volatile private var active: Map<String, ByteArray> = SchemaDeployer.files(pkg)

    /** The host the fake config server names in its content listing; null names itself. */
    @Volatile private var listingHost: String? = null

    @Volatile private var current = 15L

    @Volatile private var wanted = 15L

    private val deploys = AtomicInteger()

    /** No application deployed: the content API answers what Vespa's does then (measured, 404 NOT_FOUND). */
    @Volatile private var noApplication = false

    /** The content API failing (a config server under load): neither the package nor its absence is known. */
    @Volatile private var contentFails = false

    /** What the fake container's document count answers; null fails the count. */
    @Volatile private var storedTotal: Long? = null

    /** Documents without their id words, as the fake container counts them; null is the 400 of a schema that derives none. */
    @Volatile private var withoutWords: Long? = 0

    /** What that count answers the first time only, when set: a node that has just rejoined counts short. */
    @Volatile private var firstWithoutWords: Long? = null

    /** The services never take what is deployed. */
    @Volatile private var servicesStuck = false

    /** The content nodes not answering: the container still answers the count, 200 with no coverage. */
    @Volatile private var contentNodesDown = false

    /** The content clusters the fake container names when asked for one it lacks; null answers nothing useful. */
    @Volatile private var servedClusters: List<String>? = null

    /** Generations the services advance by per converge poll after a deploy, so the wait is observable. */
    private val polls = AtomicInteger()

    private val server: HttpServer =
        HttpServer.create(InetSocketAddress("127.0.0.1", 0), 0).apply {
            createContext("/") { ex ->
                val path = ex.requestURI.path
                val (status, body) =
                    when {
                        path == "/ApplicationStatus" -> {
                            200 to "{}".toByteArray()
                        }

                        path.endsWith("/prepareandactivate") -> {
                            deploys.incrementAndGet()
                            wanted += 1
                            active = SchemaDeployer.files(ex.requestBody.readBytes())
                            200 to """{"message":"Session $wanted prepared and activated.","session-id":"$wanted","activated":true}""".toByteArray()
                        }

                        path.endsWith("/serviceconverge") -> {
                            // The services catch up a poll or two after the activation, as Vespa's do.
                            if (!servicesStuck && current < wanted && polls.incrementAndGet() % 2 == 0) current += 1
                            200 to """{"currentGeneration":$current,"wantedGeneration":$wanted,"converged":${current == wanted}}""".toByteArray()
                        }

                        path == "/search/" && "id_hi" in ex.requestURI.query -> {
                            (firstWithoutWords ?: withoutWords).also { firstWithoutWords = null }?.let {
                                200 to """{"root":{"fields":{"totalCount":$it},"coverage":{"coverage":100,"documents":9,"full":true,"nodes":1,"results":1,"resultsFull":1}}}""".toByteArray()
                            } ?: (400 to """{"root":{"errors":[{"message":"Field 'id_hi' does not exist."}]}}""".toByteArray())
                        }

                        path == "/search/" -> {
                            storedTotal?.let {
                                val coverage = if (contentNodesDown) """{"coverage":0,"documents":0,"full":false,"nodes":0,"results":0,"resultsFull":0,"degraded":{"timeout":true}}""" else """{"coverage":100,"documents":$it,"full":true,"nodes":1,"results":1,"resultsFull":1}"""
                                200 to """{"root":{"fields":{"totalCount":$it},"coverage":$coverage}}""".toByteArray()
                            } ?: (503 to ByteArray(0))
                        }

                        path.startsWith("/document/v1/") -> {
                            servedClusters?.let { c ->
                                400 to """{"message":"Your Vespa deployment has no content cluster 'no-such-cluster', only ${c.joinToString(", ") { "'$it'" }}"}""".toByteArray()
                            } ?: (503 to ByteArray(0))
                        }

                        noApplication && path.contains("/content/") -> {
                            404 to """{"error-code":"NOT_FOUND","message":"Unknown application id 'default.default.default'"}""".toByteArray()
                        }

                        contentFails && path.contains("/content/") -> {
                            500 to ByteArray(0)
                        }

                        path.endsWith("/content/") -> {
                            val host = listingHost ?: base
                            val listing = active.keys.map { "\"$host$INSTANCE/content/$it\"" } + "\"$host$INSTANCE/content/schemas/\""
                            200 to "[${listing.joinToString(",")}]".toByteArray()
                        }

                        path.contains("/content/") -> {
                            active[path.substringAfter("/content/")]?.let { 200 to it } ?: (404 to ByteArray(0))
                        }

                        else -> {
                            404 to ByteArray(0)
                        }
                    }
                ex.sendResponseHeaders(status, if (body.isEmpty()) -1 else body.size.toLong())
                ex.responseBody.use { it.write(body) }
            }
            start()
        }

    private val base: String by lazy { "http://127.0.0.1:${server.address.port}" }

    private val deployer = SchemaDeployer(base).apply { idWordsRecount = Duration.ofMillis(20) }

    @AfterTest
    fun stop() = server.stop(0)

    @Test
    fun anUnchangedPackageIsNotRedeployed() {
        assertTrue(deployer.serves(pkg))
        assertFalse(deployer.deployIfChanged(base, pkg), "the active package is this one")
        assertEquals(0, deploys.get())
    }

    @Test
    fun theListingIsReadByPathWhateverHostItNames() {
        // A config server behind a proxy, or reached by another name, lists urls on its own host.
        listingHost = "http://vespa-config.internal:19071"
        assertTrue(deployer.serves(pkg), "the same files, listed under another host")
        assertTrue(SchemaDeployer("$base/").serves(pkg), "a trailing slash on the config url")
    }

    @Test
    fun aChangedFileIsDeployedAndWaitedForUntilEveryServiceRunsIt() {
        active = active + ("schemas/reputation.sd" to "schema reputation { }".toByteArray())
        assertFalse(deployer.serves(pkg))
        assertTrue(deployer.deployIfChanged(base, pkg))
        assertEquals(1, deploys.get())
        assertEquals(wanted, current, "returned only once the services reached the deployed generation")
        assertTrue(deployer.serves(pkg))
    }

    @Test
    fun aMissingOrAnExtraFileIsAChange() {
        active = active - "schemas/reputation.sd"
        assertFalse(deployer.serves(pkg), "a file the package has and Vespa lacks")
        active = SchemaDeployer.files(pkg) + ("schemas/old.sd" to "schema old { }".toByteArray())
        assertFalse(deployer.serves(pkg), "a file Vespa still has that the package dropped")
    }

    @Test
    fun aConfigServerThatCannotAnswerMeansDeploy() {
        assertFalse(SchemaDeployer("http://127.0.0.1:1").serves(pkg), "doubt deploys: a needless deploy only costs time")
    }

    @Test
    fun theDeployedGenerationIsReadFromTheResponse() {
        assertEquals(16L, SchemaDeployer.generationOf("""{"session-id":"16","activated":true}"""))
        assertEquals(null, SchemaDeployer.generationOf("not json"))
    }

    @Test
    fun aGenerationThatNeverArrivesTimesOutWithoutThrowing() {
        wanted = 99
        assertFalse(deployer.awaitConverged(99, timeout = Duration.ofMillis(300), poll = Duration.ofMillis(50)))
    }

    @Test
    fun aShardedPackageDeploysOntoAnEmptyVespa() {
        // Nothing deployed and no container to count documents: there is nothing to lose.
        noApplication = true
        assertTrue(deployer.deployIfChanged(base, VespaApp.zipBytes(null, 2), convergeTimeout = Duration.ofSeconds(5)))
        assertEquals(1, deploys.get())
    }

    @Test
    fun anUnreadableActivePackageIsJudgedByTheDocumentsItHolds() {
        // A two-cluster deployment whose package the content API cannot hand back right now.
        active = SchemaDeployer.files(VespaApp.zipBytes(null, 2))
        contentFails = true
        storedTotal = 1_000
        val e = kotlin.test.assertFailsWith<IllegalStateException> { deployer.checkShardChange(base, pkg) }
        assertTrue("1000 documents" in e.message.orEmpty(), e.message)
        storedTotal = null
        kotlin.test.assertFailsWith<IllegalStateException>("a count that cannot be read refuses too") { deployer.checkShardChange(base, pkg) }
        servedClusters = listOf("content", "content1")
        kotlin.test.assertFailsWith<IllegalStateException>("a sharded container does not vouch for a one-cluster package") { deployer.checkShardChange(base, pkg) }
        storedTotal = 0
        deployer.checkShardChange(base, pkg)
    }

    /** Content nodes down read 0 documents with no coverage: that is not an empty deployment. */
    @Test
    fun aCountFromADegradedAnswerIsNotTakenForAnEmptyDeployment() {
        active = SchemaDeployer.files(VespaApp.zipBytes(null, 2))
        storedTotal = 0
        contentNodesDown = true
        assertEquals(null, deployer.storedDocuments(base), "a count no content node answered is unknown")
        kotlin.test.assertFailsWith<IllegalStateException>("so a narrowing package is refused") { deployer.checkShardChange(base, pkg) }
        contentNodesDown = false
        assertEquals(0L, deployer.storedDocuments(base))
        deployer.checkShardChange(base, pkg)
    }

    @Test
    fun anUnreadablePackageOverOneServedClusterStillTakesAOneClusterPackage() {
        // Production's shape: one cluster, a changed package, the content API failing for a moment.
        // The container names its one cluster, which keeps every bucket under either package.
        contentFails = true
        storedTotal = 1_000
        servedClusters = listOf("content")
        deployer.checkShardChange(base, pkg)
        kotlin.test.assertFailsWith<IllegalStateException>("but not a sharded one over it") { deployer.checkShardChange(base, VespaApp.zipBytes(null, 2)) }
    }

    private val stringPkg = VespaApp.zipBytes(null, idForm = IdForm.STRING)

    private val bothPkg = VespaApp.zipBytes(null, idForm = IdForm.BOTH)

    private val readyPkg = VespaApp.zipBytes(null, idForm = IdForm.READY)

    private fun refusal(pkg: ByteArray): String =
        kotlin.test
            .assertFailsWith<IllegalStateException> { deployer.checkShardChange(base, pkg) }
            .message
            .orEmpty()

    /** The string ids go only once every stored document can be found by its words. */
    @Test
    fun theLongsSchemaIsRefusedUntilEveryDocumentHasItsWords() {
        storedTotal = 1_000
        active = SchemaDeployer.files(stringPkg)
        assertTrue("VESPA_ID_FORM=both first" in refusal(pkg))
        deployer.checkShardChange(base, bothPkg)

        active = SchemaDeployer.files(bothPkg)
        withoutWords = 7
        for (next in listOf(readyPkg, pkg)) assertTrue("7 documents have no id words" in refusal(next))
        withoutWords = null
        assertTrue("an unknown number of documents" in refusal(readyPkg))
        withoutWords = 0
        assertTrue("VESPA_ID_FORM=ready first" in refusal(pkg), "clients would be asking by string")
        deployer.checkShardChange(base, readyPkg)
        deployer.checkShardChange(base, stringPkg)

        active = SchemaDeployer.files(readyPkg)
        deployer.checkShardChange(base, pkg)
        deployer.checkShardChange(base, bothPkg)
        assertTrue("brings the string ids back" in refusal(stringPkg), "back through both, as it came")
    }

    /** A count is believed when it says so twice: the first may come from a node still settling. */
    @Test
    fun aFirstCountOfNoneMissingIsNotEnough() {
        storedTotal = 1_000
        active = SchemaDeployer.files(bothPkg)
        firstWithoutWords = 0
        withoutWords = 7
        assertTrue("7 documents have no id words" in refusal(readyPkg))
    }

    /** A boot that gave up on services still on the old schema is retried over `ready` already active: it must wait for them all the same. */
    @Test
    fun theLongsSchemaWaitsForTheServicesOnEveryTry() {
        storedTotal = 1_000
        active = SchemaDeployer.files(bothPkg)
        servicesStuck = true
        repeat(2) {
            kotlin.test.assertFailsWith<IllegalStateException>("try ${it + 1}") { deployer.readyIdWords(base, { readyPkg }, Duration.ofMillis(10), convergeTimeout = Duration.ofMillis(50)) }
            assertEquals(1, deploys.get())
        }
    }

    /** Nothing serving is not nothing stored: a container can be down over content nodes full of documents. */
    @Test
    fun aDeployOverASilentContainerIsGuardedToo() {
        storedTotal = null
        active = SchemaDeployer.files(stringPkg)
        kotlin.test.assertFailsWith<IllegalStateException> { deployer.deployIfAbsent("$base/down", pkg) }
        assertEquals(0, deploys.get())
    }

    @Test
    fun theLongsSchemaTakesTheStepBeforeItByItself() {
        val settle = Duration.ofMillis(50)
        val ready = { readyPkg }
        storedTotal = 1_000
        for (form in listOf(stringPkg, pkg)) {
            active = SchemaDeployer.files(form)
            deployer.readyIdWords(base, ready, settle)
            assertEquals(0, deploys.get())
        }
        active = SchemaDeployer.files(bothPkg)
        withoutWords = 3
        kotlin.test.assertFailsWith<IllegalStateException> { deployer.readyIdWords(base, ready, settle) }
        assertEquals(0, deploys.get(), "not over documents without their words")
        withoutWords = 0
        deployer.readyIdWords(base, ready, settle)
        assertEquals(IdForm.READY, deployer.idFormToKeep(base))
        val at = System.nanoTime()
        deployer.readyIdWords(base, ready, settle)
        assertTrue(System.nanoTime() - at >= settle.toNanos(), "a restart cannot know how long ready has served, so it waits again")
        assertEquals(1, deploys.get())
        deployer.checkShardChange(base, pkg)
        assertTrue(SchemaDeployer.ID_WORDS_SETTLE.toMillis() > SchemaFallbacks.ID_WORDS_RETRY_AFTER_MS + SchemaFallbacks.ID_WORDS_PROBE_MS, "longer than a client remembers")
    }

    @Test
    fun theStringIdsDoNotComeBackOverDocuments() {
        storedTotal = 1_000
        // `ready` too: it would let `both` in after it.
        for (older in listOf(stringPkg, bothPkg, readyPkg)) assertTrue("the serving schema matches event ids by their words" in refusal(older))
        storedTotal = null
        assertTrue("an unknown number of" in refusal(bothPkg))
        storedTotal = 0
        for (older in listOf(stringPkg, bothPkg)) deployer.checkShardChange(base, older)
    }

    @Test
    fun aDeployThatWasNotToldKeepsTheServingIdForm() {
        storedTotal = 1_000
        for ((form, zip) in listOf(IdForm.STRING to stringPkg, IdForm.BOTH to bothPkg, IdForm.LONGS to pkg)) {
            active = SchemaDeployer.files(zip)
            assertEquals(form, deployer.idFormToKeep(base))
        }
        active = SchemaDeployer.files(stringPkg)
        storedTotal = 0
        assertEquals(null, deployer.idFormToKeep(base), "nothing stored, nothing to keep")
        storedTotal = null
        assertEquals(IdForm.STRING, deployer.idFormToKeep(base), "a count that cannot be read is not an empty deployment")
        noApplication = true
        active = emptyMap()
        assertEquals(null, deployer.idFormToKeep(base))
    }

    /** The bundled package with its services.xml replaced by [servicesXml]. */
    private fun packageWith(servicesXml: String): ByteArray {
        val out = java.io.ByteArrayOutputStream()
        java.util.zip.ZipOutputStream(out).use { z ->
            for ((path, bytes) in SchemaDeployer.files(pkg) + ("services.xml" to servicesXml.toByteArray())) {
                z.putNextEntry(java.util.zip.ZipEntry(path))
                z.write(bytes)
                z.closeEntry()
            }
        }
        return out.toByteArray()
    }

    /** A one-cluster package over content nodes [keys]; [retired] of them marked retired. */
    private fun nodesPackage(
        keys: List<Int>,
        retired: Set<Int> = emptySet(),
    ): String {
        val bundled = SchemaDeployer.files(pkg).getValue("services.xml").decodeToString()
        val nodes = keys.joinToString("\n") { k -> """      <node distribution-key="$k" hostalias="node$k"${if (k in retired) " retired=\"true\"" else ""} />""" }
        return bundled.replace(Regex("""(<content[^>]*>.*?<nodes>).*?(</nodes>)""", RegexOption.DOT_MATCHES_ALL)) { m -> m.groupValues[1] + "\n" + nodes + "\n    " + m.groupValues[2] }
    }

    /**
     * With redundancy 1 a content node is the only copy of what it holds: a package that drops one
     * deletes that share of the corpus, whatever the author buckets say. Vespa's way is to retire it
     * first, wait for its documents to move, then remove it; the guard holds a package to that.
     */
    @Test
    fun aNodeHoldingDataCannotLeaveItsClusterUnlessItWasRetired() {
        active = SchemaDeployer.files(packageWith(nodesPackage(listOf(0, 1, 2, 3, 4))))
        storedTotal = 1_000
        val e = kotlin.test.assertFailsWith<IllegalStateException> { deployer.checkShardChange(base, packageWith(nodesPackage(listOf(0, 1, 2)))) }
        assertTrue("'content' would drop node(s) [3, 4]" in e.message.orEmpty(), e.message)
        deployer.checkShardChange(base, packageWith(nodesPackage(listOf(0, 1, 2, 3, 4, 5))))
        kotlin.test.assertFailsWith<IllegalStateException>("allowNarrowing is about buckets, not nodes") {
            deployer.checkShardChange(base, packageWith(nodesPackage(listOf(0, 1, 2))), allowNarrowing = true)
        }
        active = SchemaDeployer.files(packageWith(nodesPackage(listOf(0, 1, 2, 3, 4), retired = setOf(3, 4))))
        deployer.checkShardChange(base, packageWith(nodesPackage(listOf(0, 1, 2))))
        active = SchemaDeployer.files(packageWith(nodesPackage(listOf(0, 1, 2, 3, 4))))
        storedTotal = 0
        deployer.checkShardChange(base, packageWith(nodesPackage(listOf(0, 1, 2))))
    }

    /** [DeployGuard] as a script runs it: its exit status, and what it said. */
    private fun guard(vararg args: String): Triple<Int, String, String> {
        val out = java.io.ByteArrayOutputStream()
        val err = java.io.ByteArrayOutputStream()
        val status = DeployGuard.run(arrayOf(*args), java.io.PrintStream(out), java.io.PrintStream(err))
        return Triple(status, out.toString(), err.toString())
    }

    /**
     * The guard for a package a script deploys (production's Helm hook): a directory or a zip,
     * judged against the live package, 0 to deploy, 2 refused, 1 for anything it cannot judge.
     */
    @Test
    fun theGuardCommandRefusesWhatWouldDeleteDataAndPassesTheRest() {
        active = SchemaDeployer.files(packageWith(nodesPackage(listOf(0, 1, 2, 3, 4))))
        storedTotal = 1_000
        val dir =
            java.nio.file.Files
                .createTempDirectory("guard-app")
                .toFile()
        try {
            java.io.File(dir, "services.xml").writeText(nodesPackage(listOf(0, 1, 2)))
            java.io.File(dir, "schemas").mkdirs()
            val (refused, _, said) = guard("--config-url", base, "--query-url", base, dir.path)
            assertEquals(2, refused, said)
            assertTrue("would drop node(s) [3, 4]" in said, said)
            assertEquals(2, guard("--config-url", base, "--query-url", base, "--allow-narrowing", dir.path).first, "narrowing excuses buckets, never nodes")

            val zip = java.io.File(dir, "same.zip").apply { writeBytes(packageWith(nodesPackage(listOf(0, 1, 2, 3, 4)))) }
            assertEquals(0, guard("--config-url", base, "--query-url", base, zip.path).first, "an unchanged layout, as a zip")

            storedTotal = 0
            assertEquals(0, guard("--config-url", base, "--query-url", base, dir.path).first, "over an empty deployment anything goes")

            assertEquals(1, guard("--query-url", base, dir.path).first, "no config server")
            assertEquals(1, guard("--config-url", base, "--query-url", base, java.io.File(dir, "nope").path).first, "no package there")
            assertEquals(1, guard("--config-url", base, "--query-url", base, "--bogus", dir.path).first)
        } finally {
            dir.deleteRecursively()
        }
    }

    private companion object {
        const val INSTANCE = "/application/v2/tenant/default/application/default/environment/prod/region/default/instance/default"
    }
}

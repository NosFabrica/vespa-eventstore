plugins {
    alias(libs.plugins.kotlin.jvm)
    application
}

// Internal tooling: a head-to-head benchmark of this framework's IEventStore
// against Quartz's SQLite one. NOT published (no vanniktech plugin) — it depends
// on the SQLite driver and a fixed corpus generator that have no place in the
// released artifacts.
dependencies {
    // :store brings the Vespa-backed IEventStore and, transitively (api), Quartz —
    // whose SQLite `EventStore` is the comparison target.
    implementation(project(":store"))
    // The bundled SQLite driver Quartz's EventStore opens (BundledSQLiteDriver).
    implementation(libs.androidx.sqlite.bundled)
    implementation(libs.kotlinx.coroutines)
    // The corpus generator builds canonical event JSON with the JsonElement tree API.
    implementation(libs.kotlinx.serialization.json)
    // CondPutProbe drives the feed client directly to A/B server-side test-and-set
    // (address-keyed conditional put) against the store's read-then-supersede.
    implementation(libs.vespa.feed.client)
    // TransportProbe A/Bs the production read transport (OkHttp h2c) against
    // plain HTTP/1.1 clients on identical queries.
    implementation(libs.okhttp)

    // VespaParityIT stands up a real Vespa in a container and runs the parity
    // battery against it — the CI correctness gate. Skips when Docker is absent.
    testImplementation(kotlin("test"))
    testImplementation(libs.testcontainers)
}

// LiveGateBench prices the store's shared words memo against the uncached read it replaced, and
// the uncached gate is built by `NostrSemanticsStore.liveGateWith` — internal, since no consumer
// should build a gate around anything but the store's own memo. This tool may see :store's
// internals; nothing published can.
tasks.named<org.jetbrains.kotlin.gradle.tasks.KotlinCompile>("compileKotlin") {
    friendPaths.from(project(":store").layout.buildDirectory.dir("classes/kotlin/main"))
    friendPaths.from(project(":store").tasks.named("jar"))
}

tasks.test {
    // Pin the Docker Remote API version docker-java negotiates.
    //
    // testcontainers 1.20.4 (and 1.21.3) ship a docker-java that offers API
    // 1.32, and Docker Engine 29 REFUSES it: "client version 1.32 is too old.
    // Minimum supported API version is 1.40". Every strategy then fails, and
    // because these tests gate on `assumeTrue(dockerAvailable())` the whole
    // integration suite SKIPS — green CI that ran nothing, which is the one
    // failure mode this suite must not have.
    //
    // 1.41 is the version that satisfies both ends: at or above Engine 29's
    // 1.40 floor, and supported by every engine back to 20.10 (2020).
    systemProperty("api.version", "1.41")

    // -D passthrough for the ad-hoc measurement ITs (a corpus on disk, a live
    // Vespa, an observer to lens through). Gradle does NOT forward the daemon's
    // system properties to the test JVM, so a test reading them sees null and
    // self-skips — which looks exactly like a passing run.
    listOf("itVespa", "itCorpus", "itObserver", "itAuthorShards").forEach { name ->
        System.getProperty(name)?.let { systemProperty(name, it) }
    }

    useJUnitPlatform {
        // The Vespa integration test (VespaParityIT) stands up a container and is
        // slow, so the default build stays unit-only. Run it with -Pintegration
        // (the CI 'integration' job does); it self-skips without a Docker daemon.
        if (!project.hasProperty("integration")) excludeTags("integration")
    }

    // These tests are the CI-only correctness gates: the ONLY place the rank
    // profiles run against a real Vespa, and nobody can reproduce a failure
    // locally without a Docker daemon. Gradle's default output gives just the
    // exception class and a line number — and for an assertion inside
    // `runBlocking` that line is the coroutine frame, not the assertion — so a
    // red integration job said "RankRegressionIT failed somewhere" and nothing
    // more. The message IS the diagnosis for a rank regression ("expected
    // <body> but was <weak>"), so print it.
    testLogging {
        events("failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
        showExceptions = true
        showCauses = true
        showStackTraces = true
    }
}

kotlin {
    jvmToolchain(25)
}

application {
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.EventStoreBenchmark")
}

// Search-ranking A/B harness (see RankAb.kt): runs the fixed rank_cases.json
// against a live Vespa with per-request query() knob overrides — no deploy, no
// reindex. `./gradlew :benchmark:rankAb --args="--vespa http://localhost:8080"`.
tasks.register<JavaExec>("rankAb") {
    group = "verification"
    description = "A/B Vespa ranking knobs against the fixed regression case set"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.RankAb")
    // The report prints Δ / § / — and every non-ASCII query verbatim; under a
    // POSIX locale (CI, containers) the JVM would turn them into '?'.
    jvmArgs("-Dstdout.encoding=UTF-8", "-Dstderr.encoding=UTF-8")
    // JavaExec's default working dir is THIS subproject (benchmark/), where the
    // documented default --cases path 'benchmark/rank_cases.json' would resolve
    // to benchmark/benchmark/... and NoSuchFile. Run from the repo root so the
    // README's invocations work verbatim.
    workingDir = rootDir
}

// Large corpora need heap: a BENCH_SIZE=1M run holds the generated Event list
// (~2 GB) plus the SQLite stores' native memory. BENCH_HEAP sets -Xmx for the
// benchmark JVM (default 2g keeps the everyday 30k run lean).
tasks.named<JavaExec>("run") {
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

// One filter through the WHOLE store, printed — the only view that shows a
// page's spliced rows, since the expansion lives in NostrSemanticsStore and not
// in the engine. See StoreDump.kt.
tasks.register<JavaExec>("storeDump") {
    group = "verification"
    description = "Print the page one filter returns through the full store, spliced rows included"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.load.StoreDump")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

tasks.register<JavaExec>("visitBench") {
    group = "verification"
    description = "A/B the full-corpus visit transports (paged serial / sliced / streamed) against a real Vespa"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.VisitBench")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

tasks.register<JavaExec>("queryBench") {
    group = "verification"
    description = "Latency + exact-correctness check of search/count shapes over the visitBench corpus"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.QueryBench")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

tasks.register<JavaExec>("searchBench") {
    group = "verification"
    description = "NIP-50 search latency: term shapes, trigram/fuzzy, filters, profiles, text vs text2 (self-feeding corpus)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.SearchBench")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

// Feed a captured corpus (a JSON array of events, trust events included) into a
// live store — the setup step rankAb needs when the question is about real
// timestamps or a real web of trust. See ExportLoad.kt.
tasks.register<JavaExec>("exportLoad") {
    group = "verification"
    description = "Feed a captured JSON event export (plus its NIP-85 trust events) into a live store"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.load.ExportLoad")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
    workingDir = rootDir
}

// Time the write path's own derivation (SearchExtractors) over a captured
// corpus, with and without NIP-30 badges on every event. See ExtractBench.kt.
tasks.register<JavaExec>("extractBench") {
    group = "verification"
    description = "Time SearchExtractors.extract over a captured corpus (--corpus, optional --badges N)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.ExtractBench")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
    workingDir = rootDir
}

// Price the live gate's shared words memo: N searching gates, walked the way fan-out runs
// against a walk where every call misses (the per-gate cost it replaced). See LiveGateBench.kt.
tasks.register<JavaExec>("liveGateBench") {
    group = "verification"
    description = "Time LiveGate.admitsNow over N search gates, shared words vs read per gate (optional --corpus, --gates 1,10,100,500)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.LiveGateBench")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
    workingDir = rootDir
}

tasks.register<JavaExec>("corpusLoad") {
    group = "verification"
    description = "Load the deterministic NostrCorpus into a live store (setup for the workload benches)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.load.CorpusLoad")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

tasks.register<JavaExec>("multiFilterBench") {
    group = "verification"
    description = "Store-level multi-filter REQ latency vs the serialized single-filter sum (A/B VESPA_QUERY_FANOUT)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.MultiFilterBench")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

tasks.register<JavaExec>("dedupProbe") {
    group = "verification"
    description = "A/B the bulk-dedup existence-check variants (full summary / id-only / dedup class / grouping / doc-gets) against a loaded corpus"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.DedupProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

tasks.register<JavaExec>("transportProbe") {
    group = "verification"
    description = "A/B the read transports (JDK h1 / OkHttp h1 / OkHttp h2c) on identical existence queries"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.TransportProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "1g"
}

tasks.register<JavaExec>("traceProbe") {
    group = "verification"
    description = "Dump Vespa query-execution plans (trace.explainLevel) for the named REQ shapes"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.TraceProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

// Attribute a slow NIP-50 search to its clause families and its rank phases —
// the harness the "bitcoin/nostr take seconds" report needed. See SearchTrace.kt.
tasks.register<JavaExec>("searchTrace") {
    group = "verification"
    description = "Per-clause-family and per-rank-phase latency split for a NIP-50 term against a loaded cluster"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.bench.SearchTrace")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "1g"
}

// PROTOTYPE (#161): body phrase vs fed edge n-grams, clause and store level — see BodyEdgeProbe.kt.
tasks.register<JavaExec>("bodyEdgeProbe") {
    group = "verification"
    description = "A/B the body's trigram phrase against the edge n-gram prototype on a loaded cluster"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.BodyEdgeProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "1g"
}

// The trust write path under a real lens, timed — see TrustProbe.kt.
tasks.register<JavaExec>("trustProbe") {
    group = "verification"
    description = "Time bulk card ingest, single card inserts, a 10040 re-sign and a provider swap against a live store"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.TrustProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "4g"
    workingDir = rootDir
}

// The four recency strategies (full scan / match phase / count probe /
// speculative window) on the dominant REQ shapes, against a loaded cluster,
// with a same-page check across all four — see RecencyStrategyProbe.kt.
tasks.register<JavaExec>("recencyStrategyProbe") {
    group = "verification"
    description = "A/B the four RecencyStrategy options on the dominant REQ shapes and assert they serve identical pages"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.RecencyStrategyProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

// The simple reads a client sends most, one at a time on the real clock, with engine
// queries per read and a same-page check against FULL_SCAN. See SimpleReadsProbe.kt.
tasks.register<JavaExec>("simpleReadsProbe") {
    group = "verification"
    description = "Time the common simple REQ shapes one at a time, count engine queries per read, and check each page against FULL_SCAN"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.SimpleReadsProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

// The speculative strategy's EDGES — distinct follow lists under concurrency,
// until-pagination, the band edge, a trending hashtag against a stale memory,
// a far-future until — with a same-page check. See RecencyEdgeProbe.kt.
tasks.register<JavaExec>("recencyEdgeProbe") {
    group = "verification"
    description = "Drive the speculative recency strategy's edge cases against a loaded cluster and assert identical pages"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.RecencyEdgeProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

// The recency strategies under LOAD: closed-loop throughput at rising
// concurrency, and the same reads while a writer lands (temporary, cleaned-up)
// events on a live clock. See RecencyLoadProbe.kt.
tasks.register<JavaExec>("recencyLoadProbe") {
    group = "verification"
    description = "Throughput and read-under-write load for the recency strategies against a loaded cluster (writes are removed afterwards)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.RecencyLoadProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

// What a client sees against what the engine does: REQ -> EOSE over a relay's
// WebSocket beside the engine client, and the store's own overhead in-process.
// Read-only. See RelayE2EProbe.kt.
tasks.register<JavaExec>("relayE2EProbe") {
    group = "verification"
    description = "Time REQs over a relay WebSocket and through the store in-process, against the engine client on the same filters"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.RelayE2EProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
}

// A Quartz pin bump replayed on real data: which stored docs the new pin would
// derive differently, the scoped reindex, and NIP-50 probes around it. The
// procedure is benchmark/pin_replay.py's docstring. See PinReplayProbe.kt.
tasks.register<JavaExec>("pinReplayProbe") {
    group = "verification"
    description = "Snapshot stored vs derived search columns, run a scoped reindex, or replay NIP-50 probes"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.PinReplayProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
    workingDir = rootDir
}

// The `sort:links` rerank on a captured corpus: latency with and without it, and
// what moved and why — see LinkRerankProbe.kt and benchmark/README.md.
tasks.register<JavaExec>("linkRerankProbe") {
    group = "verification"
    description = "Serve captured searches with and without sort:links and report latency and what moved"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.LinkRerankProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
    workingDir = rootDir
}

// Sentence mode against the every-word rule on a captured corpus: see SentenceProbe.kt.
tasks.register<JavaExec>("sentenceProbe") {
    group = "verification"
    description = "Known-item retrieval for sentence queries: today's rule, sentence mode and its weights"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.SentenceProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
    workingDir = rootDir
}

tasks.register<JavaExec>("cardRunProbe") {
    group = "verification"
    description = "Time one assistant run of N same-service 30382s through batchInsert, then the run that supersedes it (N, BATCH, WORKERS, RUNS)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.CardRunProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "4g"
    workingDir = rootDir
}

tasks.register<JavaExec>("denseSecondProbe") {
    group = "verification"
    description = "Snapshot a captured provider run's densest second (issue #185) and check the ids against the capture"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.DenseSecondProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "4g"
    workingDir = rootDir
}

tasks.register<JavaExec>("reindexLockProbe") {
    group = "verification"
    description = "Time a kind-scoped FTS reindex's pages and the plain inserts it stalls (#160) (PROBE_DOCS, PROBE_EVERY, PROBE_WALKS)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.ReindexLockProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "2g"
    workingDir = rootDir
}

// More author shards than hosts: one Vespa host at K content clusters, a fixed corpus and read
// mix, run once per K against a fresh Vespa. See ShardScaleProbe.kt and docs/author-shards.md.
tasks.register<JavaExec>("shardScaleProbe") {
    group = "verification"
    description = "Query latency/throughput and search-process memory at K author-shard clusters on one host"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.ShardScaleProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

// The corpus by author bucket, read-only, before an author split is chosen. See BucketReport.kt.
tasks.register<JavaExec>("shardPackage") {
    group = "verification"
    description = "An operator's own application package split into author-shard clusters, checked against the live deployment's guard"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.load.ShardPackage")
}

tasks.register<JavaExec>("bucketReport") {
    group = "verification"
    description = "Events and reputation documents per author bucket, and even bucket maps for a few cluster counts"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.load.BucketReport")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

// What the trust copy costs per cell, and how its disk grows under churn. See TrustFootprintProbe.kt.
tasks.register<JavaExec>("trustFootprintProbe") {
    group = "verification"
    description = "Reputation memory per cell (float vs bfloat16 follower counts) and disk growth under cell churn, against a fresh Vespa"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.TrustFootprintProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

tasks.register<JavaExec>("oneClusterAbProbe") {
    group = "verification"
    description = "One-cluster read mix for an A/B between two versions (temporary)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.OneClusterAbProbe")
    maxHeapSize = "3g"
}

// A real, read-only slice of the production relay for the growth simulation. See RelaySlice.kt.
tasks.register<JavaExec>("relaySlice") {
    group = "verification"
    description = "Pull 10040 lists, template services' 30382 cards and recent events from the live relay (read-only) into build/relay-slice"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.load.RelaySlice")
    workingDir = projectDir
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "4g"
}

// New users arriving on real data, and the author split they force. See GrowthSimulation.kt and
// docs/growth-simulation.md. Needs a fresh Vespa and a relaySlice.
tasks.register<JavaExec>("growthSimulation") {
    group = "verification"
    description = "Load a relay slice, add users one by one, split one cluster into two mid-growth, verify (needs a fresh Vespa)"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.GrowthSimulation")
    workingDir = projectDir
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "4g"
}

// One trust tensor or two: memory per cell in each layout, the same cells. See TensorLayoutProbe.kt.
tasks.register<JavaExec>("tensorLayoutProbe") {
    group = "verification"
    description = "Reputation attribute memory for two mapped tensors vs one mixed tensor (float, bfloat16), against a fresh Vespa"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.TensorLayoutProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

// How fast a bucket move is with nothing else running, on a fixed corpus. See MoveSpeedProbe.kt.
tasks.register<JavaExec>("moveSpeedProbe") {
    group = "verification"
    description = "Times BucketMove's copy, diff and cleanup splitting one cluster into two, against a fresh Vespa"
    classpath = sourceSets["main"].runtimeClasspath
    mainClass.set("com.nosfabrica.vespa.eventstore.benchmark.probe.MoveSpeedProbe")
    maxHeapSize = System.getenv("BENCH_HEAP") ?: "3g"
}

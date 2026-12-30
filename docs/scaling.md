# Scaling from the single-node quick start — operator guide

`VespaEventStore.open(url)` with the default `autoDeploy` is the quick-start
path: it deploys the bundled application package, whose `services.xml`
declares **one node, redundancy 1, and dev resource limits**. Scaling past
one machine means the OPERATOR owns the application package. This guide is
the workflow, what must stay verbatim, and what changes.

## The invariant: schemas travel with the library, topology travels with you

The store's YQL builder and the schema are released together so they can
never drift ("the schema ships with the code"). When you take over
deployment, that invariant must survive:

- **Keep verbatim** (from the bundled package):
  - `schemas/event.sd` and `schemas/reputation.sd` — every attribute,
    `match: cased`, `dictionary: hash`, the rank profiles. Never hand-edit;
    take them from the library version you run.
  - `search/query-profiles/default.xml` — `maxHits`/`maxOffset` at
    Int.MAX_VALUE (no engine-side hit ceiling) and `grouping.globalMaxGroups`
    at `-1` (no group ceiling). **Dropping this file does not remove limits, it
    imposes them**: queries fall back to Vespa's defaults of 400 hits / 1000
    offset, and every aggregation the store issues starts failing.

    A query profile is the only place these can live at all — Vespa refuses to
    take any of the three from a request, failing it with `… must be specified
    in a query profile.` So the file is load-bearing, not a tuning file, and
    every field has to be carried over verbatim.

    `maxHits`/`maxOffset`: a query asking for more than the ceiling is
    REJECTED (`N hits requested, configured limit: 400`), not trimmed.
    Lowering them is a legitimate operator choice (a policy cap on expensive
    queries), but think hard first. The library holds no result cap of its own
    — a filter's `limit` is the only bound — so the number applies to EVERY
    query, including the store's own write decisions (dedup, NIP-09/62 guards,
    supersession). A guard read that errors out fails the write it was
    guarding. If you need to bound query cost, bound it where the filters are
    built, not here. For dumping the whole corpus, use a visit rather than a
    large search either way. The ceiling is not what the store ASKS for: Vespa's
    multi-node dispatch allocates by the hits requested, and `hits=2147483647`
    crashes its container ("Requested array size exceeds VM limit"). So a
    limit-less read is asked at 10,000 first, and then again at the size the
    engine counted (`VespaEventIndex.searchSized`).

    `grouping.globalMaxGroups`: `count`, distinct-count, the kind histogram
    and the distinct-author sweep are all deliberately `max()`-less so they
    answer over the whole match set. While this ceiling is enabled, Vespa
    rejects a `max()`-less pipeline outright ("Cannot return unbounded number
    of groups"), so raising it back above `-1` breaks those paths rather than
    just capping them.

    `timeout` / `ranking.softtimeout.enable`: a filter with no `limit` is a
    request for the WHOLE match set, and it is allowed to take as long as that
    takes — the caller sets `limit` when they want a fast query. Vespa's
    default is the opposite: 500 ms, and because soft timeout is on it then
    stops matching and returns what it has, HTTP 200, `coverage.full: false`.
    So the deadline is at Vespa's maximum and soft timeout is off. Note
    `Query.setTimeout` rejects anything >= 1000000000 ms — do not "max" this
    field to 2147483647 the way `maxHits` is maxed, it fails every query.
    `VespaEventIndex` checks coverage on every search response and
    refuses a degraded one, so no other degradation source (node coverage,
    match-phase) can pass a partial answer off as a complete one either.
    The one exception is a client read the consumer wrapped in
    `withContext(AcceptPartial)` (vespa-relay does this for REQs and profile
    search): there a cluster MISSING documents (a node offline, so
    `non-ideal-state` below 100%) is served from what it could still
    search, and booked `served` in `DegradedReads`; a `PartialServed` beside
    it tells the caller whether that read was partial. Counts, negentropy and
    every write path's own reads still refuse. Two answers around a node's
    outage need more than the coverage block (measured on a two-node Vespa
    8.763.13, `RecoveryCoverageTest`). The instant a node dies (70 ms to
    about 1 s) the answer carries the live node's hits, a `non-ideal-state`
    hole AND a `Backend communication error` (code 10) naming the dead node:
    a client read is served that as partial, not refused on the error; a
    strict read still refuses. And when the node REJOINS after writes landed
    while it was out, every search calls itself complete (coverage 100, no
    degraded block) while its documents are `ready` but not yet `active`
    (50,164 of ~87,700 counted for 27.5 s). Nothing in the response says so,
    so the node's RETURN opens a window of `VESPA_RECOVERY_SETTLE_SECS`
    (default 120; 0 turns it off): the first whole answer over more
    `coverage.nodes` than the outage's answers had. Inside it an answer with
    no node missing is refused to strict reads (`settling` in
    `DegradedReads`, retried like any refusal) and served marked partial to
    client reads. A degraded answer that lost no node (a `non-ideal-state`
    blip while buckets move, a timeout) opens nothing. The window is a time
    bound, not a proof: a rejoin slower than it can still count short, and a
    process started after the node was back has nothing to time it from.
    A node GOING is silent as well: between the container dropping it and the
    cluster controller marking it down, answers say coverage 100 over the
    nodes that are left (half of 6,000 documents, for 5 to 10 s after a
    SIGKILL, and for as long as a hung node stayed hung, 20 s measured).
    Only `coverage.nodes` is lower, so an answer over fewer nodes than the
    last whole one is treated as inside the window: until 10 s past the last
    hole Vespa did report, and with none reported until it searched as many
    documents as that one or the whole window passed. A process that never saw the cluster whole has
    nothing to compare with.
    BUCKETS MOVING are the hole nothing closes. While documents move to a
    node that joined, returned or is leaving, searches at coverage 100 over an
    unchanged node count met some documents twice or, more rarely, not at all
    (6,154 and 5,975 counted of 6,000, on and off for 10 to 30 s with about
    100,000 documents). The window above covers it only while the move is
    shorter than the window. On a large corpus a move takes far longer: before
    adding, removing or replacing a content node, raise
    `VESPA_RECOVERY_SETTLE_SECS` past the time it will take, or keep writers
    off, until `vds.idealstate.bucket_replicas_moving_out`,
    `bucket_replicas_copying_in` and `bucket_replicas_syncing` in
    `/metrics/v2/values?consumer=Vespa` read 0 on every distributor.
    If you would rather search keep 100% through a node loss, run
    `redundancy` 2 or more with `searchable-copies` equal to it, so a ready
    replica takes over at once; the window still holds strict reads off
    after a node returns, and costs nothing while no node leaves.
  - In `services.xml`: the **GC selection** on the event document
    (`selection="event.expires_at > now()"` + `garbage-collection="true"`) —
    NIP-40 expiry is enforced by the engine; dropping it silently disables
    that.
  - In `services.xml`: the container's **`<jvm options>`**
    (`-XX:MaxDirectMemorySize` + `-Djdk.nio.maxCachedBufferSize`). These are
    availability config, not tuning — see
    [the query container's direct memory](#the-query-containers-direct-memory).
    Raise them; do not drop them.
  - In `services.xml`: proton's **`lidspacecompaction`** at 1.0. This is
    correctness config: while Vespa compacts, searches miss the documents being
    moved and say nothing, and writes decided from them stay wrong.
- **Change freely**: node lists, redundancy, groups, resource limits,
  `numthreadspersearch` (1 = concurrent-serving throughput; raise it for a
  latency-critical few-big-queries deployment), flush tuning.

## Workflow

1. **Extract the bundled package** for your library version — it is inside
   the `:engine` jar as `vespa-app.zip` (`unzip engine-x.y.z.jar vespa-app.zip`
   then unzip that), or programmatically via `VespaApp.zipBytes()`.
   **Over documents stored before the ids became longs, do not deploy the jar's zip**: it is the
   `longs` schema, and nothing checks an out-of-band deploy. Every event stored earlier would read as
   not stored, with no error. Write the package in the form of the step you are at
   ([upgrading.md](upgrading.md)) with `PackageWriter`, a command in the `:engine` jar:

   ```bash
   java -cp "/libs/*" com.nosfabrica.vespa.eventstore.engine.app.PackageWriter \
     --id-form string --out /work/app
   ```

   `--id-form` is `string`, `both`, `ready` or `longs`, and has no default. `--out` is a new or empty
   directory, or a name ending in `.zip`. The access log is off unless `--access-log default`. It
   prints the form and each schema's SHA-256, and exits 0 only when the package is written.
2. **Replace `services.xml`** with your topology —
   [`services-multinode-example.xml`](services-multinode-example.xml) is an
   annotated starting point (keep/change split marked inline).
3. **Deploy out of band** — `vespa deploy` or POST the zip to the config
   server's `prepareandactivate`, same as the library does. Run `DeployGuard` on the finished
   package first and deploy only when it exits 0
   ([author-shards-production.md](author-shards-production.md), "The guard on production").
4. **Open with `autoDeploy = false`** and name every container endpoint:

   ```kotlin
   VespaEventStore.open(
       url = "http://container-0:8080",
       autoDeploy = false,
       endpoints = listOf("http://container-0:8080", "http://container-1:8080", "http://container-2:8080"),
   )
   ```

   The feed client spreads its HTTP/2 connections across all endpoints
   (better than funnelling writes through one load-balancer address —
   connections-per-endpoint applies per endpoint) and reads round-robin. A
   single load-balancer URL also works. A topology with separate feed and
   query container clusters names each list instead (`feedEndpoints`,
   `queryEndpoints`; next section).
5. **On every library upgrade**, re-extract the schemas from the new jar into
   your package and redeploy. Watch the deploy response: schema changes can
   carry *restart* or *re-index* actions (below).

## Feed and query containers

A container is a stateless JVM in front of the content nodes; which requests it
serves is decided by the handlers its cluster declares. The bundled package
declares one cluster with both `<search />` and `<document-api />`, so every
feed request and every query shares the same threads, heap and direct-buffer
pool — and when that pool runs out (below), the container dies for both.
Declaring two clusters splits them (`services-multinode-example.xml` shows the
whole package):

| | feed cluster (`<document-api />`) | query cluster (`<search />`) |
|---|---|---|
| store requests | puts, updates, removes, the batch handler, the get by id, every visit (`/document/v1`) | every query, count and admission probe (`/search/`), the `/metrics/v2/values` headroom read |
| work per request | parse the document, run indexing (docproc), route the operation to the content nodes that own its bucket, wait for their acks | parse the YQL, dispatch to the content nodes (one group, with groups), merge hits, fetch summaries, merge grouping |
| scales with | bytes fed | queries and summary bytes served |

The split does not line up with read/write: a get by id and every full-corpus
visit (the guard-owner rebuild, the trust reconcile walks, the orphan sweep) are
document-API reads, so they run on the feed side — which keeps those long walks
off the containers serving users. And the writer is a heavy reader: its dedup,
version and guard probes are `/search/` requests on the query side.

Open the store with both lists:

```kotlin
VespaEventStore.open(
    url = "http://query-0:8080",
    autoDeploy = false,
    feedEndpoints = listOf("http://feed-0:8080", "http://feed-1:8080"),
    queryEndpoints = listOf("http://query-0:8080", "http://query-1:8080"),
)
```

Both default to `endpoints`, and an empty list means `url`, so a single-cluster
deployment changes nothing. The reputation index only makes document-API
requests and takes the feed list. `url` itself is only the fallback and the
`/ApplicationStatus` check `autoDeploy` makes, which every container answers.
Nothing in the store's contract changes across the split: containers hold no
state, so an acked put through a feed container is visible to the next search
through a query container.

A container listed under the wrong role fails loudly rather than answering
wrong: a document get that reaches a container with no `<document-api />`
throws ("Document API is not configured in this cluster") instead of reading
as "not stored", and a query that reaches one with no `<search />` throws on
its 404. The likeliest way to get there is keeping `endpoints = every
container` after splitting the clusters.

Three things in the package must follow the roles: the `BatchFeedHandler`
belongs on the feed cluster (it dispatches through its own container's document
API); the content cluster names the feed cluster as its indexing cluster
(`<document-processing cluster="feed" />` under `<documents>`), so indexing
runs there and not on the query side; and both clusters keep the direct-memory `<jvm options>`.

## Schema migrations on a cluster that already holds data

The library's schema changes are validated on fresh deployments; an existing
corpus can need an extra step, which the deploy response spells out as
"restart actions" / "reindex actions":

- **`match: cased` + `dictionary: hash`** (the case-correctness fix): on a
  cluster that already holds events, this is a restart-class attribute
  change — deploy, then restart content nodes (rolling restart is fine). No
  re-feed is required: attribute values were always stored as fed; the
  restart rebuilds the dictionaries and switches matching to cased. Until
  the restart, tag matching stays case-insensitive (the pre-fix behavior).
- **`search_text_gram`** (the body's partial-word reach, 2026-08-15): a
  **reindex-class** change, and the one migration on this list that fails
  *silently* if you skip it. The column is derived by Vespa from `search_text`
  at index time, so a populated cluster keeps serving normally after the
  deploy — with the column empty for every existing document, no error and no
  400 anywhere. The whole back catalogue simply stays exact-token-only, which
  is the bug the column was added to fix. Verified on Vespa 8.

  The deploy response names it:

  ```
  "reindex": [{ "messages": ["Document type 'event': Non-document field
                'search_text_gram' added; this may be populated by reindexing"] }]
  ```

  Repair it either way:

  ```bash
  # (a) Vespa reindexing, on the CONFIG SERVER. Asynchronous — this returns
  #     immediately and the job goes `pending` until a maintainer dispatches
  #     it, so poll rather than treating the 200 as done.
  BASE=http://cfg:19071/application/v2/tenant/default/application/default/environment/prod/region/default/instance/default
  curl -X POST "$BASE/reindex?clusterId=content&documentType=event"
  curl "$BASE/reindexing"      # state: pending -> running -> successful

  # (b) A full re-feed. A plain put re-derives the column even with
  #     byte-identical content.
  ```

  **`reindexFullTextSearch()` does NOT repair this** — note the direction is
  the opposite of the near-tier columns. Those are *fed*, so only a re-feed
  can populate them; this one is *derived*, so the re-feed's drift check finds
  the search columns and near arrays unchanged, re-puts nothing, and reports
  success having done nothing.
- If a deploy is refused with a validation error naming an override id, add
  a scoped `validation-overrides.xml` to the package rather than forcing —
  and read what it protects first.

## Scaling the write path (constraints)

Adding content nodes scales the data, not the writer. The store's
replaceable/deletion/vanish enforcement needs writes for the SAME owner to
serialize through one store instance. One instance is correct at any cluster
size; when ingest outgrows it, shard the ingest by owner
(`hash(owner) % lanes`) across instances — every constraint is owner-scoped,
so lanes never need to coordinate. Full analysis:
[multi-node-consistency.md](multi-node-consistency.md).

Note the trust projection (`VespaReputationIndex`) writes through the feed
endpoints (`feedEndpoints`, else `endpoints`, else `url`); reputation updates
are low-volume, so the fan-out matters less there than for events.

## The match-phase depth is per content node

`event.sd`'s `recency` / `recency_gated` profiles carry `match-phase { attribute:
created_at, max-hits: 20000 }`. **That depth is per CONTENT NODE, not per
cluster** — the one schema number whose meaning changes as you add nodes.

The client mirrors it as `EventYql.MATCH_PHASE_MAX_HITS` and derives from it the
largest `limit` those profiles may serve (`MATCH_PHASE_BAND` = max-hits with a
10x safety factor, because Vespa treats max-hits as a target rather than a
guarantee). A REQ past the band is not capped — it is served by paging the band
(`VespaEventIndex.pagedRecency`), which costs a round trip per page and keeps
every page on a profile whose cut the client knows how to reconcile.

If you change `max-hits` in a deployed schema, set `VESPA_MATCH_PHASE_MAX_HITS`
to the same value. They are mirrors, not independent knobs: a client value ABOVE
the schema's claims a candidate depth the engine does not have, which is the one
direction that can silently drop the newest events a limit'd REQ asked for.

Why it matters in production and not on a laptop: a single-node container with a
few hundred thousand documents never triggers the cut at all (measured — 60k
documents, `coverage: 100%`, no `degraded` block, on both profiles), so this
whole path is invisible until the corpus is large enough for the engine to
start limiting. On a 211M-document staging cluster the same query shape came
back `match-phase: true` at ~60% coverage.

## The query container's direct memory

The stateless container is the process serving `:8080` — **every** query and
**every** feed operation — and Vespa runs it with
`-XX:+ExitOnOutOfMemoryError`. One thread failing to reserve an off-heap buffer
therefore takes the whole endpoint down, and the config sentinel restarts it
behind an exponential penalty (2 s → 126 s). The JVM exits 1, so an orchestrator
sees a healthy pod the entire time; the only place it is visible is
`vespa-log/config-sentinel` (`stopped/1 name="container" exitcode=1`) and, on the
client, a burst of connection failures.

Vespa derives that ceiling from the heap — **208 MiB with its default 1536m** —
and this workload saturates it. Measured on a 211M-event staging cluster
(2026-08-14): 8 deaths in 18 minutes, the pool at 93–98% full, seven of the eight
failing on requests of only 8–16 MiB. Steady-state exhaustion, not one large
allocation.

The mechanism is **caching, not demand**. jrt reads into *heap* buffers, so every
socket read borrows a temporary *direct* buffer from `sun.nio.ch.Util`, sized to
the destination's remaining capacity. That cache is per thread, holds up to
`IOV_MAX` (1024 on Linux) buffers, and with `jdk.nio.maxCachedBufferSize` unset
retains each at its **high-water size for the life of the thread**. jrt shrinks
its own heap buffer back to 64 KiB after every read; the direct buffer the JDK
borrowed to fill it is never shrunk. One 64 MiB packet pins 64 MiB per thread
that touched it, permanently — which is why the pool refills to ≥95% within
seconds of every restart, and why raising the ceiling *alone* only moves the
wall.

So the bundled package ships both flags, and both are load-bearing:

```xml
<jvm options="-XX:MaxDirectMemorySize=512m -Djdk.nio.maxCachedBufferSize=262144" />
```

- `jdk.nio.maxCachedBufferSize` caps what may be **retained**; anything larger is
  allocated and freed per read. 256 KiB is 4× jrt's own `maxInputBufferSize` and
  16× its `READ_SIZE`, so the steady-state path still hits the cache.
- `MaxDirectMemorySize` is headroom for the transient peak that remains. It is a
  ceiling, not a reservation, so it costs an idle deployment nothing.

Operating this: the direct-buffer pool is reported as `mem.direct.*` in
`/state/v1/metrics`, and `<jvm options>` are appended after Vespa's derived
flags, so anything you add there wins (that is how the fix works at all, and
`ContainerJvmIT` asserts it against a real Vespa). The **heap** is untouched by
the bundled package — 1536m is a laptop's number; size it for your hardware with
`<jvm allocated-memory="N%" />`, which also raises the derived ceiling this
override then replaces.

## Sizing intuition (from the benchmark corpus)

The 30k-event corpus measured ~1.1 KB of stored fields per event; with index
and attribute overhead budget a few KB per event all-in. Tens of millions of
events fit a 16 GB content node comfortably; hundreds of millions want a
handful of nodes; query *throughput* (rather than corpus size) scales with
grouped distribution — each group holds a full copy and answers queries
alone. Re-run `:benchmark` (`BENCH_VESPA_URL`, `BENCH_THROUGHPUT=1`,
`BENCH_MIXED=1`) against your actual topology — every number in the README
came from a 4-core single node and is a floor, not a promise.

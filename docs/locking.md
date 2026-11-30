# Locks and blocking in this store — what each one guards, and what could replace it

An audit of every mutex, monitor, atomic and thread-blocking call in `:engine`
and `:store` (2026-09-04), asked one question per site: is the exclusion
load-bearing, and if so what would a lock-free version have to prove? The
verdicts below are the record; the last section is the design for the two
locks that are worth removing, so that work starts from the argument and not
from scratch.

Terminology, because "blocking" means two different things here:

- A **coroutine `Mutex`/`Semaphore`** (`kotlinx.coroutines.sync`) SUSPENDS a
  waiter. No thread parks; the dispatcher runs other work. Every writer lock in
  the store is this kind.
- A **JVM monitor** (`synchronized`) or a **blocking I/O call** parks a thread.
  The store's monitors are all nanosecond-scale and uncontended; the blocking
  I/O is confined to boot and to two calls that run on `Dispatchers.IO`: the
  streamed visit walk and handing a write to the feed client.

## Inventory and verdicts

| site | primitive | guards | verdict |
|---|---|---|---|
| `NostrSemanticsStore.writes` | coroutine `Mutex` | query-then-write atomicity for event documents: dup probe (`existingIds`) → guard probes → put, supersession, kind-5/62 sweeps | **load-bearing, but coarser than the invariant needs** — every constraint is scoped to one OWNER (see below); a per-owner scheme or an engine-conditioned fast path is the real win |
| `NostrSemanticsStore.trustGate` | coroutine `Mutex` | a reputation document's derive+write against a live card's cell update; the dirt marker's rewrite against a write-ahead; since 2026-11, a card's or provider list's whole commit (dedup, supersession, guards), which takes no `writes` | **load-bearing** — the derive reads N cards and writes one document, which no engine condition can express; slicing (`GATE_SLICE`) is the fairness knob. Taken BEFORE `writes`, never while holding it — see "What the audit found" and "Cards commit under the gate alone" |
| `DirtLedger.pending` / `inherited` | was plain fields | the in-memory work ledger | **was wrong since the gate split; now lock-free** (`AtomicReference` with CAS union / take) — see "What the audit found" |
| `GuardOwners.loadLock` | coroutine `Mutex` | one corpus walk at a time (load and rebuild) | **fine** — it serialises a multi-minute scan, which is the point; a CAS "in progress" flag would only turn a waiter into a spinner |
| `GuardOwners.swapLock` | JVM monitor | a note landing either fully before or fully after a bloom swap | **fine, replaceable** — held for two set-adds, never across I/O, and notes arrive under `writes` anyway; the lock-free shape is below for the record |
| `InMemoryEventIndex.docs` | was `synchronized(LinkedHashMap)` | a reader scanning while a writer mutates | **now lock-free** (`ConcurrentHashMap`; every recall sorts by a total order, so iteration order was never relied on) — this is also the bulk mixed path's replay snapshot, not only a test double |
| `Concurrency.mapBounded` / `forEachBounded` | coroutine `Semaphore`, `Mutex` | fan-out width; a serialised accumulator | **fine** — both suspend; the accumulator mutex could be a single-consumer `Channel`, which is the same thing spelled longer |
| `IngestStats`, `BackgroundFailures`, `GuardBloom`, `SchemaFallbacks`, `ProviderMap.cached`, `VespaEventIndex.nextUrl` | atomics / `@Volatile` | counters, flags, a cache | **already lock-free** |
| `VespaHttp.send` | `suspendCancellableCoroutine` over OkHttp `enqueue` | every read | **non-blocking**; under a writer lock (`WriterLockHeld`) it asks a 5xx or a transport failure once, with no retry back-off, and re-asks a 429 (pushback) only on a 300 ms schedule (`LOCKED_PUSHBACK_DELAYS_MS`); a batch-feed POST sent under the lock names a `timeout` (`VespaBatchFeed.TIMEOUT`, 5 s) and bounds its own wait (`CALL_BOUND`, 11 s, plus a second per 10 MB of body), one sent outside it neither; the feed-client re-put of what a live batch path hands back gets `lockedFallbackTimeout` (5 s plus 2 ms per document in the chunk) — `WriterLockRetryHoldTest`, `VespaBatchFeedTest` |
| `VespaEventIndex` / `VespaReputationIndex` feed ops | `VespaFeed.enqueueAll` on `Dispatchers.IO`, then `CompletableFuture.await()` (kotlinx) | every write | **thread-blocking to enqueue, offloaded; the await suspends** — once the client's throttle window is full (64 in flight at its floor), handing it an operation spins `Thread.sleep(1)` in `HttpRequestStrategy.acquireSlot` on the enqueuing thread until one completes. It used to do that on the store's `Dispatchers.Default` thread, for as long as a 4,096-operation chunk took to drain; it now runs on `Dispatchers.IO`, with cancellation checked between operations (not by interrupt, which would strand the document's in-flight record in the client) — `FeedEnqueueTest` |
| `VespaVisits.streamOnce` | `call.execute()` + `readUtf8Line()` on `Dispatchers.IO` | the streamed JSON-Lines visit | **thread-blocking, deliberately** — a streamed body is a pull-based `BufferedSource`; it is offloaded, bounded by `VESPA_VISIT_CONCURRENCY`, and a guard child aborts the socket on cancellation. The async alternative (JDK `HttpClient` + `BodySubscribers.fromLineSubscriber` bridged to a `Channel`) is a rewrite of the walk for no measured gain |
| `SchemaDeployer` | JDK `HttpClient.send` + `Thread.sleep` | boot-time deploy and readiness poll | **thread-blocking at boot only**, inside the non-suspending `VespaEventStore.open()`; a `suspend` `open` (or an `openAsync`) using `sendAsync().await()` and `delay()` is a public-API change, not a fix |
| `VespaFeed.close` | `FeedClient.close(true)` | graceful shutdown | **blocking at shutdown only** |
| tests, benchmarks | `runBlocking` | entry points | expected |

Nothing in the serving path parks a thread of the dispatcher it was called on. The lock-wait a client can feel is
coroutine suspension on `writes` — which is why the rest of this note is about
that one lock.

## What the audit found (and fixed)

**The trust-gate split left the ledger unprotected.** `DirtLedger.pending` was
a plain field, safe because every entry point used to run under the ONE writer
lock. After the split a kind-1 insert runs `guarded()` under `writes` alone and
the background drain runs under `trustGate` alone; two read-modify-writes of a
plain field under different locks is a lost update. The path that mattered: a
kind-1 read `pending` before a drain cleared it and wrote it back after; the
next card for that subject then found it "already pending", computed an empty
write-ahead delta, persisted nothing — and a crash before the following drain
would have been permanent drift with no marker naming it. The ledger is now an
`AtomicReference<Dirt>` moved only by CAS union (an op adds its work) and CAS
take (a drain swaps the whole snapshot out), which is correct under any
interleaving and costs no lock. `DirtLedgerTest` pins both interleavings.

**The drain lost work re-queued for a subject it was already deriving.** This
one predates the split. A round subtracted its snapshot at the end
(`pending - snapshot`), so a card written for subject A AFTER A's slice had
been derived — but before the round finished — added an A that was already in
`pending`, and the subtraction removed it with the marker rewritten clean. A's
newer card was served with the old rank until a reconcile. The round now TAKES
its snapshot first, so anything added mid-round, in the snapshot or not, is
what the next round finds; the marker keeps covering the snapshot until the
round completes, and a failed round puts its snapshot back.

**The reindex was the fifth write entry point.** `reindexFullTextSearch` re-puts
pages through the projection, whose `putAll` applies card cells inline; it took
`writes` only. It now queues for the trust gate when a page carries trust
kinds, like every other write that touches reputation.

**The lock order leaked the drain's stall back onto plain writers.** The split
took `writes` first and then waited for `trustGate` while still holding it.
For the length of a drain slice, every kind-1 in the process queued behind
whichever card was waiting, so the split bought a plain writer nothing
whenever a card happened to be queued — which on a relay receiving a trickle
of cards is most of the time. The order is now `trustGate` then `writes`,
through one helper (`gated`) so it is a property of the file: a card waits for
the drain holding nothing, then takes `writes` for one short hold. The drain
and the reconciler never take `writes`, so the pair stays deadlock-free. The
reindex reads its page with no lock held (#160): a kind-scoped walk over a
sparse selection can scan for seconds before a page fills, and holding
`writes` across that scan stalled every other write in the process. It then
takes `writes` for the page's plain docs, and both locks in order for its
trust docs, and in each case re-puts only docs still stored
(`EventIndex.putAllIfStored`). On Vespa that is a test-and-set put per doc,
`event.id == "<id>"` and never created, so a doc superseded or deleted since
the read fails its condition and is not written. The engine evaluates the
condition, so it holds against a writer in another process too, which no lock
here orders.

**A pure-record batch is split by trust.** The cards and provider lists in a
batch commit under the gate; everything else commits under `writes` alone,
first. The halves cannot interact — a trust kind's supersession address
`(kind, pubkey, d)` is shared by no other kind, dedup is per id, the guard
probes are per owner and read-only — so outcomes are unchanged and merged back
by position. What it buys: the mirror's 999 notes no longer wait out the drain
slice their one card has to, and the gate is held for one small commit
instead of the whole write stage, so the drain gets it back sooner. A mixed
batch (any kind 5/62) stays whole, because `BulkMixedInsert` replays it in
order and a kind 5 by id may be pointing at a card. The status line shows the
effect: `lock.ingest.trust.wait` is booked only by the trust half, and
`lock.ingest.wait` no longer tracks `lock.gate.hold`.

**The expiry sweep held both locks for the whole backlog.** `deleteExpiredEvents`
took the gate and `writes` once and ran every `sweepPage` round inside, each
round re-matching and re-sorting everything left as full documents, so a
backlog of N expired events stalled every publish for N / 10,000 rounds back
to back, at O(N² / page) matching. It now WALKS the due set once
(`Deletions.sweepWalk` over `EventIndex.visitIds`: the `created_at`-sliced
cursor of #209, the attribute-only `idtime` summary, `sorting.degrading=false`)
and removes it by id, 1,000 ids per lock hold (`VESPA_EXPIRY_SWEEP_PAGE`), so a
publish queued behind the sweep gets `writes` between two batches. The trust
projection reads full documents back only for its own kinds, the one place a
removal needs them.

Two passes over one cutoff. Cards and provider lists first, under both locks
per batch, because their removal is a trust reaction. Then everything else
under `writes` ALONE: the removal of any other kind is no trust reaction
(`TrustProjection.removeAll` passes other kinds straight through), so it needs
what a plain insert needs. Each plain batch looks its ids up for the trust
kinds inside its hold and spares any it finds (a card that landed after the
first pass walked past it, left for the next sweep); that lookup holds for the
rest of the hold, because an event is immutable per id and no trust-kind
document can be stored without `writes`. Neither pass takes the gate after
`writes`, so the lock order holds, and the plain bulk of a backlog neither
waits for a drain nor stalls one. The trust pass pays one crash-ledger bracket
(marker written ahead, then cleared) per 1,000-card batch, where the single-hold
sweep paid one per 10,000: about 0.2% more reputation writes than the cells it
removes. One bracket per pass is not available: it would span the lock releases,
and a commit's buffered cell removal landing after a newer card for the same
address had put its cell could remove that cell (read from
`TrustProjection.reacting`, which keeps a commit's removals buffered for a
winner; not reproduced).

Safe for expiry specifically. The walk reads outside a hold and removes inside
one — the reindex's shape since #160 — which is sound because an id the walk
saw still names the same expired event, and one removed meanwhile is a no-op
remove. What a write between batches can observe is some already-expired
events still stored, which reads hide and NIP-40 lets a relay drop at any
time, so no admission rested on it. The cutoff is read once, off the store's
clock — the clock every admission path now reads too (it read quartz's wall
clock, so the argument rested on two clocks agreeing) — and every admission
path rejects an event already expired when offered, so the match set can only
grow by writes whose expiry check passed before the cutoff (finitely many),
and each walk is one descent of `created_at`: the sweep terminates and does not
chase events that expire while it runs. It checks for cancellation before each
batch, and fails loudly if its first batch's removes did not land. An admin
`delete(filters)` and a vanish keep `Deletions.sweep` under one hold: a
filter's match set is not fixed, so a write between pages could add an event a
later page deletes, and they need the read and the write in one hold.
`ExpirySweepTest` pins it: the same set as a one-page sweep, one walk and no
full-document read outside the trust kinds, a publish and a card between
batches, a trust drain between batches, plain kinds swept while the gate is
held elsewhere, termination under arrivals, cancellation, a failed batch
releasing both locks, dropped removes failing the sweep, and `delete(filters)`
keeping one hold.

## Why `writes` cannot simply go away

`docs/multi-node-consistency.md` already states the invariant: query-then-write
is atomic against other writers in this process, and an acked put is visible
to search. Three admission decisions rest on it, and they differ in what the
engine could take over:

| decision | cross-document? | engine can enforce it? |
|---|---|---|
| dedup (`get(id)` then put) | no | already safe lock-free — a raced duplicate is an idempotent re-put of identical bytes (the bulk planner runs it outside the lock today); a raced REPLACEABLE is caught again by the locked version read, which finds the event itself stored and answers `duplicate:` rather than removing and re-putting it |
| replaceable/addressable supersession | no (one address) | **yes** — `putIfNewer` under address-keying is a server-side test-and-set (`docs/server-side-constraints.md`); the read-then-supersede default is not |
| NIP-09 tombstone / NIP-62 vanish guard | **yes** — the kind-5 is one document, the event it must block another | **no** — Vespa conditions see only the document they address |

So a fully lock-free insert exists exactly for events whose owner has no stored
tombstone or vanish AND whose supersession the engine conditions — and
`GuardOwners` already answers the first half per owner, while `supersedesViaPut`
answers the second. What remains locked is the guard, which is per owner.

## The two designs worth doing

### 1. Owner-scoped exclusion instead of a process-wide one

Every constraint the store enforces is scoped to one OWNER (`EventDoc.owner`:
the gift-wrap recipient for kind 1059, else the author): a replaceable address
is `(kind, pubkey[, d])`, NIP-09 erases same-owner targets only, NIP-62 sweeps
one owner's history. Different owners' writes commute — the multi-lane argument
in `docs/multi-node-consistency.md`, applied inside one process.

Shape: `N` striped coroutine mutexes keyed by `hash(owner)`, plus one
reader-writer arrangement for the paths that span owners:

- per-event `insert` takes SHARED on the store plus its owner's stripe;
- `batchInsert` (both bulk shapes), `transaction`, `delete(filters)`,
  `deleteExpiredEvents` (per page, as it takes `writes` today) and the reindex
  take EXCLUSIVE — they touch arbitrary owners and the bulk commits are
  designed around one atomic diff;
- kotlinx has no RW mutex; `Semaphore(N)` with 1 permit for shared and `N` for
  exclusive is the standard construction and suspends like `Mutex` does.

What it buys: the per-event path is measured at ~143 inserts/s with p50
6.6 ms (`benchmark/README.md` §2bb) — the lock is held across the dup probe
(then a whole-document GET; now a GET of the id field, metered as `exists`, §2bc),
the guard probes and the put, so one process serialises client EVENTs at
roughly `1 / p50` regardless of engine capacity. Striping lets independent
owners overlap and the ceiling becomes the engine's. What it costs: a batch
now waits for in-flight singles (bounded by one insert's latency), and the
`GuardOwners` note hooks, which today land under `writes`, must stay ordered
before the kind-5's put within the same stripe (they do — same coroutine; before,
not after, because a put can land and still fail).

Not done here because it changes the store's concurrency contract and needs
the ingest benchmarks re-run under the relay's real mix; it is a PR of its
own, and the `lock.ingest.wait` stage in the status line is what will say
whether it was needed.

### 2. A lock-free fast path for unguarded owners

With striping in place, the remaining lock on the hot path is the stripe, and
even that is unnecessary for the common event: no stored tombstone or vanish
for the owner (the bloom says so) and engine-side supersession (or a
non-replaceable kind). The one hazard is the kind-5 that arrives WHILE such an
insert is in flight: the fast insert checked the bloom, the kind-5's sweep
query runs before the put lands, the covered event survives. The RCU-shaped
answer: the kind-5 path notes its owner in the bloom FIRST (over-flagging only
costs a probe), then waits for the owner's in-flight fast inserts to drain (a
per-stripe counter), then sweeps under the stripe. Fast inserts touch one
counter and no lock; the rare kind-5 pays a wait bounded by one insert. This
is an extension of design 1, not an alternative to it, and it only pays off
once design 1 has shown the stripe itself to be contended.

### The trust gate stays a lock, and holds much less

With cells keyed by the signing service (`docs/service-keyed-trust.md`) a
card's write is one atomic tensor update, and nothing reads other cards to
make it: the derive is a repair path (a crash marker, a verify), no longer a
write path. What the gate still orders is the service walk — a newly named
service's stored cards fetched by id and applied as cells, one page of 1000
per hold — against a live card for the same address, and the marker rewrite
against a write-ahead. The 500-subject derive slice measured at 19 s on
staging is gone from every write; `lock.ingest.trust.wait` should now read a
page's worth. Striping by subject remains the follow-up if it ever does not.

### Cards commit under the gate alone (2026-11)

The gate-first order above still had a card take `writes` for its commit, and
on production that commit was the burst: a provider re-signing its cards (one
GrapeRank assistant, 150,000 every five minutes) held `writes` for every
batch's marker write-ahead, conditional card puts, cell updates and marker
clear, and every plain writer queued behind it. A card or a provider list now
commits under the gate ALONE (`NostrSemanticsStore.lockedForTrustRecords`).

`writes` bought such a commit nothing, because everything its admission
decides is decided against another holder of the gate. Dedup is per id, and
an id fixes the kind. Supersession is per `(kind, pubkey, d)` address, which no
other kind shares. The NIP-09/62 guards are written only by kinds 5 and 62,
which take the gate and then `writes`. The drain, the reconciler, the provider
refresher and the sweeps' trust passes hold the gate.

Two holders of `writes` alone touch documents of any kind, and both stay clear
of the trust kinds. The reindex's plain pass re-puts no card. The expiry
sweep's plain pass spares cards by one lookup in its hold. That lookup used to
be sound because no card could be stored without `writes`. Now it is sound
because an id fixes the kind (an id found plain stays plain), and an id not
found cannot come back: every swept id is expired at the cutoff, and admission
refuses an event already expired when offered.

One coupling had to go with it. A plain batch's `putAll` went through the
projection's commit, which reacts to nothing for plain kinds but is ledger
work, and with no background drainer it drains inline. That drain was ordered
against card commits only by `writes`. A batch with no trust kind now passes
straight through the projection (`TrustProjection.putAll`,
`putAllIfStored`, `put`), as `putIfNewer`, `removeAll` and `removeDocs`
already did, so a plain writer never touches the ledger.

`CardCommitLockTest` parks a card inside its cell write. A plain insert and a
plain batch go through while it is parked. A second card and a kind 5 wait.

### `GuardOwners.swapLock`, for the record

A lock-free swap is possible — publish `State(blooms, noting)` as one
`AtomicReference`; a note adds to the state it read and retries if the state
changed; a rebuild folds the buffer into the fresh blooms, publishes, then
folds the buffer AGAIN (catching notes that landed between the first fold and
the publish, which the retry alone cannot) — and it removes a monitor that is
held for two set-adds by a caller that already holds `writes`. Not worth its
subtlety until something measures it.

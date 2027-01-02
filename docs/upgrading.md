# Upgrading — what an operator sees change

Changes a deployment notices without reading the code: a metric that moved, a cost
that shifted from one counter to another. Newest first. Each entry says what changed,
since when, and what to compare against what.

## A batch carrying a deletion no longer holds both locks while it re-reads its authors' deletions (2027-01)

A batch with a kind 5 or 62 in it is replayed in memory under both writer locks, and each of its events read every tag
of every stored deletion the batch had loaded for that author. On a live relay both locks were held for up to 5.4 s with
no engine call going out. The replay now finds deletions by what they name and versions by their `d`. Nothing about which
events are admitted changes. Expect `lock.ingest.hold` and `lock.ingest.trust.hold` to fall on a relay whose batches carry deletions.

| 1,000 notes of one author and one deletion, in memory | before | now |
|---|---|---|
| 350 stored deletions naming 50 events each | 1.3 s | 0.19 s |
| 350 stored deletions naming 500 each | 14.5 s | 0.24 s |

## A delete, or a version at its address, is confirmed only once no content node was missing (2026-12)

With one copy of each document, Vespa answers 200 to a delete whose document is on a node that has just gone, and
the event is back when the node is: of 6,303 sent in the 6 s after a node stopped, 2,306 came back (8.763.13). In a
store keyed by address, an OLDER version offered then finds nothing at its address, is stored, and stays in place of the
newer one when the node returns: 599 of 1,998 offered. Now, in a store opened **with a gate** (`StoreGateSettings`):

- **Every removal** is followed by the gate's own small query, and refused if a node was missing
  (`isStoreRefusingWrites()`). A refused kind 5, vanish or `delete` is sent again whole: the request is stored only
  after what it erases. A replaced version left behind is swept when its address is next written.
- **A version at its address** first replaces only. Where Vespa says a newer one is there, that is the answer. Otherwise it
  is created only if a lookup finds nothing there and no node was missing after it, or refused the same way.
- **While a store is moved to address keys**, a version is written only once no node was missing after the read that chose
  it: one small query more for each write, until the move is done.

| p50, one machine, 8.763.13 | without a gate | with one |
|---|---|---|
| a lone delete | 3.4 to 4.3 ms | 5.9 to 6.2 ms |
| a replacement, keyed by event id | 12 to 13 ms | 15.6 to 16 ms |
| a replacement, keyed by address | 4.3 ms | 4.3 to 4.4 ms |
| the first version at an address | 4.3 to 4.4 ms | 10 to 11 ms |
| an older version, refused | 2.2 to 2.3 ms | 2.2 to 2.3 ms |
| 10,000 replacements in bulk, by address | 1.0 s | 1.1 to 1.2 s |
| 10,000 first versions in bulk | 0.9 to 1.0 s | 1.7 to 1.9 s |
| 10,000 older versions in bulk, refused | 0.7 to 0.8 s | 0.8 to 0.9 s |

**Without a gate nothing changes**: such a delete is still confirmed, and lost, and so is such a newer version. With one,
a node that goes in the milliseconds between the check and the put can still let an older version in.

## Searches for notes with threads and comments come back newer (2026-12)

A search over kinds 1, 11 and 1111 together (or 1 with either) now favours recent posts as strongly
as a search over kind 1 alone has since October: on 20 real searches the median top-10 age went from
918 days to 54. Nothing to do: the store sends the weight with the query. `sort:recent`, trust sorts and
searches that include any other kind are unchanged.

## `VESPA_TRUST_LANES` commits trust scores side by side: PROTOTYPE, off by default (2027-01)

Nothing to do. With `VESPA_TRUST_LANES=4`, commits of kind 30382 cards about different people no longer wait
for each other ([locking.md](locking.md), "Trust lanes").

- **Before running an OLDER version** after one with lanes, set it back to 1 and start this version once, until
  `trust.queued.subjects` and `trust.queued.services` read 0. An older version does not read the lanes' crash
  markers, so what a crash left in them would stay unranked until a reconcile with repair.
- Card commits move from the `lock.ingest.trust` stages to `lock.ingest.lane`, whose hold can pass 100%.

## `VESPA_TRUST_BEHIND` writes reputation after the commit: PROTOTYPE, off by default (2027-01)

Nothing to do. With `VESPA_TRUST_BEHIND=true`, a score is accepted once its event and a crash marker are
stored, and ranking follows a moment later ([locking.md](locking.md), "Reputation behind the commit").

- `OK` no longer means "ranked". A caller that needs that calls `awaitTrustProjection`.
- **Before running an OLDER version** after it, turn it off and start this version once, until
  `trust.queued.subjects` and `trust.queued.services` read 0, as for the lanes: an older version does not
  read these crash markers either.
- The cells and marker clears book as `proj.behind.write` and `proj.behind.marker`, outside every lock. The
  gauge `trust.behind.commits` is how far ranking is behind; `proj.behind.wait` is commits waiting on it.

## A new store is address-keyed, and an existing one can be moved (2026-12)

A replaceable or addressable event is stored under its NIP-01 address instead of its event id, so a new
version overwrites the old one in place: Vespa decides which is newer, nothing is read or removed first,
and no removed id is left for it to remember for 14 days. A store that is **empty** when a process first
uses it works this way from now on. One that holds events is left exactly as it was until you move it:

    store.migrateToAddressKeys { moved -> println(moved) }

1. **Upgrade or stop every process that opens this Vespa, first**: relay, sync, readers. A process on an
   older version does not see the move, and would look for events, and write them, where they no longer are.
2. Call it once, from any process that writes. The others go on serving and writing. It waits three
   minutes for them to notice, then walks the corpus at least twice; about 1,700 events a second
   moved where one 4-core machine held Vespa and the client, 16 hours for 100 million. A larger cluster has not been measured. `documents.keying.stage` goes 0, 1, 2, 3.
3. If it fails or its process dies, call it again: it goes on from what is left, and until then the store
   works, reading a stored version before it writes, as before. Two at once are refused. **Do call it again**: an
   event deleted just as a mover that died was copying it is served until the next run takes the copy back.

- **There is no way back.** Once moved, or for a store that began this way, do not open it with an older version.
- **Measured on one node** (8.763.13, 300 events one at a time): replacing an addressable event 12.6 to 6.9 ms.
  Bulk re-signed cards were already measured below. **A replaceable looked up by its event id is slower**, 1.1
  to 2.5 ms, a GET and then a search; a regular event's lookup is unchanged.
- **Each event moved leaves one removed id behind**, ~38 bytes of memory and ~48 of disk per copy for 14 days
  (measured on 300,000): about 4 GB of memory across the cluster for 100 million moved. Have it free first.
- **While it runs**, a count can include an event twice for about two seconds as it moves, or until the move is run again if it died there. Pages do not.
- Run a full-text reindex before or after it, not during: a document rewritten as it is copied can keep its old search columns.
- `VESPA_ADDRESS_KEYED=0` keeps an empty store on event ids. `=1` is only for a store that always ran with it;
  `migrateToAddressKeys` settles one that did not.

## Event ids are four longs in memory, about 9 GiB less at 200M documents: REDEPLOY, in steps (2026-12)

The id was a 64-character string attribute at about 104 bytes a document. It is now four 64-bit
numbers at about 59 (`docs/attribute-memory.md` §4.2). Queries, results and the port are unchanged.

**Nothing moves until you say so.** A Vespa holding documents keeps its string ids across the
upgrade: a deploy that is not told a form keeps the serving one. The new client works on either,
asking a string schema by words again once a minute (`query.idwords.refused`, each a 400). An empty Vespa
gets the longs at its first deploy.

To move a Vespa that holds documents:

1. **Upgrade every process that reads or writes this Vespa.** An older one keeps asking for string
   ids, and from step 5 on Vespa answers those with no hits and NO error: it would take every event
   for new. This step cannot be skipped or checked for you.
2. **Check memory.** Both forms are held until step 6: about 59 bytes a document more on the content
   nodes, 11 GiB at 200M documents on one node.
3. **Deploy with `VESPA_ID_FORM=both`** (or `EngineTuning.idForm`), and leave it set on the process
   that opens the store read-write.
4. **Wait for the backfill.** Vespa derives a field when a document is written, so the stored ones
   need their id written again. That store does it in the background, about 9,000 documents a
   second on the test machine, waiting while the write gate holds writes; a restart walks again but
   writes only what is missing. The
   gauges are `idwords.missing` and `idwords.written`, and the status line says when it is done.
   `VespaEventStore.backfillIdWords()` runs it by hand.
5. **When `idwords.missing` is 0, deploy with `VESPA_ID_FORM=longs`**, on every process. The deploy is
   refused while any document lacks its words. It is two deploys with a 90 s wait between, taken by
   itself: the first (`ready`) turns every running client to the longs, the second drops the string.
   Without the wait a client could ask by string in the moment Vespa changes over, and be told that
   what is stored is not. A pipeline that deploys its own zip does the same with
   `VESPA_ID_FORM=ready`, then `longs` 90 s after it serves.
   The zip in the jar is the `longs` schema alone: see below for writing the others.
   Not while Vespa compacts its lid space (`docs/lid-space.md`) or a content node is coming back: the
   count could miss a document. It is taken twice, 30 s apart, which a longer recovery outlasts.
6. **Restart the content nodes' `searchnode`, one at a time.** Vespa frees the old string only then.
   As at any restart, a Vespa with ONE content node answers searches "none, 100% covered" until it has
   loaded, 10 to 20 s on 800 documents and longer on more, with either form of id. Open every process
   with a gate (`StoreGateSettings`) first, or stop them for it: without one they believe that answer.

**A deployment that deploys its own package** (`AUTO_DEPLOY=false`) writes each step's with
`PackageWriter --id-form string|both|ready|longs` and checks it with `DeployGuard`, both commands in
the engine jar (`docs/scaling.md`, "Workflow"). Until step 3 it deploys `string`, never the jar's zip.
`VESPA_ID_FORM=both` is still needed on the read-write store in step 3: it is what starts the
backfill, whoever deployed the schema.

There is no way back from the longs over documents: every other form is refused. Before step 5, deploying
`string` undoes everything.

A caller's own YQL needs changing if it names `id`: `id in (…)`, `id contains …`, `group(id)` and
`rawScore(id)` match or read nothing on the longs schema. Queries built by the store are rewritten
for you (`IdWords`).

## A bucket move loses no search by parts of a word (2026-12)

Only for a deployment that has moved author buckets between clusters (`BucketMove`). The move's copy left out the
fields Vespa derives, so moved events were not found by a part of a word, with no error. `BucketMove.copy()` now
writes them. **A move already made needs it once:** `BucketMove(url, from, to).derive()`, with the maps it was made with.

## Reads and writes are sized by bytes, not by rows (2026-12)

Nothing to deploy. Vespa has no setting that bounds an answer's bytes, and its query container exits when its heap
is full, so ordinary requests could kill it. Three did, on a real Vespa, and each is now cut by the client
(`LargeAnswersIT`):

- **Reads of large documents.** Eight readers of a page of 300 follow lists (33 MB each) killed a 512 MB container.
  An answer is now sized to 16 MB, and one client's document reads to 128 MB together. A larger page is read as ids
  and then in parts: the same page, for one round trip more. How large the documents of a kind are is learned from
  the answers, so a process's first read of a set of kinds asks for 25 and goes on from there.
- **The relays named by relay lists** (`distinctTagValues`). Every tag of every list was grouped to keep the `r`
  ones: 40 lists of 20,000 tags killed a 512 MB container. Vespa now groups the asked-for letter alone, and past
  200,000 values the store walks the tags instead, slower and a page at a time.
- **Batches of large notes.** Ten notes of 9 MB in one batch killed a container with the shipped 1,536 MB. A batch is
  now cut at 4 MB as well as at `VESPA_FEED_BATCH`, with 16 MB in flight for each client. One 9 MB note still needs
  more than a 512 MB container has.

Also read without what was thrown away: a NIP-77 snapshot or an overlapping COUNT of a word search reads ids, never
documents; a deletion reads only the targets its author owns; readers waiting for the provider lists after a 10040
write share one read of them; and the topical-intent cache keeps a digest of a search, not its text.

- **A read across several content nodes could come back short, and no longer does.** Vespa asks each node only for
  the hits it expects there if documents are spread evenly, and cuts the rest with full coverage and no error: 75 of
  100 ids that all sat on one of two nodes. Every search now asks each node for the whole page
  (`dispatch.topKProbability`). This was so before this release too, likeliest on small or unevenly spread stores.
- **More, smaller queries** on the pulse where documents are large; `search.split` counts the reads that were split.
- **What this does not bound**: a single huge event, read, stored or hidden among small ones. The relay's
  `MAX_CONTENT_LENGTH` and `MAX_EVENT_TAGS` do. The bytes in flight are counted per client, not across processes.

## No trust read loads an event's body: REDEPLOY first (2026-12)

The pass over the stored provider lists (kind 10040), which every process repeats on its refresh
tick and after every 10040 write, read them whole. A relay admits bodies of megabytes, so anyone
publishing a few hundred large lists could have put the query container in the crash loop of #257:
150 lists of 3 MB killed a 512 MB container, and one batch replacing them failed on it, since their
old versions were read whole (`LargeBodyTrustReadsIT`). The pass, the walk that projects a newly named service,
and every read of a card or list about to be replaced or removed now use the `eventheader` summary,
tags without `content` or `sig`. A kind 5's cards are read in one query for 500 ids, not one get each.

The stored deletions and vanishes (kinds 5 and 62) a write is checked against are read that way too.
One vanish an author is read by every later write of theirs: one read of 20 with 3 MB bodies allocated
~550 MB in the query container (garbage included, so more than it holds at once), and ~1 MB without
them; 150 broke a 512 MB container. Ordinary ones have next to no body, so an ordinary batch saves little.

- **Redeploy** if the last deploy predates `eventheader`. Until then these reads load the bodies.
  A process that found the summary missing now tries it again after five minutes; it used to read
  whole documents until it restarted, a mirror started before the relay's deploy for one.
- **Staging's heap was filled by a few huge cards, most likely by their bodies** (#257). An ordinary
  card is ~520 bytes, and one node's share of 36,870 is a block of under 3 MB on 7 nodes (Vespa
  8.763.13); the dump's was 70 MB, and names `content`, which an empty body never does. Which cards
  those were is not known: ~52,600 read from the live relay on 2026-12-29 were all under 1.8 KB.
- **What this does not bound**: large TAGS, and reads that serve events (the entry above).

## Address-keyed supersession is batched (2026-12)

Only on an address-keyed store: a bulk insert's replaceables and addressables go
to Vespa 100 per request, where each was a request. Cards re-signed by one service: 2,669 to 5,731 a second
(`benchmark/README.md`, "One assistant run"). `VESPA_PUT_FANOUT` now bounds only what the batches hand back.

- **Do not turn `VESPA_ADDRESS_KEYED` on over a store that already holds events**: a stored version keeps its old
  document id, so the next version lands beside it and both are served. Move the store instead (above).

## Lid-space compaction can be run with the store up (2026-12)

`VespaEventStore.holdForCompaction()` and `releaseAfterCompaction(configUrl)` hold every strict read, walk,
insert and remove, in every process whose store has a gate, while an operator lets Vespa compact (#260);
client reads are served marked partial. **[lid-space.md](lid-space.md)** has the steps. Read it first: a
restart gave back two thirds of the memory with no compaction.

- **A gate asks one more small query per probe**, for the marker document. With no compaction it finds none.
- `EngineGate.Reason` has a new value, `COMPACTING`: a `when` over it needs a branch.
- **A process on an older version does not see the marker**: upgrade or stop it before compacting.

## The trust derive reads its cards in pages: REDEPLOY to get all of it (2026-12)

The derive behind the trust drain, `rebuildTrust` and `verifyTrust` read every card about 50 subjects
as one answer, four at a time. On staging two of those matched 36,870 and 35,247 cards, filled the
query container's 3 GB heap and killed it, and the drain asked again after every restart (#257). A
derive request now returns at most 2,000 documents, so `VESPA_QUERY_FANOUT` (4) pages are in flight
whatever a subject's density. A chunk of up to 2,000 cards is still one query; a denser one walks
its ids, then reads its documents by id, and ticks `search.headers.paged`.

- **Redeploy** adds the `eventheader` document summary (no re-feed), which leaves `content` and `sig`
  out of these reads. On a schema without it the first read is refused once (a 400) and full
  documents are read instead, in the same pages: that bounds ordinary cards, not a few with bodies
  of megabytes, so do deploy it.
- **The cost ledger** books these reads as `Visit`, where they were `Search`.
- A card set that changes while its pages are read is folded again, three times at most, then refused
  as before. Only `verifyTrust`'s lock-free screen can meet it: the drain holds the trust gate.
- **A dense chunk costs more time than it did**, for the walk of its ids: 36,999 ordinary cards took
  ~0.95 s against ~0.8 s as one answer (one content node, warm). Its pages are read side by side,
  under one bound for all chunks together.

Reproduced on two content nodes with a 512 MB container heap and 40,000 cards of ~8 KB: the old read
died with `OutOfMemoryError: Java heap space`, the paged one rebuilt every cell in 11 s
(`DenseSubjectDeriveIT`). Ordinary cards (~520 bytes) are not what filled staging's heap: 36,870 of
them, read whole, added about 57 MB to the container's live heap.

## A request the engine loses no longer waits forever (2026-12)

An overloaded Vespa loses some requests outright: no answer ever, on a connection that otherwise
works. A read with no `EngineDeadline` waited on one until a restart, and under a writer lock every
other writer waited with it. Now such a request ends as an `IOException` ("vespa gave no answer in
..."):

- **A read** after 10 minutes, asked once more first, so a caller hears within 20. The slowest single
  query recorded for this store took about 33 s; one that needs more than 10 minutes now fails.
- **Under a writer lock** after 2 minutes, asked once, and the lock is released.
- **A batch of writes sent outside a lock** after 10 minutes, and it is not sent again: it may have been
  applied. Batches under a lock were bounded already.

- **Writes through the feed client** (removes, and what the batch path hands back) stop at the first
  one an engine leaves unanswered instead of sending the rest a window at a time: 500 removes on a
  paused Vespa held their caller 210 s before and 60 s now.

A read under an `EngineDeadline` is as it was: its deadline plus 10 s. Relays answering clients
should still set one.

## Vespa no longer compacts its lid space, which made reads miss documents: REDEPLOY (2026-12)

After removes free more than 1% of a content node's document slots, Vespa moves live documents
down into them, and a query that runs meanwhile misses the ones being moved. The answer says
coverage 100, `full: true`, no errors, so the store cannot tell. Measured on one healthy node
(8.763.13; 6,000 documents removed below 1,500 that never changed), 5 runs of 5: for about half a
second reads came back up to 85 documents short, and writes decided through the hole stayed wrong
for good: older versions of an addressable stored beside the current one, and deleted events
accepted again.

`services.xml` now sets proton's `lidspacecompaction.allowedlidbloatfactor` to 1.0 (Vespa's
default is 0.01), which compacts only a store with no documents left. The same runs then gave no
wrong read and no wrong write.

- **An existing deployment has to redeploy the package** (`SchemaDeploy.IF_CHANGED`, or
  `vespa-deploy`): `open()` leaves a Vespa that already serves alone. The change is live, with no
  restart. A `services.xml` of your own needs the same lines (`docs/services-multinode-example.xml`).
- **What it costs:** slots freed by removes are reused by the next puts but never handed back, so
  attribute memory stays at the peak document count after a mass delete until the store grows into
  it again. Nothing changes for a store that only grows.
  To hand the slots back after a very large erase, see [lid-space.md](lid-space.md). Until a flush
  nothing is freed, and memory is HIGHER than before the compaction, so do not start one on a node
  close to its memory limit.
- **It is rarely worth it.** Measured on one node, 659,443 documents cut to 490,527 and already
  flushed: 387 MB allocated before, 640 MB once compacted, 375 MB after the flush, about 70 bytes a
  freed slot (the process itself went from 1.94 to 1.63 GB). After a big erase try the flush alone.
- What earlier runs stored wrongly is not repaired by this.

## A node that dies or hangs no longer makes reads silently short (2026-12)

Only a cluster of two or more content nodes is concerned. Between Vespa's container dropping a dead
or hung node and its cluster controller marking it down, a search answered coverage 100, `full: true`,
no degraded block, over the nodes that were left. Measured on two nodes at redundancy 2 (8.763.13):
about 2,960 of 6,000 documents for 5 to 10 s after a `docker kill`, and for all 20 s a node was
paused. Strict reads, counts and the write guards took it for the truth, and a client's page carried
no `partial:` notice.

An answer over fewer `coverage.nodes` than the last whole one is now refused to strict reads and
served marked partial to client reads, booked `settling`, and an opened gate holds writes on it as
`NODES_MISSING`. It ends 10 s after the hole Vespa reported ended. When it never reported one, it ends when the
nodes that are left search as many documents as before, or after `VESPA_RECOVERY_SETTLE_SECS`. So
**making a cluster smaller on purpose, with documents lost, refuses strict reads for up to that long.**
A node joining, or returning after the others had taken over, now opens the window too.

The multi-node example package now carries the `<admin>` Vespa requires; without it, it did not deploy.

## A read whose caller leaves can be left to finish (2026-12)

`AbandonedReads`, opt-in, a coroutine context element. A cancelled read resets its HTTP/2 stream, and Vespa neither
stops the search nor gets past the reset cheaply: it takes a connection's frames in order, so a few hundred resets a
second held every other request on the store's one connection for 3 to 25 s while a second client on its own
connection was answered in 0.2 s. Under the element the caller still returns at once, the request is left to be
answered and dropped (reset only after 10 s), and `whenSettled` says when. A caller that uses it must bound its reads
itself and hold the place until then, or abandoned reads pile up at Vespa. Unset, nothing changes.

## A store can hold its work off a cluster that is reloading (2026-12)

`VespaEventStore.open(gate = StoreGateSettings(...))`, off by default. A content node that dies of an
OOM replays its transaction log for many minutes, and until now everything kept asking: every REQ,
every insert's probes, every background walk. An opened gate asks one id lookup that matches
nothing (every 5 s, every 2 s while held) and holds work by the coverage of its answer:

- **Strict reads, walks and writes** until the whole corpus is searchable, and through the
  `VESPA_RECOVERY_SETTLE_SECS` window after a node rejoins (so a hold ends about two minutes after
  the node is back). A process that starts on a healthy cluster is held only until its first answer.
- **Every read** under `readFloor` percent of the corpus (50).
- **Inserts** while a node's memory is at `memoryHold` (0.90, below Vespa's own feed block) until
  every node is under `memoryResume` (0.88), and while the engine reports its feed blocked. Deletes
  go through, since they free space. A node that went over the line and then died still has to come
  back under `memoryResume`. The background trust writes (drain, reconcile, re-keying) wait too.

`store.gate.value.memoryUnread` is true while no memory reading has arrived for a minute: writes then
go on with nothing watching the memory. With several query endpoints the probe goes to the next one
when one does not answer, so a dead query container holds nothing.

A held write throws what a blocked feed throws (`isStoreRefusingWrites()`); a held read throws a
`PartialAnswer` that `isStoreNotReady()` names, and sends nothing. Drains, reconciles, sweeps and
document walks wait instead, unless they hold a writer lock; `readsWait = true` makes every read wait,
for a process with no clients. `store.gate` is the state, `telemetry().gate` carries it,
`awaitCorpus()` waits for a whole corpus and `awaitWritable()` for a store that takes writes.
Whatever waited resumes spread over a tenth of the hold, up to a minute; reconciles, sweeps and
callers that say `heavy = true` start after that, over up to five minutes. The errors a held request
throws name no host and no figure; those are in the state's `detail`, which is for operators.

A search says when a node is missing; a document walk does not. Measured on a three-node Vespa
8.763.13: with one node dead, and for up to 20 s after it rejoined, a visit answered 200 with that
node's documents left out and nothing said. So each page of a walk (a streamed slice: about 1,024
documents, or 5 s) counts only once a probe begun after it finds nothing held; otherwise it is
dropped and read again from the same place after the hold. Without a gate a walk is as it was.

What it does not do: Vespa's own replay costs what it costs, a write already started runs to its
end, and a hole shorter than the probe interval is not seen. One probe that times out changes nothing;
three in a row (about 25 s) hold everything until one is answered, since a node that hangs never
reports itself missing.

## A dying node no longer closes client reads; a rejoining one no longer counts short (2026-12)

Measured on a two-node Vespa 8.763.13 by stopping and killing one content node.

**The instant a node dies** (70 ms to about 1 s, before the cluster controller marks it down),
Vespa answers HTTP 200 with the live node's hits, a `non-ideal-state` coverage hole, and a
`Backend communication error` (code 10, "Connection error" / "Server not online") naming the dead
node. Every read refused that on the error, so a relay REQ in that moment was CLOSED where one a
second later was served partial. A read that accepts a partial answer (`AcceptPartial`: relay REQs
and profile search) is now served it, marked partial, booked `errors` "served" in the
`degraded-reads` line (by both the page and the grouping funnel). Only code 10 is tolerated, only
beside a hole with documents searched that the read would itself be served; strict reads, an answer
from no node at all, and one beside a flag the read does not take (a timeout) still refuse.

**When a node rejoins** after writes landed while it was out, every search called itself complete
(coverage 100, `full: true`, no degraded block) while the rejoined node's documents were `ready`
but not `active`: 31,432 of 50,220 counted for 19.5 s, 50,164 of ~87,700 for 27.5 s, and short
windows of 0.25 to 0.5 s after a SIGKILL the sentinel restarted at once. Nothing in the response
says so, and a strict read in that window decides from a short answer (a dedup probe, a NIP-09
guard, a projection read). Now a NODE COMING BACK opens a window of `VESPA_RECOVERY_SETTLE_SECS`
(default 120, 0 turns it off): after an answer with a node gone (a code-10 error, or documents
missing for any reason but a timeout), the first whole answer over more nodes (`coverage.nodes`)
than that outage's answers had. Inside it an answer with no node missing (undegraded, or cut by
match-phase alone) is refused to strict reads and served marked partial to client reads, booked
`settling` in the `degraded-reads` line (REFUSED for strict reads, served for client ones).

A degraded answer that lost no node opens nothing: a `non-ideal-state` blip while buckets move, a
coverage shortfall with no reason named, or a timeout costs only the answer it came on, as before.

Cost: strict reads, writes included, refuse for the window after a node returns, so a node outage
keeps writes refused about two minutes past the node's return; client reads carry a `partial:`
notice through it. A cluster that never loses a node never pays. Limits: the window is a time
bound, not a proof (on a corpus slower to activate than it, raise it); it needs this process to
have seen the outage, so a process started after the node was already back, inside the window
itself, is not guarded (one started during the outage is); and under grouped distribution a hole
in a small group followed by a whole answer from a larger one opens a window it did not need,
which only refuses strict reads for a while. `redundancy` 2 with
`searchable-copies` 2 keeps a searchable replica of every bucket on the other node, which should
avoid the short counts (not measured here).

## A limit-less read is paged past the hits cap, or booked as cut (2026-12)

A `complete` read (the trust drain's derive fetch, the service walk's card read, the 10040
provider read) that matched more than `VESPA_UNBOUNDED_HITS` (the query profile's `maxHits`) was
refused, correctly, since a partial card set derives a wrong parent. It was also refused on every
retry: on staging a dense chunk of 50 subjects held 145,562 cards under a cap of 100,000, and
`trust.drain` failed every round for over a day with ~37k subjects queued (#245). Such a read now
walks its ids in pages inside the cap (the same walk NIP-77 snapshots use, which also splits a
second too dense for one page by id prefix), reads the documents by id in chunks inside the cap,
and is served only if the ids walked equal the count the engine reported and every document was
found; otherwise it is refused as before and the caller retries. `search.complete.paged` ticks
once per such read.

A limit-less read that is NOT `complete` was served the cap's worth and nothing said so. Where
the walk can serve it (no search terms, an unranked or recency profile; the provider pass read
while a node is down is one) it is now paged the same way, without the strict count check, and
`search.paged` ticks. Where it cannot (a ranked or searching read with no limit: a NIP-77
snapshot of a NIP-50 filter, a COUNT union's ranked branch) it is still served cut, and is now
booked: `search.cut` ticks, and the `degraded-reads` line gains a `hits-cap` row for its profile
and shape, "served", whose percentage is the share of the match set served and whose document
count is the matches counted. A `sized-short` row is the same cut on an uncapped deployment, where
writes outgrew four re-asks of the count.

Cost: a limit-less read that can be paged, under a cap above 10,000, is asked at 10,000 first and
then at its count, so one matching between 10,000 and the cap takes two queries where it took
one, and one past the cap is refused on that first answer rather than after reading the cap's
worth of documents. A read that fits the cap serves the same answer. The cap itself, and raising
it, are unchanged advice: keep it.

## A limit-less read no longer crashes a multi-node Vespa (2026-12)

A query with no `limit` asked Vespa for `hits=2147483647`. One content node takes that for free,
but dispatch over two or more allocates arrays by the hits REQUESTED (`InterleavedSearchInvoker`:
one per node's answer and one for the merge), so the query container died with "Requested array
size exceeds VM limit" and restarted into the next such read. Reproduced on a two-content-node
Vespa 8.763.13 (and 8.797.12) with one curl. Requests for at most 1,000,000 hits are sent as asked.
A limit-less read is sent at 10,000 first. If the engine counted more than that, it is asked again
at the count plus an eighth, and `search.sized.reask` ticks once for that read. A small answer
is still one query; a big one is two. `VESPA_UNBOUNDED_HITS` and the query profile's
`maxHits` are unchanged, and the same cap still applies to the size of the second ask.

## A ranked REQ no longer fails while a node is down and the provider map is cold (2026-12)

`liveGate(filters)` resolved every observer's lens strictly before building its rules, though a
rule needs only the observer, the floor and the words, and each live event resolves its own lens
(deferring while the map is unknown). A relay builds the gate before the replay, outside
`AcceptPartial`, so on a relay restarted during an outage (or after any 10040 write emptied the
cache) every ranked REQ, signed-in or `observer:`, was CLOSED with "PARTIAL answer" before it read
a stored row, while `include:spam` reads answered. Reproduced on a two-content-node Vespa 8.763.13
with one node stopped and the relay restarted; with the fix the same REQs get their partial page,
the relay's `partial:` notice, and EOSE. Building the gate now reads nothing. What a gate admits
is unchanged.

## The trust explanation answers while a content node is down (2026-12)

`VespaEventStore.explainTrust` refused for as long as any content node was missing, because
its reads were strict: during an outage, the one call that says why ranked pages are empty
answered `PartialAnswer`. Under the caller's `withContext(AcceptPartial)` it now reads what the
cluster can still search, resolves the lens from the pass a served read uses (the cached one,
else the 30 s pass read from the lists that answered), and ends its line with
`[partial: read while part of the corpus was unreachable]`. A `PartialServed` beside it reports
the same. The parent's cells are a document get and stay exact; a zero list or card count on a
partial line may be the missing node, and the summary says so for a missing 10040. Without
`AcceptPartial` nothing changes: it still refuses. For up to 30 s after the node returns the
line can still say partial, because the lens comes from that held pass, as served reads' do.

## A deep ranked page is reranked to its own depth; a caller can bound the engine's work (2026-12)

**Deep ranked pages.** A ranked read (`search` or `text2`) with `limit` above the profile's
`rerank-count` (1,000) used to get the second phase on its top 1,000 hits per content node
only, so every hit past that kept the first phase's order. It is now reranked to its own
depth: `EventYql` sends `ranking.rerankCount = limit` for such a page (a caller's own
`rerankCount` still wins; shallower pages are unchanged). What a consumer sees: results past
position ~1,000 of a deep page come back in a different, consistent order (on a long-form
sample, 7,027 of 20,000 positions moved, the first at 987; on a notes query, none). What it
costs: nothing measurable. A deep read's cost is materialising its hits, which the window does
not change (16.0 s vs 15.6 s median for 20,000 long-form hits at rerank 1,000 vs 20,000).

**`EngineDeadline` / `ReadDeadline` (new, opt-in).** Every `/search/` request still goes out
under the query profile's timeout (about 11.5 days) unless a caller sets a deadline. Under
`withContext(ReadDeadline(d))` (or `EngineReads.group(..., timeout = d)`), every engine
request the read makes carries `d` as the query's own `timeout`, so Vespa stops working at it
instead of finishing a query nobody waits for. Soft timeout stays off, so a query past its
deadline is refused (`PartialAnswer`, "Timed out"), never answered with part of its matches.
Unset, every request is byte-identical to before. Measured: a ranked 20,000-hit read whose
caller gave up at 3 s used 11.1 s of proton CPU in all; under a 3 s deadline, 3.2 s. A
grouping over every event stops within about a second of its deadline (proton checks it
coarsely while grouping) instead of walking to the end.

## An id-first page's exact rerun reads its documents (2026-12)

A recency read of more than 200 rows reads ids first and their documents after
(`VespaEventIndex.hydrate`). When its first, match-phase answer must be rerun exact (a
degraded page on more than one content node, or a degraded page whose boundary second is
tied), that rerun can now ask for the documents itself, so nothing is hydrated after it:
one query fewer. It does so only for a one-band read (limit up to 2,000) that carries no
rows from an earlier speculative attempt, when the rerun asks for at most 2,500 hits, and
when the first answer was full with its limit-th hit newer than its oldest second. Every
other read keeps ids and hydrates as before: a paged read, a short first answer, a head
inside one bulk second (every hit on one `created_at`), a shape whose pages were cut
before. Whether a given deployment reruns at all depends on its match sets: a read whose
match set stays under the profile's depth on every node is never degraded, and is
unchanged.

What to look at:

- `recency.fetch.rerun` (new) counts reruns that read documents. Most of them remove one
  hydration (`id in (…)`) query, and their document-summary time moves onto the rerun's
  `unranked` / `recency_gated_exact` query in the cost ledger. Not all: where a node's cut
  missed members, the exact page can still end inside a crowded second; it is then completed
  by a tie read and a hydration as before, and the rerun's documents were read for nothing.
- A rerun that reads documents returns its tie slack as documents too: up to 180 more than
  the hydration read (64 at the default slack).
- Numbers, measured on one local Vespa node with latency added: `benchmark/README.md`,
  "An id-first page's exact rerun reads its documents".

## A termless recency REQ streams its rows as it reads them (2026-12)

A REQ filter with a `limit`, no search terms and created_at order (the plain read and the
signed-in, recency-gated one) used to be read whole and then sent: a 100,000-row page reached
the client as nothing for its whole read, then every row at once. It is now sent while it is
read (`VespaEventIndex.rawStream`): the first `min(limit, 2,000)` rows by the ordinary read,
the rest by the cursor walk, each walk page hydrated while the next is read. A REQ with several
such filters streams them side by side and merges them, newest first, each event once. A REQ
where any filter has terms or no limit, or is a pure id lookup (ids and nothing else), reads the
old way; ids with other fields and a limit stream.

Measured locally: one Vespa node and vespa-relay in Docker, a 150,000-card provider corpus, a Node
client counting frames. "Before" is the median of 10 runs of the list read, "after" the median of 7
runs of this change:

| Read | First event, before → after | Whole page, before → after |
|---|---|---|
| 100,000 cards, `include:spam` | 3.6 s → 80 ms | 3,760 → 1,830 ms |
| 100,000 cards, signed in | the whole page → 90 ms | 2,125 → 1,850 ms |
| 20,000 cards, signed in | the whole page → 90 ms | 490 → 600 ms |
| 5,000 cards, signed in | the whole page → 100 ms | 215 → 270 ms |

The signed-in mid-size reads are slower in total: the walk gates every id it matches below
its cursor, where the read it replaces stops early. The rows still start sooner.

What changes for a client and an operator:

- `VESPA_STREAM_READS` (`EngineTuning.streamReads`) turns it off; the default is on. It is the
  only switch for the tail: `VESPA_ID_FIRST=0` and `VESPA_RECENCY_STRATEGY` shape the head (the
  ordinary read) but not the walk.
- The tail is the NIP-77 walk, so it books under the same `walk.*` stages; a relay serving large
  REQs shows walk traffic where it used to show only snapshots. It does not teach the walk's
  learned first slices (`RecencyWindowMemory`), so it cannot crowd a mirror's out.
- A REQ with a limit over 2,000 whose head comes back short pays one more ordinary read below it,
  which on a read that has really run out is one small query. A read whose rows end between
  2,000 and its limit walks to the epoch: about 9 cheap empty slices, as a snapshot walk does.
- Up to N + 4 queries are in flight for a REQ of N streaming filters (the walks' pages are not in
  the shared pool of 4), against 4 to about 16 for the list read.
- An engine error in the middle of a page used to arrive before any row; now it can arrive
  after some. Those rows are always the newest rows of the answer, in order (a prefix of it),
  never a page with a hole in it.
- These reads book one `Search` port call per REQ in `MeteredEventIndex`, timed over the whole
  stream (the relay's own writes of each row included), where the old read booked one per filter
  and timed the engine alone. Each filter's lens is charged its share of that time.
- The response decoder now accepts a non-finite relevance (`"relevance":"-Infinity"`), which
  Vespa writes on some hits of a `recency_gated_exact` page past about 19,700 hits. It used to
  fail the whole read. The same switch also admits `NaN`, which was not seen from Vespa; a NaN
  score would sort first in a ranked merge.

## Cards and provider lists no longer hold the writer lock (2026-11)

A kind-30382 card or a kind-10040 provider list now commits under the trust gate ALONE.
It used to take the gate and then `writes`, and hold `writes` for its whole commit: the
crash marker written ahead, the conditional card puts, one cell update per card, the marker
cleared, so a plain insert waited for any card commit in flight. Now a plain write never
waits for a card. The same goes for the other paths that write only trust kinds: the expiry
sweep's and the reindex's trust passes and the provider refresher now take the gate alone.
Kinds 5 and 62, filter deletes, mixed batches and transactions still take both, since they
remove documents of any kind. `CardCommitLockTest` shows the wait gone in memory; how much
of the production ingest stall under provider card bursts it accounts for was not measured,
and the counters below are how to tell.

What to look at across the upgrade (expected, not yet measured):

- `lock.ingest.hold` and `lock.ingest.wait` should lose the card commits' share. Those
  commits now book their whole hold under `lock.ingest.trust.hold`, which used to read the
  gate held while the card waited for `writes` and then committed. Compare
  `lock.ingest.trust.hold` together with `lock.ingest.hold`, not on its own.
- The lock panel's blocked-by split should no longer show plain writers queued behind
  "cell update over N card(s)".
- `lock.sweep.hold` loses the expiry sweep's card batches, which now book under
  `lock.sweep.trust.hold`; `lock.reindex.hold` likewise to `lock.reindex.trust.hold`, and
  `lock.providers.*` is gone (the refresher books only `lock.providers.trust.*`).
- Cards still queue behind the trust drain (a newly named service's walk, a repair). That
  wait is `lock.ingest.trust.wait`, and no plain writer shares it.
- New, and expected to be zero: two different events offered under one id at once, one a
  card or list and one of another kind, get a transient `error: insert failed` for the
  second (`ingest/CrossPathIds`). The store never checks that an id is its event's hash;
  the cross-path race this guards was closed by the single lock before. On ids a relay has
  verified it does not happen.
- With the drain inline (`deferTrustProjection = false`, not the default), a plain write no
  longer settles trust work a failed commit left queued; the next trust write, the
  reconciler or a drain does.

## A write under the writer lock fails fast instead of waiting out a degraded engine (2026-11)

Three waits a commit used to pay while holding the store's writer lock, with every other
writer queued behind it:

- **Retry back-off.** `VespaHttp.send` retried a 5xx/429/transport failure three times
  (0.5 + 1 + 1.5 s). Under the lock (`WriterLockHeld`) a 5xx or a transport failure is now
  asked once and the commit fails; a 429 (the document API's queue full: pushback, not
  failure) is asked again after 50, 100 and 150 ms (`VespaHttp.LOCKED_PUSHBACK_DELAYS_MS`,
  300 ms in all), then surfaced. Reads outside the lock (walks, queries) keep their retries. A
  second writer behind a 503'd batch POST waited 3,060-3,067 ms before, 59 ms after (mock
  engine, `WriterLockRetryHoldTest`).
- **The batch handler's default deadline.** The batch-feed POST named no `timeout`, so
  `BatchFeedHandler` waited its 30 s default (+5 s) before a 504, and the client had no read
  deadline. A batch sent under the lock now names `?timeout=5s` and is given up on after 11 s
  plus one second per 10 MB of body (`VespaBatchFeed.BODY_BYTES_PER_SECOND`: the handler starts
  its deadline only once it has read and parsed the body). A batch sent outside the lock is
  unchanged: no `timeout`, no client bound.
- **The feed-client fallback.** What a live batch path hands back is re-put through the feed
  client, under the lock, with a deadline of 5 s plus 2 ms per document of the chunk
  (`VespaEventIndex.lockedFallbackTimeout`: 500 puts/s, so 13.2 s for a full 4,096-document
  chunk, never past 30 s), since the feed client starts each put's deadline before the put
  waits for its slot in the throttle window. 30 s elsewhere, and 30 s when batching is off or
  parked because the package has no handler, the call's own 404 included: then the feed client
  is the write path itself.

What an operator sees: under a degraded engine, more batches fail whole and sooner (counted as
`failed` outcomes, answered `error:` by a relay, re-offered by the client), where they used to
hold the lock for up to minutes and then succeed or fail; and a locked batch the handler cannot
finish in 5 s has its unanswered documents re-put through the feed client. A healthy engine's
batch writes are measured well under that (hundreds of milliseconds for 1,000 events,
`benchmark/README.md`).

## The per-event insert's dup probe is metered as `exists`, not `get` (2026-11)

`insert()` asks "is this id already stored?" before every write. It used to ask with
`EventIndex.get`, a whole-document read, so the cost ledger (`CostLedger`, the
`StoreTelemetry` a relay's operator page reads) booked it as `PortCall.Get` under the
`Insert` activity. It now asks `EventIndex.existingIds`, an existence check, and is
booked as `PortCall.Exists`:

- **Id-keyed index (the default):** a document GET of the id field alone
  (`fieldSet=event:id`), on the same connection and to the same node as before.
- **Address-keyed index (`VESPA_ADDRESS_KEYED=1`):** a one-id search on the
  attribute-only `dedup` summary, where it was an id-attribute search on the full
  summary.

So, on a dashboard, `Insert × get` falls to about the kind-5 deletions' own target reads
and `Insert × exists` rises by about one call per `insert()`. Their sum is what to compare across
the upgrade. The read is also cheaper: on a 3,000-tag kind 3 the writer lock's hold per
duplicate went from 16.5 to 2.1 ms (`benchmark/README.md` §2bc).

## A kind 5's e-tag targets are read as stubs (2026-11)

`insert()` of a NIP-09 deletion reads each e-tagged target before removing it (a
`batchInsert()` carrying one reads them in its own preload, unchanged). Each target is still one document GET booked as `get`, but it now asks for the
target's attribute fields alone (`EventIndex.stubs`), so a 3,000-tag kind 3 comes back as
five fields. Only a trust-kind target (a 30382 card, a 10040) is then read again whole, one
more `get` each, since the trust projection reads the removed document.

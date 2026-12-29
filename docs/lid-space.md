# Handing back the document slots removes left empty

A content node never gives back a document slot (a lid) by itself here: `allowedlidbloatfactor` is 1.0,
because while Vespa compacts, searches miss live documents (`engine/app/services.xml`). After a
redistribution or a mass erase the old nodes stay sized for what they used to hold (#260). This page is
what to try, in order, and how to compact without anything being decided from a short read.

## What it is worth: restart first

One node, Vespa 8.763.13, 2026-12-29: 600,000 synthetic events, 14% of them removed at random (the
bloat #260 measured on staging), 515,853 left. Attribute memory of the ready `event` documents:

| | used MB | allocated MB |
|---|---:|---:|
| 14% removed, flushed | 248.6 | 330.7 |
| then restarted, never compacted | 227.3 | 296.6 |
| compacted, no flush yet | 229.6 | 300.3 |
| compacted, flushed, restarted | 216.7 | 260.0 |

- **Two thirds of the used bytes that came back needed no compaction.** Removes leave holes in the value
  stores and posting lists as well as in the slots, and a restart loads those packed. This is one corpus;
  the `id` attribute shows the same on staging, where the old node's is 1.6 GiB larger for 33M slots that
  cost it 4 bytes each.
- A freed slot was worth about 126 bytes here and about 70 in an earlier run (`upgrading.md`). For
  staging's 33M that is 2 to 4 GiB of the 7.7, an estimate and not a measurement.
- Free slots are not lost: the next puts take them, lowest first.
- Allocated memory moves in steps as buffers grow, so compare used bytes.

So flush, then restart one node at a time, waiting for `awaitCorpus()` in between:

```bash
vespa-proton-cmd --local prepareRestart
```

At redundancy 1 the node's documents are unsearchable until it is back, which the gate already holds for.
A restart is not free of risk on a full node: one at 0.808 was OOM-killed on it (`EngineResources`).

## Why searches miss a document that is moving

Vespa's `DocumentMetaStore::move` retires the old slot at once, on one thread, and queues the attribute and
posting-list writes of the new slot to others. Between the two the document is at neither for a search, and
nothing in the answer says so. Measured during two compactions of the node above, about 72,000 documents
moved in 5 to 7 s:

- **Counts**: 1,346 came back short, by up to 48 documents, all with coverage 100 and `full: true`.
- **Searches by id** (`id in (...)`): short too, 211 of the 6,130 asked around one compaction.
- **Document-API gets**: none missing or incomplete, about 15,000 of them during the move, aimed at the
  documents being moved.

Vespa 8.806.16 does the same: with the hold taken out, `LidSpaceCompactionIT` was served pages of 1,435 to
1,487 of 1,500 documents, none marked partial.

Gets do not rescue the write guards. "Is there a newer version", "is there a deletion by this author" have
no document id to get: they are searches. So nothing may be decided while documents move.

## Compacting

`VespaEventStore.holdForCompaction()` stores a marker document that every process with a gate reads on its
probe. While it stands ([`COMPACTING`]), strict reads, walks, inserts **and removes** are held, and client
reads are served marked partial. Holding inserts alone would not do: a remove by filter, a trust derive and
a negentropy walk all act on what a search found.

1. Every process on this Vespa must run a version with this call and be opened with a `gate`. **Stop any
   that is not: nothing holds it.**
2. `holdForCompaction()` from one of them. It takes a minute, so that every gate has seen the marker. If it
   throws, do not go on: whoever saw the marker holds until it succeeds or you release.
3. Deploy your package with `allowedlidbloatfactor` at the bloat worth compacting, 0.05 say. Every node above
   it starts within 10 s; there is no way to pick one node.
4. Wait for `lidspace.compaction.complete` in each such node's `vespa.log`, or its `lid_limit` to come down to
   `used_lids` + 1 (`content.proton.documentdb.ready.lid_space.*` in the node's own `/state/v1/metrics`,
   renewed once a minute; the query endpoint does not carry it, so the store cannot wait for you).
5. Deploy it with 1.0 again. This is also how to give up half-way: what has moved stays moved.
   Documents go on moving after the deploy is activated, until every service runs it: on one node 341 more slots
   were vacated in the 1.1 s that took, and none in the 24 s after. Step 6 checks that.
6. `releaseAfterCompaction(configUrl)`. It refuses while the active package could still compact.
7. On each node: `vespa-proton-cmd --local triggerFlush`. Until a flush the arrays are not shrunk.

The marker survives restarts, so a process that dies in between leaves everything held until step 6.

**How long.** The documents above the new limit are moved, one by one, each read from the document store:
bloated slots x the share of slots in use. That is about 28M documents a node on staging. 10,000 to 15,000
a second above, on 4 cores with every document in the page cache, would make it 30 to 50 minutes; a node
reading them from disk has not been measured and will be slower. Writes are held throughout.

**Memory while it runs.** The process grew from 484 to 564 MB during the move and was at 610 after the flush,
before a restart brought it down. An earlier run saw allocated memory rise 65% until the flush. **Do not start
one at 0.90**: free memory first with the restarts above.

[`COMPACTING`]: ../engine/src/main/kotlin/com/nosfabrica/vespa/eventstore/engine/client/EngineGate.kt

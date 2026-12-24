# Embeddings in search: what they would replace, add and cost, and a plan

Status: **PLAN, nothing built (2026-12-24).** It follows `embedding-experiment.md`, which tested
embeddings on short keyword queries and did not ship them. That verdict stands. This page covers
the query shape that experiment did not hold: sentences.

## 1. Answers

- **Replace something?** No. Names, prefixes, typos, exact phrases and trust all need the word
  matching we have. An embedding is worse at every one of them (`embedding-experiment.md` §7.1).
- **A new term?** Yes, one: how much a document is ABOUT the query, used only for sentence-shaped
  queries and only inside the body band, where the score today is almost a constant (§2.2).
- **Faster?** No. It adds a model call and a second lookup to every query that uses it. The slow
  searches are slow because they score millions of matches, and that has its own fix (§5).
- **First step?** Not embeddings. Sentence queries fail because every word is required. Making
  words optional recovers most of the loss with no model; an embedding then adds a smaller,
  consistent gain on top (§3).

## 2. Why sentence queries fail today

### 2.1 Every word is required

`FuzzyWordGroup.clause` ANDs one group per word, stopwords included. A page is therefore full, but
of very long documents that happen to hold every word. Read on production, canonical lens, 2026-12-24:

| query | what leads the page |
|---|---|
| `does cold plunge improve sleep` | a post titled after a Heinlein novel, a book of Hazlitt essays, *RISK (part 3)* |
| `articles about raising kids without screens` | a YakiHonne workshop replay, then market and censorship newsletters |
| `notes about grief and losing a parent` | eight highlights about government and plutocracy |
| `how to stay motivated learning programming` | an anarchist highlight, *Star Wars (film)*, *The Clone Wars* |

These are nine hand-picked queries looked at, not graded: an illustration, not a rate. `recipes for
sourdough bread` and `best lightning wallet for beginners` had good first hits.

No evaluation catches this. Of the 202 topics in `rank_cases.json` and `rank_cases_broad.json`, two
have more than three words, and both are titles (`the art of war`, `lord of the rings`). The Relay
MCP invites exactly this shape: agents write sentences.

### 2.2 In a body, the match's quality barely counts

`text_score()` gives a body match `w_affil_tier_text` (550) plus `w_content` (0.15) x
`bm25(search_text)`. A BM25 of 40 adds 6 points, about 1%. The whole is multiplied by
trust^2.7. So trust orders the body matches, and a passing mention scores like an article on the
subject. This is the empty slot.

## 3. What fills it: measured

`benchmark/embedding/title_body_eval.py`: 3,256 real articles by 799 authors the canonical lens
trusts. The query is the author's own title or summary, cut out of the indexed body; the one right
answer is the article it came from. **No grade is involved**, so §5.3 of `search-evaluation.md`
(no model judges when a model ranks) is respected. Model: multilingual-e5-small, int8.

| candidates and score | title, S@10 | title, MRR@10 | summary, S@10 | summary, MRR@10 |
|---|---:|---:|---:|---:|
| **every word (today's rule)**, BM25 | 0.230 | 0.216 | 0.143 | 0.141 |
| every word but stopwords, BM25 | 0.240 | 0.223 | 0.150 | 0.148 |
| 2/3 of the content words, BM25 | 0.589 | 0.535 | 0.596 | 0.568 |
| half of the content words, BM25 | 0.723 | 0.637 | 0.771 | 0.706 |
| **any word, top 100 by BM25** | 0.813 | 0.692 | 0.854 | 0.753 |
| embedding alone | 0.667 | 0.577 | 0.704 | 0.593 |
| **any word top 100, reordered with the embedding** | 0.852 | 0.741 | 0.881 | 0.786 |
| any word top 100 plus the 100 nearest, both scores | 0.858 | 0.743 | 0.881 | 0.786 |
| today's rule plus the 100 nearest, both scores | 0.827 | 0.726 | 0.844 | 0.764 |

1. **Optional words are the big win**: S@10 from 0.14-0.23 to 0.81-0.85, with no model. Dropping
   stopwords alone does nothing.
2. **The embedding adds +0.05 / +0.03 MRR on top** (95% CI [+0.039, +0.061] and [+0.020, +0.047]).
   Alone, it loses to BM25.
3. **Reordering captures all of it.** Letting the embedding also RECALL documents adds nothing
   measurable here, so the costly part, an HNSW index in RAM, is not justified yet.
4. **One vector per document is enough.** Four chunks per article did not beat the first 256
   tokens in the hybrid (MRR 0.737 against 0.743). int8 vectors lost nothing.

Limits, all of which matter:

- 3,256 documents against 1.36 billion. Every recall figure is optimistic.
- Titles and summaries share words with their article. That favours BM25. A real paraphrase, or a
  query in another language than the document, would favour the embedding and is not measured.
- Articles only, no notes. No trust, recency, name bands, fuzzy or prefix matching: today's rule on
  production is somewhat more lenient than the row above.
- The hybrid's weight is one hand-set value, not tuned.

## 4. What production's size and trust gate rule out

Counts read from `search.brainstorm.world` on 2026-12-24, canonical lens:

| | all | pass the trust gate |
|---|---:|---:|
| every event | 1,361.9M | not counted |
| kind 1 | 391.0M | 62.3M (16%) |
| kind 1, last 30 days | 53.7M | 1.2M (2.2%) |
| kind 30023 articles | 1.32M | 151k (11%) |
| kind 30818 wiki | 5.97M | 5.63M (94%) |

- **Nearest-neighbour search cannot see trust.** The gate is an imported tensor, applied after the
  index has picked its hits. On a local Vespa with 11% of authors trusted, `targetHits: 10` left
  **no hit at all on 16 of 40 queries**, and 100 left 16 on average. The same applies to `weakAnd`.
  Making trust a match filter was measured and not shipped (`trust-gate-filter.md`).
- **Vectors for every note do not fit.** bfloat16 with HNSW is ~900 B a document: ~350 GB of RAM for
  391M notes, on nodes whose 100 GiB limit is already the constraint. The 62M trusted notes would
  be ~56 GB, or ~32 GB as int8.
- **A tensor field on `event` is paid by every event, filled or not**: 4.7 B used and 8.6 B
  allocated per empty document (400,000 measured), so 6-12 GB cluster-wide for a field 99% empty.
  Hence a separate document type (§6.3).
- **Computing them is affordable for a chosen subset.** int8 e5-small on 4 cores: ~16 ms for an
  article's first 256 tokens, ~1-3 ms for a short note, ~2 ms for a query. Backfilling the 7.3M
  articles and wiki pages is ~33 hours on such a box; trusted notes arrive at ~0.5 a second.

## 5. Speed

Read the same day through the relay: `nostr` 13.8 s, `bitcoin` 3.5 s, `coffee` 0.4 s, sentence queries
0.1-1.4 s. The cost is scoring the match set: 3.6M matches take ~80 ms to find and ~820 ms to
score (`benchmark/README.md`, "The trust descent").

An embedding cannot skip that scan without dropping the words, and dropping them loses names, exact
phrases and freshness. What cuts it is scoring fewer documents, or scoring them more cheaply first:

- the newest-N match-phase cut on relevance searches (written and measured, never applied:
  vespa-relay `docs/search-latency.md`). It changes the page where it engages;
- a cheap first phase with the full score in the second, the shape `text2` already has.

Both are independent of this plan. If speed is the goal, do those instead. The one place this plan
could help is step 1: `weakAnd` bounds the matches it scores, where a plain OR of a sentence's words
matched 30-42% of the articles. That is unmeasured at production's size.

## 6. The plan

Each step ships or stops on its own.

### 6.1 Step 0: topics that can see the problem

Add a `question` stratum to `rank_cases.json`: 60 sentence queries, a third non-English, a third
paraphrases that avoid the documents' own words, 20 of them held out (`split: test`). Take them from
people, not from a model that has read the pages. Capture with `capture_eval.py` and grade the
baseline. Without this, neither later step can be judged.

### 6.2 Step 1: sentence mode, no model

**When.** Four or more words, at least two of them content words, no quotes, ranking on `search`.
The store decides it beside `QueryIntent` and sends it as an `EventQuery` field.

**Match.** Today's clause OR a `weakAnd` over `search_primary`, `search_secondary` and `search_text`.
Today's matches all stay, so `the art of war` keeps its phrase band. `targetHits` starts at 1,000
per node, because the gate removes most of them; sweep it.

**Score.** A relaxed hit goes on the body rung, and in this mode that rung gets a span:

```
550 + 3450 x clamp(bm25(search_text, title) / sum of the words' maximum)     then x trust x recency
```

550 to 4,000 is the span `spliced_member` already uses, and it tops out where the weak rung starts. The full span
is worth a trust ratio of 2.1 (`(4000/550)^(1/2.7)`): a strong match by a trust-48 author can pass a
passing mention by a trust-100 one. It is inert outside the mode.

**Touches.** `event.sd` (a `question` profile inheriting `search`), `EventYql`, `FuzzyWordGroup`,
`EventQuery`, `InMemoryEventIndex` (the executable spec), `SchemaFallbacks` for an older schema, an
`EngineTuning` switch, a ranking IT.

**Decide first:** do COUNT and live events follow? `FilterMatrixIT` holds COUNT == served, and
`LiveWords` requires every word. Recommended: both keep today's rule, and the relaxed hits are an
addition to a page like the reference expansion's.

**Ships when** the ship rule holds (`search-evaluation.md` §6.3), the `question` stratum gains, the
navigational and prefix pages are identical, and p95 for sentence queries is no worse. Model grades
are allowed here, with the 20% human audit.

### 6.3 Step 2: the embedding reorders the page

**Start only if** step 1 shipped and its graded pages still show the right document in the top 100
but not the top 10. That is the only thing this step can fix.

**Storage.** A new document type `passage` in its own schema: event id, author reference, and one
int8 384-value vector, `paged`, **no HNSW**. It is empty for every event we do not embed, it can be
filled, rebuilt or dropped without touching `event`, and its RAM is about its id and reference
columns. Scope: articles, wiki pages, then notes over ~200 characters by an author any service
ranks above the floor.

**Writes.** An `EventIndex` decorator like `TrustProjection`, so that supersession, kind 5, vanish
and `eraseAuthor` all remove the vector with no deletion code of their own. **NIP-40 expiry is the
exception**: Vespa's own garbage collection deletes the event and no port call happens, so `passage`
carries `expires_at` and the same selection in `services.xml`. A deleted note must not live on as a
vector. Embedding runs in a background worker, never inside a commit. An author who
becomes trusted later is picked up by a periodic reconcile, as `TrustReconciler` does.

**Model.** Vespa's own `hugging-face-embedder` in the container, injected into `services.xml` only
when the operator turns it on (as the access log is), and fetched by URL: 118 MB does not belong in
the jar. Feed and query then share one model by construction.

**Read.** The shape of `LinkRerank`: take the page's top 100, ask `passage` for those ids' similarity
to the query, reorder in the store within a bound. One small query. Where the similarity should act
inside the engine's score instead, `rank(words, dotProduct(id, {id: similarity}))` read back as
`rawScore(id)` was checked on Vespa 8.806 and works: it adds the number without changing what matches.
**Sentence mode only**: a uniform multiplier hurt names (`alby` -0.42, `amethyst` -0.29).

**Fails open.** No model, no vector or a timeout serves step 1's page.

**Touches.** `passage.sd`, `services.xml`, `VespaApp`, `AuthorShards` and `BucketMove` (a vector moves
with its author), the decorator, `EngineTuning`, `PortDecoratorsTest`, `ModuleBoundariesTest`. In
production the Helm chart renders its own `services.xml` (brainstorm-k8s), so it needs the type too.

**Ships when** nDCG@10 on `question` gains at least +0.05 over step 1, on **human grades only**, and
the added latency is under 50 ms at p95. Opt-in first (a `sort:` token), default later.

### 6.4 Step 3: the embedding recalls. Probably not

Only if step 2's grading shows right answers that no word matched, most likely in the paraphrase and
cross-language topics. Then: HNSW on `passage`, over articles and wiki pages first (7.3M x ~520 B
as int8 = ~4 GB), `targetHits` raised until enough hits pass the gate, and the found ids OR'd into
the query through the same `dotProduct(id, ...)`.

### 6.5 What would stop this

- Step 0 finds few sentence queries in real traffic. The relay can count words per search without
  keeping the text; do that first.
- Step 1 closes the gap. Then the embedding has nothing left to earn.
- The human grades never happen. The last experiment's 414-row pool is still ungraded, and step 2
  cannot be judged by a model.

## 7. Reproduce

```bash
python3 benchmark/embedding/title_body_eval.py capture /tmp/tb        # read-only REQs
python3 benchmark/embedding/title_body_eval.py eval /tmp/tb model_qint8_avx512_vnni.onnx tokenizer.json
```

The articles are the live relay's, so a new capture gives slightly different numbers. The chunking,
int8, trust-gate, empty-tensor and `rawScore` checks were one-off scripts and are not in the repo.

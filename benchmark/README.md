# `:benchmark` — event-store performance harness

A head-to-head benchmark of this framework's Vespa-backed `IEventStore` against
**Quartz's own SQLite `EventStore`**, on one identical, reproducible corpus. It
measures the two things that matter for a relay — **insertion** and **query**
speed — and, crucially, the **store-layer I/O amplification** that is the real
lever for optimizing *this* framework.

Not published to Maven Central (it pulls in the SQLite driver and a fixed corpus
generator that have no place in the released artifacts).

## Search-ranking harness (`rankAb` + `RankRegressionIT`)

Two tools guard SEARCH QUALITY, born of the 2026-07 lesson that an inert
`{prefix:true}userInput(...)` annotation can ship for months when nothing
measures what the emitted query actually does:

- **`RankRegressionIT`** (test, `@Tag("integration")`) — stands up a real Vespa
  in Docker, deploys the bundled schema, feeds the canonical regression corpus
  (Ode/ODELL/Odessa, VitorPamplona in all three spellings, José, 中村太郎,
  BitcoinMemeTreasury, a bio-only ODELL mention, a #bitcoin note…) and asserts
  where each expected doc lands and through which match TIER it arrived
  (`searchScored`). This is also what proves the schema — the second-phase
  `fieldMatch` features included — actually deploys. Run with `-Pintegration`.

- **`ObserverGateIT`** (test, `@Tag("integration")`) — the observer gate
  against a real Vespa: proves both gated profiles (`recency_gated` with its
  match-phase, `recency_gated_exact`) deploy, that the gate drops exactly the
  authors below `min_rank` (unranked ones included) while keeping newest-first
  order on both variants, that an explicit floor moves the cut, and that the
  lens-less query still recalls everything. Also prints the median latency of
  the dominant relay shape ("kind 1, limit 50") anonymous vs gated over a
  10k-note corpus — informational; run it against a staging cluster for real
  numbers. Run with `-Pintegration`.

- **`rankAb`** (main) — A/Bs ranking knobs against a LIVE Vespa with
  per-request `ranking.features.query(...)` overrides: no deploy, no reindex,
  no re-feed. The YQL comes from `EventYql` itself, so it is byte-identical to
  production's. Cases live in `benchmark/rank_cases.json` (`query` → expected
  doc-id prefix); **add a case every time someone reports a bad search**.
  With graded judgments (`benchmark/search_judgments.json`) every row also
  reports nDCG@10 / judged@10 / RBO against the baseline, and the run ends in a
  paired per-topic VERDICT (randomization test, Holm-adjusted, with the minimum
  detectable effect and every topic that lost > 0.1 by name). `--pool <file>`
  writes the blind worksheet of what nobody has graded yet; `--merge <file>`
  folds the grades back. `--run production=<file>` scores a captured page set
  (`capture_eval.py` writes production's) as a config, `--write-runs <dir>`
  saves this cluster's pages for a later two-cluster comparison, and
  `--agreement <sheet>` reports weighted κ for a human audit of LLM grades.
  `--name-df benchmark/name_df.json` makes a query-drawn corpus read
  production's NAME frequencies (measured by `sample_names.py`), which the
  `name_df_*` configs' damped perfect-match rung depends on.
  **The protocol — what to run, how to grade, what counts
  as a win — is [`docs/search-evaluation.md`](../docs/search-evaluation.md).**

  ```bash
  ./gradlew :benchmark:rankAb --args="--vespa http://localhost:8080"
  ./gradlew :benchmark:rankAb --args="--configs baseline,near_off --profile text"
  # one query, the whole page, per config — kind, title, band, §12.2 flags
  ./gradlew :benchmark:rankAb --args="--vespa http://localhost:8080 --observer 460c25…065c \
    --configs pre_split,baseline --dump 'Verified Human' --hits 13"
  # judge what a change surfaced, then fold the grades in
  ./gradlew :benchmark:rankAb --args="--observer 460c25…065c --configs baseline,my_candidate --pool /tmp/pool.json"
  ./gradlew :benchmark:rankAb --args="--merge /tmp/pool.json --by human:<you>"
  ```

- **`ThinSplitPhraseIT`** (test, `@Tag("integration")`) — the `book of daniel`
  fixes on a real Vespa (`event.sd` `w_split_min_coverage`, `w_phrase_pop`;
  `docs/search-evaluation.md` §9): a title carrying one word of three is scored
  on the body rung, a body holding the phrase reads `body_phrase` 1 and
  outranks it, the exact title leads, and a two-word query is untouched. Run
  with `-Pintegration`.

- **`PhraseBandIT`** (test, `@Tag("integration")`) — the phrase band
  (`event.sd` `phrase_match()`, `w_phrase_mult`) on 16 verbatim events of the
  2026-11-03 `Pico 8` report (`src/test/resources/pico8_export.json`, with each
  author's trust under the reporting lens): every detector (body phrase, title
  phrase, joined `pico8`, an nsite's description; the name phrase is pinned by `RankRegressionIT`'s
  `Avi Burra` case) fires where it should and not on the two intruders (a
  title with "8%" over a body using "pico"; a title with "pic"), every phrase
  match outranks both, the page titled `PICO-8` leads with `perfect_match` 1.0,
  one author's "Pico8" and "pico-8" notes share a rung (`body_phrase_pop()`),
  and `w_phrase_mult` 1 restores the reported order. Run with `-Pintegration`.

- **`NameFrequencyRungIT`** (test, `@Tag("integration")`) — the perfect-match
  rung damped by how common the query word is as a name (`event.sd`
  `perfect_share()`, `docs/search-evaluation.md` §9) on a real Vespa: the
  small-index guard keeps it whole, a word labelling most of the corpus loses
  it, a rare name and any multi-word query keep it, and lo >= hi switches it
  off. Run with `-Pintegration`.

- **`FieldCoverageRankIT`** (test, `@Tag("integration")`) — `event.sd` §12.2 on
  a real Vespa: the same synthetic shapes the section below measures, asserting
  that one field answering the whole query outranks several fields sharing it,
  that a compound handle and a name/display_name pair are NOT splits, and that
  a single-word query cannot reach the split rung at all. Run with
  `-Pintegration`.

### Which field answered the query — the split rung (2026-09-01)

Reported against staging: searching `Verified Human` in the People tab put a
profile with "Verified" in its display name and "human" in its bio above a
Trusted List titled exactly `Verified Human` — and above every member that list
vouched for. `matchCount(name) > 0` bought the whole `w_name_tier` (130 000)
rung for ONE word of a two-word query, so "answered half the query in a name"
and "IS the query" stood on the same rung, separated only by the second phase's
≤ 89 000 — well under a rung, hence crossable by ~14 % of trust delta.

`event.sd` §12.2 adds the rung the ladder was missing: `naming_coverage()`
(matchCount over the words TYPED, summed across name/display_name/title, so it
is 1.0 on every single-word query) plus `offname_match()` (did a bio, handle,
website, hashtag, body or location carry the rest). Both true ⇒
`scattered_match()`, and the doc lands on **`w_split_tier` = 23 000** — one rung
down, `w_near_tier`, where a prefix or typo hit on the WHOLE query already sits.
`w_perfect_pow` = 2.0 then sharpens the contrast inside the band that remains.

**Synthetic shapes** (`FieldCoverageRankIT`'s corpus, one trust for every
author, so `wot_mult()` cancels and this is the text ladder alone), relative to
the perfect match:

| shape | field(s) that answered | before | after |
| --- | --- | --- | --- |
| `Verified Human` | name (is the query) | 1.000 | 1.000 |
| `Verified Human Bot` | name (contains it) | 0.869 | 0.787 |
| `Human Verified` | name (wrong order) | 0.817 | 0.726 |
| `Verified` + bio "a human being" | name + about | 0.812 | **0.230** |
| `DotardTed :verified:` + bio "…humanity…" | name + about | 0.706 | **0.147** |
| `Somebody` + bio "verified human" | about only (affiliation band) | 0.003 | 0.003 |

In trust terms: crossing a whole-field answer with a split one needed a **1.14×**
trust delta before and needs **1.93×** now (one rung, `5.65^(1/w_wot_pow)`).
Measured the same way: a trust-60 author of the split shape outranked a trust-50
perfect match before, and a trust-80 one does not now — a trust-100 one still
does, which is what a rung is for.

**Real corpus** — the 10 961-event / 2 123-card staging slice captured by the
recipe below, `--dump 'Verified Human'` under `observer:460c25…065c`:

| | `pre_split` | shipped |
| --- | --- | --- |
| the five `Verified Human` lists (kind 30000 — see below) | #1–4, #8 | **#1–5** |
| the reported profile (`:verified:` + "humanity") | #12 | #44 |
| Wikipedia mirrors in the top 50 (one rank-30 author, each matching ONE word in a title) | **29**, from #13 | **2**, from #49 |

**WHICH KIND those five lists are matters, and they are not the reported one.**
The capture holds 125 kind-30000 people lists, 37 kind-39089 follow packs and
**no 30392 at all** — the REQ that made it never asked for one. The staging
report is about a 30392 (`eb75f8c7`, 17 members scored 65..100), so what this
slice measures is the pointer document's own placement on the ladder, which is
kind-blind: the title lands in `search_primary` for a 30000 and a 30392 alike,
and the rung is decided by which column answered. What it does NOT measure is
that list's MEMBERS being spliced and ranked, because the corpus has no such
list to splice from. `MemberTrustIT`'s second case is where that runs — a real
30392, a real 10040 enrolling its signer, real 30382 cards, and the People
tab's own filter, on a real Vespa.

Those mirrors are the ones `rank_cases.json`'s `Verified Human` row calls out as
what stranded the list's members at #40: the member rung's ceiling (4 000 × wot)
cannot reach the token rung (130 000 × wot) from below, so no confidence and no
trust could have fixed it — but demoting the docs that never belonged in the
token band does. **Every pinned rank case is position-identical** across
`pre_split`, the shipped defaults, `split_off`, `perfect_pow_off`, `split_60k`
and `split_weak` (found 2/8, MRR 0.156 — a property of the SLICE, not of the
configs: four of the eight pinned ids are replaceable events superseded
upstream since the case was recorded, and the `Verified Human` pin is a
SPLICED MEMBER, which the store produces and a direct engine query like
`rankAb`'s cannot).
`split_60k` only halves the mirrors (12 of 50) and `split_weak` (4 000) collapses
the split rung onto the weak band, losing the distinction between "half the query
in a name" and "a bio mention"; 23 000 is the value that clears the page and
keeps the ladder.

### The live case, re-captured — and the 30392 is gone (2026-09-01)

A second read-only capture, asking for the declaration families BY KIND rather
than taking whatever a search returned, to check the corpus measurement above
against the case the report was actually about. It found that the case had
MOVED, which is the headline:

- **The relay holds nine kind-30392 events in total, every one of them with an
  empty title, and none matching `Verified Human`.** The Trusted List
  `eb75f8c7` this file's `rank_cases.json` row was written against is no longer
  there under that kind. The Tapestry service key now publishes 30382 cards and
  no lists at all.
- **The case is now SIX kind-30000 people lists and TWO kind-39089 follow
  packs**, all titled exactly `Verified Human`, signed by six humans (david,
  vinney, Edo and three others) rather than by a service.

So the people-list splicing is not a nice-to-have beside the Trusted List path
— on today's corpus it is the ONLY path that reaches the reported case, and the
30392 half of §13.1 is exercised by `MemberTrustIT`'s end-to-end case rather
than by any corpus we can capture.

**What staging answers today**, without this branch, People tab (`kinds:[0]`,
observer `460c25…065c`, 26 rows): `DotardTed 🇺🇸 :verified:` at #1, seven
badge-named accounts inside the top 22 (`Em :official_verified:` at #5 and #8,
`MaddestMax :antiverified:`, `Hermann Assmann :verified:`,
`Darnell Clayton :verified:`, `J. R. DePriest :verified_trans:`,
`Lesley Carhart :unverified:`), and **not one member** of the six lists that are
titled exactly what was searched for.

**The same corpus, replayed locally with this branch** (359 fresh events plus
the 10 961-event slice for corpus statistics, fed through the real write path):

| page | staging today | this branch |
| --- | --- | --- |
| People tab, `DotardTed 🇺🇸 :verified:` | **#1** | #4 |
| People tab, the two declaring `Em :official_verified:` | #5, #8 | **off the page** |
| the scattered `DotardTed` (one word in a name, one in a bio) | text 130 159 | **text 23 159** |
| Everything tab, the `Verified Human` lists | #1–4, #8 | **#1–5** |
| Everything tab, Wikipedia mirrors in the top 50 | **29**, from #12 | **3**, from #47 |
| Everything tab, scattered-match rows in the top 50 | **33** | **7** |

(The last three are `rankAb --dump` against `pre_split` and the shipped
defaults on the identical corpus, so they isolate §12.2 from everything else.)

**The People tab under the CURATOR's own lens** — david, who signed one of the
`Verified Human` lists — is the splice working on real data:

```
1  vinney…axkl   2  Nathan Day   3  david        4  Bill Cypher
5  Alex Gleason  6  Ghulam M.    7  Avi Burra    8  Shawn
9  YODL         10  marcan0     11  ManiMe      12  STIMD
```

Twelve profiles, none of which contains either query word — they are on the
page only because a list he curated named them. Under the observer above, who
never enrolled those signers, none of them appear: the gate holds, and a
stranger's list stays a stranger's list.

**The badge rule, visible on real data.** `:verified:` returns exactly the four
accounts wearing a DECLARED badge and nothing else; the bare word `verified`
returns accounts that actually say it. The corpus even supplies the control:
THREE profiles are named `Em :official_verified:`, two of which declare the
emoji in their tags and one of which does not. The two declaring ones are found
by `:official_verified:` and are gone from a `Verified Human` search; the third
keeps the run as the literal text it is. Same display name, opposite treatment,
decided by what each event says about itself.

Capture recipe (read-only, REQ only): the page three ways (lensed, People tab,
`include:spam`), then `kinds:[30392,30393,30394]` and
`kinds:[30000,39089]` asked for directly, then the `p` tags of everything that
came back as one `kinds:[0]` REQ for the members, then the provider's 30382s
for every pubkey in play, plus the observer's 10040.

### Whose trust places a spliced member — §13.1 (2026-09-01)

A Trusted List's member is not a text match, so `spliced_member` synthesizes a
score for it — and that score used to carry the trust of the KEY THAT SIGNED THE
LIST. Measured on staging under `observer:460c25…065c` by bisecting
`filter:rank:gte:N` per author:

| author | rank |
| --- | --- |
| the Tapestry service key signing the `Verified Human` 30392s | **0** (26 under the enrolling reader's own lens) |
| the kind-30000/39089 pins' signers (human curators) | 100 / 96 / 86 / 47 |
| the Wikipedia-mirror bot whose 27 pages took the page | 28 |

The write path never read enrolment that way: `TrustRecompute` stores an
enrolled provider's asserted rank AS the observer's trust in that subject, face
value, with the provider's own rank nowhere in it. §13.1 makes ranking agree —
(a) the list's own score for the member, (b) the member's own rank when the list
scored nobody, (c) neither, and only then the signer through the floor. Under
(a)/(b) a member is placed at `query(pointer_text) × wot_of(member_trust)`: the
band the POINTER earned with its words, times the curve over the member's own
number, which is the same shape as every organic hit on the page.

`MemberTrustIT` pins all three rungs, including the property that motivates
them: a tenfold change in `query(pointer_rel)` — the only number carrying the
signer's trust — leaves a scored member exactly where it was.

**What it costs (2026-09-01).** The hot path gains one JSON field read per
ranked hit (`text_score`, off a match-features object the client already parses
— `search` computes and serializes match-features per hit regardless) and
`wot_mult()` becomes an inlined call to `wot_of(user_score())`. A/B on one box:
`searchBench`'s self-fed 100k-note corpus, single-node Vespa in Docker,
`BENCH_SEARCH_REPS` 30, p50 per run, **four runs per variant, alternating
deploys** (a rank-profile-only change, so the corpus is fed once and never
re-fed):

| shape | before (3 runs) | after (3 runs) | median Δ |
| --- | --- | --- | --- |
| common term (~50k matches) | 172.0 / 176.8 / 183.4 ms | 198.0 / 176.6 / 174.0 ms | **−0.1 %** |
| common term limit=1000 | 214.5 / 214.5 / 215.0 | 247.2 / 229.0 / 214.7 | +6.7 % |
| text (single-phase) | 31.8 / 31.1 / 31.7 | 30.8 / 29.9 / 31.2 | −2.9 % |
| text2 (rerank 1000) | 37.5 / 36.3 / 41.6 | 36.7 / 38.1 / 38.5 | +1.6 % |
| rare term | 23.7 / 19.7 / 21.4 | 23.7 / 22.7 / 24.9 | +10.9 % (of 20 ms) |
| profile directory | 10.4 / 8.5 / 8.7 | 8.4 / 9.0 / 9.0 | +2.8 % |

Round 1 is excluded and the reason is worth recording: its `text` 43.0 ms and
`text2` 51.7 ms were a concurrent `compileTestKotlin` on the same box, not the
change — runs 2–4 land back on 30/31 ms, identical to `before`. What remains is
run-to-run variance of the same size as the deltas (one `before` run spans
214.5–215.0 while one `after` run hits 247), so the honest reading is that **the
change is smaller than this rig can resolve**. Don't measure a rank-profile A/B
while anything else runs on the box.

### The reader's own list, end to end (2026-09-01)

`rankAb` cannot show this and never could: the expansion lives in
`NostrSemanticsStore`, so a spliced row exists only on the store path. That is
what `storeDump` is for. Same 10 961-event slice, replayed through the store's
own write path, asked the way the relay asks:

```bash
VESPA_URL=http://localhost:8080 ./gradlew :benchmark:storeDump \
  --args="--search 'Verified Human' --observer f8ff11c7…a17a --limit 14"
```

| # | name / title | kind | author |
| --- | --- | --- | --- |
| 1 | `Verified Human` | **30000** | f8ff11c7 (the reader) |
| 2 | david | 0 | e5272de9 |
| 3 | Avi Burra | 0 | b83a28b7 |
| 4 | Jackthemimic | 0 | dd1f9d50 |

Three things are visible in four rows. The pointer is the reader's OWN NIP-51
people list, which before `SearchReferences.PEOPLE_LISTS` was an ordinary hit
that spliced nobody — on `--kinds 0` it was dropped on the way out and the tab
served nothing from it. The people behind it are its members. And their ORDER is
§13.1 rung (b) at work: NIP-51 has nowhere to put a per-member score, so each
member is placed by its own rank under this reader — 100, 98, 82 in the staging
tensors, which is the order they come back in.

**The gate, in the same run.** Under `observer:460c25…065c` — the observer this
slice was captured for, whose 10040 names a rank service and no list service —
the identical query returns three ordinary text hits and NO spliced rows at all.
The Tapestry key that signs the `Verified Human` 30392s is not one this reader
enrolled, so it unpacks nothing for them. Same corpus, same query, two lenses,
and the difference is entirely whose 10040 said what.

**What this slice cannot show.** It carries reputation cells for the observers
whose provider cards were captured, so a member with no card under the lens you
ask through is gated out before placement can be read — 4 rows here where
staging serves 21. Capture the lens you intend to measure (its 10040, and its
rank provider's 30382s for the authors involved), or read the ordering claims
off `MemberTrustIT`, which seeds its own trust.

### Recency in text ranking — the baseline the sweep has to beat (2026-08-22)

`event.sd` ships **`w_recency` 0.1** with a 30-day half-life on the trust
profiles (`w_recency_text`, the pure-text knob, stays 0.0);
`docs/recency-ranking.md` is the design. This is the *before* measurement the
weight was chosen against — **read-only, against the live staging relay**
(`wss://search-staging.brainstorm.world/`, observer `460c25…065c`, `kind 1`,
`limit 50`), ages in days at the time of the run:

| query | lens | p25 | median | p75 | older than 1y | newest hit on the page |
| --- | --- | --- | --- | --- | --- | --- |
| bitcoin | trust (`search`) | 919 | **1057** | 1138 | 49/50 | 144d |
| bitcoin | text (`text`) | 437 | 507 | 758 | 41/50 | 49d |
| bitcoin | `sort:recent` | 0 | **0** | 0 | 0/50 | 0.0d |
| nostr | trust | 948 | 1106 | 1164 | 49/50 | 337d |
| nostr | text | 574 | 851 | 1024 | 43/50 | 101d |
| lightning | trust | 888 | 955 | 1099 | **50/50** | 574d |
| lightning | text | 333 | 360 | 499 | 22/50 | 128d |
| coffee | trust | 789 | 1098 | 1155 | 49/50 | 208d |
| coffee | text | 374 | 442 | 501 | 38/50 | 118d |

The `sort:recent` row is the point: the same filter, the same trust lens, 50
same-day hits. Fresh, trusted, matching content exists in quantity — relevance
ranking simply never shows any of it, and a user who wants some has to give up
relevance entirely to get it. Under the default profile a whole page of
"lightning" is older than eighteen months.

`rankAb` now prints a **median top-10 age column** beside the positions, and
runs cases with an empty `expect` as age-only rows, so a recency config is
read on both axes at once — the age it buys and the pinned positions it must
not pay with:

```bash
./gradlew :benchmark:rankAb --args="--configs recency_off,recency_h30_w1,recency_h30_w2 --observer <hex> --now 1787408253"
```

`--now` pins the instant recency is measured against (it becomes
`query(now_secs)`), so a sweep is reproducible across days and a reported
ranking can be replayed at the moment it was reported. `--kinds 1` is not
optional for a recency sweep: a mixed page is profiles and titled notes whose
ages barely differ, so the weight reads as inert when the sweep is merely
measuring the wrong page (the band effect below).

#### The sweep, on a real staging slice (2026-08-22)

Reproduce it in three steps. The capture is READ-ONLY and out of band — no
test may point at a relay:

1. **Capture** (a plain NIP-01 REQ against the public relay, any client): the
   top-500 relevance page *and* the top-500 `sort:recent` page for each term,
   under `observer:460c25…065c`, plus the kind-0 hits for the ladder queries —
   4 596 events from 1 722 authors. Then the lens itself: the observer's kind
   10040, and the provider's kind 30382 cards for exactly those authors
   (`{"kinds":[30382],"authors":["7d7ffd…9377"],"#d":[…]}`), 1 722 of them.
   Two JSON arrays, which is all a capture needs to be.
2. **Feed** — the store's real write path, so `TrustProjection` rebuilds the
   same reputation tensors from those 10040/30382 events and the local cluster
   ranks the way the source cluster does:

   ```bash
   docker run -d --name vespa -p 8080:8080 -p 19071:19071 vespaengine/vespa
   VESPA_URL=http://localhost:8080 ./gradlew :benchmark:exportLoad \
     --args="/tmp/staging_events.json /tmp/staging_trust.json"
   ```

3. **Sweep** — `rankAb` as above.

**Result.** Median age of the top-10, half-life 30 d, body-band recall (one
match band, so recency is the only thing that *can* move it). Match counts
identical on every row — the `>= 1` multiplier cannot change recall, confirmed
on real data at every weight:

| `w_recency` | bitcoin | nostr | lightning | coffee | median page trust |
| --- | --- | --- | --- | --- | --- |
| **0.0** | 993 d | 1066 d | 1018 d | 973 d | 100 |
| 0.01 | 43 d | 4 d | 34 d | 106 d | 100 |
| 0.05 | 32 d | 0 d | 34 d | 106 d | 100 |
| **0.1** | 7 d | 0 d | 24 d | 2 d | 98–100 |
| 0.25 | 0 d | 0 d | 2 d | 1 d | 96–99 |
| 1.0 | 0 d | 0 d | 1 d | 1 d | 96–98 |

A **1 %** tilt moves a page from ~1000 days to ~40, because within a band the
trust curve saturates: the top-10 of a `bitcoin` page is all trust-98..100
authors whose scores span **0.0014 %**. The order was a near-tie; recency is
the first tiebreak ever offered it. Ordinary mixed queries at w = 0.1:
`zap` 1120 d → 525 d, `podcast` 979 d → 628 d, `privacy` 915 d → 746 d, with
**zero** position deltas across every pinned rank case at 0.05 / 0.1 / 0.25.

**The ladder check at the shipped weight** (re-run after the per-kind split was
dropped, so kind 0 now takes the boost too — the case the time-flat IT corpus
cannot see). Same slice, `recency_off` vs the schema's own defaults vs 0.25:
**every pinned position identical** (odell #5, Primal #1, MRR 0.171, found 2/7
on all three), while the pages that have fresh candidates move — "Odel"
−165 d, "primal.net" −195 d at 0.1, and "bitcoin" −396 d by 0.25. That is the
shape a recency weight is supposed to have: it reorders where age is the only
thing left to order by, and it is invisible where the ladder has already
decided.

**The half it does not fix, measured in the same run.** On those four terms the
HEAD of the mixed page does not move at any legal weight, and should not: the
top-10 all score `text_score ≈ 130 100` (the token band — kind-1 notes with the
word in their NIP-14 `subject`: "Bitcoin reserve", "Bitcoin phase"), while the
400 freshest matches top out at `4 001` (the weak band). A 236× gap; the
ladder ceiling is 5.65×. Page-one staleness on a common term is therefore two
problems, and this is the one that was a ranking accident rather than a
ranking decision. See `docs/recency-ranking.md` §4.3.

Paper calibration had put the candidate at `w = 1.0`. The run says that is 10×
too much — the same lesson `w_perfect_pop` learned the expensive way: trust the
run, not the arithmetic.

#### What the recency term costs (2026-08-22)

The first phase now reads `attribute(created_at)` for **every match**, so the
cost had to be measured, not argued. A/B on one box: `searchBench`'s 200 000-note
self-fed corpus, single-node Vespa in Docker, `BENCH_SEARCH_REPS` 40–60, p50 per
run, **three runs per variant, alternating deploys** — the variant is a
rank-profile-only change, so the corpus is fed once and never re-fed. "Without"
strips `* recency_mult()` / `* recency_mult_text()` from both phases of `search`
and from the text profiles, and drops the two new match-features.

| shape | with recency (p50, 3 runs) | without (3 runs) | Δ |
| --- | --- | --- | --- |
| **common term** (~50 k matches) | 338.7 / 344.4 / 336.2 ms | 335.4 / 328.6 / 324.4 ms | **+3.2 %** (≈ +10 ms) |
| common term, limit 1000 | 399.2 / 392.9 / 403.6 ms | 387.7 / 394.3 / 375.2 ms | +3.3 % |
| two words (~1 k matches) | 51.7 / 47.0 / 47.0 ms | 46.6 / 49.7 / 49.2 ms | — |
| text profile, single-phase | 47.9 / 48.3 / 43.3 ms | 43.9 / 46.6 / 45.5 ms | — |
| rare term / short word / misspelled | 5–23 ms | 5–20 ms | — |

Only the match-heavy shape separates: every "with" run sits above every
"without" run on `common term`, which is what a per-match cost looks like. On
everything lighter the difference is 1–4 ms and inside run-to-run variance —
the honest reading is "≲ 3 % where it scales with the match set, unresolvable
elsewhere".

**Rejected micro-optimization**, measured the same way: folding
`fabs(...)/86400 / max(1, H)` into a single divide by `max(86400, 86400·H)`
(337.98 / 342.23 ms against 336.25 / 338.65 / 344.44 for the shipped two-divide
form) buys **nothing**. The cost is not the arithmetic, so the readable form —
where `event_age_days()` names its own unit — stays.

**Setup note:** `searchBench` talks to `VespaEventIndex` directly and does NOT
auto-deploy. Point it at a cluster that already has the app (`VespaEventStore.open`,
`exportLoad`, or a `prepareandactivate` POST); against a config server with no
application it retries the first document read and looks hung.

### `search_text_gram` — what the body's partial-word reach costs (2026-08-15)

Measured on **26 000 real events pulled from `search-staging.brainstorm.world`**
— 6 000 kind 30023 long-form articles (12.1 MB of body text, median 1 178 chars,
p90 5 368, max 99 191) plus 20 000 kind 1 notes — fed to a single-node Vespa 8
running the shipped `event.sd`. Mean ms/query over a 10-query mix (single-word,
as-you-type partials, and 2–4 word queries), 30 interleaved sweeps per variant,
warm. Interleaving matters: an A-then-B run on this box produced a *negative*
delta on one query, which is drift, not a result.

| variant | median ms/query | p90 | vs today |
|---|---:|---:|---:|
| body net OFF (behaviour before this column) | 11.53 | 12.41 | — |
| **body net ON, trigram phrase (shipped)** | **13.65** | 14.61 | **+18.3 %** |
| body net ON, AND-of-trigrams | 13.88 | 14.61 | +20.3 % |

Two things this settles:

- **The body net costs +18.3 % (+2.11 ms/query).** That is the price of the
  whole feature, and it is the same order as the existing gram nets — stripping
  *every* gram clause was measured at ~19–20 % of multi-word latency at 45k
  docs, and this adds one net over the single largest text column. Recall rises
  with it (`testin` 82 → 126 hits, `bitco` 161 → 320), so part of the cost is
  work that is now finding results it previously missed.
- **The phrase matcher is FREE — 1.7 % faster than the AND net** over an
  identical recall surface. Positional postings are larger, but the candidate
  set is far smaller, and on real data the second effect wins. So the 0.0 %
  false-positive rate (vs up to 4.0 % for the AND net on long bodies) costs
  nothing in latency. There is no precision/latency trade to weigh here; the
  only trade is whether to have a body net at all.

Corpus scale caveat: 26k documents, where fixed per-query overhead still
dominates, so read the **absolute** +2.11 ms rather than the percentage. Re-run
at 45k+ before treating the percentage as a planning number.

**At production scale the "free" verdict does not hold** (#161, measured on
`search.brainstorm.world`, ~445M events, 2026-10-08). For `tarantella`, alone
on `search_text_gram`: the 8-trigram phrase took **2.4 s** to match 1,408
documents, while the AND of the same trigrams took 64 ms to match 1.49M. Every
other clause of the word group together took 39 ms, and the phrase added 69
documents (+3.6 %) to the 1,890 they found. The position checks run on every
document holding all the trigrams, so the cost follows that candidate set, not
the result.

A kind filter does not bound it either: Vespa drives an AND from its smallest
estimate, and kind 0's 60M documents outnumber the phrase's rarest trigram, so
`kind = 0 and <phrase>` still paid **1.77 s, for 0 matches**. Kind 0 never
carries `search_text`, so the compiler now omits the phrase on a query whose
kinds are all body-less (`EventYql.BODYLESS_KINDS`, kind 0 alone, pinned
by `SearchExtractorsTest`). That is fix 1 of #161. The phrase's cost on body
kinds (1-5 s per notes or long-form filter) is still open there.

### Edge n-grams instead of the body phrase — prototype A/B (#161, 2026-10-08)

The prototype (`EdgeText`, `search_text_edge`, `EventQuery.bodyEdgeMatching`,
default off) indexes every body word also as its prefixes (4-20 characters,
accent-folded, camel-case parts and Latin runs glued to CJK included) in a FED
index field, so a partial word is one term lookup instead of the trigram phrase.
It trades mid-word reach for a cost that follows the answer, not the corpus.

**Corpus:** 447,638 real events captured read-only from `search.brainstorm.world`
(404,840 kind 1 notes plus 42,798 long-form 30023/30024/30818/30040/30041,
observer-lensed), fed through `exportLoad` in three equal chunks to a single-node
`vespaengine/vespa:latest` on a 4-core / 15 GB box. Same corpus and chunk order
for both schemas, nothing else running during a timed feed. Query timings are
`bodyEdgeProbe`: engine `querytime`, median of 7 after a warm-up pass, at 1 ms
resolution, measured after a flush at each corpus size.

**Query cost (ms) — the phrase grows with the corpus, the edge term does not.**
Clause alone (unranked, `hits=0`) and the store's whole ranked query (`limit 10`):

| kinds | word | phrase 149k → 298k → 448k | edge 149k → 298k → 448k | store phrase → edge at 448k |
|---|---|---|---|---|
| notes | tarantella (0 matches) | 4 → 6 → 6 | 1 → 1 → 1 | 8 → 4 |
| notes | government | 5 → 9 → 10 | 1 → 1 → 2 | 16 → 6 |
| notes | inflation | 4 → 8 → 9 | 1 → 1 → 1 | 13 → 7 |
| notes | presidente | 10 → 15 → 13 | 2 → 2 → 1 | 24 → 10 |
| notes | nostr | 9 → 6 → 19 | 3 → 2 → 2 | 34 → 27 |
| long-form | government | 4 → 10 → 10 | 1 → 1 → 1 | 17 → 7 |
| long-form | presidente | 5 → 13 → 13 | 1 → 1 → 1 | 19 → 5 |

At this size every query is milliseconds, so read the SLOPE, not the absolute:
the phrase roughly doubles across a 3× corpus, even for a word with no match at
all, while the edge term stays at 1-2 ms. Production is ~1,000× larger, where the
same phrase measured 2.4 s. That ratio is not proven here and needs a run on a
larger cluster before anyone plans on it.

**Recall given up** (phrase-only documents at 448k, notes; a 400-document sample
classified by the token holding the word):

| word | phrase matches | lost | of the sample: URL | hashtag | mid-word |
|---|---|---|---|---|---|
| bitcoin | 20,322 | 107 (0.5%) | 84 | 2 | 21 |
| nostr | 80,134 | 458 (0.6%) | 162 | 220 | 18 |
| photography | 2,519 | 247 (9.8%) | 18 | 224 | 5 |
| music | 3,358 | 194 (5.8%) | 139 | 44 | 11 |
| time | 23,012 | 4,869 (21%) | 191 | 8 | 201 |
| ligh | 7,108 | 3,357 (47%) | 26 | 4 | 369 |

Whole words lose under 1-10%. Most of what is lost is a word inside a URL
(`nytimes.com`, `loveisbitcoin.com`) or inside another word (`sometimes`,
`highlight`, `glove`), which is arguably noise. The real loss is **lowercase
compound hashtags** with the word at the end (`#asknostr`, `#grownostr`,
`#astrophotography`): no boundary to split on. The edge term found almost
nothing the phrase did not (0-3 documents per word).

An earlier derivation lost two more classes, now fixed: a Latin word glued to
Japanese (`Nostrを使って`, so runs split at script changes) and camel-case
hashtags (`#AskNostr`, `#70sMusic`, so camel parts are indexed too).

**Write and storage cost, both columns fed** (full corpus):

| | baseline (phrase only) | prototype (phrase + edge) |
|---|---|---|
| feed wall time, 3 chunks | 708 s | 777 s (+9.7%) |
| proton peak RSS while feeding | 2,661 MB | 3,059 MB (+15%) |
| `search_text_gram` index | 730 MB | 730 MB |
| `search_text_edge` index | — | 406 MB |
| document store (summary) | 1,039 MB | 1,373 MB (+334 MB) |

The edge index is 56% of the gram index, but a FED field is also stored in the
document store, which costs nearly what the index saves. Swapping one column for
the other is therefore roughly disk-neutral (index −324 MB, doc store +334 MB).
Its feed cost was not measured on its own: dropping the gram field removes
Vespa-side indexing work, so +9.7% is an upper bound.

**Hashtags get every substring (same day, same corpus, a fresh reload).** A body
hashtag up to 40 characters now feeds every substring of 4+ characters into the
same column, so the query side is unchanged and `nostr` reaches `#asknostr`.
At 448k, in the same run:

| kinds | word | clause phrase → edge (ms) | store phrase → edge (ms) | lost before → after |
|---|---|---|---|---|
| notes | nostr | 16 → 4 | 44 → 36 | 458 → 205 of 80,134 |
| notes | photography | 5 → 1 | 10 → 7 | 247 → 21 of 2,519 |
| notes | music | 4 → 1 | 8 → 5 | 194 → 150 of 3,358 |
| notes | presidente | 17 → 2 | 26 → 12 | 17 → 17 of 13,134 |
| notes | government | 10 → 1 | 15 → 8 | 11 → 4 of 3,033 |
| long-form | presidente | 14 → 2 | 18 → 5 | 0 of 50 |

No hashtag is among the sampled misses for any word any more. What the edge
column still misses is a word inside a URL (`nostr` 186 of its 205, `music` 139
of 150) or inside another word (`sometimes`, `highlight`, `glove`). The column
grew from 406 MB to 439 MB (+8%) and the document store by 26 MB. Feed time was
267 s / 260 s for chunks 2 and 3, against 250 s / 240 s without hashtag
substrings and 220 s / 207 s for the baseline. Chunk 1 (363 s) ran straight after
a Docker daemon restart and is left out of the comparison.

**After the code audit (same day).** Feeding the column is now opt-in
(`VESPA_BODY_EDGE=1` on the loader, so every number above needs it to
reproduce), with its own write and read schema fallbacks, and
`NostrSemanticsStore.backfillBodyEdge` re-feeds a corpus written before it.
Two changes touch what is fed: words keep their combining marks (a body typed
in decomposed form split "Lázaro" into "La" + "zaro"), and a document is capped
at 16,384 elements with 32 fully expanded hashtags. One real article had fed
205,151, and 6 of the 42,798 long-form documents exceeded the cap. A fresh
reload with both changes: edge index 432 MB (439 MB before), proton peak RSS
2,802 MB (2,983 MB), and recall identical on every sampled note word. Long-form
"nostr" lost 5 instead of 2 and "bitcoin" 3 instead of 2, the cap trimming the
tail of the largest articles. The edge clause still measured 1-3 ms against
4-21 ms for the phrase.

Not yet done: a run at a scale where the phrase costs what it does on production,
and `RankRegressionIT`/`SearchBodyGramIT` with the flag on (the mid-word cases
there fail by design).

### The write path's own derivation, and what a NIP-30 badge costs (2026-09-01)

`extractBench` times `SearchExtractors.extract` and nothing else — no Vespa, no
HTTP. Every other bench here measures a round trip in milliseconds, which hides
everything the JVM does on the way in; a batch feed runs this 500 times between
round trips. Corpus: the same **10 961-event staging slice** the split-rung work
used (16.5 tags and 5 880 content chars per event, median 501, p99 104 202).
Medians of 15 rounds after two warm-up passes.

| stage | ns/event | share |
|---|---:|---:|
| `--stage upstream` — quartz's per-kind decomposition alone | 3 573 | 37 % |
| `--stage emojis` — the NIP-30 declaration lookup | 129 | 1 % |
| the rest: `VespaText.sanitize` over every derived field, plus the joins | ~5 825 | 61 % |
| **`--stage full`** — what an ingest actually pays | **9 527** | |

It read 16 264 ns before the sanitize fast path below (~12 300 of it in that
last row). Two things this settles:

- **Sanitization is the write path's derivation cost.** It was 73 % of it, and
  after a 2.5x fix it is still 61 %: the work is proportional to TEXT, and this
  corpus averages 5 880 content characters per event. Anything wanting a faster
  ingest looks there, not at extraction.
- **A badge nobody declares costs 129 ns.** SEVEN of the 10 961 events declare
  an emoji (0.06 %), so that is what the feature costs a real corpus. An
  allocation-free `any {}` guard in front of `emojis()` measured 165 ns, i.e. no
  better: the list `mapNotNull` builds never escapes, so the JIT does not
  allocate it. The guard was reverted.

**`--badges N` is the corpus that does not exist yet** — every event wearing N
declared badges, worn in its indexed text, which is what a Mastodon bridge could
produce. There the SHAPE of the rewrite is the whole cost (both columns measured
against the same post-fast-path baseline):

| rewrite | 1 badge/event | 3 badges | 10 badges |
|---|---:|---:|---:|
| `replace()` per code + a `Regex` space-collapse | 54.2 µs | 63.5 µs | 114.6 µs |
| **single pass, colon to colon (shipped)** | **14.5 µs** | **16.9 µs** | **15.9 µs** |

The per-code shape walks the field twice per code and then hands the whole field
to a regex engine, so it grows with the badge count; the single pass does the
removal and the space-collapse together and is FLAT in it (5-7 µs over the
9.5 µs no-badge baseline, all of it the one extra walk), while returning an
untouched field as itself, uncopied. Neither is visible on the real corpus —
this is insurance against a corpus that changes shape, bought at no cost to the
one we have.

### Live-gate words: read once per event, not once per subscription (2026-11-23)

Every live subscription has its own `LiveGate`, and each searching one checks a
matching event's words. Before, every gate read them on every call — the
extraction, the join, the lower-casing and the tokenization — so a note reaching
N open NIP-50 feeds paid that N times on the fan-out path. The store's gates now
share one `mapping/LiveWords`: the words of the last event each thread asked
about, found by identity (quartz's `LiveEventStore` hands every subscription
the same `Event`; `LiveGateTest` pins that through its real fan-out).

`liveGateBench` walks two sets of the same gates the same way, each event through
every gate as fan-out walks them: the store's own gates, sharing the memo (the
first gate reads the words, every other gate is a hit), and the same filters built
around the plain uncached read (`LiveWords.read`, through the store's internal
`liveGateWith`), which is what each gate paid per call before. Both sets must give
every (gate, event) the same answer or the run fails. 2,000 synthetic notes (mean
216 content chars), anonymous one-word `kinds:[1]` searches, `admitsNow`, medians
of 7 interleaved rounds after a warm-up, on a 4-core cloud container, two runs
(2026-11-23; another build was running on the machine, so absolute times are
noisier than the ratios):

| gates | words per gate | shared | |
|---:|---:|---:|---:|
| 1 | 1.6-2.5 µs/event | 1.6-2.6 µs/event | 1.0x |
| 10 | 20.4-20.5 | 3.2 | 6.5x |
| 100 | 194-205 | 14.7-14.9 | 13.0-13.9x |
| 500 | 1,016-1,108 | 66.8-74.2 | 13.7-16.6x |

An earlier version of this table read 15.8-16.5x at 100 gates and 16.9-18.6x at
500: its baseline walked the same memoized gates gate-major, so every call was a
memo MISS — the uncached read plus the ThreadLocal store, the entry allocation and
the miss counter — which charged the memo's own bookkeeping to the cost it
replaced and overstated the speed-up.

What is left (~0.1 µs per gate) is each rule's own `Filter.match` and its terms
scanned against the words, per gate by nature. Not measured: a real note corpus
(no kind-1 capture ships here; `--corpus` takes one), or the relay under
`live-feeds.mjs`. The memo holds nothing that would pin past 32 Ki chars —
the event's content and tags plus the text its words came from
(`LiveWords.MAX_MEMO_CHARS`): a long-form article, or a short note carrying
thousands of tags, streamed live is still read per gate, as before.

### `VespaText.firstIllegalCodePoint`: reading a char before a code point (2026-09-01)

The loop above is the hottest on the write path: every stored event runs it over
its whole `content` and every tag value (`firstIllegalField`, the admission
check) and again over each derived search field (`sanitize`), so a kind 1 pays
it at least twice over the same text. On this corpus NOTHING is ever rejected —
0 of 10 961 events carry an illegal code point — so the scan always runs to
completion and no early exit ever helps.

Measured over **64.5M characters of that corpus's real content** (47 % pure
ASCII, 13 % carrying astral emoji), one variant per JVM to keep C2's profile
from leaking between them, best of 8 rounds after 4 warm-ups:

| variant | all | ASCII-only | non-ASCII |
|---|---:|---:|---:|
| `codePointAt` per character (before) | 1.96 ns/char | 1.76 | 2.10 |
| **read a CHAR first, code point only outside `[0x20, 0xD800)`** | **0.77** | **0.40** | **0.78** |
| branch-free band accumulator, precise pass on trip | 1.29 | 0.86 | 1.32 |
| the same fast path with surrogate pairs decoded by hand | 0.72–0.84 | 0.32–0.52 | 0.61–0.84 |

**2.5x, from one branch** (509 → 1 294 MB/s; 4.4x on ASCII-only text). The fast
band is storable BY CONSTRUCTION — every rule `isStorable` can reject on lies
outside it — so this is not a heuristic that trades correctness for speed, and
`isStorable` stays the single place the rules live.

The two rejected variants are the interesting part. **Branch-free is SLOWER**:
accumulating a band test over every char cannot early-exit and, on the 67 % of
strings that are not pure ASCII, pays a second precise pass — the branch it
removes was predicted almost perfectly anyway. **Hand-inlining the surrogate
decode is inside the noise**: it won by 8-20 % in one run and lost in the next,
which is JVM-to-JVM variance, and it costs a second copy of a table verified
against a live engine code point by code point. Not a trade worth making for a
number that does not reproduce.
## Where a common word's seconds go (`searchTrace`, 2026-09-01)

Reported: on the production relay (~211M events, 132M kind 1s) a NIP-50 search
for **bitcoin** takes 5-6s and **nostr** takes 19s, while a rare term answers in
130ms. `rankAb` measures ranking QUALITY, `searchBench` measures whole shapes and
`traceProbe` dumps plans for FILTER shapes — nothing here could say which half of
a slow search was slow, so **`searchTrace`** was written for it: it takes
[`EventYql`]'s own assembled query (byte-identical to production's, the rule
`rankAb` already follows), then re-times it with one clause family ABLATED at a
time and on each rank profile in turn. Ablations are measurements, not proposals
— every row prints `totalCount` beside its latency, because a variant that got
fast by matching less is not a speedup.

```bash
VESPA_URL=http://localhost:8080 SEARCH_OBSERVER=<hex> \
  ./gradlew :benchmark:searchTrace --args="bitcoin nostr"
# SEARCH_KINDS/SEARCH_LIMIT/SEARCH_REPS; SEARCH_YQL=1 prints every variant's YQL;
# TRACE_LEVEL=5 adds Vespa's optimized blueprint with per-branch cost.
```

### 1. What the relay actually does (read-only, against staging)

Plain NIP-01 REQs through `wss://search-staging.brainstorm.world/`, observer
`460c25…065c`, `kind 1`, `limit 50` unless noted, medians of 3:

| shape | p50 | what it isolates |
| --- | ---: | --- |
| `bitcoin` | **4.9 s** | the reported query |
| `nostr` | **19.2 s** | the reported query, worse |
| `nostr` limit **1** | 19.4 s | — |
| `nostr` limit **500** | 23.0 s | — |
| `nostr relay` (two words) | 2.9 s | AND'ing a second word |
| `zzqxwv` (rare) | 0.13 s | everything that is NOT the match set |
| `"nostr"` quoted (phrase only, no fuzzy word group) | 10.5 s | the loose matchers' share |
| `nostr sort:rank` | 17.0 s | a different, simpler text ladder |
| `nostr sort:recent`, limit 50 (`recency_gated`, match-phase) | **0.50 s** | matching WITH the newest-N cut |
| `nostr sort:recent`, limit 1500 (still under the band) | 1.4 s | the cut, one page deeper |
| `nostr sort:recent`, limit 2500 (`recency_gated_exact`, full scan) | **14.5 s** | matching with NO text ranking |
| `bitcoin sort:recent`, limit 50 / limit 2500 | 0.46 s / 5.4 s | the same pair, cheaper term |

Three things fall out, and they redirect the whole investigation:

- **The limit is irrelevant** — 19.2s at limit 50, 19.4s at limit 1, 23.0s at limit 500. So it is not
  summary fetch, not the second phase, not the store's own expansion round trips.
  The rare-term row is the ceiling on all of those together: **130ms**.
- **The cost is the match set.** One common word is 19.2s; the same word AND'd
  with a second is 2.9s.
- **Both halves scale with it.** `recency_gated_exact` gates and scores every
  match by `created_at` with no text signal at all: 14.5s of the 19.2s is
  matching, and the text cascade is the ~5s on top. And the ONLY shape that is fast —
  `sort:recent` under the match-phase band, 0.50s — is fast because it stops
  looking at most of the match set, which relevance ranking cannot do.

### 2. Reproducing it locally (the corpus this was measured on)

A synthetic corpus cannot stand in: the question is about real word frequencies,
real bodies and a real web of trust. Captured READ-ONLY from staging and fed
through the store's own write path with `exportLoad` — **360,507 events**
(219,910 kind 1, 64,986 kind 0 profiles, 9,999 kind 30023 long-form) plus the
observer's real lens (its kind 10040 and the provider's 65,611 kind 30382 cards,
which `TrustProjection` turns into 65,612 reputation documents). Note that this
relay answers a lens-less filter with NOTHING, so every capture REQ carries
`search: "observer:<hex> sort:recent"` and pages backwards on `until`.

At that scale the same shapes land at 42ms (bitcoin, 12,215 matches) and 48ms
(nostr, 40,395) — ~400x under production, which is what 600x fewer documents
buys. The RATIOS hold, and they are what the tool reads.

### 3. Where the time goes (`searchTrace`, kind 1, limit 50, p50 of 7)

| variant | bitcoin | vs full | nostr | vs full |
| --- | ---: | ---: | ---: | ---: |
| **FULL (as production)** | **42 ms** | — | **48 ms** | — |
| `profile=text` (no trust multiply) | 29 ms | −31% | 36 ms | −25% |
| `profile=recency_gated_exact` (no text ranking) | 23 ms | −45% | 25 ms | −48% |
| −bodygram (`search_text_gram` phrase) | 28 ms | −33% | 40 ms | −17% |
| −namegram (name/display/primary AND nets) | 30 ms | −29% | 46 ms | −4% |
| −textgram (about/secondary AND nets) | 27 ms | −36% | 44 ms | −8% |
| −allgram | 21 ms | −50% | 37 ms | −23% |
| −fuzzy | 29 ms | −31% | 47 ms | −2% |
| −prefix | 27 ms | −36% | 44 ms | −8% |
| −profilecols (the kind-0 columns) | 30 ms | −29% | 44 ms | −8% |
| exact index columns only | 20 ms | −52% | 35 ms | −27% |

And Vespa's own optimized blueprint, whose `abs_cost` apportions the matching
half branch by branch (`TRACE_LEVEL=5`):

| branch | bitcoin | nostr |
| --- | ---: | ---: |
| whole query | 1.786 | 2.529 |
| the word group (OR of every matcher) | 1.547 | 2.190 |
| — index columns (10 exact terms + 5 AND-gram nets + the body phrase) | 0.623 | 1.242 |
| — of which the `search_text_gram` trigram PHRASE alone | 0.068 | **0.305** |
| — the 6 near-attribute clauses (4 prefix + 2 fuzzy) | **0.572** | 0.452 |
| — of which `affil_tokens` prefix alone | 0.264 | 0.259 |
| `kind in (1)` | 0.125 | 0.177 |

Two branches stand out and they are different ones per term: the body's trigram
phrase net dominates a long common word (`nostr`, 12% of the whole plan), and the
attribute prefix/fuzzy clauses dominate `bitcoin` (32% between them, with the
`affil_tokens` prefix the single most expensive branch in the query). A prefix hit
on a fast-search attribute costs roughly **10x per hit** what an index term does.

**Nothing in that list is droppable.** Each family carries recall a query cannot
get any other way — as-you-type prefixes, the typo budget, infix/CJK reach into
bodies — and the ablation rows are the price list, not a proposal. The `−profilecols`
row is the closest thing to free lunch here (a `kinds:[1]` REQ can never match a
column only a profile event fills) and it is deliberately not taken: which kinds
fill which columns is decided UPSTREAM in Quartz's `SearchFieldExtractor`, and a
copy of that table here would be a silent recall outage the day a kind moves.
The one exception is narrower on both counts: the body phrase is dropped for
kind 0 alone (`EventYql.BODYLESS_KINDS`). A test fails the build if kind 0
ever extracts a body, and a stale entry would lose only partial-word body reach,
because the exact `search_text` clause still runs. It was bought by a 1.77 s
clause matching nothing at production scale (see the `search_text_gram` section).

### 4. What was changed: the match threads

That leaves the one lever that cuts both halves at once and changes no answer —
splitting the query across match threads. It had been off (`numthreadspersearch`
1) on the reasoning that a relay serves MANY concurrent queries rather than one
big one, so a thread spent on parallelism is a thread another query could have
had. That reasoning is right about the shapes it was written for and wrong about
this one, which is the only shape in the store whose cost neither the corpus nor
the request can bound.

So the config value is now a **ceiling** (4), spent by relevance searches only:
`EventYql` sends `ranking.matching.numThreadsPerSearch=1` on everything else —
plain recall, both match-phase profiles, counts, groupings and the snapshot walk
— which is exactly the traffic the old rationale was about. The match-phase pair
has a second reason to stay single-threaded: their `max-hits` cut is a per-node
depth this client MIRRORS to decide which limits it may serve, and a query is not
the place to find out whether the engine applies that cut per node or per thread.

Measured on the 360k corpus above, 4-core container, query instant pinned:

| term | 1 thread | 2 threads | 4 threads |
| --- | ---: | ---: | ---: |
| bitcoin | 44.6 ms | 29.3 ms | **25.1 ms** (−44%) |
| nostr | 84.3 ms | 51.0 ms | **44.1 ms** (−48%) |
| lightning | 23.9 ms | 17.8 ms | 17.0 ms (−29%) |
| zap | 12.8 ms | 10.7 ms | 10.1 ms (−21%) |

The page is **byte-identical** at every thread count on `search` — same ids, same
order, same relevance to six decimals — across 20 terms at both page depths;
`MatchThreadPageIT` pins it against a real Vespa. And the throughput the old
comment was protecting, measured directly (8 concurrent clients hammering those
four terms, 20s per arm):

| threads | queries/sec |
| ---: | ---: |
| 1 | 85.0 |
| 2 | 82.9 |
| 4 | 81.8 |

**−3.8% throughput for roughly half the latency of the slowest thing this store
serves.**

**PIN THE QUERY INSTANT WHEN YOU A/B THIS.** The first run of the thread sweep
reported pages that "differed" at 2 and 4 threads, and the differences were the
wall clock: without `query(now_secs)`, `recency_mult()` moves between arms and
re-orders near-ties. Production always stamps it (`EventQuery.nowSecs`, one
instant per REQ), so pinning it is not a test artefact — it is what production
does, and A/Bing without it measures the clock.

**Ties are the edge of the claim.** On `text` — pure relevance, `w_recency_text`
0, so nothing separates documents in the same band — 17 of those 20 terms return
a different page at 4 threads. Every one of those differences is a TIE: the score
SEQUENCE is identical to six decimals and only which equally-scored document
holds a tied slot moves. Nothing defines that order today either (it is already
unstable run to run as the corpus ages), and the trust-multiplied default profile
separates its scores well enough that the question does not arise there. A store
that wants a stable `sort:text` page needs a client-side tiebreak, not fewer
threads.

### 5. What is left, and what it would cost

The floor for this shape is unchanged: an exact top-K over a match set of
millions has to visit every match. Everything that would beat it stops being
exact —

- **A match-phase or `weakAnd` on the relevance profiles.** This is what makes
  `sort:recent` 40x faster than `search` on the same match set. It is also
  precisely "different results", which is what the brief excluded.
- **A cheap first phase, full `relevance()` in the second** — the shape `text2`
  already carries and `search` does not. Same trade in a milder form: the page is
  only the same while the cheap phase selects the same rerank window.
- **Gating on trust before the text cascade instead of after it.** This one is
  provably result-preserving and is the most promising thing left. `wot_mult()`
  maps a below-floor author to 0 and `rank-score-drop-limit` deletes the hit — so
  under the production floor (`min_rank` 2) a large share of every match set is
  fully text-scored and then thrown away. A scalar `max_rank` on the REPUTATION
  document ("the best rank any observer gives this author"), imported the way the
  trust tensors already are, bounds that from above: a hit the gate keeps for any
  observer has `max_rank >= min_rank`, so nothing the query would have served can
  be excluded, and an author with no reputation document at all reads 0 — which is
  exactly what the gate does with them today. It costs no event-side write
  amplification (the field rides on the parent `TrustRecompute` already rewrites),
  and `include:spam` lowers the floor to 0, where the clause is a no-op. What it
  CANNOT do is shrink the posting walk: an imported attribute has no posting list,
  so it filters rather than drives, and the saving is bounded by the ~28-45% of
  the query that is text ranking. Worth its own diff, its own integration gate,
  and a measurement of what share of a real match set the floor actually drops.

### 6. The trust descent: built 2026-09-03, removed 2026-09-07

It was built, shipped behind `VESPA_TRUST_DESCENT`, measured on staging, and
removed. **Section 5 above already contains the reason it could not work**, in
its own words: *"an imported attribute has no posting list, so it filters
rather than drives"*. The descent was built on the assumption that
`author_max_rank >= T` would DRIVE the match — walk the trusted authors'
documents and check the word, instead of the word's postings. It cannot,
because the field was imported from the reputation parent, and Vespa resolves
an imported attribute through the reference at match time.

Measured on staging (343.8M events, 162.7M kind-1), `ranking=unranked`:

| query | matches | time |
| --- | --- | --- |
| text only | 3,624,868 | 69-95 ms |
| text + `author_max_rank >= 90` | subset | **1.06-1.19 s** |
| `author_max_rank >= 90` alone | 46,102,622 | 2.20 / 2.20 / 2.21 s |

Adding the rung to a real match set is **15x slower**. End to end through the
relay, ranked NIP-50 with the descent on was 1.6-4x slower on every query it
exists to accelerate (`bitcoin` 3.1s -> 13.3s), with identical result counts —
correct, and slower.

Two further findings, either of which sinks it on its own:

- **The rung had already lost its selectivity.** The design assumed authors at
  rank >= 90 wrote 0.5% of notes. Measured: **21.6%** (35.2M of 162.7M), 43x
  off. `max_rank` is a MAXIMUM over all observers, so it saturates upward as
  the graph fills in — with every author scored it approaches useless.
- **The match set was never the bottleneck.** Matching 3.6M documents costs
  ~80ms; bm25-scoring them costs ~820ms. `match-phase` — already in this
  schema, on an ordinary `created_at` attribute — bounds what reaches the
  scorer and runs in 45-52ms. That is where the win is, and it needs no
  imported field, no backfill and no write amplification.

The exactness argument the descent was built on is still good thinking and is
preserved in the git history (`TrustDescent.kt`, its KDoc, and
`TrustDescentTest`): a rung is exact when the page's K-th hit outscores the
ceiling any excluded author could reach. It just needs an attribute the engine
can seek, and a statistic that still discriminates.

Full record: NosFabrica/vespa-eventstore#129.

## What a NIP-45 COUNT was really doing (2026-09-01)

Measured while pricing the search above, and it inverted the expected order: on
the production relay a COUNT cost **15x the search it summarizes**.

| term | search (limit 50) | COUNT | excess |
| --- | ---: | ---: | ---: |
| bitcoin | 4.9 s | **76.0 s** | 71.1 s |
| nostr | 19.2 s | **84.7 s** | 65.5 s |

The engine was not the culprit — against a local Vespa the grouping count runs at
**0.5x** the search on the identical match set, which is what "no ranking" should
cost. The giveaway is in the table: `nostr`'s match set is three times
`bitcoin`'s, yet the EXCESS is the same on both rows. What the extra minute
bought was documents, not matching — 100,000 of them at ~0.7 ms each, because the
relay stamps `limit: 100000` on a COUNT and the store was answering with

```kotlin
q.isRanked() -> index.rawSearch(q).size
```

A full document summary per counted event — `id, pubkey, created_at, kind, tags,
content, sig, owner` — over the wire and through the JSON decoder, to produce an
integer. Confirmed from outside by the answer's own shape: the same COUNT filter
returns exactly its limit, every time.

| COUNT `bitcoin` with limit | answer |
| ---: | ---: |
| 10 | 10 |
| 100 | 100 |
| 1000 | 1000 |
| 5000 | 5000 |

That part is NOT a bug — **STORE-C01** makes a count honour its filter's limit
(`count(Filter(kinds=…, limit=10))` is at most 10 in Quartz's reference store
too), so the store was contract-correct and the uninformative answer is the
relay's injected limit. The waste was how it got there.

### The fix: `totalCount` is already net of the gate

Counting could not use the unranked grouping, and for a real reason: the grouping
counts the UNGATED match set, while a trust-lensed REQ serves less than it matches
(`wot_mult()` maps a below-floor author to 0 and `rank-score-drop-limit` deletes
the hit). But the response's own `totalCount` has that subtraction already
applied. Measured on the 360k-event corpus with its real 65k-pubkey web of trust:

| `min_rank` | `totalCount` at `hits=0` | documents actually served | time |
| ---: | ---: | ---: | --- |
| 0 | 12,215 | 12,215 | 39 ms → 4,559 ms |
| 20 | 4,950 | 4,950 | 37 ms → 395 ms |
| 60 | 2,623 | 2,623 | 32 ms → 247 ms |
| 95 | 530 | 530 | 29 ms → 67 ms |

Exact at every floor, on every term, for **117x less** — and zero documents cross
the wire. So a ranked count is now the same query with `hits=0`, and the answer
is unchanged (`EventYql.countProfileOf`, `VespaEventIndex.count`).

Two profiles must not answer this way, and they split for opposite reasons — a
**match phase caps `totalCount`** (the same 10x+ undercount `buildCount` avoids by
omitting `order by`):

- `recency` gates nothing, so the unranked grouping already counts it exactly.
- `recency_gated` does gate, so it counts on its full-scan twin
  `recency_gated_exact` — same gate, no cut.

`SearchCountIT` pins all of it against a real Vespa, in pairs: the count must
equal the page the same query serves, AND be strictly smaller than the raw match
set wherever the floor bites. The second half is the anti-regression — a grouping
count would pass the first and fail the second.

**Latent hazard found on the way, not yet fixed.** A searching COUNT with no
limit at all asks for `unboundedHits` = `Int.MAX_VALUE` hits. `VespaEventIndex`'s
own comment records what that does on multi-node dispatch: "Requested array size
exceeds VM limit", crash-looping the jdisc container (observed 2026-08-17). The
count path no longer requests hits, so it is out of that line of fire; every
other unbounded `rawSearch` caller is still in it, and the operator's guard
remains `VESPA_UNBOUNDED_HITS`. *Fixed 2026-12-09:* no request asks for more than
the engine counted (`VespaEventIndex.searchSized`, docs/upgrading.md).

**Corrected 2026-09-26: `hits=0` does not run the gate on every Vespa.** On
Vespa 8.731 against a 44M-doc relay corpus, a hit-less gated query answers
WITHOUT a first-phase pass, so `rank-score-drop-limit` never fires and
`totalCount` is the UNGATED match count — with or without a search term:

| gated query (floor 2.0) | `hits=0` | `hits=1` | page served |
|---|---:|---:|---:|
| kind 1, last 7 days, no term | 107,878 | 54,077 | 54,077 |
| same, `bitcoin` | 3,714 | 2,676 | 2,676 |

`SearchCountIT` stayed green on `vespaengine/vespa:latest`, so the behavior is
version-dependent — which is the problem, since a deployment's Vespa is not
this repo's to pin. `VespaEventIndex.count` now asks for ONE hit on a ranked
count: that forces the pass the gate lives in, for one document summary. It
surfaced as a wrong PAGE, not a wrong count: the count-probe recency strategy
below trusted a gated count to prove a window full, and served 167 events of a
200-limit page. `SearchCountIT` gained the termless gated case.

## Recency strategies: a time window for every feed (2026-09-26)

A limit'd, newest-first REQ asks for the newest few of a match set the engine
otherwise walks in full. Measured on a single-node Vespa 8.731 holding the
relay's own 44M-doc corpus (6.6M kind 1): **match time is nearly the whole
cost** of the expensive shapes — summary fill ran 1–10 ms and client JSON parse
≤ 4 ms against 150–900 ms of matching — and it scales with the postings walked
(`kind = 1` alone: 93 ms; one day of it: 7 ms). The `recency` match-phase
profile does NOT make that small at this size: the global feed still spent
~150 ms at 5% coverage, and the gated profile ranks every candidate it keeps
through the imported reputation tensor (~1 µs per match, 10× unranked).

The fix is to run the read inside a `since` window anchored at its newest end
(`until`, else the request clock). A window holding `limit` results IS the
answer — everything outside it is strictly older than everything inside — and
the argument is per document, so it survives the trust gate. What differs is
how a window is proven full. Four strategies, all in `VespaEventIndex`,
selected by `VESPA_RECENCY_STRATEGY` (`RecencyStrategy`):

- **A `full_scan`** — no planning: walk and sort the whole match set.
- **B `match_phase`** — what shipped: the match-phase profiles, plus count
  probes for BARE scans they do not cover.
- **C `count_probe`** — count probes for every windowable read, gated ones
  through a gated count, over a 1h/1d/7d/30d/1y ladder.
- **D `speculative`** — the windowed query is its own probe: a full page proves
  itself, a short one widens by four times its observed (Poisson-discounted)
  rate; after two attempts, or once the rate projects past 30 days, the read
  runs unwindowed exactly as B would have run it.

**`speculative` is the default**; `VESPA_RECENCY_STRATEGY=match_phase` restores
the shipped behavior.

`./gradlew :benchmark:recencyStrategyProbe` (read-only; `BENCH_OBSERVER` adds
the gated shapes) runs every shape under all four and **fails the run unless
all four serve the identical page, ids and order**. Median ms (p95 in the
probe's output) and engine queries per REQ, 11 interleaved reps, query instant
pinned to the corpus's newest note, the store's expiry guard on every read.
"Gated" is a plain REQ carrying an observer at the default floor — how
SearchOverTrust serves an authenticated client; this corpus's schema predates
service-keyed trust, so the lens is the observer key:

| REQ shape | A | **B (shipped)** | C | D |
|---|---:|---:|---:|---:|
| global kind 1, limit 50 | 389 | **160** [2] | 10.8 [2] | **7.5** [1] |
| global kinds 1/6/7, limit 100 | 391 | **164** [2] | 12.8 [2] | **9.7** [1] |
| global kind 1, limit 500 | 407 | **168** | 26.2 [2] | **23.1** [1] |
| follow 300 authors, limit 500 | 140 | **143** | 42.1 [3] | **39.3** [2] |
| follow 1000 authors, limit 100 | 155 | **158** | 16.0 [2] | **9.8** [1] |
| 50 quiet authors, limit 200 | 12.2 | **12.1** | 18.7 [5] | 20.3 [3] |
| `#t:bitcoin`, limit 50 | 18.9 | **19.1** | 14.8 [3] | **9.7** [2] |
| kind 1, `until` −180d, limit 50 | 473 | **9.1** [2] | 8.2 [2] | **6.2** [1] |
| follow 300, `until` −90d, limit 100 | 130 | **130** | 12.3 [2] | **9.4** [1] |
| gated global kind 1, limit 50 | 4,685 | **368** | 13.5 [2] | **8.0** [1] |
| gated follow 300, limit 500 | 869 | **866** | 48.3 [3] | **35.9** [2] |
| gated follow 1000, limit 100 | 1,012 | **1,013** | 18.7 [2] | **11.1** [1] |
| gated 50 quiet authors | 15.7 | **15.3** | 26.1 [6] | 17.8 [2] |
| gated `#p` notifications, limit 100 | 63.4 | **63.2** | 25.1 [4] | **15.4** [2] |
| gated kind 1, `until` −180d | 3,636 | **3,646** | 11.7 [2] | **8.0** [1] |
| gated follow 300, `until` −90d | 730 | **734** | 15.0 [2] | **10.3** [1] |

What the table says, and what it cost to get there:

- **D wins every broad shape by 3.6–455×**, most of all where the gate was
  paying per candidate, and usually in ONE engine query. C gets most of the
  same, one count query later.
- **The loss is bounded, not zero.** A read with a small match set is already
  cheap unwindowed, so every attempt is overhead: 50 quiet authors pay 8 ms
  over shipped. Two rules keep it there. The NARROW HORIZON (projected window
  > 30 days → run unwindowed) at a PESSIMISTIC rate (`got − √got`, so one event
  is not a rate) sends a thin read straight to the fallback. The ATTEMPT CAP (2)
  catches the case the rate cannot: these authors were quiet in kind 1 but
  busy reacting — 17 matches in the hour, 71 in the day, 115 in the week — so
  every attempt projected "one more window is enough". At three attempts and a
  2× jump that read spent four queries (29 ms); the 4× jump also took the gated
  notifications feed from three queries to two (24 → 15 ms), because
  overshooting a LOW rate is cheap and undershooting costs a round trip.
- **A is never the answer**: B's profiles do rescue the bare deep scan, and
  nothing else.

Ruled out on the same corpus, so they need not be re-tried:

| idea | measured |
|---|---|
| drop the `TIE_SLACK` overfetch | ≤ 15 ms, mostly transfer bytes |
| engine-side tiebreak `sorting=-created_at +raw(id)` (cheaper than the UCA one rejected before) | +20 to +215 ms — slower |
| CBOR responses (`presentation.format=cbor`) | 6% fewer bytes; parse was ≤ 4 ms to begin with |
| 4 match threads on feed shapes | no gain; a deep scan got slower (514 → 592 ms) |
| a dedicated `d_tag` / address attribute | `#d` is already a hash-dictionary posting on `tag_index`: 0–5 ms engine; a same-sized `id in (…)` lookup (the type such a field would get) saves 0–3 ms, for a second copy of every `d` in attribute memory |

**The window memory (2026-09-26).** Speculating pays a round trip per window it
has to guess, and relay traffic repeats its guesses — every client of a global
feed asks one filter, a follow feed is re-asked on every reconnect and page. So
`RecencyWindowMemory` remembers, per read SHAPE (kinds, authors, tags, lens and
floor, and how far back the anchor sits — never `since`/`until`/`limit`), where
the last read found its page: a remembered window is the next read's first
attempt, and a remembered NARROW shape skips the attempts for the unwindowed
read. 10-minute TTL, 4,096-shape LRU; `VESPA_RECENCY_MEMORY=0` turns it off.
A window moves cost, never the page, so a stale entry costs a round trip, not
an answer. Same corpus, same probe — speculative without memory (every read
cold) against with it (every later read of a seen shape), median ms [queries]:

| REQ shape | shipped | speculative, cold | speculative, remembered |
|---|---:|---:|---:|
| 50 quiet authors, limit 200 | 11.2 | 19.7 [3] | **11.2** [1] |
| follow 300 authors, limit 500 | 139 | 39.2 [2] | **23.0** [1] |
| gated follow 300, limit 500 | 848 | 39.0 [2] | **29.7** [1] |
| `#t:bitcoin`, limit 50 | 18.4 | 9.2 [2] | **6.6** [1] |
| gated `#p` notifications | 60.6 | 14.6 [2] | **12.0** [1] |
| gated 50 quiet authors | 14.6 | 16.9 [2] | **14.7** [1] |

Every shape resolves in ONE engine query once remembered, and the one shape
speculation made slower is back at the shipped cost. Shapes that already took
one query are unchanged within noise.

**The edges (`recencyEdgeProbe`, 2026-09-27)** — the shapes a table of dominant
shapes flatters, same corpus, every check page-identical across shipped /
speculative (memory off) / speculative + memory:

- **A relay-shaped workload.** 6,000 REQs over 1,206 distinct follow lists
  (50–800 of the top 20k authors, Zipf-popular, 30% gated), 8 concurrent:
  wall 62.8 s → 43.7 s → **35.4 s**; p50 59 → 44 → **32 ms**; p95 223 → 125 →
  **101 ms**; p99 384 → 305 → 330 ms. Random follow lists are thinner than the
  top authors, so a cold read's first window rarely held the page (66% widened,
  1.99 queries per REQ); the memory hit 82% of reads and brought it to 1.18.
  The honest headline is 1.8×, not the dominant-shape table's 10×.
- **Pagination.** 100 pages of the global feed: 38.7 s → 2.7 s; gated: 69.2 s
  → 1.1 s. 200 gated reads at random depths out to a year: **717 s → 1.5 s**
  (shipped pays the full-scan gated profile, 3.6 s a read).
- **The band.** Inside it, 3–5× (gated limit 2,000: 439 → 92 ms). Past it,
  a GATED read had no pager and scanned its whole match set under every
  strategy — 4.8–5.0 s at limits 2,001–5,000, the relay's `max_limit` being
  5,000. Gated reads now window at any limit: **94–216 ms**. Plain reads past
  the band page as before; cold speculation adds a guess per page (limit
  5,000: 258 → 328 ms), the memory removes it (256 ms).
- **A stale memory.** A hashtag's burst (#music, 14/day → 341), learned quiet
  and read at the peak, and the reverse: one engine query either way — never
  more than shipped, fewer than cold (3). The frozen corpus inflates every
  variant's absolute time here (it continues past the simulated clock, which
  a live relay's does not), so read the query counts, not the milliseconds.
- **A far-future `until`.** One query: 180 → 7 ms (gated 398 → 8).

**Under load (`recencyLoadProbe`, 2026-09-27)** — closed-loop clients on a
relay-shaped REQ mix (50% follow feeds over 2,000 Zipf-popular lists, global,
hashtag, notification and deep-page reads; 30% gated), 45 s per phase, Vespa's
CPU sampled from `docker stats` (percent of one core, 12-core host):

| clients | shipped REQ/s · p50 · p99 · CPU | speculative | + memory |
|---:|---|---|---|
| 8 | 36 · 66 ms · 4.4 s · 745% | 96 · 35 ms · 0.9 s · 307% | **100 · 32 ms · 1.0 s · 271%** |
| 32 | 38 · 257 ms · 14.5 s · 1313% | 100 · 142 ms · 4.4 s · 298% | **98 · 139 ms · 4.7 s · 355%** |
| 64 | 44 · 772 ms · 13.4 s · 1314% | 106 · 284 ms · 8.6 s · 286% | **110 · 250 ms · 9.3 s · 261%** |

Shipped is ENGINE-bound (13 cores of matching; 555–670 ms of Vespa's own match
time per REQ). Speculative spends ~17 ms of engine time per REQ (14 match, 3
summary) and ~2.5× the throughput at a quarter of the CPU — and is NOT
engine-bound here: its ~100 REQ/s plateau is this Mac's transfer path. Raw
limit-500 pages top out at 120–155 MB/s through Docker Desktop's port
forwarding and the container's JSON rendering, and this mix averages ~0.7 MB a
REQ. On a real network the ceiling sits elsewhere; re-measure there.

With a writer landing events on a live clock (engine-level puts, removed
afterwards; 32 readers): shipped 38.5 / 41.2 / 30.3 REQ/s at 0 / 50 / 200 ev/s
(p99 to 16.6 s at 200); speculative + memory 100.1 / 95.6 / 97.7 (p50 142 /
131 / 110 ms). Writes do not hurt speculation — a moving newest window fills
sooner (cold first-window proofs 30% → 67% at 200 ev/s) — and they land faster
beside it: batch-put p50 176 ms under shipped reads at 200 ev/s against 46–50
ms under speculative ones, because the engine is no longer saturated. 60/60
sampled pages identical with the writes in place; every probe event removed.

**Page reuse (2026-09-27).** A short attempt used to be thrown away and its
window re-fetched by the next one. It now stays: a short page holds every match
in `[boundary, anchor]`, so later attempts — and the fallback — ask only for
`until = boundary - 1` with the remaining limit. A/B against the commit before
it, same probes, before run twice around after (median ms, speculative without
memory — where reuse acts): follow 300 limit 500 39.5 / 40.9 → **29.2**; 50
quiet authors 25.4 / 20.5 → **17.2**; gated follow 300 limit 500 37.9 / 40.7 →
**31.6**; small-page shapes unchanged. With memory most reads are one query and
nothing moves; under load, summary time per REQ 2.3–3.4 → 1.9–2.3 ms and
throughput +3–6% — inside run noise, and this harness is transfer-bound there
anyway. What it buys is the COLD read: before the memory warms, after its TTL,
and the long tail of shapes seen once.

**What is left (2026-09-28)** — three probes, same corpus, all read-only:

- **Gated COUNT** (`benchmark/gated_count_probe.py`). Windows cannot help a
  count, and an observer-gated one ranks every match to read the author's
  trust: global kind 1 **5.2 s** (ungated 292 ms), kinds 1/6/7 5.4 s, a
  300-author follow 962 ms, 1,000 authors 1.1 s; small sets stay cheap
  (`#p` 60 ms, a week of kind 1 81 ms). The gate as a MATCH filter —
  prototyped as `pubkey in (the observer's 147,948 trusted authors)` on the
  ungated grouping count — returns the IDENTICAL count on every shape and cuts
  the large ones 2–5× (global 5.2 s → 1.0 s), but its inline set costs
  ~300–450 ms of term lookups everywhere, so small counts got slower. That is
  an upper bound: a per-service "trusted" attribute imported from the
  reputation parent would not pay it — the open question is whether an
  imported-attribute filter walks like a posting list, which needs the schema
  change on a fresh engine. NIP-45's `"approximate": true` is the cheap
  alternative for the huge sets. **Both since measured** — the imported
  filter (`benchmark/trust_filter_probe.py`, `docs/trust-gate-filter.md`: with
  parent `fast-search` 11× on the global COUNT but a fixed ~230 ms on every
  query; without it, parity — not shipped) and the approximate count
  (`benchmark/approx_count_probe.py`, `docs/gated-count.md`: sampling is
  0.2–34% off and rejected; counting BY AUTHOR — group the ungated match set by
  pubkey, sum the lens's trusted authors — is exact and 4–7× faster on large
  counts, the one worth building).
- **Where the tail is** (`recencyLoadProbe` with `BENCH_BREAKDOWN=1`, 32
  clients). Under speculative + memory, `#p` NOTIFICATION reads are ~97% of
  the slowest 1% (p95 ~5 s, p99 ~7 s), then `#t` feeds (p95 2.6 s); every
  other class holds p99 under 711 ms. They are not matching (0–9 ms): their
  match sets are small and a year deep, so every hit is a cold, scattered
  DOCUMENT read — 80–160 ms of summary fetch single-threaded, queued on the
  disk under load (92 GB of documents in a 30 GB container here). The same
  164 hits from the attribute-only `idtime` summary take 3 ms against ~40–50
  ms of full summaries, and ~40% of those full reads are the `TIE_SLACK`
  overfetch — so an id-first fetch (resolve the page from attributes, then
  fetch exactly `limit` documents) is the lever for this tail. (Shipped's tail
  was elsewhere: gated deep pages at p50 13 s, which windows already fixed.)
- **End to end** (`relayE2EProbe`). The August relay image over `ws://`
  (read-only: its startup reconcile and expiry sweep off) against the engine
  client on the same filters: the relay adds 2–4 ms, 14–23 ms on 100–500-event
  pages (serialization), and served the engine's page on all 7 shapes, gated
  included. Today's `NostrSemanticsStore.rawQuery` in-process adds −0.3 to
  +0.3 ms over the engine under it. The engine IS the latency: its gains reach
  the client ~1:1.

**Id-first fetch (2026-09-28)** — the fix for the tail above. A limit'd
newest-first read now resolves its page off the attribute-only `idtime`
summary (id, created_at — memory, never the document store): the
`limit + TIE_SLACK` overfetch, the tie window, every speculative attempt and
every band page. Then ONE `id in (…)` query reads the documents for exactly the
page. `VESPA_ID_FIRST=0` turns it off. A/B on the same build, off / on / off,
speculative + memory under the load probe:

| clients | REQ/s | p50 | p95 | p99 |
|---:|---|---|---|---|
| 8 | 102 / **150** / 98 | 32 / **26** / 34 ms | 198 / **124** / 215 ms | 1,147 / **694** / 1,065 ms |
| 32 | 103 / **163** / 111 | 130 / **96** / 120 ms | 827 / **430** / 756 ms | 4,445 / **2,311** / 4,383 ms |

+50% throughput and roughly half the tail, because what speculation left
behind was DOCUMENT reads: `#t` feeds' p99 at 32 clients went 3.1 / 2.7 s →
0.71 s; `#p` notifications 7.5 / 6.6 s → 5.0 s (still the tail — their `limit`
documents are cold and a year deep, and are now all that is read). It also
removes a pathological case: a bulk-published tie group (a provider's 242k
cards on one second) used to be read WHOLE as documents when a page boundary
landed in it; it now resolves from ids.

The price is one more round trip, paid where the documents are already hot:
single warm reads, one at a time, moved 0–5 ms (e.g. global limit 50 7.6 →
7.3 ms, follow 300 limit 500 25 → 28.5 ms; one noisy gated shape 13–17 → 32
ms) — every page identical in all three runs. It is on by default because a
relay's load is concurrent and its corpus larger than memory; a deployment
whose corpus fits in RAM can turn it off.

Watching it live: every speculative read books `IngestStats` stages —
`recency.speculative` (the read, timed), `.attempt` (each windowed query, timed)
and one zero-time counter per outcome: `.first` / `.widened` (pages the windows
proved) or `.fallback.<narrow|attempts|since|partial|window>` (reads that ran
unwindowed, and why), and `.recalled.window` / `.recalled.narrow` when the
memory supplied the start or skipped the attempts. Attempts per read and the share proven in one query are
the numbers to read on a real cluster before trusting this table's.

Correctness gates: the probe's same-page check (above), `VespaEventIndexTest`
(every strategy serves one page over each branch — full first window, widening,
narrow fallback, deep `until`, tight caller `since`, limit past the corpus;
query counts for the busy and narrow cases; a ranked count asks for one hit),
`RecencyPlannerTest` (the projection and widening arithmetic), and
`RecencyStrategyIT`, which checks every strategy against the page computed from
the corpus itself on a real Vespa, gate and tie group included.

### A simple read is one small query (2026-11-26)

`./gradlew :benchmark:simpleReadsProbe`, against the nostr-relay-bench 300k public corpus (120,528
live events over six days, its newest note 42 days behind the wall clock) on one Vespa container
sharing two cores with an idle relay; 60–80 reps one at a time, the speculative client with its
memory, the real clock; p50 ms and engine queries per read. Before is `main` at 6c9eef63; after is
the five rules in AGENTS.md's *Recency planning*. Every page equals `FULL_SCAN`'s in both, and
`recencyStrategyProbe` / `recencyEdgeProbe` still serve identical pages under every strategy.

| read | before | after | after, via `VespaEventStore.query` |
|---|---:|---:|---:|
| newest 1, kinds 1/7/30023 | 7.1 [1] | 3.8 [1] | 2.2 |
| newest 100, kinds 1/7/30023 | 9.0 [1] | 6.0 [1] | 4.9 |
| newest 100, kind 1 | 11.2 [1] | 5.6 [1] | 3.9 |
| scroll back 1 day, 100 | 12.1 [1] | 5.0 [1] | 4.2 |
| scroll back 20 days, 100 (empty) | 9.9 [4] | 2.1 [1] | 1.7 |
| profile, kind 0, no limit (500) | 5.5 [2] | 2.4 [1] | 2.0 |
| home feed, 300 follows, 50 | 12.6 [1] | 4.9 [1] | 4.5 |
| home feed, 300 follows, 1 | 11.4 [1] | 5.3 [1] | 4.6 |
| latest note, one author, 1 | 3.0 [1] | 2.7 [1] | 2.1 |
| id miss | 1.6 [0] | 1.4 [0] | 1.6 |

What moved, read off the probe's recency outcomes and Vespa's own timing: with the clock 42 days
past the data every no-`until` read was learned NARROW and matched its whole kind (~100k
documents) to keep a page; the scroll-backs were windowed but at a recalled width of 100 hours,
because the memory kept the hour a limit-1 read tried rather than the second it needed; the empty
scroll paid the count-probe ladder (four queries); the profile was read id-first at the relay's
default limit and hydrated. After, the windows hold 1–400 documents, and what is left of a read is
the engine's floor (~0.7ms of search) plus summaries, transport and decoding: a 100-event page is
~2.5ms of search, ~0.7ms of summary fill and ~2.5ms in the client.

**One pass hides what shapes teach each other.** The memory keys a shape on its filter and its
anchor's age bucket, so a span one read learns is recalled by reads at other anchors. Run three
times in order (`BENCH_PASSES=3`), the first build of these rules regressed from pass two: an
empty 20-day scroll learned kinds 1/7/30023 narrow, and a limit-1 read anchored 281s past that
filter's newest note recalled a 60s window, found it empty and learned narrow too — after which the
dense `until` reads of the shape sorted their whole match set (newest 1 at `until` = newest note,
2.3ms to 12.6ms; a 1-day scroll-back, 4ms to 13ms). The last three rules in AGENTS.md's *Recency
planning* close it; on pass three every dense read is windowed, one query, 2.0–4.9ms, and the empty
scroll is three queries (two attempts and the unwindowed read), 4.9ms.

**After the audit (2026-11-26).** Six fixes to the rules above, each with a test that fails without
it: the limit-sized match-phase depth goes only to a one-node cluster (on several, `recallRoot`
cannot prove a cut page and would rerun most reads); the data-end hint is a `hitLimit` range on
`created_at`, not the `recency` match-phase, which a crowd of future-dated events empties, and is
refreshed in the background after its first read; an empty read at an `until` just behind the clock
is remembered narrow again; only a read anchored at the clock switches the hint on; and a narrow or
all-empty read keeps the count ladder where the `recency` profile cannot take it (an `until` past its
30-day horizon), since unranked it sorts everything below the `until`. That last fix put the empty
20-day scroll (62 days behind the clock here) back on the ladder: six queries, 13–17ms p50 over three
passes. A second hint, where the data STARTS, takes it back: a read below the oldest stored event is
its one unwindowed query. Three passes, 60 reps, the same corpus and cores:

| read (pass 3) | queries | p50 ms | p95 ms | via `rawQuery` p50 |
|---|---:|---:|---:|---:|
| newest 1, kinds 1/7/30023 | 1 | 2.6 | 3.4 | 3.0 |
| newest 100, kinds 1/7/30023 | 1 | 5.2 | 8.5 | 4.6 |
| newest 100, kind 1 | 1 | 4.5 | 7.5 | 5.0 |
| scroll back 1 day, 100 | 1 | 4.8 | 7.1 | 4.6 |
| scroll back 20 days, 100 (empty) | 1 | 2.5 | 5.1 | 1.9 |
| profile, kind 0, no limit (500) | 1 | 2.8 | 6.4 | 2.8 |
| home feed, 300 follows, 50 | 1 | 4.6 | 9.6 | 6.4 |
| home feed, 300 follows, 1 | 1 | 3.7 | 4.2 | 3.4 |
| latest note, quiet author, 1 | 1 | 2.6 | 4.6 | 2.6 |
| id miss | 0 | 1.8 | 3.7 | 1.6 |

A scroll past one FILTER's oldest event, on a store with older data, still pays the attempts and the
ladder: the store-wide bound cannot say where one author's notes start.

**Through the relay** (vespa-relay main at 2ac8de97 built against this store, the same corpus, a
Python `websockets` client one REQ at a time, warm): every shape above is 2.3–6.0ms p50 — when the
client does not offer `permessage-deflate`. Offering it (the Python client's default) the relay
compresses every EVENT frame and the 50–100-event pages rise to 8.3–9.0ms: about 35µs an event in
compression and inflation. strfry on the same corpus, cores and client, without compression:
0.3–4.8ms.

### The tie slack is learned per shape (2026-11-22, revised 2026-11-23)

A recency page overfetched a flat `TIE_SLACK` of 64, sized for wide pages: a
10-event REQ asked the engine for **74** hits, every one matched, summarized,
rendered and parsed for a boundary tie a sparse feed rarely holds. The first cut
(10fbce5) made the slack the page's own width, clamped to 8–64, so that REQ
asked for 20. That is exact at any width — a boundary second wider than the
slack is read whole by the `[T,T]` query — but not cheaper at any rate: the
`[T,T]` query costs ~800 µs of container CPU and a hit ~4.4 µs (below), so one
avoided query buys ~180 hits of slack, and a busy feed's boundary second is
wide. On a global kind-1 or kind-7 feed of an aggregating relay (10–50 events/s)
a page-width slack made the extra query the COMMON case.

So the slack is now learned per read SHAPE (`TieSlackMemory`, keyed like
`RecencyWindowMemory`): a shape seen first gets the old flat 64; a page whose
boundary group the slack cut (it paid the `[T,T]` query) puts the shape back at
64; a page whose boundary second spilled `over` events past its last slot raises
the slack at once to `2·over + 3`, or narrows it by a quarter of the gap when it
asked for less, never below 3 (8 until 2026-11-25: "The least tie slack, on disk",
below). Only windowable reads are keyed (a client's feed,
its speculative attempts and fallbacks); internal probes, walks and id lookups
keep 64. `VESPA_RECENCY_MEMORY=0` turns it off with the windows (every read 64).
Exactness is untouched: the slack only decides whether the boundary group comes
in the first query or by its `[T,T]` read (`VespaEventIndexTest`, "a sparse
shape narrows its tie slack and a dense boundary widens it back").

**The busy-feed trade, simulated, not measured** (`tie_slack_sim.py`: Poisson
feeds, one newest-first REQ per second at a random point of the current second,
cost = 800 µs per extra query + 4.4 µs per hit asked for). Extra-query share and
µs per REQ:

| ev/s | limit | flat 64 | page width (10fbce5) | learned (hits asked) |
|---|---|---|---|---|
| 0.1 | 10 | 0.0% · 326 | 0.0% · 88 | 0.0% · 80 (18) |
| 1 | 20 | 0.0% · 370 | 0.0% · 176 | 0.0% · 131 (30) |
| 5 | 10 | 0.0% · 326 | 0.5% · 92 | 0.0% · 116 (26) |
| 20 | 10 | 0.0% · 326 | 49.6% · 485 | 0.4% · 210 (47) |
| 20 | 20 | 0.0% · 370 | 8.9% · 247 | 0.3% · 255 (57) |
| 50 | 10 | 0.1% · 327 | 80.4% · 731 | 2.9% · 322 (68) |
| 50 | 20 | 0.1% · 371 | 60.1% · 657 | 3.0% · 366 (78) |

Read it as: sparse shapes keep most of the page-width rule's saving (a little
less — the narrowing takes ~10 reads of a shape within the memory's TTL, and
stops at 8 rather than at the page width); a 20 ev/s feed costs ~35% less than
the flat slack; at 50 ev/s the learned slack sits near 64 and costs what the
flat one did, while still paying the extra query on ~3% of REQs (a quiet second
narrows it, the next busy one cuts it). The page-width rule lost badly there. An
independent simulation, anchoring the REQ differently, put the page-width
rule's extra-query share higher still (54% / 12% at 20 ev/s for limits 10 / 20,
100% / 94% at 50 ev/s), so the busy-feed loss above is not overstated. None of
this is a live measurement: real feeds are burstier than Poisson, which favours
the wider slack, and the table below measured only the sparse case.

Measured through vespa-relay for the PAGE-WIDTH rule (10fbce5), on a 4-core
sandbox, everything on one box over a ~82k-note corpus that fits in memory
(Vespa 8.763.13, 8 GB): nostr-bench `req -c 200 --limit 10`, every REQ
`{"#t":[one of 1,000 tags],"limit":10}` — a SPARSE shape, the case that gains —
CPU from `/proc` over a 20 s window, variants alternated twice. Microseconds of
CPU per REQ:

| store | `VESPA_ID_FIRST` | REQ/s | relay | query container | proton |
|---|---|---|---|---|---|
| slack 64 | 1 (default) | 1,002 · 972 | 975–1,004 | 1,796–1,812 | 778–807 |
| slack 64 | 0 | 998 · 1,001 | 978 | 1,559–1,564 | 914–919 |
| page width | 1 (default) | 1,137 · 1,171 | 826–843 | 1,566–1,595 | 650–669 |
| page width | 0 | **1,554 · 1,734** | **586–638** | **973–1,073** | **460–509** |

The learned rule, re-run through that bench on 2026-11-23 (the same seed, the
store at this branch with vespa-relay and quartz at their audit-fix branches,
against vespa-relay main with the pinned store, alternated twice): **884 · 909
REQ/s before, 1,050 · 1,056 after**, the query container's CPU per REQ 1,931–2,023
µs before and 1,648–1,705 after. That is the page-width row's gain, as expected
for a sparse shape, which narrows within its first reads; the busy-feed half of
the trade is still the simulation above.

- **The query container dominated.** Replaying the captured queries straight at
  Vespa (no relay): ~800 µs of container CPU per query whatever its size (the
  id query at 18 hits 794, the 10-id hydrate 803), plus ~4.4 µs per hit (74
  hits: 1,040). Two queries per REQ was 1.6 ms of it. `presentation.timing`,
  CBOR rendering, the profile's timeout and 1 vs 4 h2c sessions moved none of
  it. Per-query CPU also FALLS with concurrency (1,459 µs at 1 in flight, 786 at
  32): part of it is thread hand-off, so read it as capacity (~2,700 small
  queries/s on this container), not as a cost per query.
- **The page-width slack alone was +15–18%** on that sparse bench, and the
  answers did not change: 65 REQs, including a 30-note boundary tie under limits
  3, 10 and 40, returned the same pages on both builds.
- **ID-first off only pays with the slack narrow**: off at slack 64 reads 74
  full documents and gains nothing; at the page-width slack the page is one 20-hit
  query and REQ/s rose 60–75%. That is a corpus held in memory. Id-first exists
  for the opposite case (the 44M-doc corpus above, where documents were cold
  reads), and with the slack narrow the trade is now 20 cold reads in one query
  against 10 plus a round trip. Decide it on a production-sized store with
  `VESPA_ID_FIRST=0`; nothing here changes its default.

### One query or id-first, per read (2026-11-24)

The two bullets above say the same thing from both ends: id-first pays where a
read's fetch pulls many documents it will throw away (74 hits at the wide slack:
off gained nothing in memory, and on the 44M-doc corpus every overfetched hit was
a cold document read), and costs where the fetch is small (one 20-hit query
against a 20-hit `idtime` query plus a 10-id hydrate: +60–75% REQ/s off). So the
choice is made per read. Every query of the read (speculative attempts, carried
pages, the `[T,T]` tie read, a match-phase rerun, the fallback) runs in the one
mode (one exception since 2026-12: the next section), and both are exact, so the page does not change (`VespaEventIndexTest`, "a
tie-heavy boundary serves the same page in both modes" and its neighbours;
`RecencyStrategyIT` runs every strategy in every mode against the page computed
from the corpus).

**The rule: one query, unless the page is large or the shape was cut before.** A
read eligible for id-first is served DIRECT, its page queries asking for documents,
when its first query plans at most `VESPA_ID_FIRST_MAX_DIRECT_HITS` hits (default
**200**; its limit plus the slack `TieSlackMemory` holds for the shape, leased once per
read so the decision and the fetch agree) and its shape has not been cut before (a
LEARNED slack of `TIE_SLACK`, 64, or more: the slack a boundary second wider than the
overfetch teaches). Inside a direct read every `[T,T]` tie read, and any later query
planned past the cap, asks for ids only, and the members the page keeps of those are
read by id (`VespaEventIndex.completeDocuments`): a crowded second costs its ids,
never its documents. Nothing is presumed about a shape with nothing learned: it
starts direct. `0` keeps every eligible read id-first; `VESPA_ID_FIRST=0` still turns
id-first off.

How it got here, in three builds. The first cut was size alone (32 hits). The second
guessed density (a cold shape with no author/tag filter presumed busy, a learned
wide slack dense) and kept those id-first, because a direct read's `[T,T]` read
fetched the whole tie group as documents. The third reads that group as ids, which
removes the reason to guess; the measurements below then showed the one case one
query still loses (a shape cut on every read) and that is the learned `cutBefore`
check, nothing presumed.

The first cut was size alone (32 hits: every limit-100 page id-first). The A/B
below is what moved it: one build, the knob alone between arms (`idfirst` = 0,
`size-32` = 32, `direct` = `Int.MAX_VALUE`), through vespa-relay, nostr-bench REQ
at 200 clients (cold: 50) on the 4-core sandbox, two runs per arm; every arm
served identical pages (`pages.mjs`, 65 REQs).

| REQ/s, two runs | idfirst | size-32 | direct |
|---|---|---|---|
| hot, one author, limit 10 (20 hits) | 1,218 / 1,298 | 1,902 / 1,866 | 1,881 / 1,974 |
| hot, one author, limit 100 (≤164 hits) | 517 / 539 | 540 / 551 | 886 / 875 |
| hot, global `kinds:[1]` limit 10, ~2,000 notes per second | 141 / 146 | 143 / 152 | 74 / 72 |
| cold (page cache dropped, Vespa restarted), 100k 2 KB notes, limit 10 | 138 / 139 | 172 / 174 | 185 / 171 |
| cold, limit 100 | 63 / 62 | — | 71 / 70 |
| warm after the cold pass, limit 100 | 111 / 119 | — | 134 / 134 |

One query won every page whose boundary second fit its slack, at both sizes, hot
and cold (its p99 was higher cold at limit 10: 177/192 against 146/122 ms, the
documents read up front). It lost only where the boundary was dense: the `[T,T]`
read of a 2,000-note second fetched the whole tie group as documents, at half
the throughput. Size was the wrong proxy for that: the dense read plans 74 hits,
the profitable limit-100 read up to 164. The cap of 200 covers what was measured;
larger pages stay id-first, whose hydrate reads its chunks concurrently, until
measured.

**The density build, measured (superseded).** One build again, three arms
(`idfirst` = 0, `density` = the default rule, `direct` = `Int.MAX_VALUE`), two
runs each, pages identical across arms (65 REQs):

| REQ/s, two runs | idfirst | density | direct |
|---|---|---|---|
| hot, nostr-bench `#t` limit 10, 200 clients | 1,019 / 1,080 | 1,566 / 1,716 | 1,789 / 1,682 |
| hot, same, limit 100 | 489 / 542 | 810 / 840 | 892 / 834 |
| hot, global `kinds:[1]` limit 10 | 188 / 189 | 184 / 185 | 193 / 177 |
| cold, 100k 2 KB notes, `#t` limit 10, 8 clients | 108 / 120 | 131 / 145 | 128 / 140 |
| warm after it | 254 / 242 | 313 / 370 | 335 / 315 |
| cold, limit 100 | 65 / 67 | 64 / 73 | 66 / 69 |
| warm after it | 119 / 124 | 127 / 125 | 128 / 130 |

The density arm booked only `recency.fetch.direct` on the hot `#t` reads, the
direct arm's choice; the gap between them is run-to-run spread. The default now
keeps the one-query gain on the pages the size threshold had left id-first
(limit 100: +55–65% hot).

The dense global feed did NOT reproduce the earlier loss (direct 193/177, level
with id-first). So a second check controlled the density: 20 seconds of exactly
2,000, 300 and 30 notes per second (kinds 1, 7, 16; one author each), read
global and per author, limit 10, 50 clients:

| REQ/s, two runs | idfirst | density | direct |
|---|---|---|---|
| global, 2,000 per second | 76 / 120 | 109 / 126 | 113 / 96 |
| global, 300 per second | 285 / 380 | 375 / 402 | 365 / 271 |
| global, 30 per second | 910 / 1,053 | 1,182 / 1,313 | 1,247 / 1,321 |
| one author, 2,000 per second | 138 / 146 | 126 / 126 | 116 / 81 |
| one author, 300 per second | 384 / 431 | 378 / 409 | 381 / 295 |

Two things this settles. A global feed whose seconds are sparse (30) starts
id-first as a cold non-selective shape and moves to one query once its slack
narrows: density tracks direct there (+25%). On dense boundaries the modes are
close, and direct is the noisier (81–116 against 138–146 for the dense author);
nothing measured makes id-first lose there, so dense shapes stay id-first. Where
the first A/B saw direct at half throughput is not pinned down: its boundary
second was whatever the seed's last second held.

**The final rule, measured.** Same harness, three arms of one build: `idfirst` (0),
`default` (the rule above) and `no cap` (`Int.MAX_VALUE`, the rule without the hit
cap), two runs each; every arm served identical pages (65 REQs).

| REQ/s, two runs | idfirst | default | no cap |
|---|---|---|---|
| hot, nostr-bench `#t` limit 10, 200 clients | 1,239 / 1,075 | 1,621 / 1,710 | 1,543 / 1,762 |
| hot, same, limit 100 | 493 / 472 | 755 / 740 | 751 / 759 |
| hot, global `kinds:[1]` limit 10 | 140 / 135 | 136 / 137 | 133 / 135 |
| cold, 100k 2 KB notes, `#t` limit 10, 8 clients | 108 / 108 | 127 / 126 | 112 / 128 |
| warm after it | 254 / 240 | 311 / 308 | 293 / 293 |
| cold, limit 100 | 59 / 55 | 68 / 65 | 69 / 67 |
| warm after it | 109 / 110 | 135 / 121 | 137 / 140 |

(The cold rows ran on the build before the `cutBefore` check, which changes nothing
for a sparse `#t` shape.) The controlled corpus (20 seconds of exactly 2,000, 300
and 30 notes per second), second run of each arm; the first run of every arm right
after the load read low for whichever arm went first:

| REQ/s | idfirst | default | no cap |
|---|---|---|---|
| global, 2,000 per second | 114 | 126 | 126 |
| global, 300 per second | 380 | 372 | 375 |
| global, 30 per second | 1,028 | 1,289 | 1,227 |
| one author, 2,000 per second | 145 | 143 | 148 |
| one author, 300 per second | 399 | 402 | 425 |

Without the `cutBefore` check (the run before it) the author at 300 per second ran
320–335 against 402–409 id-first, and the hot global feed 181/209 against 209/250:
a shape cut on every read takes its `[T,T]` query in either mode, so one query saved
nothing and its page query read ~64 documents it threw away. With it those are level
with id-first, and every sparse page keeps its gain: +43% (limit 10) and +55%
(limit 100) hot, +17% cold, +25% on a quiet global feed.

**Larger than memory (2026-11-25).** Every run above fits in the page cache once warm,
and a direct read overfetches its slack as documents, so this is the case the rule had
not been measured on. 372k notes with Vespa held to 6 GB, the page cache emptied before
every run and each run reading 3,000 hashtags it had not read before, the two modes
alternated twice:

| one hashtag's feed | id-first | one query |
|---|---|---|
| REQ/s, limit 3 | 305 | **377** (+24%) |
| REQ/s, limit 5 | 305 | **378** (+24%) |
| p50, limit 3 | 47 ms | **37 ms** |
| read from disk per REQ, limit 3 | 24 KB | 64 KB |

One query won every pairing (by 7% to 43%), reading more from disk to save a round trip.
Then the disk itself was slowed, on hashtags big enough that the overfetch is all cold
documents: 200k 2 KB notes over 1,000 hashtags of 200 each, Vespa at 8 GB, proton restarted
and the page cache dropped before every run, each run reading all 1,000 hashtags once (16
clients), reads throttled through the container's blkio cgroup. Mean of two runs, ABBA:

| REQ/s (KB read per REQ) | id-first | one query, least slack 8 |
|---|---|---|
| unthrottled disk, limit 3 | 165 (24) | **223** (88): +35% |
| unthrottled disk, limit 20 | 125 (160) | 131 (224): +5% |
| cloud-like, 3,000 IOPS · 125 MB/s, limit 3 | **199** (24) | 177 (88): −11% |
| cloud-like, limit 20 | 120 (160) | 126 (224): +5% |
| slow, 500 IOPS · 25 MB/s, limit 3 | **205** (24) | 176 (88): −14% |
| slow, limit 20 | **105** (160) | 94 (224): −11% |

So the round trip one query saves is worth more than its extra reads until the disk is the
bottleneck, and there it is the extra documents that lose: (limit + 8) of them at ~8 KB
each, where id-first reads exactly the page. That floor of 8 was the lever, and it moved:
next section. `0` still restores id-first for a store whose disk is the bottleneck.

### An id-first page's exact rerun reads its documents (2026-12)

An id-first read whose match-phase answer must be rerun exact used to make three sequential
queries: the ids answer, the ids rerun, the hydration. The rerun is the page, so for a
one-band read it now asks for documents (`ExactRerunDocuments`), when the first answer was
full with its limit-th hit newer than its oldest second and no earlier attempt's rows are
carried. A streamed REQ's 2,000-row head is the read this was for.

Measured on one local Vespa node (vespaengine/vespa 8.763.13, a 4.3M-event corpus holding one
provider's 157,632 kind-30382 cards), through vespa-relay, with 50 ms added to every
relay-to-Vespa request by a proxy (responses and concurrency untouched) to stand in for a
cluster's round trip. Two alternating rounds of 3 runs per arm, medians per round,
anonymous / signed in:

| | before | after |
|---|---|---|
| first event | 0.23–0.29 s | 0.16–0.18 s |
| 5,000 cards | 0.82–0.83 / 0.81 s | 0.73–0.74 / 0.74–0.76 s |
| 20,000 cards | 1.24–1.33 / 1.27–1.53 s | 1.19 / 1.19–1.22 s |
| 100,000 cards | 2.88–3.15 / 2.96–3.22 s | 2.82–2.84 / 2.87–2.97 s |

Content-node CPU per REQ was the same or lower. 23 REQ cases returned the same ids in the
same order. Not measured on a deployment.

Where it saves nothing: a head inside one bulk second (the rule cannot pass, the read keeps
ids). Where it costs: a rerun reads its tie slack as documents (up to 180), and a page whose
first answer a node's cut misjudged ends in a crowded second anyway, so the rerun's
documents are read and a tie read and a hydration follow, as before. That case is pinned by
`VespaEventIndexTest`, "a page a node's cut misjudged is still exact, and its shape keeps
ids after".

### The least tie slack, on disk (2026-11-25)

A direct read's first query asks for `limit + slack` documents, and a shape whose pages
show no boundary ties narrows its slack to `MIN_TIE_SLACK`, so on a sparse hashtag that
floor is the whole overfetch. The cold slack (`TieSlackMemory.coldSlack`) does not matter
here: it is the first read of a shape only, and an A/B of it at 1 and 3 read the same
88 KB per REQ as 8 on every run. The floor was A/B'd at 8, 3 and 1 on the corpus above,
the same harness, two runs each (one for 8 on the slow disk, where the run hit its time
limit; the run before it had 8 at 187 / 209 and 93 / 92 there):

| REQ/s (KB read per REQ) | least 8 | least 3 | least 1 |
|---|---|---|---|
| unthrottled, limit 3 | 238 (88) | **290** (48): +22% | 307 (32) |
| unthrottled, limit 20 | 155 (224) | **186** (184): +20% | 181 (168) |
| slow, limit 3 | 185 (88) | **225** (48): +22% | 272 (32) |
| slow, limit 20 | 92 (224) | **107** (184): +16% | 116 (168) |

At 3, one query reads twice the page at limit 3 instead of 3.7 times, and on the slow disk
it sits at or above what id-first served in the run before (205 and 105 REQ/s). Neither smaller floor cost anything measured:
hot, nostr-bench `req` at 200 clients, four rounds, arm order rotated: 1,633 REQ/s at 8
(1,451–1,869), 1,886 at 3 (1,802–2,003), 1,802 at 1. On the controlled corpus of dense
seconds (20 s of exactly 2,000, 300 and 30 notes per second; 50 clients; second runs, the
first after the load reads low for whichever arm goes first), all level:

| REQ/s | least 8 | least 3 | least 1 |
|---|---|---|---|
| global, 2,000 per second | 109 | 112 | 101 |
| global, 300 per second | 284 | 291 | 272 |
| global, 30 per second | 1,017 | 1,026 | 1,076 |
| one author, 2,000 per second | 119 | 117 | 120 |
| one author, 300 per second | 280 | 306 | 326 |

What decided between 3 and 1 is a rate none of those hold: a feed of a few events per
second, whose boundary second holds a tie now and then. `tie_slack_sim.py` (above; `python3
benchmark/tie_slack_sim.py 1`), the learned rule's extra-query share and container µs per
REQ:

| ev/s | limit | least 8 | least 3 | least 1 |
|---|---|---|---|---|
| 0.1 | 10 | 0.0% · 80 | 0.0% · 58 | 2.7% · 101 |
| 1 | 10 | 0.0% · 87 | 0.8% · 79 | 4.9% · 148 |
| 1 | 20 | 0.0% · 131 | 0.8% · 123 | 5.0% · 193 |
| 5 | 10 | 0.0% · 116 | 1.3% · 114 | 3.5% · 142 |
| 20 | 10 | 0.4% · 210 | 1.7% · 203 | 2.8% · 207 |
| 50 | 10 | 2.9% · 322 | 4.2% · 326 | 4.9% · 328 |

At 1 every boundary tie is a cut, and a cut sends the shape back to the wide slack to
narrow again over a dozen reads: 25–70% more CPU on a quiet feed. At 3 the model costs what
8 did at every rate, while paying the `[T,T]` query on 1–4% of reads instead of 0–3% (a
direct read's `[T,T]` query reads ids, so on disk it is the cheap side of the trade). So
`MIN_TIE_SLACK` is 3.

Watching it live: each read eligible for id-first books one zero-time
`IngestStats` counter, `recency.fetch.direct` or `recency.fetch.idfirst`.

### The query container's own cost (2026-11-25)

Every query costs the query container ~800 µs of CPU whatever its size (above), and
under 200-client REQ load through vespa-relay it was the largest single consumer:
820 µs per REQ against the relay's 491 and proton's 391, on a machine with no idle
core left. Nothing tried from outside had moved it, so this time the container
itself was profiled (JFR on `default/container.0`, 25 s under load, 3,824 samples):

| where the container's CPU went | share |
|---|---|
| parsing the YQL (`YqlParser.parse`) | 34% |
| … of which the `select id, pubkey, …` field list | ~11% |
| `FieldFilter`: applying that field list, which decodes every field of every hit to a Java string | 19% |
| rendering the JSON | ~14% |
| language detection on the query terms (OpenNLP) | 3% |

The field list was paid for twice: parsed on every query, then applied to every hit
by decoding its fields, where an unfiltered hit is rendered straight from its stored
bytes. So a full read is now sent as `select *` on a summary class holding exactly
those fields (`nip01` in event.sd; `EventYql.onSummaryClass`, applied as the request is
written). A schema deployed before `nip01` refuses the first such read 400; it is sent
again naming its fields, and so is every read after (`SchemaFallbacks`). The `idtime`
reads keep their two-attribute list: filtering two attributes costs next to nothing.

Measured through vespa-relay, the same seeded store, two runs each, identical pages
(65 REQs):

| | before | `nip01` |
|---|---|---|
| query container CPU per REQ | 921 / 835 µs | 768 / 738 µs |
| REQ/s, limit 10, 200 clients | 1,796 / 2,016 | 2,027 / 2,084 |
| REQ/s, limit 100, 200 clients | 812 / 843 | 877 / 933 |

**Naming the language on a text-free read (2026-11-25).** With no language set, the
container detects one (OpenNLP) on every query. On a free-text search that language
picks the stemming, so a search keeps detection; a read with no search terms, phrases
or exclusions filters only on `cased` attributes (id, pubkey, kind, created_at,
tag_index, owner, expires_at), where no language processing applies, so it now sends
`model.language=en` (`EventYql.isTextFree`, in `filterClauses` and the existence
probe). Measured by replaying the same 1,000 `#t` reads (limit 20, `nip01`, 20 hits
each) straight at Vespa with vespa-fbench, 32 clients, Vespa pinned to 2 cores and the
client to the other 2, after a warm-up, three 30 s rounds in rotated order, CPU of
`default/container.0` from `/proc`; the first 50 reads of every variant returned the
same ids in the same order:

| container CPU per query, three rounds | queries/s |
|---|---|
| detected: 900 / 971 / 978 µs (mean 950) | 1,069 |
| `model.language=en`: 838 / 855 / 899 µs (mean **864, −9%**) | 1,152 |

**Text-free reads as JSON `select` (2026-11-25).** The query container parses YQL with
a full grammar on every request, at a fixed cost however short the query. Vespa's JSON
`select` (`{"select":{"where":…}}`, `sorting=-created_at` for `order by`, `hits` for
`limit`, `model.restrict=event` for `from event`) builds the same query tree from JSON.
It takes `in` too, though its reference does not list it (checked against a live
engine: the same counts as YQL's `in` for kinds and pubkeys). Same harness as above,
the same session, three rotated rounds:

| read | form | container CPU per query | proton | queries/s |
|---|---|---|---|---|
| `#t` limit 20 | YQL | 950 µs | | 1,069 |
| | `select` | 817 µs (−14%) | | 1,227 |
| | `select` + language | 774 µs (−19%) | | 1,255 |
| 200 authors, limit 20 (13.7 KB of YQL) | YQL | ~1,530 µs | ~1,510 µs | ~590 |
| | YQL + language | ~1,460 µs | ~1,510 µs | ~600 |
| | `select` + language | **~1,220 µs (−20%)** | ~1,460 µs | **~670 (+13%)** |

So a text-free read (no search terms, phrases, exclusions, weighted key sets or id
prefix: nearly every relay REQ) now carries a `SelectForm` (`EventYql.selectWhere`,
mirroring `filterClauses` clause for clause) and goes to the engine as `select`; YQL
stays the query's description and the fallback. An engine that refuses `select` with a
400 (one predating `select.fields`, Vespa 8.680.18) is asked the same query as YQL at
once, and `SchemaFallbacks.selectAvailable` parks `select` for five minutes, then the next
read tries it again (`query.select.refused` counts each park). The where-node is rendered
only when a read is really sent as `select`. `VESPA_SELECT_QUERIES=0` sends YQL. `EventYqlTest`
renders every shape's where-node back to the YQL clause `build` writes;
`SelectQueryIT` reads 33 shapes both ways against a real Vespa under two strategies
and requires the same ids in the same order. The unit tests' mock engine answers
`select` as a refusing engine would, so they run on YQL as before.

### The lean search chain (2026-11-27)

With the YQL parse and the field filter gone (above), the query container was profiled again
(JFR on `default/container.0`, 25 s under nostr-bench `req` at 200 clients through
vespa-relay, 2,628 samples), each sample charged to the innermost searcher running:

| where the container's CPU went | share |
|---|---|
| rendering the JSON | 22% |
| `ClusterSearcher`: the query to proton, and the summary fill | 21% |
| `FederationSearcher`, which copies every query (`cloneFederationQuery`) to fan it out to its one source | 13% |
| the default chain's other searchers, each under 3% | ~15% |
| jetty | 11% |
| building the `Query` | 11% |

Federation and most of those searchers do nothing for a text-free read: n-grams, CJK,
stemming, normalizing, significance, literal boost, WAND, recall, booleans, predicates and
the fuzzy, nearest-neighbour and same-element checks act on query text the read does not
have. So services.xml defines a `lean` chain that inherits the content cluster's own chain
(no federation) and excludes those searchers, and a `select` read on a deployment of one
content cluster names it (`searchChain`, `VespaApp.LEAN_CHAIN`). YQL cannot use it: the
YQL parser is in the default chain, and the lean one refuses YQL with a 400. A sharded
deployment sends nothing on it, since it reads `content` alone. A package without it answers
400 `No search chain named 'lean' was found`; the read is sent again on the default chain and
the chain is parked for five minutes, as `select` is (`query.leanchain.refused`).
`VESPA_LEAN_CHAIN=0` turns it off.

Straight at Vespa, the 3,523 captured relay reads (as `select` with the language set)
replayed with 32 clients, rounds rotated, CPU from `/proc`:

| chain | container per query | queries/s |
|---|---|---|
| default | 782 / 745 / 738 µs | 2,291 / 2,434 / 2,443 |
| `content`'s own (no federation) | 710 / 701 µs (−7%) | 2,398 / 2,430 |
| `lean` | **649 / 657 / 646 µs (−14%)** | **2,582 / 2,576 / 2,622** |

Through vespa-relay (`AUTO_DEPLOY=false`, the same package with a query profile sending
every read on `lean` and without it, alternated, two rounds, nostr-bench `req --limit 10`):

| | default chain | `lean` |
|---|---|---|
| REQ/s, 200 clients | 2,202 / 2,164 / 1,904 / 2,082 | **2,316 / 2,388 / 2,300 / 2,262 (+11%)** |
| REQ/s, 1,000 clients | 2,115 / 2,042 / 2,017 / 2,177 | **2,305 / 2,238 / 2,251 / 2,257 (+8%)** |
| query container CPU per REQ | 638–738 µs | **541–570 µs (−18%)** |

The same ids in the same order on 300 captured reads through all three chains, and in
`SelectQueryIT`, which now reads every shape on `lean` and on the default chain under both
strategies. What it costs: Vespa's own query metrics (`StatisticsSearcher`, in the default
chain) stop counting these reads; the store's cost ledger and the relay's pulse count them
themselves. Tried and not kept: excluding the grouping searchers too. Every page came back
in another order within its seconds, the content node's CPU per query rose by a quarter, and
the container's did not fall.

### The relay's own CPU per REQ (2026-11-26)

The query container is the largest consumer; the relay is next. Profiled the same
way (JFR on vespa-relay, 25 s under nostr-bench `req` at 200 clients over a 101k-note
corpus, one Vespa query per REQ), the relay spent its ~450 us per REQ on:

| where the relay's CPU went | share |
|---|---|
| decoding Vespa's search answers (kotlinx: a String per key, a map lookup, an unescape per value) | 30% |
| OkHttp's HTTP/2 client (a call thread per query, the connection's reader thread, stream bookkeeping) | ~30% |
| writing each websocket frame's UTF-8 into its direct buffer, two thirds of it `java.nio.Buffer.session` | 11% |
| quartz's relay session, the observer gate, coroutines | the rest |

Two of those moved. Search answers are now read by `FastSearchDecoder`: a hand decoder
for the answer a recency read nearly always gets (count, coverage, hits holding an
event's fields), matching keys where they lie and finding a string's ends with the
JDK's vectorized `String.indexOf`; anything else returns null and kotlinx decodes the
same text (`FastSearchDecoderTest` holds it to kotlinx's answer on 12,000 generated
answers). And vespa-relay encodes a frame with `String.toByteArray` and one bulk copy:
on JDK 25 Netty has no `Unsafe` memory access, so its `writeUtf8` put byte by byte.
Three rounds each, alternated, CPU per REQ from `/proc`:

| | relay us/REQ | REQ/s |
|---|---|---|
| before | 464 / 453 / 456 | 2,498 / 2,545 / 2,451 |
| frame encoding | 431 / 421 / 436 | 2,516 / 2,547 / 2,614 |
| frame encoding, then the decoder (its own A/B) | 429 / 430 / 426 -> 411 / 404 / 400 | ~2,590 -> ~2,640 |

The decoder's share fell from 30% to 17%; the frame write's to 0.5%. What was tried and
lost: queries over HTTP/1.1 with a pool of 1,024 kept-alive connections, to shed
OkHttp's HTTP/2 bookkeeping. Relay CPU per REQ rose 394-410 -> 503-508 us, the query
container's 553-559 -> 668-679 us, REQ/s fell 2,670-2,761 -> 2,165-2,235 (-19%):
HTTP/2 stays. What is left is OkHttp's per-call thread hand-off and reader thread, the
decoder's remaining unescape of `tags` and `content` (which the relay then escapes
again), and the per-frame atomics of a reply's eleven offers. Each needs a structural
change: a non-blocking HTTP/2 client, an event that carries its JSON escaped, a batched
reply. A REQ already costs one Vespa query here (1.01 per REQ measured), so fewer
queries per REQ only pays for REQs with several filters.

A review of the decoder then widened it and tightened it (2026-11-26). It now reads the
`idtimetag` summary's `tag_index` and a ranked search's `matchfeatures` (as the JSON slice it
is, through kotlinx, so the object is kotlinx's), so the id walk's d-tag pages and NIP-50
searches no longer fall back; a page past `STRING_DECODE_MAX_BYTES` is split into hits at the
byte level and each decoded on its own (`FastSearchDecoder.decodeStream`), so no String larger
than one hit is built and the largest pages are covered too. Keys are matched on their length
first, the escaped-string buffer is sized to the string, and an unranked `0.0` relevance is
taken without a parse. Measured against the first version, seven alternated rounds: 2,570 vs
2,545 REQ/s and 411 vs 417 us of relay CPU per REQ in the last four, within the rounds' own
spread (2,450-2,784): no measurable change on this `nip01` workload, which none of the widened
shapes is part of. `FastSearchDecoderTest` now runs both entries on every case, against
kotlinx's string and stream decoders, and includes answers captured from Vespa: it writes an
emoji as an escaped surrogate pair (`\uD83D\uDE00`) and CJK raw, which the generated cases had
not.

**Large pages go back to kotlinx (2026-11-26).** The byte-level split of a page past
`STRING_DECODE_MAX_BYTES` was never measured: the `nip01` workload's pages are small. Through the
relay it was every DM and Concord page, whose events carry kilobytes of ciphertext: two bench runs
each of vespa-relay 74b0082e against a13c2483 read DM inboxes 11% slower, DM catch-up 16%,
Concord pages 13% and Concord paging 23%, beyond each run pair's own spread (2-8%), and 74b0082e
built against the previous store pin read them at a13c2483's rates. Timed on its own
(one hit per gift wrap, 1,600 chars of base64 content):

| page | split a hit at a time | kotlinx stream |
|---|---:|---:|
| 100 gift wraps, 208 KB | 5.2 ms | 0.35 ms |
| 500 gift wraps, 1 MB | 23.9 ms | 1.7 ms |
| 2,000 small events, 1.4 MB | 34.6 ms | 3.2 ms |

Each byte went through a synchronized `ByteArrayOutputStream.write`. Copying hits in bulk and
skipping string bodies brought the 1 MB page to 1.9 ms, still 1.4x kotlinx's stream, since each
hit's strict UTF-8 decode is a cost the stream does not pay. So a large page is kotlinx's again
and the split is gone; a page under the threshold keeps the hand decoder, where it wins.

A hit's `tags` string, the one field its summary still parses, is read by Quartz's Kite reader
(`EventDoc.tagsFromJson`) instead of a kotlinx JSON tree: a note's four tags 2.12 -> 0.34 us, a
gift wrap's one 0.23 -> 0.07 us, a kind 3's 300 46 -> 15 us, escaped text 1.35 -> 0.63 us
(`EventDocTest` holds it to kotlinx's answer on 4,000 generated tag lists). The relay's REQs read
`tags` raw and never parse it; this is the typed path (search, sync, hydrate, version reads).

Through the relay, the same bench (vespa-relay 74b0082e built against this store, one run, against
the two runs each above), requests per second:

| workload | a13c2483 | 74b0082e | 74b0082e, this store |
|---|---:|---:|---:|
| DM inbox | 142.8 | 127.1 | 151.0 |
| DM catch-up | 231.2 | 194.3 | 236.2 |
| DM ids | 175.5 | 162.2 | 206.9 |
| Concord page | 169.0 | 146.3 | 173.4 |
| Concord paging | 74.0 | 56.8 | 77.2 |

Over all 24 workloads, +12.7% against 74b0082e on its pinned store and +6.8% against a13c2483
(geometric mean; one run, so a single workload's move under ~10% is within the bench's spread).
The integration gate passed on the commit (66 tests, 0 failed, 2 skipped).

### Small batches take the bulk path (2026-11-23)

`NostrSemanticsStore.batchInsert` sent batches under `BULK_MIN` (16) through the
per-event loop, on the guess that a small batch was not worth the bulk setup.
Under the writer lock that loop pays each event's own round trips back to back
(2 for a note: guards, then the put; ~5 for a replaceable), where the bulk path
pays ~4 for the whole batch. A relay whose publishers each wait for their OK
forms exactly those batches: a few events per pass. `BULK_MIN` is now 2, so only
a single event takes the loop.

Through vespa-relay on the same 4-core sandbox and seeded store as above,
nostr-bench `event` (each client publishes, waits for its OK, publishes again),
one publish worker, alternated twice; events per second:

| store | 20 publishers | 100 publishers |
|---|---|---|
| main (`BULK_MIN` 16) | 330 · 312 | 2,675 · 2,766 |
| audit fixes, `BULK_MIN` 16 | 313 · 413 | 2,818 · 3,084 |
| audit fixes, `BULK_MIN` 2 | **1,169 · 1,186** (16–17 ms mean, 53–123 ms max) | 2,872 · 2,670 |

At 20 publishers the mean OK went from ~60 ms to 16–17 ms. At 100 the batches
already passed 16, so nothing changed there. `BulkSupersessionIT` covers both
paths against a real Vespa (a batch of many, and single inserts).

## Trusted links per search hit — can a page afford them? (`links_probe.py`, 2026-10-22)

The question: search ranks a hit by text × the AUTHOR's trust (`search`'s
`floored_text_score() * wot_mult() * recency_mult()`). The candidate signal is
how much the observer's NETWORK engaged with the hit — the events that LINK to
it (`e`/`E`/`q` naming its id: replies, reactions, reposts, zap receipts,
quotes, NIP-22 comments) whose author clears the lens's trust floor, counted
per hit, for a whole result page, on every search. Before it can be a ranking
input it has to fit in a search's budget. This measures only that cost; no
ranking was changed.

**The corpus** (`benchmark/capture_links.py`, read-only against
`search.brainstorm.world`, canonical observer `460c25e6…`, its one provider
`7d7ffd72…`): the live relay's own top-100 page for 12 content searches
(bitcoin, nostr, lightning, coffee, amethyst, primal, esposa, music, gm, zap,
freedom, privacy) plus a `popular` page (the 100 notes most named by the
newest 5,000 reactions — search pages lean young and lightly linked, the cost
lives in the tail), then EVERY event linking to those 1,262 hits UNGATED, then
the provider's 30382 for every author present. 20,105 events, fed through
`exportLoad` into a fresh local Vespa 8.763 (4 vCPU) — all accepted, and the
rebuilt lens reproduces the relay's: the store's per-hit gated COUNT equals the
live relay's on 255/260 hits, and each of the other 5 is a popular note that
gained one or two links between the link fetch and the COUNT (live ungated
count exactly that much above what was captured). Links per hit: median 0–5 on
search pages, up to 962 trusted (1,392 total) on one `amethyst` hit; the
`popular` top 100 carry 2,501 trusted of 6,133 — the gate keeps ~40–85%.

**Five ways to get the numbers** (median of 7 per page, single match thread,
one keep-alive connection per thread; a page is the top-N as the relay served it):

| strategy | what it issues |
|---|---|
| PER_HIT | one gated count per hit (`recency_gated_exact`, `hits=1` → post-gate `totalCount`, the store's NIP-45 shape), 16 concurrent |
| GROUPED | ONE gated query, `tag_index in ("e:<h1>","E:<h1>","q:<h1>", …)`, `all(group(tag_index) filter(regex(<page keys>)) each(output(count())))` |
| GROUPED_KIND | GROUPED with each key's group split by `kind` (the reaction / reply / repost / zap mix) |
| BY_AUTHOR | ungated, grouped by tag_index then pubkey; the lens's trusted set (`docs/gated-count.md`) picks whom to add |
| LOAD | the gated link documents themselves (attribute-only `idtimetag` summary), tallied client-side |

| page | PER_HIT | GROUPED | GROUPED_KIND | BY_AUTHOR | LOAD | GROUPED ungated |
|---|---:|---:|---:|---:|---:|---:|
| top 20 — median / p90 | 25.5 / 28.4 ms | **9.9 / 12.4** | 11.6 / 16.1 | 13.2 / 24.3 | **9.9** / 23.7 | 10.0 / 19.1 |
| top 50 | 53.8 / 60.1 | **15.3 / 20.5** | 19.7 / 22.2 | 21.8 / 39.1 | 14.8 / 56.5 | 16.7 / 21.7 |
| top 100 | 79.5 / 87.0 | **22.3 / 31.0** | 27.2 / 38.2 | 30.4 / 55.8 | 14.8 / 57.8 | 21.8 / 30.5 |
| heaviest (`amethyst` 100: 2,354 trusted / 4,699) | 86.3 | 31.0 | 41.1 | 55.8 | 104.9 | 45.6 |

What it says:

- **One grouped query per page is the shape.** Flat at 10–40 ms from 20 to 100
  hits and from a few dozen to 6k links; PER_HIT is 2.5–3.5× slower here, and
  on a multi-node cluster it is N queries each fanning out to every content
  node. GROUPED_KIND adds ~2–5 ms for the per-kind breakdown a real ranking
  would weigh.
- **The `filter(regex())` is not optional.** `group(tag_index)` groups an array
  attribute by EVERY element, so without it each link's whole tag list becomes
  groups (a reply's `p` list, its thread root, …): 6,137 groups for the 26 that
  matter on the `popular` top 20, 117 ms → 17 ms with the filter.
- **The gate is free at these sizes.** GROUPED gated and ungated cost the same:
  ranking a few thousand matches is noise next to the grouping. BY_AUTHOR —
  the winner for 5.7M-match COUNTs — is a loss here (it pays per author
  group), and so is the trusted set it needs in memory.
- **GROUPED is not exact: +2.6%** (net +493 over 18,682 links, 168 hit-pages
  affected). Grouping counts array ELEMENTS, so a link naming the hit twice is
  counted twice: NIP-22's `E`+`e` on every top-level comment, `e`+`q` on a
  quote-reply, a client's duplicated `e`. LOAD and PER_HIT are exact (0
  differ). For a log-scaled ranking input 2.6% is noise; if it is not, LOAD is
  exact and as cheap on a typical page — but it grows with the links it returns
  (105 ms on the heaviest page) where GROUPED does not.
- **What the trusted links are**: kind 1 38%, 7 21%, **1985 18%**, 9735 13%,
  6 7%, 1111 2%, bookmark lists 10003 1% (top 100). The NIP-32 labels are
  almost a fifth of all trusted links — a ranking would want to choose its
  kinds and weights rather than count every link alike.

**Production scale, one sanity point.** The local corpus is 20k documents, so
it measures the link sets, not 211M documents across nodes. Against the live
relay (read-only, median of 3): ONE gated COUNT whose filters name a whole
page's links — the same match-and-gate work GROUPED does, minus the grouping —
takes 62–137 ms for a top 20 and 100–155 ms for a top 100, against 60 ms for a
gated COUNT matching nothing (the wire + relay floor). So roughly 0–95 ms of
engine work at production scale, with the floor dominating. One per-hit COUNT
there is 56 ms median / 103 ms p90, serial — 20 of them is out of budget.

**What building it would take** (not done): the signal depends on the observer,
so it cannot be precomputed per event, and a rank profile cannot reach another
document's links — it has to be a second query over a candidate window: the
search's top K (its first phase already orders ~50k matches; K = page or
`rerank-count`-sized), one GROUPED_KIND query over those K, re-scored in the
store. Expected cost ≈ one extra engine round trip of 20–40 ms locally,
tens of ms on the live cluster. A store method on `EventIndex` would also be a
port member — `TrustProjection` and `MeteredEventIndex` in the same commit
(`PortDecoratorsTest`).

### The rerank, prototyped: `sort:links` (`linkRerankProbe`, 2026-10-22)

Built as above, opt-in per query, and reshaped three times on the way; what ships:

- **`EventIndex.scoreLinks(targets, linkers, weights)`** scores each hit's links per
  PERSON, in three engine reads per page (two concurrent):
  1. people: one grouping, key → author → kind, every kind but zap receipts, on the
     `link_trust` profile (event.sd) — `recency_gated_exact`'s observer gate verbatim
     with the author's rank cell as the score, so `sum(relevance())` is the author's
     trust and a below-floor author is gone before the grouping;
  2. zaps: the receipts as documents on the attribute-only `idtimetag` summary,
     signer-gated by the same profile. A receipt is signed by the RECIPIENT's LNURL
     server, so its person is the zapper its `P` tag names — another element of the
     same `tag_index` array the key lives in, which a grouping cannot reach (inside a
     key's group Vespa binds the attribute to that key alone; tried, measured empty);
  3. zapper trust: one query on `reputation.sd`'s new `trust_cell` profile.
- **`LinkWeights`** (the store's policy, data): every link +1, a NIP-56 report −1,
  someone else's deletion request (kind 5) and a mute list (10000) 0; per person and
  kind each repeat worth half the one before (≤ 2); per person the kinds summed and
  clamped to ±5, times their trust (rank / 100); people summed; the hit's own author
  left out. One link naming a hit by `e` AND `a` (a like on an article) is one link:
  counted per key, then the max across a hit's keys. A receipt with no `P` (46% of the
  captured ones) counts once at its signer's trust. `e`, `a` and a NIP-18 quote's `q`
  (by id, or by address on an addressable) link; NIP-22's uppercase roots are not read
  (a comment carries a lowercase `e` too), and a quote-reply's `e` + `q` is one link.
- **`LinkRerank`**: each of the top 100 hits' engine score × `(1 + |E|)^(±0.5)`,
  clamped to [⅓, 3], the whole page re-sorted, each filter cut back to its own limit
  (a read asking for fewer is recalled at 100 — only when a lens resolves; without
  one nothing is widened).

`TrustedLinksIT` pins it on a real Vespa, every number against a hand-worked sum:
the gate at `hits=0`, repeats halving, the author excluded, a zap at its zapper's
trust (not the signer's), an untrusted zapper and an untrusted signer both counting
nothing, a `P`-less receipt at its signer's trust, a lone trusted report at −0.5, and
the end-to-end reorder, at `limit 1` too.

**Why per person.** On the captured pages, trusted links per (note, person): 1 link
for 3,534 pairs (46% of links), 2–5 for 1,216 (37%), 6+ for 80 pairs that carry 17%
of all links. The 6+ were almost all zap receipts grouped by their SIGNER — a "person"
with 241 links to one note was a wallet service carrying 85 different zappers. The
humans who repeat are repliers (606 of 2,295 note-and-replier pairs reply more than
once: conversations), and 10% of trusted links were a note's author in their own
thread. Only 214 of 439 zappers clear the floor themselves, while the services
signing for them sit at 56–99 — so the signer's trust let untrusted zappers through.

**Why capped.** A page's text relevance comes in tiers (`LINK_PROBE_MODE=bands`):
1–3 per page, a primary-field match (~130,000 text score) over a body match (~4,000),
30–50× apart in the final score, while inside a tier neighbours are tied (median
neighbour ratio 1.00; best/median 1.0–2.1× from author trust and recency). Crossings,
counted as pairs where a worse tier ends above a better one, and how deep into the
better tier the deepest goes (1 = its last hit):

| page | uncapped (pairs, deepest) | capped at ×3 |
|---|---:|---:|
| lightning | 25, 3 | 17, 1 |
| music | 4, 1 | 0 |
| gm | 44, 1 | 44, 1 |
| zap | **58, 30** | 20, 1 |
| freedom | 1, 1 | 0 |
| the other 7 | 0 | 0 |

Capped, a crossing only ever passes the LAST hit of the better tier — `gm`'s 44 are
all one low-trust primary-field news link already only 1.7× above the body tier —
where uncapped, `zap`'s body matches climbed 30 places into the primary-field tier.
Engagement decides among near-ties inside a tier and nudges across a border; it
never overpowers the text match.

**Cost** — same capture, same local Vespa (8.763, 4 vCPU), through `open()`, the 12
search pages, median of 7:

| page | base search | widened to 100, no rerank | `sort:links` | added (median) | hits changed vs base |
|---|---:|---:|---:|---:|---:|
| top 20 | 16–99 ms | 25–90 ms | 64–121 ms | **+64 ms** | 3–15 of 20 at strength 0.5 |
| top 50 | 24–65 ms | 27–61 ms | 72–110 ms | **+59 ms** | 6–25 of 50 |

The steps that led here, on the same pages: one grouping key → kind, every link a
plain count, +45 / +34 ms; trust-weighted, same grouping, +47 / +38 ms; per person
with the zap read and the zapper-trust read, +64 / +59 ms. The per-person grouping
is the larger share of the step (it pays per author group, ×2–3 on the heaviest
notes), the zap and trust reads the rest.

**What it does to the heads** (strength 0.5): `bitcoin`'s 55-reply thread scores 12
from 13 people, where counting gave it 72; the Ditto trend bot (`pub.ditto.trends`,
NIP-32 labels republished every ~15 minutes, 306 of them on one `amethyst` release
note) is one person per note, ≤ 2 × its trust; past the ×3 ceiling (8 fully trusted
people's worth) hits tie on engagement and the engine's own order decides among
them. **Not visible yet**: zap AMOUNTS and report REASONS — `tag_index` keeps a
tag's value only, so both need a feed-time attribute; the same feed-time pass could
write a per-event "actor" (the zapper, also for the 46% of receipts without `P`,
from the `description`) and fold the zap read into the grouping.

`./gradlew :benchmark:linkRerankProbe --args="/tmp/links.json [limit] [reps] [strengths]"`
prints the latency table and, per term, the reranked head (new position, engine
position, link score, people, counted links by kind, the note);
`LINK_PROBE_MODE=bands` prints the tier view above.

### Does the order make sense? A blind judgment on real searches (`rank_eval.py`, 2026-10-23)

**Setup.** 20 queries (the 12 above plus pizza, linux, photography, bom dia, election,
football, "lightning wallet", "nostr client"): the live relay's top 300 per query under
the canonical observer, every event linking to them, and the provider's cards for every
author AND every zapper (62,458 events), fed into a fresh local Vespa. The local default
top 10 reproduces the relay's: 6–10 of 10 shared, 10 on most queries. Four orders per
query, top 10 each: the default (`base`), `sort:links` (`links`), and both again with a
note's subject match moved from the 130,000 rung (`w_name_tier`, shared with a profile's
name match) to the body's ~4,000 (`flat`, `flat_links`). Two independent readers saw
only the query and the four unlabeled lists (post text, date, short author id; order
shuffled per query, independently per reader, key kept apart), graded every result 0–2
and ranked the lists.

| order | nDCG@10 (reader 1 / 2) | mean place | best list (r1 / r2) |
|---|---:|---:|---:|
| default | 0.578 / 0.545 | 2.80 / 2.75 | 0 / 1 |
| **sort:links** | **0.694 / 0.647** | **2.00 / 1.60** | **8 / 13** |
| flat | 0.549 / 0.500 | 3.15 / 3.30 | 3 / 2 |
| flat + links | 0.669 / 0.587 | 2.05 / 2.35 | 9 / 4 |

- **`sort:links` is better**: higher nDCG than the default on 17 of 20 queries for one
  reader and 15 of 20 for the other (sign test p = 0.003 / 0.04), placed above it on 14 /
  17. The readers agree on the best list for 14 of 20 queries. Where it lost (lightning,
  coffee, and one reader's zap/freedom), it lifted an engaged but lightly relevant post
  ("stickers from the lightning store" over an ACINQ explainer) — and the default
  lightning page carried an 11th, spliced-in result that padded its nDCG.
- **Demoting subject matches alone makes it WORSE** (`flat` vs default: better on 5,
  worse on 10, same on 5, both readers). A note with a NIP-14 subject naming the query is
  usually a headline post — a good result. What is wrong with those pages is their AGE,
  not their subjects; see the next point.
- **The default is stale.** Median top-10 age is ~2 years (704 days; bitcoin, nostr,
  lightning, zap, "nostr client" ~3 years) although the candidate pools are young —
  "bitcoin"'s median candidate is 51 days old and 101 are under 30 days, yet none reaches
  the engine's top 100: every hit there matches in a subject tag (old clients wrote them;
  current ones write hashtags, which land on the body rung, 30× lower). Flattening the
  rung did not bring the fresh ones up either: the old notes match in the body too. A
  stronger recency term is the next thing to sweep (`rankAb`, `query(w_recency)`).
- **One author takes a page.** 3.3 repeated authors per top 10 on average, in every
  order: one account's #bomdia posts (7 of 10), a podcast's show notes ("lightning
  wallet": 5), a quote bot, Mostro's release notes. Both readers named it as the main
  reason a page lost. Engagement can deepen it (bitcoin under `sort:links`: one
  Portuguese author's posts, 6 repeats). The store's per-author cap exists and is off
  by default (`maxHitsPerAuthor`); it is the cheapest fix left untested here.
- **Junk that still reaches a top 10**: exact cross-posted duplicates, bare image
  links and hashtag-only posts, reply stubs whose subject is a `nostr:note…` reference
  ("Ok" at #3 for "nostr"), and off-topic word matches ("Electron apps" for "election").

**Caveats.** The readers are language models (one model family, two independent
packets), the sample is 20 queries at top 10, and the local candidate pool is the
relay's top 300 per query — a hit the relay ranks past 300 cannot surface here.

**Follow-up: a stronger recency term, and a per-author cap (2026-10-23).** Same corpus,
same blind protocol, orders rebuilt offline from the engine's top-100 window
(`LINK_PROBE_RECENCY`, `rank_eval.py packets … "<specs>"`; the rebuilt default and
`sort:links` pages match the store's served pages hit for hit). The cap keeps at most
2 hits per author and REFILLS from further down the window, which the store's
`maxHitsPerAuthor` does not (it drops, and the page comes back short).

Round 1 — the default order at five `query(w_recency)` values (`recency_mult()` is
`1 + w × freshness`, freshness halving at 30 days; 0.1 ships):

| `w_recency` | nDCG@10 (r1 / r2) | mean place | best (r1 / r2) | median top-10 age |
|---|---:|---:|---:|---:|
| 0.1 | 0.512 / 0.528 | 3.55 / 3.75 | 4 / 4 | 707 d |
| 1 | 0.539 / 0.537 | 3.30 / 3.55 | 3 / 1 | 632 d |
| 3 | 0.543 / 0.543 | 3.05 / 3.15 | 2 / 2 | 575 d |
| 10 | 0.569 / 0.576 | 2.75 / 2.65 | 4 / 3 | 442 d |
| **30** | **0.590 / 0.594** | **2.35 / 1.90** | **7 / 10** | **386 d** |

Monotone for both readers, still rising at the top of the range; per query 30 beats
0.1 on 13 / 14 of 20 (p = 0.26 / 0.12 — the trend across five weights and two readers
is the stronger evidence). Even at 30 the median top-10 note is a year old: the subject
rung (30×) still holds the head.

Round 2 — combinations:

| order | nDCG@10 (r1 / r2) | mean place | best (r1 / r2) | repeated authors / 10 |
|---|---:|---:|---:|---:|
| `sort:links` (w 0.1) | 0.622 / 0.599 | 3.15 / 3.15 | 1 / 3 | 3.2 |
| `sort:links` + cap 2 | 0.621 / 0.593 | 2.75 / 3.00 | 6 / 3 | 1.7 |
| **`sort:links`, w 30** | **0.644 / 0.591** | **2.50 / 2.55** | **9 / 7** | 3.9 |
| `sort:links`, w 30, + cap 2 | 0.607 / 0.574 | 2.85 / 2.70 | 2 / 4 | 2.1 |
| w 30 + cap 2, no links | 0.561 / 0.537 | 3.75 / 3.60 | 2 / 3 | 2.1 |

- **Recency and engagement compound**: `sort:links` at w 30 is placed above `sort:links`
  at 0.1 on 13 / 14 of 20 queries, and engagement still adds on top of recency + cap
  (better on 13 / 13, placed above on 14 / 14).
- **The author cap does not pay**, although both readers name single-author pages as the
  commonest failure: at w 30 it is worse than no cap on 10 / 9 queries and better on 5 /
  5. The hits that refill a capped page come from further down the window and are weaker
  than the third post they replace. Not worth turning on as is; a cap that only demotes
  (a repeat sinks a few places) rather than replaces is the variant left untested.
- **Before shipping a recency change**: `w_recency` is shared by every kind, and the kind-0
  profile searches `rank_cases.json` pins were calibrated at 0.1 (see the comment above
  the input in event.sd). Run `rankAb` over the cases at the new weight, and keep
  `RankRegressionIT` green, before changing the default; a note-only weight is the
  alternative if profiles regress (a per-kind split was tried and rejected 2026-08-22 on
  a time-flat corpus — this corpus is not time-flat).

Round 3 — recency past 30, and a DEMOTE author rule (`+demote`: greedily, each further
hit of an author already on the page scores × 0.5 per hit it already has; nothing is
dropped, nothing refilled). Ages here and below are the median across queries of each
page's median top-10 age:

| order (all `sort:links`) | nDCG@10 (r1 / r2) | mean place | best (r1 / r2) | repeated authors / 10 | median age |
|---|---:|---:|---:|---:|---:|
| w 30 | 0.644 / 0.631 | 3.35 / 3.05 | 3 / 4 | 3.9 | 110 d |
| w 100 | 0.650 / 0.632 | 2.75 / 3.15 | 2 / 2 | 4.2 | 59 d |
| w 300 | 0.643 / 0.622 | 2.80 / 3.20 | 4 / 2 | 4.2 | 23 d |
| w 30 + demote | 0.602 / 0.612 | 3.25 / 2.85 | 5 / 3 | 0.9 | 87 d |
| w 100 + demote | 0.600 / 0.607 | 2.85 / 2.75 | **6 / 9** | 1.0 | 44 d |

- **Recency plateaus at 30**: 100 and 300 keep making pages younger and are not judged
  better.
- **Demote is mixed**: it nearly removes repeats and is the list most often picked first
  at w 100, but its nDCG drops on 13 / 12 queries (rises on 7 / 8) — the readers like a
  varied page and mark down the weaker hits variety brings up. Not a default.

**What a global `w_recency` does to profile search** (`rankAb --rank-key`, the 27
`rank_cases.json` cases over a fresh relay capture of them — `capture_links.py --kinds all
--no-links` — in a second local Vespa). `--rank-key` is new: `rankAb` sits below the store,
so without the lens's service key an observer's query trusted nobody and every case read
MISS. Of the 8 cases with an expected id, 4 are absent from the capture (replaced profiles,
the "Verified Human" splice the store adds, odell past the relay's top 300); of the rest,
`Primal` goes #3 → #5 at w 10 and 30, #6 at w 100, and the median top-10 age 700 d → 87 /
78 / 77 d. Read as pages (`--dump`), w 30 puts San Jose meetup calendar events (kind
31923) above every "Jose" profile, and a Josh above the Joses. Recency on REGULAR kinds
only (a temporary schema knob, reverted) fixed "jose" but sank profiles under fresh notes:
a note saying "Vitor" at #1, `Primal` at #36. And `RankRegressionIT`'s ladder claim pins
that at w 2 a same-day body hit must not cross a five-year-old weak-tier hit (at w 20 it
does). So a stronger recency weight is a property of the QUERY — a notes-only search,
which all 20 evaluation queries were — not of a document kind; profile and mixed-kind
searches keep 0.1.

Round 4 — can the tiers stay intact and the pages still be fresh? `fw<x>`: a note's
subject match moved to the body rung (`LINK_PROBE_NAME_TIER=4000`), at a moderate
`w_recency`:

| order (all `sort:links`) | nDCG@10 (r1 / r2) | mean place | best (r1 / r2) | median age | hits off the top text tier / 10 |
|---|---:|---:|---:|---:|---:|
| w 0.1 | 0.619 / 0.666 | 3.30 / 3.00 | 4 / 4 | 841 d | 4.2 |
| w 3 | 0.632 / 0.660 | 3.25 / 3.25 | 0 / 0 | 593 d | 4.4 |
| **w 30** | 0.645 / 0.647 | **2.50 / 2.55** | **9 / 8** | 110 d | 5.5 |
| flat, w 1 | 0.611 / 0.636 | 2.90 / 2.95 | 4 / 5 | 417 d | 1.9 |
| flat, w 3 | 0.598 / 0.608 | 3.05 / 3.25 | 3 / 3 | 147 d | 2.6 |

The readers pick the same best list on 19 of 20 queries. w 30 is the list they pick
(placed above w 0.1 on 14 / 13 queries, above w 3 on 13 / 13; p ≈ 0.1–0.3 each), while
nDCG barely separates any of the five. Flat w 3 is nearly as fresh with half the tier
crossings, and per query a tie with w 30 (nDCG 10–10, 10–9), but first only 3 times.
Freshness is what is rewarded; keeping the tiers strict is a design choice these readers
did not ask for.

**Shipped (2026-10-23): a search for notes alone ranks at `w_recency` 30.** The store
sends `EventQuery.recencyWeight` = `NOTE_RECENCY_WEIGHT` when a search's kinds are
exactly `[1]` (`mapping/FilterMapping.kt`); the engine sends it only on the `search`
profile, and every other shape — no kinds, profiles, mixed kinds, other kinds — keeps
event.sd's 0.1. One REQ is one scale: its searches are merged on their scores, so when
they disagree (`kinds:[0]` beside `kinds:[1]`) every one drops back to 0.1
(`PageAssembly.oneRecencyScale`) — or the notes would bury the profiles in the merge.
At 31× a fresh note crosses at most one rung, never two (weak → exact is 32.5×);
`RankRegressionIT` claim 6 pins both sides at this weight.

**The notes tab (2026-12-29): `[1, 11, 1111]` ranks at 30 too.** vespa-relay's Notes tab asks
for threads and comments beside the notes, so it missed the rule above and served pages with a
median top-10 age of 918 days. Same 20 queries and lens. The pool per query, read from the live
relay: its top 300 for the tab, for each of the three kinds alone, and for `sort:recent` (kind 1,
and 11 with 1111); 24,677 posts and 3,807 cards. The local top 10 at 0.1 shares 9-10 hits with the
live tab on 19 queries, 6 on `gm`. `rankAb --kinds 1,11,1111` wrote the pages; two blind readers
graded and ranked four of them (identical pages count as ties, nDCG over the four pages' hits):

| `w_recency` | median top-10 age | nDCG@10 (r1 / r2) | mean place | placed above 0.1 (r1 / r2) | comments, threads / 10 |
|---|---:|---:|---:|---:|---:|
| 0.1 | 918 d | 0.533 / 0.574 | 3.40 / 3.35 | | 0.0, 0.3 |
| 3 | 733 d | not judged | | | 0.15, 0.75 |
| 10 | 163 d | 0.618 / 0.648 | 2.67 / 2.62 | 16 / 16 of 20 | 0.3, 0.85 |
| **30** | **54 d** | **0.649 / 0.673** | **2.10 / 2.00** | **16 / 16 of 20** | 0.35, 0.9 |
| 100 | 37 d | 0.673 / 0.675 | 1.82 / 2.02 | 16 / 15 of 20 | 0.35, 0.9 |

- **30 beats 0.1**: placed above it on 16 of 20 queries by each reader (sign test p = 0.012), nDCG
  higher on 15 and 14 (p = 0.04 / 0.12).
- **100 is not judged better than 30** (placed 11-5 and 8-8), and it crosses two rungs.
- **It lost** nDCG for both readers on `bom dia` (-0.33 / -0.26), `lightning wallet`, `primal` and
  `coffee`: fresh, thin posts over older substantive ones.
- **Comments do not flood the page**: about one hit in three pages. Searches for comments or threads
  WITHOUT notes were not judged and keep 0.1.
- The readers are language models of one family, as before.

    python3 benchmark/capture_links.py /tmp/eval.json --per-term 300 --popular 0 --no-oracle --terms "bitcoin,nostr,…"
    VESPA_URL=http://localhost:8080 ./gradlew :benchmark:exportLoad --args=/tmp/eval.json
    LINK_PROBE_MODE=dump LINK_PROBE_OUT=/tmp/eval.dump.json ./gradlew :benchmark:linkRerankProbe --args="/tmp/eval.json 10"
    python3 benchmark/rank_eval.py packets /tmp/eval.json /tmp/eval.dump.json /tmp/eval-out
    # two readers grade packet-1.json / packet-2.json into grades-1.json / grades-2.json
    python3 benchmark/rank_eval.py score /tmp/eval-out

Reproduce:

```
python3 benchmark/capture_links.py /tmp/links.json                 # ~15 min, read-only
VESPA_URL=http://localhost:8080 ./gradlew :benchmark:exportLoad --args=/tmp/links.json
python3 benchmark/links_probe.py --capture /tmp/links.json --reps 7
```

## Replaying a pin bump on real data (`pinReplayProbe`, 2026-10-06)

The `d792ebc4bf` → `68268da413` Quartz bump ships with a 61-kind
`reindexFullTextSearch(kinds)` list read off upstream's diff (the pin note in
`gradle/libs.versions.toml`). A kind the list misses is never repaired and
nothing fails: every test derives and compares under ONE pin, and drift only
exists between two. So the list was checked against real events instead
(`benchmark/pin_replay.py` holds the procedure):

- **Corpus**, captured read-only from search.brainstorm.world: 600 recent
  events of each listed kind that has any (8,803; 34 of the 61 kinds hold
  zero live events), and a CONTROL set — up to 150 of each of the 131
  searchable kinds NOT on the list, kinds 0 and 1 among them (127 hold
  events) — with the
  canonical observer's 10040 and 3,000 of its provider's 30382s. 28,608 docs
  loaded through `exportLoad` at the OLD pin.
- **Old pin**: 0 stale. **New pin, before the repair**: 2,309 stale, in 15
  kinds — 30142 600/600, 31890 569, 30030 478, 38000 192, 20 154, 1065 142,
  5 127, 9802 37, 31/32/33 2/1/2, 62 1, 30175 1, 30296 1, 30297 2. **Every
  one on the list; no control kind moved.** Listed kinds that did not move
  here move only on shapes this sample lacks (none of the 600 kind 14s
  carries a `subject`, no captured video carries `segment` chapters, no
  10003 uses the legacy `name`).
- **The repair**: 8.3–9.5 s for the 61 kinds on this corpus. The pre- and
  post-repair snapshots differ in exactly the 2,309 documents (the reindex
  reports no count of its own; this is the snapshot diff), and afterwards
  nothing is stale: the store holds what the new pin derives on every
  document. Run at the old pin
  again, it rolls the columns back just as cleanly — a revert of the pin is
  the same repair.
- **Searches** (`pin_replay.py probes`/`grade`, through the whole store):
  134/134 terms the new pin adds (titles of 30142 learning resources and
  31890 feeds, 38000 market questions moving out of the body, imeta `alt`,
  1065 captions, deletion and vanish reasons, highlight context) miss before
  the repair and hit after; 3/3 dropped terms hit before and miss after;
  556/556 control terms hit both times. Checked by hand, not by the
  probes (all of which read `include:spam`): `observer:` searches over the
  repaired kinds still gate — every lensed hit's author holds a card.
- **Live size of the repair** (COUNT on the relay the same day): ≈2.9M
  documents across the 61 kinds, 2.27M of them kind 34236, which this sample
  says almost never moves — the scoped walk still reads them all, so that is
  where the repair's time goes.

One deliberate loss to know about: kind 30030's `content` is NIP-51's
encrypted private-item slot and is no longer indexed, so the 25 sampled
emoji packs that put PLAINTEXT there (VRML scenes, captions) stop matching
on it.

The replay also found a bug unrelated to the bump. A word from a real 31890
title, "feeeeeeeeed", failed its whole REQ with an HTTP 400. Vespa's
container (`InputCheckingSearcher`, in the default search chain) refuses any
phrase that repeats one term more than five times in a row, or more than ten
times anywhere in it, and the body gram net is a phrase of trigrams: eight
e's is six "eee" in a row, a 24-character "hahaha…" eleven "hah". Quoted
phrases and `-exclusions` are phrase grammar too, so six identical words in
a row, or a quoted sentence saying "the" eleven times, failed the same way.
`engine/query/PhraseRuns.kt` rewrites these into what Vespa accepts (no gram
phrase for such a word; a typed phrase's run cut to five, and a phrase split
into required pieces at a term's eleventh occurrence), keeping the check in
the chain as the cost guard it is. Its terms are counted as Vespa's query
tokenizer reads them, over-counting where unsure: every emoji is a word
("gm ☕☕☕☕☕☕" was the same 400), combining marks stay inside one (Devanagari),
and compatibility forms fold together. A quote character INSIDE a word
(`x"no-no-…`, an iOS `“ha-ha-…”`) made Vespa's default grammar parse the
rest as a phrase, so positive words drop them. The live gate judges streamed
events by the same rewritten phrases. `SearchExactTextIT` runs every shape
against a real Vespa.

## A scoped reindex holding the write lock (`reindexLockProbe`, 2026-11-10, #160)

`reindexPage` used to read its visit page while holding `writes`. A kind-scoped
walk over a sparse selection scans many documents per page, so every other write
in the process waited out each scan. Measured on a single local
`vespaengine/vespa:latest` 8.781.11 (4 cores, 15 GB) with 2,000,000 synthetic
docs, every 200th one a kind 30023 (0.5%). For scale only: #160 estimated
staging's 66-kind repair at "on the order of 3M of 445M" docs (~0.7%), and that
was never counted. The walk is `reindexFullTextSearch(listOf(30023))` at batch
1,000, 10 pages. While it runs, the probe inserts plain kind-1 notes from the
SAME store every 25 ms, on a thread of their own. `PROBE_DRIFT=1` strips the
30023s' search columns before each walk, so every walk re-puts all 10,000.

Steady state, walks 2 and 3 of each run, all on the same corpus and the same day.
"Under the lock" is `lock.reindex.hold`. The no-walk insert p50 was 11.6–13.7 ms
across these runs:

| `reindexPage` | walk | under the lock | inserts during the walk |
|---|---|---|---|
| re-putting, before (visit under the lock) | 2.8–2.9 s | 2.6–2.7 s | 10–11 per walk, **p50 264 ms** |
| re-putting, existence check + batched put | 2.9–3.1 s | 1.47–1.54 s | ~40, p50 18–20 ms, p95 153–158 ms |
| re-putting, test-and-set put, one per request | 5.3 s | 3.4–3.7 s | ~42, p50 18 ms, p95 419 ms |
| **re-putting, test-and-set put, batched (shipped)** | 2.9–3.2 s | 1.39–1.65 s | 39–45, p50 15–20 ms, p95 153–180 ms |
| visit-only, before | 1.5 s | 1.38–1.39 s | 10 per walk, p50 130–132 ms |
| **visit-only, shipped** | 1.5–1.6 s | 0 | 34–38, p50 17.5–20.1 ms, p95 24–29 ms |

Before, each insert waited out about one page. The visit and the drift check now
run with no lock held. Only the re-put takes `writes` (or the trust gate for
cards), as `EventIndex.putAllIfStored`: one test-and-set put per doc,
`event.id == "<id>"` and never created, batched through the bundled handler.
Measured by hand on this Vespa: a put whose document is missing, or holds another
event, answers `CONDITION_FAILED` (412 on `/document/v1`) and writes nothing.
`ConditionalRePutIT` pins that on both client paths and both storage layouts.

What the condition costs: about what the existence query it replaced did. The lock
time per re-putting page is the same ~140–165 ms, so it buys correctness, not
speed. It is atomic in the engine, so it also holds against a writer in another
process, which the existence check could not. Sent one per request, it held the
lock 2.3x as long, because the feed client sends one document per request where
the batch handler sends 100. That is why it rides the batch. The remaining p95 of
inserts during a re-putting walk is that put phase.

Page time follows the selection's DENSITY. This corpus is 220x smaller than
staging, so the seconds-long pages #160 predicts for a sparser set (75k of 445M)
are an extrapolation, not a measurement.

**The probe's first version misled.** It ran the writer on `runBlocking`'s one
thread, shared with the walk, and the walk's CPU work (extraction, request
building) held back each insert before its timer started. That hid the wait from
the latencies, and it only showed as fewer inserts than fit. The writer now has a
thread of its own, the probe prints how many inserts the no-walk pace would fit,
and every number above is from that version.

**A separate, older stall showed up here.** Now and then one visit page went
silent until the client's 120 s visit read timeout fired: 3 of 18 walks on the
first day, 2 of 42 on the second, once with the OLD code and only reads
overlapping it. It was not #160's change. It was the shared HTTP/2 connection,
and visits now leave it: see "A visit page that stops mid-body" below.

```bash
PROBE_DOCS=2000000 PROBE_EVERY=200 PROBE_WALKS=3 PROBE_DRIFT=1 ./gradlew :benchmark:reindexLockProbe
```

## A visit page that stops mid-body (2026-11-10)

**What it looked like.** A reindex walk's page took 121 s instead of ~0.3 s,
now and then: the client's visit read timeout (120 s) firing, then the retry
succeeding. The container's access log showed nothing for the page, because a
request the client resets is never logged.

**What the wire showed.** `reindexLockProbe` (2M docs, re-putting walks) ran
under `tcpdump` on both hops of the local Docker proxy, decoded with
`tshark -d tcp.port==8080,http2`. Two stalls in one run, both on the store's
shared h2c connection:

| stream | headers | body before the stall | then |
|---|---|---|---|
| 1561 | 200 in 0.21 s | 29,754 B in 3 DATA frames, in 0.23 s | nothing; client RST at +120.2 s |
| 22681 | 200 in 0.22 s | 10 B, exactly `{"pathId":` | nothing; client RST at +120.2 s |

The request reached the container, which answered and began the body, then
stopped writing that one stream. It was not flow control. The client grants
16,777,216 B per stream (its SETTINGS) and the page is ~38 KB. The connection
kept over 11.5 MB of credit all run, and about 2 MB of other streams' DATA
flowed on it during each stall. These are the frames on the container's side of
the proxy, so the container stopped sending; the Docker proxy dropped nothing.

**HTTP/1.1 does not stall.** During the next 6 minutes of the same load, the
same visit ran from a separate HTTP/1.1 client (Python `http.client`, one
connection per page). It walked 2,400+ pages and none went silent for more than
5 s. Over the same minutes the store's own visits, still on h2c, stalled in 2 of
12 walks. With `VespaHttp.visitHttp` moved to HTTP/1.1 on a pool of its own,
the same load gave 0 stalls in 30 walks, against 4 in 15 before on the same day
(odds of that by chance, at the old rate: about 1 in 11,000). Steady-state walk
time was unchanged: median of walks 2-3, 4.65 s after and 4.6 s before. The
store's visits reused one keep-alive connection per JVM (90 requests, 3
connections).

**What stays open.** Why Vespa's container stops writing a stream on a busy h2c
connection was not found. Its log had nothing at warning level, and no public
Vespa or Jetty report matched. Two proton `compactfixup.attribute.enumstore`
events fell within 1.5 s of the two captured stalls, and a third did not, so
that is a lead, not a cause. Queries still share the h2c connection. The
`newestVersions` body that went silent for 4 h 40 min in production
(`VespaHttp.BODY_IDLE_TIMEOUT_SECONDS`, vespa-relay#289) has the same shape, and
the body idle timeout is what bounds those.

## One assistant run: 150,000 cards by one service (`cardRunProbe`, 2026-10-26)

**The production report.** brainstorm's GrapeRank run publishes ~150,000 kind
30382 cards, every one signed by the SAME service, every few minutes, and
each run supersedes the last. The relay took ~17 minutes to store one, so it
was saving slower than the publisher was signing. `cardRunProbe` replays that
shape: one 10040 naming the service, then `RUNS` runs of `N` cards through
`batchInsert` at the relay's publish batch (`BATCH`, 1000) from `WORKERS`
concurrent callers (2, the relay's `RELAY_INGEST_CONCURRENCY`), run 2
superseding every card of run 1. It prints the stage split per run and checks
200 sampled subjects carry that run's rank.

    VESPA_URL=http://localhost:8080 N=150000 ./gradlew :benchmark:cardRunProbe
    VESPA_ADDRESS_KEYED=1 N=150000 ./gradlew :benchmark:cardRunProbe

Single local Vespa 8.763.13 (4 cores, 15 GB), the superseding run — the
steady state:

| mode | before | after | what changed |
|---|---:|---:|---|
| address-keyed (`VESPA_ADDRESS_KEYED=1`) | 139 cards/s (20k measured; **~18 min** for 150k) | **1,290 cards/s, 116.2 s** for 150k | one reaction per commit, not per card |
| read-then-supersede (default) | 952 cards/s, 157.6 s | **1,244 cards/s, 120.6 s** | one reaction per commit; no retract-then-rewrite |

Run-to-run spread on this box is ~10%: the port-member cut measured the
default row at 108.9 s with identical call counts (1 `proj.write`, 3 marker
round trips per batch), every engine stage — `write` and `remove` included,
which neither change touches — 10–15% slower in the later run, and the stages
summing to the lock hold (no time of the commit's own).

**Address-keyed puts, 100 per request (2026-12-29).** They were one request per card. Batched, with
each card's newest-wins still decided by the engine, address keying went from slower than the default
to the fastest path. The third run of 40,000 cards (`N=40000 RUNS=3`) on another box than the table
above (4 cores, Vespa 8.763.13), one run per row:

| mode | cards/s | removed ids Vespa holds after the 3 runs |
|---|---:|---:|
| read-then-supersede (default) | 3,111 | 80,000 |
| address-keyed, a request per card | 2,669 | 0 |
| address-keyed, batched | **5,731** | 0 |

Vespa remembers a removed document for 14 days (`pruneremoveddocumentsage`), at about 38 bytes of memory
and 48 of disk each (300,000 events stored and removed). A put over the same document removes nothing.

**Card commits in lanes (`VESPA_TRUST_LANES`, prototype, 2027-01-01).** One lane against four, event-id
keys, 4 callers, batch 1000, on one box of 4 cores holding both Vespa 8.763.13 and the client. Two runs of
each arm, alternated; both given. Run 3 supersedes run 2. The delayed arm puts 40 ms on every request
(a proxy on the way in), to stand for a cluster where a commit mostly waits: its marker round trip then
reads 54 ms, against 41-49 ms on production that day.

| | lanes | run 1, fresh (cards/s) | run 2 | run 3 |
|---|---:|---:|---:|---:|
| no delay (N=20000) | 1 | 2,458 / 3,110 | 1,523 / 1,589 | 2,003 / 1,919 |
| | 4 | 2,867 / 2,790 | 1,504 / 1,440 | 2,013 / 1,981 |
| 40 ms a request (N=12000) | 1 | 1,759 / 1,836 | 727 / 960 | 1,007 / 1,121 |
| | 4 | 2,103 / 2,080 | 975 / 1,052 | 1,395 / 1,360 |

With no delay the box was ~90% busy and lanes bought nothing: they overlap waiting, not work. With it, 16%
on fresh cards and 20-30% on superseding ones. What a cluster gains is not measured.

**Reputation behind the commit (`VESPA_TRUST_BEHIND`, prototype, 2027-01-02).** Same box, same probe, 12,000
cards, 4 callers, batch 1000, two runs of each arm alternated, both given. Cards accepted per second; the
cells still on their way at the end took another 0.0-0.2 s.

| | behind | lanes | run 1, fresh (cards/s) | run 2 | run 3 |
|---|---|---:|---:|---:|---:|
| 40 ms a request | no | 1 | 1,871 / 1,951 | 888 / 1,006 | 1,060 / 1,256 |
| | yes | 1 | 2,329 / 2,498 | 885 / 1,055 | 1,340 / 1,483 |
| | no | 4 | 2,396 / 2,499 | 1,108 / 1,189 | 1,332 / 1,479 |
| | yes | 4 | 2,790 / 2,878 | 1,183 / 1,184 | 1,571 / 1,791 |
| no delay | no | 1 | 3,282 / 4,000 | 1,433 / 1,849 | 1,965 / 2,249 |
| | yes | 1 | 3,679 / 4,077 | 1,620 / 1,807 | 1,852 / 1,909 |
| | no | 4 | 3,035 / 3,433 | 1,773 / 1,703 | 2,111 / 1,971 |
| | yes | 4 | 4,013 / 3,840 | 1,823 / 1,590 | 2,293 / 1,877 |

With the delay, 26% on fresh cards, 2% and 22% on superseding ones; with lanes too, 48%, 25% and 45%. Without
it nothing beyond the spread between runs: the box was out of CPU. Run 2 gains least because there the sweep of
the old versions is most of the hold (`remove`, 660 ms a batch against 180 for `write`): it goes one document a
request, which the delay inflates. What a cluster gains is not measured.

**Address-keyed: the per-card bracket.** The bulk path replayed each address
through `putIfNewer`, and the trust projection reacts per CALL: every card
paid its own crash-ledger bracket and its own cell write. Per 1000-card batch
that was 1,000 `proj.write` calls (5 ms each) and 3,000 `proj.marker` round
trips — and the marker ops were the cost, 78 ms each, because all 32
concurrent `putIfNewer`s (`PUT_FANOUT`) update the ONE `projection-dirty`
document, which Vespa serialises. 20,000 cards booked 4,690 s of marker time
against 90 s of cell writes.

**Read-then-supersede: the retraction its winner undid.** The commit wrote
its diff as `removeDocs(superseded)` then `putAll(winners)`. The projection
reacted to each: the remove RETRACTED every superseded card's cell, the put
wrote the same cell straight back, each behind its own bracket — 2
`proj.write` and 6 marker calls per batch, 150 of the run's 300 cell writes
undone by the next.

**The fix: react per COMMIT, not per call.** Both are one mistake — the
reaction's unit was the port call, and calls are not shaped by trust. The
store now wraps every trust-gated ingest commit in `TrustProjection.commit`:
each put or remove inside it does its event write and RECORDS, per card
address, the last thing that happened there (stored, or removed); the
commit's end applies the record in one pipelined pass — one `proj.write` (plus
one cell-remove call if anything was really removed) under one crash-ledger
bracket. A removal followed by its winner nets to the winner's update, so
nothing is retracted to be re-written. The bracket's write-ahead is declared
up front from the batch the store is committing (only what survived dedup),
and each call extends it only with what it was not told about, under a lock
— so 32 concurrent conditional puts write the marker zero times instead of
32 deep on one document. Every path gets this, including the sub-`BULK_MIN`
loop that admits a small batch one event at a time, with no new port member.
(A first cut added batch members to the port — `putAllIfNewer`, `supersede`
— which fixed the two measured paths and left every other caller one loop
away from the same cost; it was replaced by the commit.)

**What is left, per 1000-card batch, and why it was not chased further.**
Address-keyed: ~490 ms of conditional puts (`versions`, which no longer
includes the cell write), ~240 ms `proj.write`, ~30 ms of
marker. Default: `write` 255 ms, `remove` 195 ms, `proj.write` 278 ms. The
cell writes are now THROUGHPUT-bound, not call-bound: a 5000-card batch wrote
its cells at 1,072 ms against 5 × 255 ms, 16% better per cell — so
coalescing cells across batches (a write-behind buffer per run) would buy
little and cost a second crash-recovery path. The next lever is writing
FEWER cells: a re-signed card whose rank and followers are unchanged
rewrites an identical cell, and on a five-minute cadence that is likely most
of them. Skipping one needs the stored cell's value, which neither path has
in hand today (the conditional put does not return the version it replaced),
so it was left as the measured next step rather than guessed at.

**The marker under load (issue #183).** The ~30 ms of marker above was an
idle single node. On the 3-node staging cluster replaying a 17 h sync gap
(~1,500 docs/s), `proj.marker` booked 43.3 s of a 300 s window, 484 calls at
90 ms, against 155 commits: ~15% of the ingest lock. That is round-trip
latency under feed load, and the bracket was 3 marker calls (4 round trips) per
commit: write-ahead, clear, then a GET of the marker and a remove of the empty
document. Two cuts followed. A commit's clean finish no longer reads back or
removes the emptied marker (the empty document is harmless, and a drain that
empties the ledger still removes it), so a commit is 2 marker calls. A card
whose signer no 10040 maps is no longer insured at all, because it writes no
cell. It is judged off the provider map's in-memory peek, and everything is
insured whenever the peek has no answer. A mirror's by-kind card ingest is
mostly such cards, and those commits now make no marker call. Neither cut has
been measured on a loaded cluster yet. To check one, run `cardRunProbe` against
a Vespa under concurrent feed, not an idle one, and report `proj.marker` calls
per batch next to the total.

## What an open NIP-77 session holds (`PackedNegentropyStorage`, 2026-12-27)

A relay keeps the sealed set of every NEG-OPEN for as long as the peer leaves the session open, and
the store builds it. It used the negentropy library's `PrefixSumStorageVector`: 40 bytes an id for
the timestamp and the id, and 32 more for a running sum before every id. On G1 the flat arrays cost
more than their length besides, since one of half a region or more takes whole regions: at 20,000
ids the 640 KB of ids and the 640 KB of sums occupy 1 MB each. `PackedNegentropyStorage` keeps one
sum per 16 ids and everything in arrays of 1,024 ids.

Measured with a throwaway driver on a 4-core cloud container (JDK 25, G1, `-Xmx2g`, random ids over
a month of timestamps). Heap held per id, after a GC, over enough copies to make a million ids or
more (2,000 copies at most):

| ids in the set | 10 | 100 | 1,000 | 20,000 | 200,000 | 1,000,000 |
|---|---:|---:|---:|---:|---:|---:|
| library | 96.5 | 77.0 | 73.7 | 113.3 | 84.3 | 73.6 |
| packed | 55.9 | 45.8 | 43.6 | 43.3 | 43.0 | 42.7 |

The smallest heap that builds and seals one million ids went from 100 MB to 55 MB: the chunks grow
without a copy and the seal sorts in place.

CPU, two runs of each. The responder's side of a whole reconcile (every message, 500 KB frames, the
initiator on the library's vector), p50 in ms:

| ids, share either side lacks | rounds | library | packed |
|---|---:|---:|---:|
| 20,000, 1% | 2 | 2.1 / 1.9 | 1.9 / 1.9 |
| 200,000, 0.01% | 3 | 0.61 / 0.60 | 0.65 / 0.58 |
| 200,000, 1% | 6 | 14 / 17 | 16 / 20 |
| 1,000,000, 0.01% | 3 | 6.2 / 4.4 | 5.0 / 7.9 |
| 1,000,000, 1% | 30 | 122 / 109 | 144 / 142 |
| 1,000,000, 20% | 121 | 364 / 343 | 397 / 395 |
| seal, 200,000 | | 25 / 25 | 18 / 22 |
| seal, 1,000,000 | | 180 / 155 | 294 / 273 |

So up to a quarter more on the largest reconciles, 1 ms a round, and a tenth of a second more once
per million ids walked. Two things kept it that close: a sum per 32 ids instead of 16, with carries
found by comparing, took half again to twice as long, because a carry between hashes is a coin flip
to the branch predictor. The slowest seals are 0.55 s for a million ids one of which is dated 2^63
(the timestamps no longer fit the sort key) and 0.59 s for a million in one second; the library takes
0.17 s and 0.4 to 0.5 s.

## Targeted benches (gradle tasks against a live Vespa)

Beyond the head-to-head suite (`:benchmark:run`), these tasks each own one
performance surface, expect `VESPA_URL` (default `http://localhost:8080`) —
`extractBench` and `liveGateBench` are the exceptions, they need no engine at all — and
carry their own CORRECTNESS gates — a wrong result set fails the run, so every
timing is also a proof:

| task | surface | corpus | gate |
|---|---|---|---|
| `visitBench` | full-corpus visit transports (paged serial / streamed slices) — the negentropy walk | feeds 2M synthetic docs once (`BENCH_VISIT_DOCS`) | every transport walks the identical doc set |
| `queryBench` | filter recall + count shapes: limit sweeps, since/until windows, authors, exact counts, the recency planner A/B | reuses visitBench's corpus (its linear layout makes every expectation exact) | window widths, orderings, and counts must match closed-form values |
| `multiFilterBench` | store-level multi-filter REQs vs the serialized sum (A/B `VESPA_QUERY_FANOUT`) | reuses visitBench's corpus | multi-filter result equals the deduped single-filter union |
| `searchBench` | NIP-50: rare/common terms, multi-word, trigram/fuzzy, search+filters, profile directory, `text` vs `text2` rerank sweep | feeds its own 200k-doc zipfian text band once (`BENCH_SEARCH_DOCS`) | 37 planted sentinel docs must be recalled exactly |
| `corpusLoad` | setup: loads the deterministic `NostrCorpus` a workload bench samples its filters from | 30k mixed events (`BENCH_SIZE`) | — |
| `dedupProbe` | the bulk-dedup existence check: full-summary vs summary-free variants at mirror hit rates, chunk × fan-out curves, REQ latency under dedup load | reuses a `corpusLoad` corpus (ids sampled off the live store) | every variant must return the identical member set |
| `extractBench` | the write path's own derivation (`SearchExtractors`), decomposed by stage, with `--badges N` for the every-event-wears-one corpus | any captured JSON export (`--corpus`), no Vespa | — |
| `liveGateBench` | `LiveGate.admitsNow` over N searching gates: the shared words memo against a walk where every call reads the words (the per-gate cost it replaced) | synthetic notes, or any captured JSON export (`--corpus`), no Vespa | both walks must admit identically |
| `searchTrace` | one NIP-50 term, split per clause family and per rank profile (ablations + Vespa's blueprint cost) | any loaded store — capture one with `exportLoad` | every row prints `totalCount`, so a variant that got fast by matching less shows it |
| `relayE2EProbe` | what a client sees: REQ → EOSE over a relay WebSocket beside the engine client on the same filters, and `NostrSemanticsStore.rawQuery` in-process against the engine under it | any loaded store and (for `wire`) a relay pointed at it; read-only | the relay's page and the store's page must equal the engine's |
| `recencyLoadProbe` | the recency strategies under load: closed-loop throughput at rising concurrency on a relay-shaped mix, and the same reads while a writer lands events on a live clock (engine CPU from `docker stats`, Vespa's match/summary split per REQ) | any loaded store; its writes are TEMPORARY — every id logged before its put, all removed at the end, `BENCH_CLEANUP_ONLY=1` to finish an interrupted run | sampled pages identical across variants with the writes in place; zero probe events left by id |
| `recencyEdgeProbe` | the speculative strategy's edges: distinct follow lists under concurrency, `until` pagination and random depths, the band edge to 5,000, a stale memory across a hashtag burst, a far-future `until` (`BENCH_SECTIONS`) | any loaded store, read-only | every check must serve the identical page across shipped / speculative / + memory |
| `simpleReadsProbe` | the simple reads a client sends most (newest N, scroll-backs, a profile, an author's latest note, a home feed, misses), one at a time on the real clock: p50/p95, engine queries per read, Vespa's search and summary time, docs matched, the recency outcome taken; `BENCH_FACADE=1` repeats them through `VespaEventStore.query` | any loaded store, read-only | every page must equal `FULL_SCAN`'s |
| `recencyStrategyProbe` | the four `RecencyStrategy` options on the dominant feed shapes, plain and gated (`BENCH_OBSERVER`), with engine queries per REQ | any loaded store, read-only (`BENCH_NOW` pins the clock to a frozen corpus) | all four strategies must serve the identical page, ids and order |
| `transportProbe` | read-transport isolation: JDK h1 / OkHttp h1 / OkHttp h2c on identical queries across body sizes | any loaded store | — |
| `pinReplayProbe` | a Quartz pin bump on real data: per-kind drift between what the engine holds and what the new pin derives, the scoped `reindexFullTextSearch(kinds)`, NIP-50 probes before and after (procedure: `pin_replay.py`) | a capture of the moved kinds plus a control set of the unmoved searchable kinds, loaded at the OLD pin | before the repair every stale kind must be on the list; after it `--require-clean` fails on any stale doc; `pin_replay.py grade` fails unless each added term hits only after, each dropped term only before, each control both times |
| `reindexLockProbe` | a kind-scoped `reindexFullTextSearch(kinds)` over a sparse kind: per-page time, time under `lock.reindex`, and the latency of plain `insert()`s (or, with `PROBE_LOAD=read`, lock-free reads) from the same store, on their own thread, while it walks; `PROBE_DRIFT=1` makes every walk re-put | feeds `PROBE_DOCS` synthetic docs once, every `PROBE_EVERY`-th a kind 30023 with no search columns | none: it reports latencies; compare against the no-walk baseline it prints first |
| `cardRunProbe` | one GrapeRank assistant run: `N` same-service 30382s through `batchInsert` at relay batch size and concurrency, then the run that supersedes them, with the projection's stage split (`proj.write`, `proj.marker`) | its own synthetic cards, written into the store (a fresh service per invocation) | 200 sampled subjects must carry the run's rank in the service's cell |
| `trustProbe` | the trust write path under a real lens: bulk card ingest, single card inserts, a 10040 re-sign, a provider swap (with cards inserted on a clock during each walk to read the gate wait), a provider re-publishing its corpus (`--load-then-republish`), and the lensed page after the swap (`--query-only`) — the harness behind `docs/service-keyed-trust.md` | captured 10040s and two providers' 30382 corpora (JSON arrays; the doc says how they were pulled from staging) | the lensed `sort:rank` page must follow the CURRENT 10040's provider |

The workload benches (`corpusLoad`, `BENCH_MIXED`, `BENCH_THROUGHPUT`,
`BENCH_CONDPUT`, ingest sweeps) WRITE into the store. The exactness benches
(`queryBench`, `visitBench`, `multiFilterBench`) assume the pristine visit
corpus; snapshot the engine before dirtying it (`docker commit vespa
vespa-2m-snapshot`) and restore to re-run them.

## Did Quartz already have a benchmark to copy?

No. The closest thing in Amethyst's Quartz is
`nip01Core/store/sqlite/ParallelInsertTest.kt` — a **concurrency-correctness**
test (≈1,600 `TextNoteEvent`s across 8 coroutines, asserting "every insert is
visible" and no `SQLITE_MISUSE`), with **no timing and no throughput assertion**.
The `fs/` and `sqlite/` suites are parity/correctness, not performance. So there
was no events-per-second harness or standard event list to replicate — this
module builds one, modelled on a general relay's kind distribution, and runs it
against both stores through the shared `IEventStore` interface.

## What it measures

1. **Round-trip amplification** — how many engine calls (`get`/`search`/`count`
   reads, `put`/`remove` writes) `NostrSemanticsStore` makes per event, for the
   per-event `insert()` path vs the bulk `batchInsert()` path. This count is
   **engine-independent** (a property of the store's own logic — each call is one
   Vespa network round-trip or one SQLite statement), so it is the cleanest lens
   for optimizing the framework. Measured with `CountingEventIndex`.
2. **Insert throughput** — `insert()` and `batchInsert()`, events/sec.
3. **Query throughput** — the shapes a relay actually serves: author timeline,
   kind scan, tag mentions, id lookup, profile lookup, count, NIP-50 search.

### Backends

| Backend | What it is | Meaningful for |
|---|---|---|
| **SQLite (memory / disk)** | Quartz's `EventStore(dbName=…)`, real embedded DB | the honest apples-to-apples comparison |
| **Real Vespa** (`BENCH_VESPA_URL`) | `VespaEventStore.open(url)` against a running cluster | real engine numbers (ingest + BM25 search) |
| **Vespa/InMemory ref** | this store over the O(n)-scan in-memory reference engine | round-trip counts only — **not** a throughput proxy |

> The in-memory reference engine answers every filter with a linear scan, so its
> *wall-clock* is not representative of Vespa. Read its **round-trip counts**, not
> its throughput. Real Vespa numbers require `BENCH_VESPA_URL`.

## Running it

```bash
# SQLite + in-memory reference only (no external services):
./gradlew :benchmark:run

# Add real Vespa (stand one up first — see below):
BENCH_VESPA_URL=http://localhost:8080 ./gradlew :benchmark:run
```

Stand up a local Vespa with Docker, deploy the bundled schema, wait for it to serve:

```bash
docker run --detach --name vespa --publish 8080:8080 --publish 19071:19071 vespaengine/vespa
# VespaEventStore.open(url) auto-deploys the bundled app package on first contact.
```

Tunables (env): `BENCH_SIZE` (corpus events, default 30000), `BENCH_BATCH`
(batchInsert chunk, 500), `BENCH_QUERIES` (reps per query shape, 2000),
`BENCH_REF_SIZE` (cap for the O(n²) in-memory reference, 8000), `BENCH_SEED`.
Add `BENCH_THROUGHPUT=1` (with `BENCH_CONCURRENCY=1,8,32`) for the concurrent
read table (§3b), `BENCH_CONCURRENT_INGEST=1` (with `BENCH_CI_SIZE` /
`BENCH_CI_CONC`) for the concurrent-writer A/B (§2b), `BENCH_CONDPUT=1` (with
`BENCH_CP_ADDRS` / `BENCH_CP_OPS` / `BENCH_CP_OLDPCT`) for the draft-churn
conditional-put A/B (§2c), and `BENCH_SCALE_CURVE=1` (with `BENCH_CURVE_SIZES=…`)
for the [scale study](#scale-study-25k--400k).

## Results

Measured on a 4-core / 16 GB Linux box, JDK 21, corpus = 30,000 events
(seed 42), single-node Vespa 8.x in Docker. Relative numbers matter more than
absolutes; re-run on your own hardware. Kind mix per run is printed at the top
(~53% notes, ~26% reactions, plus reposts, metadata/contacts/relay-lists that
supersede, deletions, and addressable long-form).

### 1. Round-trip amplification — the headline finding

| path | reads/event | round-trips/event |
|---|---|---|
| `insert()` | 1.30 | **2.34** |
| `batchInsert()` | 0.05 | **0.05** |

**The bulk path issues ≈47× fewer engine round-trips per event.** The per-event
path pays, per event, up to four reads before the write — a dup probe (then a
`get`; now `existingIds`, a GET of the id field, §2bc), a
NIP-09 deletion probe (`search`), a NIP-62 vanish probe (`search`), and a
replaceable/addressable supersession probe (`search`) — averaging ~1.3 reads
across this corpus (most kind-1 notes skip the supersession/guard probes).
`batchInsert()` reads the whole working set in a handful of chunked queries and
pipelines the writes, amortizing all of it to ~0.05 round-trips/event.

This is engine-independent, and it dominates real-Vespa ingest (below).

### 2. Insert throughput (events/sec)

Steady-state — every ingest path is **warmed before timing** (see `Warmup`), so
these are not JVM/JIT warmup numbers (the ingest harnesses feed + discard junk
first; cold Vespa reads ~1.5× slower).

| backend | `insert()` | `batchInsert(500)` |
|---|---:|---:|
| SQLite (memory) | 13,371 | 11,149 |
| SQLite (disk) | 5,266 | **21,078** |
| Real Vespa (1 node) | **~75** | **1,107** |

- **On-disk SQLite batching is ~4×** (5.3k → 21k): the transaction amortizes
  `fsync`. In-memory SQLite barely differs (`batch ≈ insert` — no `fsync` to
  amortize; the two land within run-to-run noise).
- **Real Vespa: `insert()` ≈ 75/s vs `batchInsert()` = 1,107/s — a ~15× wall-clock
  gap on one node.** The per-event path is latency-bound (~2.3 sequential HTTP
  round-trips of admission probes per event, ~4–9 ms each); `batchInsert`
  pipelines the whole working set (round-trips/event → ~0.05), so warming the
  engine lifts it (765 cold → 1,107 warm) while the sequential per-event path
  can't pipeline and stays flat. On a multi-node cluster the feed client
  pipelines much further. **Rule: never ingest into Vespa via per-event
  `insert()`; always `batchInsert`.**

### 2b. Concurrent-writer ingest (`BENCH_CONCURRENT_INGEST=1`)

The write-side mirror of §3b, and geode's `publishThroughputConcurrent`: N
publishers each `batchInsert` a disjoint corpus slice at once (60k events/level,
id-disjoint per level), aggregate events/sec as N rises. The hypothesis was that
SQLite's **single writer** would bottleneck and this store's lock-free feed
client would scale past it. **It doesn't — on one box SQLite wins outright:**

| writers | SQLite ev/s | Vespa ev/s | SQLite p50 | Vespa p50 |
|---:|---:|---:|---:|---:|
| 1 | 10,670 | 862 | 47 ms | 542 ms |
| 4 | 12,246 | 943 | 165 ms | 1,979 ms |
| 8 | 12,480 | 946 | 317 ms | 4,245 ms |
| 16 | **13,210** | 1,079 | 580 ms | 7,167 ms |
| 32 | 13,135 | 1,014 | 1,127 ms | 15,251 ms |

Both results run against the hypothesis, and both are worth knowing:

- **SQLite's single writer is not the bottleneck it looks like.** Aggregate EPS
  holds ~11–13k across every writer count (a gentle rise to ~13k by 16), **0
  rejects** — concurrent batches are *coalesced by group commit* behind the lock,
  not blocked. More writers only raise per-batch latency linearly (47 → 1,127 ms)
  while total throughput stays flat. In-memory SQLite ingest is just fast.
- **The Vespa store barely scales with publishers (~1.2× from 1→32) and is ~13×
  slower in absolute terms.** Two reasons: (1) the feed client *already*
  pipelines a single stream — hundreds of writes in flight over HTTP/2 — so one
  `batchInsert` already saturates what this container's proton can absorb
  (~850–1,080 EPS), leaving little for external concurrency to add; (2) one
  shared-core container is **proton-bound, not lock-bound**, so latency balloons
  (p50 15 s at 32 writers) as every batch queues against that fixed ceiling.

So on a single box SQLite out-ingests single-node Vespa ~10× whether writers are
serial or concurrent — consistent with §2 and the ingest curve, and with geode's
own choice of SQLite + group commit for a single-box relay. Vespa's write scaling
is a **multi-node** property (proton sharded across content nodes); it does not
show on one container, and the feed client already extracts the available
single-node concurrency from one stream. **Net: concurrent publishers are not a
reason to pick single-node Vespa; corpus size, read concurrency at scale, and
search relevance are.**

### 2bb. What the guard-owner cache actually costs (`BENCH_WRITERS=…`)

`WriterTopology` decides whether the store may skip its NIP-09/NIP-62 admission
probes, and the default (`SHARED_STRICT`) does not. That is a correctness
choice — the cache's only failure is serving an event a tombstone covers — but
it was defended with a reads/event number, so here is the ingest cost measured
directly. `BENCH_WRITERS` selects the arm; run two arms back to back against
the same live Vespa, each with its own `BENCH_ID_BAND`.

**Per-event `insert()` (`BENCH_INSERT_PROBE=1`, 2k events, arms interleaved to
cancel engine warming):**

| arm | events/sec | p50 |
|---|---:|---|
| `SINGLE_WRITER` (cache on) | 142.6, 143.3, 143.8 — **~143** | 6.6ms |
| `SHARED_STRICT` (default) | 135.9, 138.2, 136.6 — **~137** | 6.7–6.8ms |

**~−4.5%, and p50 is unchanged.** That is the whole story of the per-event
path: `insertLocked` fires the dup probe and both guard probes CONCURRENTLY
(`async` inside one `coroutineScope`), so dropping the guard probes does not
shorten the critical path — the dup probe still gates it. The cache's win was
never latency; it is engine read capacity (reads/event 3.26 → 1.73), which is
why the throughput delta is this small.

**Bulk `batchInsert` — no measurable difference.** Single-stream
(`BENCH_INGEST_PROFILE=1`, 20k events, batch 1000): strict 1269 / 1202 / 1433
vs cached 1357 / 1300 / 1419 ev/s. The within-arm spread is larger than the
between-arm gap, because the write stage (pipelined `putAll` awaiting acks) is
~65–70% of wall time and 1000 events amortize the guard queries to ~2. The
warmed concurrent harness says the same thing and then some — an early sample
had cached at 2× strict, but re-running REVERSED it (strict 3098/3013 vs cached
2690/2672 ev/s at conc 1), which is how you know the difference is noise on
this path. Part of that reversal is real and worth knowing: `SINGLE_WRITER`
pays a one-time exhaustive guard-set load per process, and that scan grows with
the corpus, so on a large corpus the cache costs something at startup before it
saves anything.

> Correction to an earlier claim in this file and in `WriterTopology`'s KDoc:
> the 5.7x → 6.6x figure from `BatchIngestConcurrencyTest` is a VIRTUAL-TIME
> lock-contention ratio under simulated latency, not a throughput measurement.
> It correctly describes the locked share of a commit rising from 2-of-3 round
> trips to 3-of-4, but on a real single node that did not surface as an ev/s
> difference. Do not quote it as an ingest cost.

### 2bc. The dup probe's read (`BENCH_INSERT_PROBE=1`, 2026-11-26)

The per-event `insert()` asks "is this id stored?" under the writer lock. It used
to ask with `get(id)`, a document-API GET of the whole stored document, decoded
with its tags parsed; it now asks `existingIds(listOf(id))`, which an id-keyed
index answers with the same GET restricted to `fieldSet=event:id`. Four arms,
selected per run in a scratch build (not shipped), interleaved for five rounds,
each run on its own fresh id band: 2,000 generated events, then 40 kind 3s of
3,000 `p` tags (`BENCH_PROBE_BIG`), each inserted fresh and then re-inserted as
duplicates. Single-node Vespa 8.788.13 in Docker on the 4-core sandbox, 62k
documents stored. The column is the writer lock's hold per insert
(`lock.ingest.hold`), median of five with the range:

| dup probe | dup re-insert, small | dup re-insert, kind 3 × 3000 tags | dup ev/s, kind 3 |
|---|---:|---:|---:|
| whole-document GET (before) | 2.27 ms (2.26–3.06) | **16.5 ms (16.2–18.4)** | 60 |
| GET `fieldSet=event:id` (shipped) | 2.29 ms (2.17–2.43) | **2.08 ms (1.96–2.17)** | 434 |
| GET `fieldSet=[id]` | 2.27 ms (2.05–2.35) | 2.07 ms (1.58–2.51) | 434 |
| one-id search on the `dedup` summary | 2.46 ms (2.37–2.59) | 2.40 ms (2.31–2.45) | 388 |

- **The large duplicate is where it pays: 16.5 → 2.1 ms of lock hold, ~7× the
  duplicate rate.** A small one costs the same either way; the bytes were never
  its cost.
- **`event:id` and `[id]` are the same read.** Proton fills a field set held
  wholly in attributes from the attributes and never touches the document
  store (`DocumentRetriever::need_fetch_from_doc_store` in 8.788.13), and `id`
  is an attribute, so the only difference left is the 64-character field in the
  answer. Their ranges overlap entirely; `event:id` stays, since it also
  carries the id `get` would have checked. `[none]` is not an option: Vespa
  answers it 404 for a stored document.
- **A one-id `dedup` search is slower than either GET by 0.17–0.32 ms** (medians),
  its range clear of `event:id`'s on the large documents and overlapping it on the
  small ones: one search through the query container against one keyed GET. An
  address-keyed index still asks it, its replaceables not being at the id docid. Fresh inserts do not separate (5.7–6.0 ms
  medians, overlapping ranges), as their probe answers 404 in every arm.

The dup probe is metered as `exists` (`PortCall.Exists`), not `get`, since it
moved (docs/upgrading.md).

### 2c. Draft-churn supersession — server-side conditional put (`BENCH_CONDPUT=1`)

Clients re-save replaceable drafts constantly (every ~2 s per open editor), so a
relay sees a flood of replaceable/addressable saves where **most are stale
resends** of a version it already holds. The default path pays a supersession
search per save to find the incumbent; Vespa can instead enforce NIP-01
newest-wins **server-side** with an address-keyed conditional put — one write,
no read, stale versions rejected by the engine. This is the opt-in
`VESPA_ADDRESS_KEYED` mode (address as docid + test-and-set condition; see
[`docs/server-side-constraints.md`](../docs/server-side-constraints.md) §2).

A/B on the identical churn stream (5,000 draft addresses, 60,000 saves, 69%
stale resends below the running head):

| arm | throughput | wall |
|---|---:|---:|
| A) read-then-supersede (default) | 599 ev/s | 100.2 s |
| B) conditional put (address-keyed) | **1,940 ev/s** | 30.9 s (50,478 stale rejected server-side) |

**B/A = 3.24×.** The win scales with the stale fraction: every stale resend
costs the read path a supersession search but costs the conditional put one
rejected write with no read. The mode is off by default — it is a docid-scheme
split (regular events by id, replaceables by address) worth enabling only where
replaceable/draft churn dominates. `BENCH_ADDR_SMOKE=1` (with
`VESPA_ADDRESS_KEYED=1`) is the live end-to-end correctness smoke for it.

> Note: the trust projection FORWARDS `supersedesViaPut` (a card's cell is a
> function of the newest version alone, so it no longer needs to see the one
> replaced), so the conditional put is live through the production stack too.
> The bulk path still calls `putIfNewer` per event; what keeps that cheap is
> that the projection reacts per store COMMIT, not per call — see "One
> assistant run" below for what per-call reaction cost a card stream.

### 3. Query throughput (queries/sec; higher is better)

| query | SQLite (mem) | Real Vespa (1 node) |
|---|---:|---:|
| profile (kind 0) | **35,206** | 294 |
| tag-mentions (`#p`) | **8,908** | 196 |
| id-lookup (16 ids) | **4,061** | 82 |
| count(reactions) | 3,763 | 211 |
| kind-scan (notes, limit 200) | 959 | 63 |
| author-timeline (limit 50) | 404 | 162 |
| NIP-50 search | **94** | 45 |

**At 30k events on a single node, SQLite wins every single-query shape.** That is
expected and important: SQLite is an in-process embedded DB with no network hop,
so a point read (`profile`) is ~35k/s. Single-node Vespa pays a 4–9 ms HTTP
round-trip per query, and this box runs Vespa as one container sharing cores with
the client, so its absolute numbers are conservative. **Vespa's value is not
single-node small-corpus latency** — it is concurrency (next section),
horizontal scale, corpus sizes past SQLite's ceiling (the [scale
study](#scale-study-25k--400k) — author timelines cross ~70k, search ~300k), and
search **relevance quality** (trust-ranked BM25, trigram typo-recall). At this
scale the new SQLite FTS5 is even ~2× faster on NIP-50 search — the workload the
Vespa store exists to do *better* by ranking, once trust data and scale enter.

Practical read: **don't reach for Vespa until you outgrow SQLite.** Below a
hundred-k events on one box, Quartz's SQLite store is faster and simpler; the
Vespa store earns its keep under **concurrent load** (next) and **at scale**.

### 3b. List-shaped REQs and concurrency — where Vespa's parallelism shows

Every query above uses a single-value filter, but real relay traffic is
dominated by **list-shaped** REQs: a follow-feed carries the observer's whole
contact list as `authors`, a thread fetch carries dozens of `ids`, a
notification subscription carries a wide `#p` value list. The suites (latency,
real-Vespa, concurrent, parity) all run four such shapes, drawn from a shared
`BenchWorkload` whose value windows rotate per rep so no single hot list is
re-served from cache:

| query (per rep) | SQLite (mem) q/s | Real Vespa (1 node) q/s |
|---|---:|---:|
| follow-feed — 300 authors, kinds 1/6/7, limit 500 | **21.7** | 14.0 |
| contact-sync — 100 authors, kinds 0/3/10002, limit 300 | **118** | 72 |
| tag-list — `#p` ×100, kinds 1/7, limit 300 | **82** | 52 |
| ids-set — 100 ids | **883** | 102 |

(client and Vespa sharing cores, 30k corpus, seed 42 — same-run pairs, so compare
across the row, not against the earlier tables. Vespa is a single shared-core
container here, so single-query latency is its worst case.)

**Single-query at 30k, SQLite wins the list shapes too** — no network hop beats
one HTTP round-trip, even on a 300-author `IN`. But a relay never serves one
subscription at a time: **every connected client holds a follow-feed open**, and
that is where Vespa's HTTP/2 parallelism earns its place. Driving the real Vespa
store from rising client counts (events/sec, Vespa-only, same box):

| query (events/query) | conc 1 | conc 8 | conc 32 | bytes/event |
|---|---:|---:|---:|---:|
| follow-feed(a300) (500) | 6,589 | **55,596** | 54,815 | ~5,800 |
| kind-scan (200) | 11,881 | 45,063 | 42,937 | ~4,500 |
| ids-set(100) (100) | 8,978 | 34,538 | 34,473 | ~6,800 |

The follow-feed goes from 14 q/s single-threaded to **~55k events/sec at
concurrency 8–32** — clearing the 50k events/sec relay target — because each of
the in-flight REQs overlaps the others' round-trips over one multiplexed HTTP/2
connection. That parallelism, not single-query latency, is the read-side case for
the Vespa store; SQLite's in-process reads don't overlap the same way.

## Scale study: 25k → 400k

The full curves — six metrics × five checkpoints, both engines — are in
[`docs/scale-curve.html`](../docs/scale-curve.html) (interactive, log–log). One
prefix-stable seed-42 corpus was delta-ingested into both engines and measured
at each checkpoint (`BENCH_SCALE_CURVE`, this box; Vespa a single shared-core
container, so its absolute numbers are conservative — the *shape* is the point).
Both engines are **warmed before timing** (steady-state, not JIT warmup — this
is why the Vespa ingest row is now flat instead of starting low at 25k). Parity
holds **127/127** on both engines at every checkpoint.

The pattern: **SQLite's multi-row read shapes erode with the table while Vespa
stays flat**, so the two engines cross as the corpus grows.

| metric (q/s unless noted) | 25k | 50k | 100k | 200k | 400k | crossover |
|---|---:|---:|---:|---:|---:|---|
| author-timeline — SQLite | 518 | 223 | 87.3 | 43.2 | 22.0 | **≈ 70k** |
| author-timeline — Vespa | 192 | 188 | 156 | 150 | 134 | |
| NIP-50 search — SQLite | 132 | 61.0 | 28.7 | 14.9 | 7.5 | **≈ 300k** |
| NIP-50 search — Vespa | 32.8 | 33.8 | 22.8 | 14.1 | 8.2 | |
| follow-feed(a300) — SQLite | 38.7 | 28.6 | 19.5 | 16.8 | 13.3 | none ≤400k |
| follow-feed(a300) — Vespa | 14.0 | 13.3 | 13.5 | 13.3 | 12.8 | (converge) |
| id-lookup(16) — SQLite | 1,129 | 1,540 | 1,901 | 2,419 | 3,615 | none (20–48×) |
| id-lookup(16) — Vespa | 55 | 68 | 70 | 80 | 75 | |
| id-lookup(256) — SQLite | 286 | 316 | 244 | 258 | 281 | none (~18×) |
| id-lookup(256) — Vespa | 14.7 | 15.1 | 15.2 | 15.8 | 15.9 | |
| batch ingest ev/s — SQLite | 15,563 | 13,469 | 11,902 | 10,407 | 7,584 | none (7–13×) |
| batch ingest ev/s — Vespa | 1,189 | 1,220 | 1,221 | 1,023 | 1,099 | |

> The two id-lookup rows are from the later run that added the 256-id shape;
> SQLite point reads are sub-millisecond and noisy on this shared box (±30%),
> so read their *level* (20–48× ahead, no crossover), not the point-to-point wiggle.

Read:

- **Author timelines cross ≈70k.** SQLite falls 24× (518 → 22 q/s) as the
  single-author index walk lengthens; Vespa's fast-search attribute holds ~150
  q/s flat. Past ~70k, Vespa is the faster engine for this shape.
- **NIP-50 search crosses ≈300k.** SQLite's FTS5 decays 132 → 7.5 q/s over the
  growing match set; Vespa flattens and overtakes near 400k. (Both fall in
  absolute terms; Vespa just falls less — trust-ranked relevance is the reason to
  run it here, not raw speed. The crossover point is noisy run-to-run: reads swing
  ±20–40% on this shared box.)
- **follow-feed, id-lookup, and ingest never cross ≤400k on this box.**
  SQLite's in-process reads pay no HTTP hop, and this single-node container's
  follow-feed sits at ~14 q/s single-threaded. The follow-feed curves *converge*
  (SQLite 39 → 13 falling to meet Vespa's flat ~13 at 400k) but do not cross —
  its real Vespa win is **concurrency**, not single-query throughput (§3b: ~55k
  events/sec at conc 8–32). Ingest is now flat ~1,100 ev/s across all sizes
  (warm), 7–13× under SQLite.
- **id-lookup is flat on Vespa at every corpus size** — that flatness is the
  tell. A 16-id REQ holds ~55–80 q/s and a 256-id REQ ~15 q/s **independent of
  25k→400k**, because the cost tracks the *number of matched documents fetched*,
  not the table size. Isolated on the 400k store (single-threaded client): a
  256-id query spends ~7 ms matching (parse + `id in (…)` dictionary probes,
  17 KB of query text and all) and ~16 ms fetching the ~238 matched docs' summary
  — the fetch is the lever, not the id encoding. The query text *is* double-parsed
  (jdisc JSON → YQL AST, then messagebus protobuf → proton), but that cost is
  per-**term**, not per-byte: at a fixed 256 terms, shrinking each id 64→16 hex
  (a collision-safe 64-bit fold, 17 KB → 4.9 KB) moved the query only ~0.7 ms
  (6.7 → 6.0 ms, at the box's noise floor), while the 256 AST nodes / messagebus
  items / dictionary probes stay fixed. So **pre-hashing ids buys < 1 ms of the
  ~24–27 ms query (~3%)** — and the id is already a 32-byte hash Vespa re-hashes
  into its `dictionary { hash }` attribute, so folding it shorter only reintroduces
  collision risk on an exact-match key. The real levers for a large id-set are
  parallel `document/v1` GETs by primary key (what `ID_GET_FANOUT` already does
  ≤32 ids) and a leaner summary — both attack the fetch, not the id string.

Extrapolating the eroding SQLite curves, more shapes flip past ~1M. Practical
read: **a search/timeline-serving relay starts to benefit from this store in the
low hundreds-of-thousands of events; a point-lookup or small-corpus cache stays
better on SQLite.** The [store-migration A/B](#new-sqlite-store-quartz-72b8df7f6d-same-box-ab)
below isolates what amethyst PR #3663 changed in SQLite itself (old pin
`0d534a3149` → `72b8df7f6d`), run twice on this box with Vespa as the control.

Runs written with `BENCH_JSON=` are machine-readable and diff with
`compare_results.py` as a relative reference.

## New SQLite store (Quartz `72b8df7f6d`): same-box A/B

The bump from `0d534a3149` → `72b8df7f6d` pulls in amethyst PR #3663
("SQLite query scaling: FTS contentless, tag-merge, pooled statements"). To
attribute its effect **without** cross-box noise, the scale curve
(`BENCH_SCALE_CURVE`) was run **twice on this same box, back to back** — once
per Quartz pin, identical prefix-stable corpus, seed 42. **Vespa's store code
is unchanged between the two runs, so its curve is the box control**: Vespa
ingest matched to within 8% across every checkpoint (e.g. 400k: 1,177 → 1,174
ev/s), confirming the box did not drift — so every SQLite delta below is the
Quartz change, not the hardware.

**SQLite, old → new Quartz, same box (events/sec ingest; q/s queries):**

| shape (SQLite mem) | 25k | 50k | 100k | 200k | 400k | net |
|---|---:|---:|---:|---:|---:|---|
| **batch ingest** | 6,380→**11,165** | 3,775→**12,590** | 1,684→**12,181** | 769→**10,475** | 306→**8,912** | **+75% → +2,815% (29× at 400k)** |
| **NIP-50 search** | 47.8→**114.1** | 27.2→**55.5** | 13.1→**29.5** | 6.5→**15.5** | 3.4→**7.0** | **~2.2× at every size** |
| author-timeline | 347→450 | 263→275 | 97→81 | 42→44 | 24→22 | flat (±noise) |
| follow-feed(a300) | 33→36 | 34→32 | 25→25 | 19→18 | 16→16 | flat |
| id-lookup | 22.7k→25.2k | 30.3k→35.4k | 32.2k→24.8k | 28.8k→32.3k | 25.5k→29.6k | flat (noisy) |

**Two curves moved, three did not:**

- **Batch ingest no longer collapses.** The old store fell **21×** across this
  range (6,380 → 306 ev/s) as the table grew; the new store *rises then holds*
  at **~9–12k ev/s** (a shallow −20% 50k→400k). This is the FTS-contentless
  win: every `batchInsert` that supersedes a replaceable event or applies a
  NIP-09 deletion issued FTS5 deletes that were **O(n) column scans** on the
  old contentless-less table; the new schema seeks by rowid (**O(log n)**), so
  the per-batch delete cost stops scaling with the corpus. It is the single
  biggest change the bump makes.
- **NIP-50 (FTS5) search is ~2.2× faster at every scale** (400k: 3.4 → 7.0
  q/s). The contentless index is smaller and hotter in page cache; BM25 scoring
  still grows with the match set, so the *slope* is unchanged — the whole curve
  just lifts ~2.2×.
- **author-timeline, follow-feed, id-lookup: unchanged** (every point within
  the ±8–15% run noise this box shows). The tag-merge heap executor and pooled
  statements did not move the single-author, author-list, or point-id paths at
  these scales.

The **per-event `insert()`** path (not on the curve, but in the 30k and 300k
full suites) tells the same ingest story from the admission side: it degrades
**−3.8× memory / −1.7× disk** across 30k → 300k on this box (11,555 → 3,029 and
7,838 → 4,577 ev/s), versus the old store's documented **−12× / −9×**. In
absolute terms at 300k the new per-event insert is **3,029 vs the old
reference's 507 ev/s (≈6×)** — so the README's old headline "SQLite per-event
insert collapses 9–12× by 300k" no longer holds; the same O(log n) FTS deletes
that fix batch ingest also stop the per-event admission SELECTs from collapsing.

The **current SQLite-vs-Vespa crossovers** are the fresh
[scale study](#scale-study-25k--400k) above — author timelines ≈70k, NIP-50
search ≈140k, and feeds / point-reads / ingest never crossing ≤400k on this box.
Those supersede an older `BENCH_SIZE=300000` head-to-head that used to sit here:
this box runs its single-node Vespa container slower than the earlier reference
box, so the absolute Vespa figures shifted and are no longer directly
comparable. The box-**independent** result is the SQLite-side change measured
above (Vespa held as the control): sustained ingest stops collapsing, and FTS5
search lifts ~2.2× at every size.

So the new store **buys SQLite headroom on exactly the two axes it used to lose
first at scale — sustained ingest and full-text search.** A relay that ingests
heavily or serves search stays on SQLite meaningfully longer than the old
"~150k ingest / ~40k search" crossovers implied; the feed and timeline
crossovers are set by the fresh curve above.

> **tag-list caveat.** The `tag-list(p100)` shape (100 `#p` values, the query
> the tag-merge executor targets) is **not** on the scale curve, so it has no
> clean same-box A/B here. In the 30k suite the new store measured **90 q/s**
> vs the old README's 331 (a *cross-box* figure). The same-box control for the
> closest list shape — `follow-feed(a300)` — is unchanged, so part of that drop
> is box difference; but tag-merge does rewrite the tag path specifically, so a
> real small-corpus cost (it opens one cursor per value and heap-merges, paying
> per-stream overhead that only amortizes on large tag sets / large corpora) is
> plausible and **unconfirmed same-box**. Flagged honestly rather than claimed.

Regenerated graph: `docs/scale-curve.html` (both engines, this box, new
Quartz). Machine-readable curves: `results-curve-reference.csv` is now the
**new-Quartz** baseline; the old-Quartz curve is preserved in git history
(commit that added it) for anyone reproducing the A/B.

## Query-path optimizations (applied)

Profiling the live Vespa (via `presentation.timing` and payload sizing) showed
per-query latency is dominated by **server-side matching plus fixed overhead**
(2–7 ms) and, for large result sets, **payload transfer + client-side parse**;
network RTT and summary-fetch are small. Single-node throughput is also very
noisy (±15–50 % run to run — even a query whose code never changed swings that
much), so only structural changes are reliably attributable. Two landed:

1. **Trim the returned summary to the reconstruction fields** (`EventYql`): a
   served event needs only `id/pubkey/created_at/kind/tags/content/sig/owner`, so
   the query selects those instead of `*`. That drops the BM25 index fields —
   `search_text` (a full copy of note content), `name`, `about`, the `_gram`
   views — from every hit: **~35 % fewer bytes** on a 200-hit note scan, more on
   long-form content.
2. **Pure-id lookups use the document API's direct key get** (`VespaEventIndex`)
   instead of a `/search/` over the id attribute: **≈35–55 % faster per id**
   (raw `get` 3.8 ms vs search-by-id 5.9 ms). Capped at one concurrent get wave
   so the bulk-insert dedup preload (500-id chunks) stays on the single-search
   path and **ingest is unaffected**.

3. **Multi-value tag lists compile to the `in` operator** (`EventYql`): a NIP-01
   tag filter with N values used to build an OR-chain of `tag_index contains`;
   it now builds `tag_index in ("p:a", "p:b", …)`. `tag_index` is a fast-search
   attribute, so `in` resolves the whole list through one dictionary-backed
   iterator where the OR tree paid a per-term iterator plus the merge. A/B on
   the live corpus (same values, both forms, identical hit counts — semantics
   are equal; `MockYql` parses the new grammar so the wire tests still pin it):

   | `#p` values | or-chain ms | `in` ms | speedup |
   |---:|---:|---:|---:|
   | 10 | 6.6 | 5.6 | 1.17× |
   | 50 | 12.6 | 9.8 | 1.29× |
   | 100 | 13.2 | 10.7 | 1.23× |
   | 200 | 24.7 | 10.6 | **2.32×** |

   The `in` form is essentially flat in list width; the OR-chain grows
   linearly. Single values and `tagsAll` (AND semantics — no `in` form) keep
   `contains`.

4. **The bulk-dedup preload became a summary-free existence check**
   (`EventIndex.existingIds` — `select id` under the attribute-only `dedup`
   document-summary): 2.2–2.3× the old full-summary path at the production
   shape, ~2.2× less engine occupancy for the same offered dedup work. Full
   A/B, curves, and the rejected alternatives in the
   [dedup section](#dedup--existence-check-ab-dedupprobe--the-mirror-relays-hottest-query).

5. **TCP_NODELAY on the read transport** (`VespaHttp`): OkHttp never sets it,
   so every multi-segment POST risked a ~40ms Nagle/delayed-ACK stall —
   deterministic behind a userspace proxy, tail-shaped on a direct link. A
   500-id existence query dropped 26.2ms mean / 78ms p95 → 10.1 / 11.3
   direct, and 55.6 → 10.7 through docker-proxy. Benefits every read with a
   large body (follow-feed author lists included). Details in the
   [transport section](#the-read-transport-okhttp-needed-tcp_nodelay-transportprobe).

Everything is gated by the parity harness (now **127/127**, including the
list-shaped specs) and the engine test suite. Measured id-lookup gain from (2):
**+34–65 %** across runs. Server-side matching and the NIP-50 ranking cost are
inherent to the engine and were left alone (search relevance is a feature, not
overhead to cut).

The in-memory reference engine also compiles a query's list constraints to hash
sets once per scan (was per-doc linear membership — a 300-author filter over a
30k corpus was ~9M string compares per query). Same semantics; it just stops
punishing exactly the list shapes under study, in the benchmark and in every
store test that runs on the reference.

## Dedup / existence-check A/B (`dedupProbe`) — the mirror relay's hottest query

A relay that continuously mirrors upstream relays re-sees the network: at
steady state **~99% of offered events are already stored** (observed live:
11.9M rejected vs 171k accepted per cycle on a 52.9M-event store, with the
`dedup` ingest stage at 88s — 30–60× the actual write). The bulk path's stage
B answers "which of these 500 ids do I hold?" and used to answer it with the
regular recall query — materializing ~500 **full document summaries** to read
one field (`id`) off them. This A/B measured every alternative that can answer
set membership exactly.

Setup: 1M-event `NostrCorpus` (934k live docs after supersession/deletions) on
a single-node Vespa container (4-core host), client addressing the container
IP directly, production client with TCP_NODELAY (see the transport section
below — every number here includes that fix). Chunks are 500 ids at 99%
stored / 1% novel, hit ids sampled off the live store via the visit walk, so
membership has a known ground truth — **the probe `require`s every timed
chunk's member set to equal it**; a wrong member fails the run (it would be a
wrong write decision in stage B). Coverage is checked on every response; a
degraded answer is refused, same as production.

### One 500-id chunk, serial (ms/chunk; engine timing via `presentation.timing`)

| variant | ms/chunk | p95 | bytes/chunk | engine query ms | engine summary ms |
|---|---:|---:|---:|---:|---:|
| `prod` — store `search(EventQuery(ids))`, the old stage B | 29.2 | 38.9 | ~353k | 5.3 | 6.0 |
| `prod-new` — store `existingIds()` (shipped) | **12.7** | **14.4** | ~83k | 3.4 | 1.5 |
| raw full-summary query (JDK client) | 25.1 | 31.7 | 353,248 | 5.3 | 6.0 |
| raw `select id`, default summary class | 12.9 | 16.2 | 83,413 | 3.8 | 1.7 |
| raw `select id` + `dedup` summary class (the shipped wire shape) | 12.0 | 14.9 | 83,413 | 3.4 | 1.5 |
| raw grouping `all(group(id) each(output(count())))` | 15.2 | 20.2 | 99,892 | 8.1 | 0.0 |
| document-API gets ×500 (32 concurrent) | 144.3 | 217.5 | 584,238 | — | — |

**2.3× serial at the production constants — and ~3.9× against the branch's
starting point**, because the transport fix composes: before TCP_NODELAY the
old path measured ~50ms/chunk through the same client. What the old path paid
per chunk: ~353KB of response (full NIP-01 summaries — tags, content, sig —
for ~495 documents nobody reads) plus the client-side decode of all of it
(`prod` vs raw-full gap). The existence check transfers ~83KB, skips document
reconstruction entirely, and at the engine drops summary fill to attribute
reads.

- **Winner: `select id` under the attribute-only `dedup` document-summary**
  (event.sd ships it). Every field in the class is an attribute, so Vespa
  serves it from memory (the docsum attribute combiner) — the disk summary
  store never runs. On this cache-warm 934k corpus the default-class
  `select id` measures the same, but that equality is page-cache luck; the
  dedicated class is the structural guarantee for a 52.9M-event store under
  memory pressure, and it costs one deploy (no re-feed, no reindex).
- **Grouping** (matched ids as group values, zero summary stage) is exact and
  needs no schema change, but pays ~2.5x the engine query time in container-
  side grouping work (8.1ms vs 3.4ms). Rejected as the default; it remains
  the right shape where a redeploy is impossible.
- **Document-API gets do collapse at this width**: 144ms/chunk at real 32-way
  concurrency, 12× the winner — confirming `ID_GET_FANOUT`'s KDoc. They are
  also **wrong under address-keying** (a replaceable lives at its address
  docid, not its id), which is why `existingIds` stays on the search stack:
  the `id` attribute carries the event id whatever the docid is.

### Aggregate throughput (ids/s), chunk-size × fan-out

Fanned work runs with REAL concurrency (blocking sends on `Dispatchers.IO` —
an earlier revision of this probe serialized every "fanned" request on one
thread and published a flat fan-out curve; that number was a harness artifact,
caught in review and re-measured).

full-summary (the old path):

| chunk | f=1 | f=2 | f=4 | f=8 | f=16 |
|---:|---:|---:|---:|---:|---:|
| 100 | 13,742 | 28,522 | 36,224 | 46,470 | 55,053 |
| 500 | 25,043 | 49,727 | 73,719 | 89,310 | 81,333 |
| 2000 | 30,043 | 55,971 | 86,763 | 91,194 | 98,134 |

existence (`dedup` class, the shipped path):

| chunk | f=1 | f=2 | f=4 | f=8 | f=16 |
|---:|---:|---:|---:|---:|---:|
| 100 | 27,434 | 54,814 | 74,963 | 98,816 | 111,591 |
| 500 | 53,853 | 99,883 | 159,753 | 205,087 | 215,139 |
| 1000 | 65,866 | 115,049 | 189,580 | 231,013 | 256,542 |
| 2000 | 73,740 | 138,499 | 179,713 | 244,112 | 245,056 |

At the production shape (`CHECK_CHUNK=500`, `QUERY_FANOUT=4`) the existence
check is **2.2×** the old path (159.8k vs 73.7k ids/s); at that rate the
observed 88s dedup stage costs ~40s of engine time. Reading the curve:

- **Fan-out scales for this shape** — near-linear to f=4, still +28% to f=8,
  then the 4-core node saturates (~215–256k ids/s). `QUERY_FANOUT=4` leaves
  ~25% on the table for existence chunks on THIS box, but the cap is shared
  with far heavier query shapes (the summary-stage 504 risk it exists for),
  so it stays 4; a deployment can re-run this curve and raise
  `VESPA_QUERY_FANOUT` for its own hardware.
- **Chunk width still helps**: 500→1000/2000 buys another ~15–25% at high
  fan-out. `CHECK_CHUNK` stays 500 (the shape every other number here was
  measured at); `VESPA_DEDUP_CHUNK` widens stage B's chunks alone for
  deployments that value sync speed over per-query latency.

### REQ latency under continuous dedup load

An earlier revision published dramatic starvation numbers (87ms vs 41ms p50)
that review traced to a client-side thread convoy in the harness, not the
engine. Measured properly (load on its own IO-backed scope, REQ latency on an
uncontended path), a continuous fanout-4 dedup load on this 4-core node moves
a 50-hit author-timeline REQ only mildly:

| dedup load | REQ p50 ms | REQ p99 ms |
|---|---:|---:|
| idle | 6.5 | 7.3 |
| full-summary chunks (old stage B) | 9.0 | 13.8 |
| existence chunks (shipped) | 8.3 | 13.3 |
| grouping chunks | 7.5 | 14.3 |

The per-query differences are small at this load level — the real read
protection is that the existence check finishes the same offered dedup work
in **~2.2× less engine time**, so a sync cycle occupies the engine for less
than half as long. (The production incident this investigates — REQs starved
for 20s at 1087% engine CPU — involved ingest writes, trust projection and
dedup together at full tilt; this probe isolates the dedup component only.)

### The read transport: OkHttp needed TCP_NODELAY (`transportProbe`)

The A/B initially showed the production read stack (OkHttp, h2c prior
knowledge) far slower than a plain JDK HTTP/1.1 client on the identical
query. `transportProbe` isolated it to the one structural difference between
the clients: **OkHttp never sets TCP_NODELAY** (verified against okhttp-jvm
5.4.0 — no reference to the option), while the JDK client always enables it.
With Nagle on, a multi-segment POST (a 500-id existence query is a ~35KB
body) can stall a delayed-ACK quantum (~40ms) mid-upload — deterministic
behind a userspace proxy hop (docker-proxy), intermittent and tail-shaped on
a direct link. VespaHttp now sets TCP_NODELAY via a delegating socket
factory. Measured, 500-id existence query (mean/p95 ms):

| route | okhttp-h2c before | okhttp-h2c + nodelay | jdk-h1 (reference) |
|---|---:|---:|---:|
| through docker-proxy | 55.6 / 59.8 | **10.7 / 12.1** | 10.8 / 12.9 |
| direct to container IP | 26.2 / 78.3 | **10.1 / 11.3** | 11.6 / 14.2 |

The fix benefits every read the store makes (search, counts, guard and
version queries), not just dedup — any REQ with a large id/author list is a
multi-segment POST. It is also why "benchmarking through `-p 8080:8080`" no
longer needs a caveat: with nodelay the proxy hop costs ~0.5ms, not 45.

### Address-keying and the id paths (analysis, verified against the code)

A store that starts empty is address-keyed. What it changes for id work:

- **Stage B dedup is identical in both modes** — 500-id chunks always exceed
  `ID_GET_FANOUT`, so they ride the search stack either way, and the `id`
  attribute resolves docs at any docid. Nothing in this A/B moves.
- **A replaceable's point read is slower**: a lookup by id is a document GET at the event id, and only what
  is not there, a replaceable among it, is searched for. One node, 8.763.13, 2026-12-29, 300 events each through
  the store, medians of the last of three rounds, id-keyed against address-keyed:

  | | event ids | addresses |
  |---|---:|---:|
  | replace an addressable event, one at a time | 12.58 ms | **6.85 ms** |
  | first version of one | 6.58 ms | 6.70 ms |
  | insert a note | 5.31 ms | 5.40 ms |
  | re-insert a stored addressable | 2.26 ms | 2.36 ms |
  | look up a note by id | 1.22 ms | 1.07 ms |
  | look up an addressable by id | **1.10 ms** | 2.54 ms |

- **Stage D gets cheaper**: supersession becomes one conditional put per event
  (engine-side test-and-set, no read at all) — already the cheapest exact
  "do I hold this address and is mine newer" (§2c measured it at 1,940 ev/s
  vs 1,569 for read-then-supersede on draft churn). Id-keyed, stage D's
  version reads are per-(kind, author-chunk) queries that return few docs —
  a different shape from stage B's 99%-hit id sets, and not the bottleneck
  the ingest stage timings point at (`dedup 88.4s  versions 10.5s`).

### Bloom filters and caches — why not (here)

At 99% duplicates the useful filter would prove *presence* cheaply, and a
Bloom filter proves only *absence* — `mightContain=false` (the exact "it's
new" answer) fires on ~1% of this traffic, so it saves ~1% of the work.
`GuardBloom` stays what it is: a guard-owner gate, whose no-false-negatives
property serves a differently-shaped question. An exact presence cache (ids
confirmed stored, invalidated through the write decorator the way the trust
projection observes deletions) would genuinely remove round trips, but it must
hold full 32-byte ids to stay exact (~1.7GB at 52.9M events, or an eviction
policy plus every deletion-style invalidation edge). With the summary-free
check at ~12ms/500 ids, the store-side complexity was not worth it; revisit
only if dedup is still the top line after this lands.

## Latency tails (p50/p95/p99 — now on every row)

Every suite records per-operation latency and prints the tail next to the
throughput number. Two immediate findings on the 30k corpus:

- **Single-stream tails are tight**: p99 runs 1.4–1.6× p50 across the query
  shapes (follow-feed p50 14.4ms → p99 22.3ms) — no pathological outliers on
  a quiet store.
- **Concurrency buys throughput with queueing, and the tail pays**: at
  concurrency 128 author-timeline reaches 1,892 q/s but p99 hits 117ms
  (vs 41.5ms at concurrency 32 for only ~26% less throughput); kind-scan's
  p99 reaches 448ms at 128. **For latency-sensitive serving the sweet spot on
  this box is concurrency ~32–64** — beyond it, added clients mostly deepen
  the queue. This is exactly the trade `numthreadspersearch=1` makes
  (throughput over per-query latency), now visible per shape.

## Bulk-ingest sweep (`BENCH_INGEST_SWEEP=1`) — chunk × streams

Single-node ingest is throttle-floor-bound, so which knob raises it —
bigger `batchInsert` chunks or more parallel streams? The grid (fresh
id-band events per cell, real store stack, per-chunk commit tails):

| chunk | 1 stream | 2 streams | 4 streams |
|---:|---:|---:|---:|
| 250 | 688 | 1,169 | 1,241 |
| 500 | 1,294 | 1,704 | 1,573 |
| 1000 | 1,719 | **1,868** | **1,947** |
| 2000 | 1,642 | 1,665 | 1,865 |

(events/sec; single 4-core node, shared with the client.)

**Both knobs matter, and they compound: chunk 1000 × 2 streams ≈ 1,850–1,950
events/sec — ~45% over the 500×1 default and 2.8× over small 250-event
chunks.** The curve plateaus at ~1,900–2,000 (the engine/throttle ceiling on
this box); 2,000-event chunks add nothing and double the per-chunk commit
latency (p50 ~1.2s). Practical rule for syncers: **feed `batchInsert` in
~1,000-event chunks from ~2 parallel streams**; going wider or larger only
deepens latency. (Parallel streams are safe: the store's guard/plan reads
overlap outside the writer lock, commits serialize behind it — and if the
streams are split by owner, this is exactly the multi-lane ingest shape from
docs/multi-node-consistency.md.)

## Ingest stage profile (`BENCH_INGEST_PROFILE=1`) — where the ceiling actually is

The profile mode books each `batchInsert`'s wall time into the store's own
stage counters and prints the split plus the feed-client gauge. On the live
400k corpus (batch 1000): **the write stage — the pipelined `putAll` awaiting
engine acks — is 69% of wall time** (10.2s of ~15s per 20k events); the read
stages (dedup, guards, versions) barely register. Average per-put latency
inside a burst is ~56ms versus ~6ms for a lone put: the puts queue.

The obvious suspect — the feed client's throttle window — was then swept and
**acquitted**: connections 32→64, streams 128→256, and every combination
land within noise (1,306–1,322 ev/s, write stage unchanged), and more
connections only raise per-put latency (57→92ms) while throughput holds.
That is the signature of a server-side ceiling, and `docker stats` confirms
it: during ingest the engine runs ~1.5 cores while the client JVM
(serialization + guard reads) takes much of the rest — the shared 4-core box
is the bottleneck, not the client pipeline.

Practical conclusions:

- **Client-side ingest tuning is exhausted.** Chunk ~1,000 × 2 streams (the
  sweep's sweet spot) is the ceiling this box allows; no feed-window knob
  moves it. The knobs are now overridable anyway
  (`VESPA_FEED_CONNECTIONS` / `VESPA_FEED_STREAMS` /
  `VESPA_FEED_INFLIGHT_FACTOR`) for hosts with more cores, where the
  defaults' small-core compromise no longer applies.
- **The remaining ingest levers are topology**, exactly as docs/scaling.md
  lays out: separate client hardware (stop sharing cores with proton), more
  engine cores, owner-lane parallel writers, multi-node. The fbench study
  reached the same conclusion for reads.

## The feed body, written in one pass (2026-10-16)

A JFR profile of vespa-relay publishing relay.ditto.pub's kind 3s (vespa-relay's
docs/ingest-benchmark.md) put 12% of the relay's samples in `EventDoc.indexFields`
building the feed body as a `JsonObject` tree: every tag value its own
`JsonPrimitive`, each stringified through a fresh builder, and the whole `tags`
array escaped a second time as a string field. A kind 3 carries hundreds of tags.

`EventDoc.feedJson` writes the same text straight into one builder, and the
`tags` field in a single pass (`appendJsonTagsString`, each char's escape
escaped again from a table). Byte-identity with the tree is the contract, since
the `tags` string is stored and spliced verbatim into served events:
`JsonCharsTest` checks all 65,536 UTF-16 units against kotlinx and the feed body
across kinds and near/edge gates.

| 20,000 of ditto's newest kind 3s (avg 9.6 KB) | µs per feed body |
|---|---|
| `buildJsonObject { put("fields", indexFields()) }.toString()` | 320-360 |
| `feedJson`, tags serialized then escaped (two passes) | 230-265 |
| `feedJson`, tags escaped in one pass | 183-206 |

End to end it is small: the relay's CPU per published event went from
1,330-1,380 µs to 1,280-1,300, within run-to-run noise on throughput on a box
where Vespa takes two thirds of the CPU. Most of what is left in the relay's
write is the feed client's own HTTP/2 request per document. On the same runs,
`VESPA_ACCESS_LOG=disabled` was worth 12% (610 to 684 ev/s, Vespa CPU per
event 2.8 to 2.5 ms): one access-log line per fed document.

A later relay profile (2026-10-18, 300k kind 3s) still had 15% of the relay's samples in
`feedJson`, most of them inside `StringBuilder` itself: `append(CharSequence, start, end)`
checks capacity and coder per run, and the escape scan paid `charAt` per char. `JsonChars`
copies each value into a char array with one bulk `getChars` and scans it there; only a
value with a char to escape is rewritten char by char. Same 20,000 docs, one core to
itself, the same bytes (the sum of the bodies' hash codes matches, and `JsonCharsTest`
still checks every UTF-16 unit):

| writer | µs per feed body |
|---|---|
| `feedJson` through `StringBuilder` (the row above, re-measured on this box) | 122-131 |
| `feedJson` through `JsonChars` (shipped) | **37-49** |

End to end (vespa-relay's ingest benchmark, 300,000 of ditto's kind 3s, 3 cores, an 8,192-event
publisher window, two alternating pairs): the relay's CPU per published event went from 550 and
523 µs to 513 and 490, and throughput from 1,440 and 1,489 ev/s to 1,472 and 1,594. Vespa's
CPU per event was unchanged (it parses the same bytes).

## What one stored document costs Vespa (2026-10-18)

Where the engine's share of a published event goes, measured without the relay: a scratch
feeder on a core of its own put the first 100,000 of ditto's kind 3s straight into a fresh
single-node Vespa (the bundled package, access log off, feed compression none) restricted to the
other three cores, one body shape per run, and read the container's cgroup CPU over the feed. A
fresh engine and a 30-50 s feed, so every row carries the same JIT warm-up and background services;
compare rows, not absolutes.

| body (each a `feedJson` with fields removed) | avg body | Vespa µs per doc |
|---|---|---|
| everything | 6.7 KB | 1,354 |
| without `tag_index` | 3.9 KB | 1,217 |
| without `tags` | 3.4 KB | 1,307 |
| without either (`id`, `pubkey`, `created_at`, `kind`, `content`, `sig`, `owner`, `author_ref`, `expires_at`) | 0.6 KB | 979 |
| that, without `author_ref` | 0.5 KB | 950 |
| that, without any ONE of `content`, `sig`, `owner`, `created_at`, `kind`, `pubkey` | | 925-985 |

The floor is the operation, not the document: a 600-byte put costs about three quarters of a
6.7 KB one, and no single small field moves it beyond noise. (These rows are a COLD engine: on a
warm one the same put costs about 600 µs, not 950. See "The fixed cost of a put, on a warm
engine" below.) The container is roughly half of it
(the HTTP/2 request, the JSON parse into a `Document`, the indexing docproc, the messagebus hop to
the content node, in a JFR profile of the relay arm), the distributor and proton the rest. A put
that never reaches the content node still costs about 425 µs, which is how the next trap showed up.

**A put without `expires_at` is dropped, and answered as a success.** The `event` document type is
routed with `selection="event.expires_at > now()"` (services.xml, for NIP-40 garbage collection),
and a document the selection does not match is never sent to the content cluster: the feed client
gets a 200, no document is stored, and an existing document of that id is left as it was (checked:
100,000 docs before, 100,000 after, the old fields intact). `feedJson` always writes `expires_at`
(`NO_EXPIRATION` when the event has none), which is what keeps every put stored; anything else that
feeds this schema has to as well.

## The fixed cost of a put, on a warm engine (2026-10-18)

The ~950 µs floor above was read on fresh engines, and most of it was the engine warming up. This
section splits a put by Vespa process on a warm engine and tries every setting on the per-operation
path that leaves search results alone. None moved the cost beyond run-to-run noise.

**Method.** A scratch feeder on core 0 and a fresh single-node Vespa (the bundled package, access log
off, feed compression none, the disk limit raised to 0.999 so a thin-provisioned disk does not
feed-block) on cores 1-3. The feeder writes the "bare" body from the table above (no `tags`, no
`tag_index`) for the first 100,000 of ditto's kind 3s, at most 2,048 in flight over the store's
32 connections x 128 streams. It talks to the container's address directly: through the published
port, `docker-proxy` burned ~12% of a core outside Vespa's cgroup, unpinned. CPU comes from each
Vespa process's `/proc/<pid>/stat` read from the host, and per thread from `/proc/<pid>/task`.
"Warm" means the same 100,000 bodies under other ids were fed first, then the measured 100,000.

| | cold engine | warm engine |
|---|---|---|
| container (HTTP/2, JSON parse, indexing docproc, routing, messagebus) | 913 µs | 320-340 µs |
| proton | 236 µs | 160-190 µs |
| distributor | 99 µs | 60-80 µs |
| everything else (config server, cluster controller, metrics proxy, logd) | ~90 µs | ~40 µs |
| **total per put** | **1,339 µs** | **590-680 µs** |

A full kind 3 (6.7 KB, every field) costs 774 µs warm, so the document's own fields add ~180 µs to
a fixed ~550 µs (~40 µs of each row is background, paid whether or not anything is fed). The relay
benchmark's Vespa figures above (1,310-1,530 µs per event on the live-relay slice) carry the same
cold start, so they overstate what a long-running engine pays per event.

**Where the container's share goes.** In a JFR profile of the warm container (profile settings
inflate its CPU, so only the proportions count), about 14% of samples are the document itself:
JSON parse 3.5%, the indexing language 4.1%, serialization 4.9%, the routing selection 1%. The
rest is the request and the message around it: Jetty HTTP/2 ~28%, messagebus ~15%, jdisc request
handling ~15%, the `/document/v1` handler ~10%, metrics ~4%. Garbage collection is 1-2% (young
collections every 2-4 s, 10-20 ms). By thread, per put: messagebus network 107-115 µs, Jetty
74-84 µs, the indexing docproc 35-38 µs, parse and dispatch 32-36 µs, messagebus RPC 19-30 µs.
proton's and the distributor's threads all carry the process name, so they do not split this way.

**Settings tried**, each one change over the bundled package, warm, µs per put:

| setting | µs per put |
|---|---|
| bundled package (8 runs) | 592, 596, 621 (through `docker-proxy`), 624, 624, 635, 657, 681 |
| container messagebus `optimize_for THROUGHPUT`, wake-up every 4 events | 797 |
| content messagebus and RPC wake-up every 4 events | 616, 638 |
| container messagebus 1 network thread instead of 2 | 650 |
| transaction log LZ4 instead of ZSTD | 563, 702, 739 |
| summary store LZ4 instead of ZSTD | 641, 674 |
| 8 feed connections instead of 32 | 781 |

Run-to-run noise is about +-8%, and whole runs move together (container, proton and distributor
all faster or all slower), so a setting needs a larger effect than that to show. The two runs
marked worse (797, 781) were single runs taken before the feeder bypassed `docker-proxy`: read
them as "no gain". Not tried: the transaction log's fsync per commit (`usefsync`), which trades
crash durability, and feed concurrency, already tuned for mixed read/write load below.

**What is left.** The fixed cost is one HTTP/2 request plus one messagebus message per document.
Three things reduce it, none of them a setting:
- Fewer operations per event. Superseding a replaceable or addressable event is a search, a put
  and a remove on an id-keyed store; address-keyed (what a new store is) it is one conditional put. The live-relay
  slice cannot price this (it holds only current versions), and the mode changes how ids are
  looked up.
- More than one document per request: measured in the next section, and the largest of the three.
- More cores, or more content nodes.

### A lone publish through the relay (2026-11-25)

One client publishing one note at a time through vespa-relay, nothing else running: ~7 ms
per publish, timed at the relay and in Vespa's access log (a timing proxy in front of the
query container; the feed client cannot handshake through it, so the put went direct):

| step | ms |
|---|---|
| the admission checks (dedup GET, then of the whole document, now of its id field, §2bc; the NIP-09/NIP-62 guard queries, in parallel) | ~1.1 |
| waiting to leave the relay (the feed client's dispatcher drains its queue, then sleeps 1 ms) | ~2.2 |
| the put itself in Vespa (`/document/v1` POST) | ~2.5 |
| everything else (websocket, verify, hand-offs between threads) | ~1.2 |

The wait was the feed client's: its dispatch loop sleeps a millisecond whenever its queue
is empty, which is always for a lone write, and the result comes back through its executor.
So a put with nothing else in flight now skips it (`VespaEventIndex.putDirect`): one
`/document/v1` POST on the read client, taken only while the feed client holds no
unanswered operation and no batch write is running, one at a time, so it cannot overtake
an earlier write to the same document (`DirectPutTest`, "a put waits its turn behind a
write the feed client still holds"). A 507 (a feed block) throws `EngineRefusesWrites` at once, as the batch
path does; any other refused or failed POST goes the feed client's way, retries and all. `feedStatus` counts them (`direct`). The same build with and without it,
four rounds ABBA:

| | before | direct | won |
|---|---|---|---|
| 1 client, one note at a time | 110 /s (8 ms) | **127 /s (7 ms)**: +15.5% | 4/4 |
| 20 clients publishing | 1,049 /s | 1,058 /s: +0.9% | 3/4 |
| reads under that write load | 1,564 REQ/s | 1,617: +3.4% | 3/4 |
| writes under 200-client read load | 110 /s | 110 /s | — |

Under load the feed client always has something in flight, so the direct path stands
aside and nothing changes there, as intended.

## More than one document per request (2026-10-18)

`/document/v1` takes one document per request. To price batching without building anything, the
same probe fed the container's pre-HTTP/2 batched endpoint, `/reserved-for-internal-use/feedapi`
(protocol v3: `<operationId> <hex length>\n[{"put": "id:…", "fields": {…}}]` per operation,
replies returned asynchronously on later responses of the same client id). It is the stock
container's own batched handler, so it measures what batching does to Vespa. It is not a
candidate to ship: it is internal, its only client (`vespa-http-client`) was removed from Vespa,
and nothing promises it stays.

Same method as the previous section (warm engine, cores 1-3, CPU per Vespa process), 8 HTTP/1.1
connections for the batched arm. A batched feed is timed until every document is stored (an
already-expired event is dropped by the routing selection on either path, and is discounted).

| bodies | path | µs per put | container | proton | distributor | docs/s |
|---|---|---|---|---|---|---|
| bare kind 3 | `/document/v1` | 539-558 | 295-299 | 150-159 | 52-55 | 3,884-4,055 |
| bare kind 3 | batched, 10 per request | 439 | 230 | 122 | 51 | 5,214 |
| bare kind 3 | batched, 100 per request | 330-333 | 154-163 | 106-107 | 39-44 | 6,906-6,952 |
| bare kind 3 | batched, 1,000 per request | 340 | 149 | 114 | 47 | 6,293 |
| live relay | `/document/v1` | 925-968 | 456-509 | 319-342 | 88-98 | 2,414-2,687 |
| live relay | batched, 100 per request | **649-657** | **290** | **250-257** | **66** | **4,153-4,192** |

The live rows are the first 100,000 events of the live-relay slice (56% kind 1, 39% kind 30382),
written by the store's own `SearchExtractors` and `feedJson`: on the real workload batching cuts
Vespa's CPU per event by about 31% and raises what three cores absorb by about 60%. The gain
flattens past 100 documents per request. It is not only the container: proton and the
distributor fall too, consistent with their per-operation overhead shrinking as operations
arrive in a steady stream rather than as many small wake-ups.

**It stores and finds the same thing.** 20,000 live-relay events fed twice into one engine, once
per document through `/document/v1` and once batched (100 per request), under two id prefixes:
the stored fields of 2,000 sampled documents compared equal, field by field; and 142 of the
store's own queries (80 NIP-50 searches, 20 `p`-tag, 20 `e`-tag, 20 author, 2 kind) returned
every event exactly twice, with the same relevance, the same rank features (`matchfeatures`) and
the same summary, 1,318 hits in all.

**The bundled handler (`VESPA_FEED_BATCH`).** Not that endpoint, but the same thing
through supported API: `BatchFeedHandler` (module `:bundle`, packed into `vespa-app.zip` under
`components/` and bound at `/eventstore/v1/feed`) takes a JSON array of `/document/v1`-shaped
operations, dispatches each through the container's own document API (`DocumentAccess`, one
asynchronous session, the default route), and answers once every operation is answered, so a 200
promises per document what a `/document/v1` 200 does. `VespaEventIndex.putAll` sends batches of
`VESPA_FEED_BATCH` documents, 8 in flight (`VespaBatchFeed`); anything not confirmed stored is
re-put through the feed client, a 404 (a package without the handler) parks the batch path for
five minutes before the next batch tries again (`feedStatus()` and the `feed.batch.parked` gauge
say so meanwhile; it used to switch the path off for the life of the process, silently), and a
batch the schema refuses (a fed column it lacks) takes the feed-client path whose
schema-fallback net then leaves that column out of later batches. `VespaReputationIndex` sends
trust cell updates the same way (`{"update": …}` operations, a document's only update in the call;
a document with several stays on the feed client, which keeps their order), and a package whose
handler predates updates refuses each one, which then goes back through the feed client. On by default, at 100 per
request, since 2026-10-26 (below).

Measured on another host than the tables above, after this session's container was recycled: the
same arms cost 1.7-2x the CPU per put (the bundle is not why: the package WITHOUT it measured
1,923 µs on that host), so only rows of one host compare. Same live-relay bodies, warm,
interleaved:

| path (second host) | µs per put | docs/s |
|---|---|---|
| `/document/v1` | 1,802, 1,935 | 1,411-1,492 |
| bundled handler, 100 per request | 1,386, 1,351, 1,279 | 2,021-2,149 |
| container's legacy batched endpoint, 100 per request | 1,330, 1,247 | 2,078-2,233 |

The bundled handler takes 28% off `/document/v1` (1,339 against 1,868 µs on average) and lands
within ~4% of the legacy endpoint. Its first version polled a full session window every 0.2 ms
and burned 155 µs of handler-thread CPU per put; waiting on the next answer instead brought that
to 43 (the legacy endpoint's handler threads: 77-82).

The parity run, repeated through the bundled handler: the stored fields of 2,000 sampled
documents equal, and the same 142 store queries returning both copies with equal relevance, rank
features and summary. (One query, `kind 0`, flagged a pair split at its `limit` 200 cut; over the
full 348-hit match set all 174 events came back from both paths.) `BatchFeedIT` pins the handler
against a real Vespa: the package deploys with its bundle, puts go through it, each event reads
back byte for byte with its search columns, and an already-expired event is dropped without
failing its batch.

## Language detection on every document (2026-10-18)

Every ingest number above came from ditto's kind 3s, which carry no search text. A 4.5-hour
slice of the live relay (`search.brainstorm.world`, `include:spam`, 404,546 events) is a
different workload: 56% kind 1 (~1 KB), 39% NIP-85 kind 30382 cards, 0.1% kind 3. Through
vespa-relay's ingest benchmark it cost Vespa more per event than the 20 KB kind 3s did, and a
JFR profile of the container put OpenNLP language detection at 14% of its samples (29% of the
docproc threads), ahead of the 3-gram splitting (7%).

The detection decided nothing. Every text field is `stemming: none`, and the default
linguistics does not segment CJK, so the detected language changed no term a search can
reach. `event.sd` now pins it (`field language { indexing: "en" | set_language }`, first in
the document). Same slice, 3 cores, 8,192-event window, alternating arms:

| document language | ev/s | relay µs/ev | Vespa µs/ev |
|---|---|---|---|
| detected (as shipped) | 1,091, 1,155, 1,167 | 517-541 | 1,701-1,767 |
| pinned to "en" | **1,222, 1,337, 1,404** | 467-529 | **1,310-1,533** |

Search parity, measured rather than argued: 1,575 NIP-50 searches sampled from the slice's
own notes and profile names (single words, adjacent pairs, kinds 1, 0 and both), run through
`NostrSemanticsStore` against each load. NIP-45 COUNT agreed on every one, so every search
matched the same documents. The top-50 pages agreed on 958; two loads of the *same* schema
agree on only 970, and a rerun on one load agrees on all 1,575 — so the remaining
differences are tie order between loads, which this change does not touch.

Deploying the pinned schema over a live store, and the old one back over it, is accepted
with no validation override; since no term changes, stored documents need no reindex.

## CJK words inside a note body (2026-10-18)

Measured on the live-relay slice above: words sampled from its own Japanese (3,958 notes) and
Chinese (703) bodies, each searched through `NostrSemanticsStore` restricted to up to 20 notes
known to hold the word, so the number is exact recall. Vespa does not segment an unbroken CJK
run, so these words are reached only through `search_text_gram`'s trigram phrase.

| query | before | after |
|---|---|---|
| Japanese, 2 / 3 / 4 characters | 1.5% / 3.6% / 77% | 14.6% / **100%** / **97.8%** |
| Chinese, 2 / 3 / 4 characters | 2.6% / 8.3% / 100% | 2.6% / **100%** / 100% |

Two separate faults:

- **The floor.** A phrase needed two trigrams (four characters), so a three-character word got
  no clause at all. For Han, kana and Hangul the floor is now one (`MIN_PHRASE_GRAMS_DENSE`): a
  CJK trigram is as rare as a word, and three characters usually is a word. Latin keeps two.
- **The fold.** Vespa's `normalize` drops only the Combining Diacritical Marks block; a voiced
  kana (ダ = タ + U+3099) keeps its mark, decomposed. The query side dropped every combining
  mark, so `ヨルダン` was searched as `ヨルタン`, which no document holds. Every Japanese miss
  above contained a voiced kana. `NearText.foldLikeNormalize` now folds exactly as `normalize`
  does. Thai, Devanagari and Arabic marks sit outside that block too.

Two-character words still yield no trigram (the remaining 2-character recall is words with a
voiced kana, now three code points). Latin search is untouched: the 1,575-query COUNT set from
the language-pin section returns the same counts before and after.

## Stemmed body columns for `language:pt` / `language:es` (2026-10-18)

The question was whether letting a searcher name a language makes non-English search better.
Vespa's own stemming cannot answer it: it stems a field by the DOCUMENT's language, the query
carries none, and turning it on made every non-English note unreachable (`stemming: none`).
So the store stems instead (`engine/text/StemText`): Lucene 9.12's `PortugueseLightStemmer` and
`SpanishLightStemmer`, written into `search_text_pt` / `search_text_es`, which Vespa indexes
as plain tokens. The "en" pin above stays, and no existing term changes.

Measured on the live-relay slice: words sampled from 400 notes per language, each searched in
a form other than the one the note holds (singular for plural, accented or not), restricted to
notes known to hold it, so the number is exact recall of the word's other forms:

| query language | without `language:` | with it |
|---|---|---|
| Spanish | 27.2% | **54.8%** |
| Portuguese | 28.2% | **48.5%** |
| English, German, French (controls, as typed) | 100% | 100% |

Total hits over the whole query set grew 2%. A stem-only hit takes `query(w_stem_rung)` (0.8)
of the body rung, so it ranks below the typed form: relevance 440 against 550 and up on the
same corpus.

Decisions behind the shape:

- **The document's language is guessed, by function words** (`StemText.guess`: two or more
  distinct ones and a strict lead over English, German, French and Italian). Vespa's
  detector cost 14% of its CPU, and the store needs only "Portuguese, Spanish, or neither".
  A short note where only `para` votes ties the two and is not stemmed. Words in a URL, an
  address or a bech32 string do not vote (`.com` is Portuguese "com", with), and no list
  holds a word another voter also uses often (`que`, `es`, `una` out of French, German and
  Italian; `por`, `todo`, `nos` in both Portuguese and Spanish). Against the first lists, on
  the slice's 226k kind 1s: 311 notes newly stemmed, sampled almost all genuine; 54 no
  longer, half of them not Portuguese at all (Japanese and Indonesian notes whose links
  voted), half short Portuguese headlines that had only their `.com.br` to vote with.
  The recall table above was measured before this change.
- **Both spellings are stemmed.** The Portuguese stemmer is accent-sensitive (`eleições` →
  `eleica`, `eleicoes` → `eleico`), and posters and searchers drop accents, so a document
  carries the stems of its raw and its `normalize`-folded words. The query stems what was typed.
- **Capped** at 1,024 distinct stems per document.
- German was not done: Spanish and Portuguese came first, and Lucene's `GermanLightStemmer` would
  slot in the same way (a column, a guess entry, a measurement).

Ingest cost, one run on the same slice and box as the language-pin table: 1,207 ev/s, Vespa
1,510 µs/ev, relay 554 µs/ev, against 1,222-1,404 ev/s, 1,310-1,533 and 467-529 with the pin
alone. One run, so read it as "about the pin's own variance on Vespa, ~5-15% more relay CPU"
(the stemming runs in the relay's feed writer). Most of that was the guess reading every word
of every body to learn there was nothing to stem: it now reads the first 200 words in place,
with one map lookup per word, and `SearchFields.stemFields` costs 4 µs per kind 1 on average
over the slice where it cost 26 (the relay spends ~500 µs per event). A store fed before the columns existed reads
them as empty until `reindexFullTextSearch()` re-puts its Portuguese and Spanish notes (the
relay's `REINDEX_FTS_ON_START`); a Vespa without the
fields is detected (`SchemaFallbacks`) and fed and queried without them.

## Feed compression (`VESPA_FEED_COMPRESSION`, 2026-10-16)

The feed client compresses by default: `Compression.auto` gzips every body over 512 bytes, and
`VespaFeed` never set it. For a 400-`p`-tag kind 3 (a 72 KB body, 29 KB gzipped) the gzip took
about 2.0 ms, four times the 0.5 ms `feedJson` spends writing it, and Vespa then inflates it.
`VESPA_FEED_COMPRESSION` (`auto`, `gzip`, `none`; read strictly) exposes the switch; the default
stays `auto`, the client's own.

Same harness and slice as above (vespa-relay's ingest benchmark, the first 100k of ditto's kind
3s, 3 cores, `VESPA_ACCESS_LOG=disabled`), two alternating pairs:

| feed compression | ev/s | relay µs/ev | Vespa µs/ev |
|---|---|---|---|
| `auto` (gzip) | 693, 725 | 1,180-1,210 | 2,430-2,440 |
| `none` | **792, 832** | **940-990** | **2,200-2,280** |

14-15% more publishes per second, a fifth of the relay's CPU per event and 7% of Vespa's. That is
for a Vespa on the same host or LAN; across a WAN the bytes are the cost, and gzip keeps them to
about 40% for tag-heavy events (`auto` or `gzip` there).

**The default is `none` now (2026-11-26).** Only the feed client compresses: a batch through the
bundled handler (`VESPA_FEED_BATCH`, on by default since) and a lone put with nothing in flight
(`putDirect`) never did, so `auto` had come to gzip only the writes left to the client, the
admissions that find it busy. Re-measured through vespa-relay on a same-host Vespa, four rounds
each, alternated, a fresh 20,000-note slice of 2.3 KB notes per round:

| | `auto` | `none` |
|---|---|---|
| bulk publish, s per 20,000 | 16.5 / 17.4 / 18.1 / 18.1 | 16.8 / 16.6 / 17.1 / 16.8 |
| 20 clients publishing, ev/s | 932 / 943 / 1,049 / 1,106 | 1,082 / 957 / 1,037 / 1,045 |

~4% on bulk (won 3/4), level on small notes (under 512 bytes, which `auto` never gzipped). So
`none` is the default, and a deployment across a WAN sets `gzip`, knowing it reaches only the feed
client's share of the writes: batches and direct puts go uncompressed whatever it says.

## Mixed read/write load (`BENCH_MIXED=1`)

A relay never serves REQs from a quiet store — queries arrive while syncs
feed it. `MixedLoadBench` measures the interference directly: a read-only
baseline (16 readers looping follow-feed + author-timeline), a write-only
baseline (2 writers streaming `batchInsert(500)` of fresh id-band-disjoint
events), then both at once, then reads again immediately after. Measured on
the 4-core box (client and Vespa sharing cores), ~35k-doc corpus:

| mode | ingest ev/s | query q/s | query ev/s |
|---|---:|---:|---:|
| read-only | — | 449 | 64,443 |
| write-only | 802 | — | — |
| **mixed** | **556 (−31%)** | **191 (−57%)** | **30,704 (−52%)** |
| post-ingest reads | — | 458 | 65,997 |

Both sides pay for concurrency: ingest keeps ~70% of its throughput, queries
keep ~half. Recovery is immediate — the post-ingest read pass is back at the
baseline, so the "flush shadow" seen after a full 30k ingest does not appear
at this write volume. On this box the interference is largely CPU contention
(three processes on four cores); separate client hardware would soften it,
which is exactly what this bench exists to verify per deployment.

### A second HTTP client for the writes: measured, reverted (2026-11-26)

`VespaEventIndex` sends its queries, document GETs, the batch feed's uploads (8 concurrent
~100-document bodies per `putAll`) and the lone direct put through one `VespaHttp`, which
OkHttp multiplexes over one HTTP/2 connection per host. Giving the two write paths a client
of their own (2d1321e2) was meant to keep reads from queueing behind write bodies on that
connection. It was shipped unmeasured, then measured here and reverted.

A scratch build chose the arm per run (writes on their own client, or on the read client,
as before and now). Single-node Vespa 8.788.13 in Docker on the 4-core sandbox, client and
engine sharing the cores, ~62k documents; the written bands were removed after every
`BENCH_MIXED` run, so each saw the same corpus.

**`BENCH_MIXED=1`** (16 readers, 2 writers, 8 s a mode), ten rounds, the arm order reversed
for the last four. Median of ten [range]:

| | own write client | writes on the read client |
|---|---:|---:|
| read-only, q/s | 658 [600–701] | 670 [622–684] |
| **mixed, q/s** | **408 [368–431]** | **405 [367–454]** |
| mixed ÷ read-only | 62.4% [53.4–65.8] | 61.5% [56.0–67.1] |
| mixed, query p99 | 157 ms [148–176] | 158 ms [133–173] |
| mixed, ingest ev/s | 1,524 [1,395–1,595] | 1,527 [1,337–1,708] |

Paired by round the mixed q/s differed by a median **+0.3%**, from −9.9% to +7.5%, five
rounds each way. What the rounds do show is an ORDER effect of the same size: the arm run
first in a round won four of the six rounds that ran own-client first and three of the four
that ran it second.

**`recencyLoadProbe`**, writes section, `BENCH_WRITER=shared` (each phase's writes through
that phase's read client, the only way this probe sees the coupling), 32 readers, 30 s
phases, writes at 1,000 ev/s, three rounds, the shared arm first. REQ/s, median [range]:

| variant | own write client | writes on the read client |
|---|---:|---:|
| `match_phase` | 323 [309–330] | 320 [294–328] |
| `speculative` | 299 [289–301] | 306 [297–306] |
| `speculative+memory` | 287 [278–302] | 279 [275–314] |

The same phases with no writes (identical code in both arms) differed by 3–10%, the arm run
first ahead, which is the noise floor here. No read gain shows past it on either bench, so
the second client went: it cost a dispatcher and a connection per index for nothing
measured. Not tested: a multi-node or remote engine, where one TCP connection's window is
more likely to bind than on loopback.

### Through the relay: writes under read saturation (2026-11-25)

The same question end to end, vespa-relay on the 4-core sandbox: nostr-bench `req` at 200
clients against nostr-bench `event` at 20, alone and together, two runs each.

| | alone | together |
|---|---|---|
| reads, REQ/s | 1,469 / 1,535 | 1,530 / 1,961 |
| writes, events/s | 858 / 976 | **65 / 83** |
| write latency | 20–22 ms | 229–291 ms |

Reads did not notice the writes; writes fell to a tenth. Every write's admission checks
(the dedup GET, of the whole document then, §2bc; the NIP-09/NIP-62 guard queries; the batch's dedup and guard reads) are
queries, and they wait in the same query-container queue as 200 clients' REQs, ~120 ms
each at saturation. 500 live subscribers on the side received every event either way.

Two changes were tried against it:

- **A narrow batch reads its guards beside its dedup** (`BulkRecordInsert.plan`, at most
  `EARLY_GUARDS_MAX` = 500 events): one round of queries per batch instead of two, the
  second under the writer lock. The guards are kept if no guard write (a kind 5 or 62,
  `GuardOwners.guardWrites`) committed since they were read, and read again under the lock
  if one did (`BulkRecordInsertTest`, "a vanish committed between plan and commit still
  blocks the batch"). ABBA, four rounds: writes under read load **75 → 96 /s (+28%, won
  4/4)**, their latency 253 → 198 ms; the reads beside them 1,458 → 1,374 REQ/s (−5.7%,
  won 1/4, the ranges overlap); lone and 20-client publishing unchanged. Shipped.
  It had a cost that run could not show, its events being fresh: a batch that is all
  duplicates never commits, so its early guard read (a tombstone and a vanish search under
  the default SHARED_STRICT) was thrown away, three engine reads per batch where the dedup
  alone had been one. The early read now runs only while at least half of the recent narrow
  batches had something survive the dedup (`EARLY_GUARDS_MIN_SURVIVING`, a moving average
  over about the last four), so a syncing relay's duplicate stream is back to one read per
  batch and a publish stream keeps the measured gain ("an all-duplicate narrow stream
  settles to one engine read per batch"). Re-measured through vespa-relay after the store
  audit's fixes (2026-11-25), against this section's build (ABBA, four rounds): writes under read load 135 →
  144 /s, the reads beside them 2,047 → 2,126 REQ/s, lone and 20-client publishing 129 → 138
  and 1,115 → 1,145 /s, all within run-to-run spread, so the early read's gain stands. 20,000
  notes sent a second time, every one a duplicate, took 4.2 s before and 4.5 s after (means of
  four, spread 3.1–4.7 s): the reads it saves are the query container's, which on this box,
  with nothing else reading, is not what a duplicate stream waits on.
- **A gate on reads** (a semaphore over the store's query and count calls, so writes find
  the container less crowded). It trades one for the other: at 24 permits reads fell 33%
  (1,745 → 1,168 REQ/s) and writes rose 3.6× (74 → 268 /s); at 8, reads −57% and writes
  6×. Not shipped: which side a relay favours is its operator's call, and a gate in the
  store would make it for them.

## Schema & index study (vs SQLite's indexes) — A/B'd on live Vespa

A review of the `event.sd` schema against Quartz's SQLite indexing, with each
candidate change A/B-tested on a live single-node Vespa: fresh container per
variant, the identical 30,793-doc corpus fed raw both times, the same
rotating-window query shapes timed, and a **repeated baseline (v0 run twice)**
to calibrate run noise (±8–9% on this class of box — anything inside that band
is not a result).

### Index coverage: SQLite ↔ this schema

| SQLite index (`EventIndexesModule`) | Vespa equivalent |
|---|---|
| `UNIQUE (id)` | `id` fast-search attribute |
| `(created_at DESC, id ASC)` | `created_at` fast-search attribute (+ `order by`) |
| `(pubkey, created_at DESC)` | `pubkey` fast-search attribute |
| `(kind, created_at DESC)` | `kind` fast-search attribute |
| `(kind, pubkey, created_at DESC)` | posting-list intersection of the two |
| `event_tags (tag_hash[, kind, pubkey_hash], created_at DESC)` | `tag_index` fast-search array |
| `pubkey_owner_hash` | `owner` fast-search attribute |

Coverage is complete. The structural difference: SQLite's composite indexes
end in `created_at DESC` so newest-first order falls out of the index walk;
Vespa intersects independent per-field posting lists, then sorts on the
`created_at` attribute. Every filter the store issues hits a fast-search
attribute — there are no unindexed scans.

### CORRECTNESS: attribute matching was case-insensitive (now `match: cased`)

Probing the live engine showed Vespa string attributes match **uncased by
default**: a stored `t:MixedCase` matched `#t:["mixedcase"]` — and even a
query for `T:MIXEDCASE`. NIP-01 tag values compare by exact bytes and SQLite's
`tag_hash` is case-sensitive, so this was a real-Vespa-only spec divergence
(the same class as the empty-`sig` bug: the in-memory reference and the mock
compare strings exactly, and the old all-lowercase corpus could never catch
it). Fixed with `match: cased` on `id`/`pubkey`/`owner`/`tag_index`; the
corpus now gives ~20% of notes a Capitalized hashtag and the parity battery
asserts the exact value matches while the lowercased form matches **nothing**,
on both stores — so the gate holds on every future run.

### `dictionary: hash` (shipped) and `rank: filter` (rejected)

These four fields are only ever equality/`in`-matched — never range- or
prefix-scanned — so the default B-tree term dictionary buys nothing; `hash`
makes each term lookup O(1) in the number of unique terms (which grows with
every event: each id is unique). Cased match is a prerequisite, so the
correctness fix and this optimization ship together. Measured **at 30k docs:
noise-level** (B-tree depth is tiny; follow-feed −3%, ids-set −6%, both inside
the band) with **no cost** — feed rate unchanged (721 vs 710–727 docs/s). The
win this buys is scale headroom, priced at zero.

`rank: filter` on the filter attributes (compact rank-free posting lists) was
the other candidate: **no read-side win beyond noise, and the two variants
carrying it produced the two slowest feeds** (648 and 521 docs/s vs 710–727)
— a write-side cost with no benefit at any tested shape. Not shipped.

| variant | follow-feed | ids-set | tag-list | contact-sync | feed docs/s |
|---|---:|---:|---:|---:|---:|
| v0 baseline | 25.3 ms | 11.7 ms | 19.4 ms | 9.1 ms | 727 |
| v0 repeat (noise) | 25.2 ms | 11.2 ms | 22.6 ms | 10.8 ms | 710 |
| v1 hash-dict + cased | 24.5 ms | 11.0 ms | 19.6 ms | 9.0 ms | 721 |
| v2 rank:filter | 30.6 ms | 11.8 ms | 17.6 ms | 11.0 ms | 648 |
| v3 both | 26.0 ms | 11.6 ms | 28.3 ms | 9.0 ms | 521 |

### Is the store reading more from disk than the filters need?

The question was whether the many non-filter columns (search fields, grams)
slow queries down by inflating what is read per hit. How Vespa actually lays
this out:

- **Matching and sorting never touch the disk blob.** Every field the filters
  use is a fast-search attribute — in-memory posting lists and value arrays.
  The extra columns are irrelevant to match cost.
- **Summary fill reads the whole document blob per hit** from the document
  store (disk, page-cached), no matter how few fields the query selects: a
  document's fields are stored together in one compressed chunk. The
  `SUMMARY_FIELDS` select-list trim cuts network transfer and client parse
  (~35% fewer bytes measured), not the disk read itself.
- The blob does carry dead weight on the read path: `search_text` duplicates
  each note's `content`, and the profile/tier fields double a kind-0. Roughly
  2× blob size for notes. Shrinking it would mean deriving the search fields
  inside the schema (synthetic fields) — impossible here because extraction is
  per-kind Kotlin logic — or splitting search fields into a separate document
  type (a real option at scale, at the cost of dual writes). At benchmark
  scale the blobs sit in page cache and summary fill is CPU-bound decompress +
  copy, so this is documented as the known trade, not changed.

### Per-field attribute memory (`attribute_memory.py`)

The read side above asks what a query touches; the other half of the schema
question is what the schema *costs at rest*, which at scale is the binding
constraint (issue #69: 75 GiB resident for 176.7M docs, ~456 B/doc, OOM kills).
Vespa reports attribute memory per field, so the answer is measurable rather
than arguable:

```bash
python3 benchmark/attribute_memory.py --metrics 'http://vespa:19092/metrics/v2/values?consumer=Vespa'
python3 benchmark/attribute_memory.py --model --docs 176700000
```

`--metrics`/`--json` prints the measured per-field table (ranked, B/doc, share)
from a live deployment. `--model` prints what measurement cannot: the component
breakdown *inside* each attribute — document vector, multivalue mapping, enum
store values, dictionary, posting lists — since which lever can move a byte
depends on which of those five holds it. Field types are parsed out of
`engine/app/schemas/event.sd`, so the tool cannot drift from the shipped schema;
the per-field U/V/length are labelled corpus assumptions and are overridable
(`--params`).

The analysis built on it — where the bytes are, what `paged` can and cannot
move (verified against Vespa's source), and the per-field verdict against this
store's query shapes — is [docs/attribute-memory.md](../docs/attribute-memory.md).

## Concurrent throughput and GC (`BENCH_THROUGHPUT=1`)

The latency suite issues one query at a time, so its throughput is capped by a
single round trip (~250 q/s). A relay's load is *concurrent*, so `ThroughputBench`
drives the store from N coroutines for a fixed duration and reports events/sec,
queries/sec, GC time, and **bytes allocated per event** (from the JVM beans) at
rising concurrency — the real metric, and the GC lens.

The current headline concurrency numbers are in [§3b](#3b-list-shaped-reqs-and-concurrency--where-vespas-parallelism-shows)
(fresh 30k run, conc 1/8/32 — follow-feed clears the 50k target at conc 32).
The figures below are a deeper GC-focused run at higher concurrency (@128) on a
~15k-doc corpus, `numthreadspersearch=1`, kept for the allocation findings:

| query (events/query) | events/sec @128 | bytes/event |
|---|---:|---:|
| kind-scan (200) | **~66,000–76,000** | ~9,200 |
| author-timeline (50) | ~27,000 | ~12,800 |
| id-lookup (16 ids) | ~6,000 q/s | ~49,000 |

**Bulk reads clear the 50k events/sec target**, and because the client and Vespa
are fighting over the same 4 cores here, separate hardware would go higher.
Throughput measured immediately after a heavy ingest drops (~48k) while proton
flushes in the background — the steady-state number is the representative one.

**How much higher on separate hardware?** `vespa-fbench` run *inside* the
container (no JVM client parsing on the same cores) isolates Vespa's own ceiling:

| query | Vespa Q/s | events/sec | JVM-client events/sec |
|---|---:|---:|---:|
| kind-scan (200) | 527 | **~105,000** | ~78,000 |
| author-timeline (50) | 1,578 | **~79,000** | ~24,000 |

QPS plateaus (16→64 clients) while p99 climbs 50→185 ms — Vespa is CPU-bound, not
thread-starved. The **author-timeline 24k → 79k gap proves the client-side
response parse/reconstruction was the shared-host limiter**, which is exactly what
the GC work below attacks.

### GC findings

Two optimizations roughly **halved per-event allocation on bulk reads**
(kind-scan 9,230 → 4,843 bytes/event, author-timeline 12,800 → 8,479):

- **Trimmed summary fields (above) directly cut allocation** — fewer response
  bytes to parse per hit.
- **`getByIds` short-circuits the single-id REQ** past the `mapBounded` fan-out
  (coroutineScope + Semaphore + async all allocate per call).
- **Direct reconstruction via Quartz's `EventFactory.create`** (applied): the
  store used to rebuild every result with `Event.fromJson(toEventJson())` — a
  serialize+parse round trip whose only purpose is to recover the typed subclass.
  `toEvent()` now calls Quartz's own by-kind factory straight from the stored
  fields — no JSON — which covers every kind and returns a base `Event` for
  unknown ones. Reconstruction alone, microbenchmarked over 40k events:
  **313 ns / 120 bytes per event, vs 5,317 ns / 3,892 bytes for the round trip
  (~17× faster, ~32× less garbage)**. `EventDocConversionTest` pins the factory
  to `fromJson`'s exact subclass and serialization across kinds. This cut
  kind-scan end-to-end from ~9,200 toward ~6,000 bytes/event.
- **Streaming response decode** (applied): the recall path parsed each response
  into a full immutable `JsonElement` tree, then walked it. It now decodes hits
  straight into flat `@Serializable` DTOs (allocating the target objects, not a
  wrapper per field); the count/grouping paths still build the tree. `get()`
  stays lossless (the DTO carries the search columns too). Measured on top of the
  above: **kind-scan 6,181 → 4,843 (−22%)**, author-timeline 9,887 → 8,479 (−14%).
- Remaining floor for tiny results (id-lookup ~45 KB/event): with the tree gone,
  what's left is the JDK HttpClient's per-request allocation plus the query
  objects — inherent to a 1-doc round trip, not JSON.

### Insert-side latency

The per-event `insert()` path ran its three independent admission reads — dedup,
NIP-09 tombstone, NIP-62 vanish — strictly in series. They now fire concurrently
and are checked in the original precedence, so a per-event insert pays one round
trip's latency for the guards instead of three (the bulk `batchInsert` path,
which already batches these, is untouched). All 135 store+engine tests, including
the full NIP-09/40/62 semantics suite, still pass.

### Vespa config studied

`numthreadspersearch=1` (one matching thread per query): for concurrent serving
this keeps cores saturated with *independent* queries instead of splitting one
query across cores. Measured: bulk throughput ~66k → ~76k events/sec and it kept
scaling to concurrency 128 instead of plateauing. Config-only, so results/parity
are unchanged. A latency-critical (few big queries) deployment
would raise it instead.

### The ingest ceiling is NOT indexing or durability (config A/Bs)

Single-node Vespa tops out ~1,000 events/sec on this box (§2, §2b) — ~10× under
in-memory SQLite. Two A/Bs, feeding 60k docs straight through `VespaEventIndex`
(`BENCH_SCHEMA_INGEST=1`, no store logic — pure engine write path), rule out the
two obvious suspects:

| A/B | variant A | variant B | Δ |
|---|---|---|---|
| **schema** | full index (attrs + BM25 + trigram): **1,101** ev/s | summary-only (every field stored, *nothing* indexed): **1,153** ev/s | **+5%** |
| **durability** | `sync-transactionlog=true` (WAL fsync): **1,033** ev/s | `sync-transactionlog=false`: **1,022** ev/s | **~0%** |

So **dropping every index buys 5%, and disabling the WAL fsync buys nothing** on
local SSD. It is not our client, either: the official `vespa-feed-client` run
*inside* the container gets the same rate (~860 ev/s cold, ~1,500–1,800 warm).
During a feed the container pegs **~380% of its 4 cores** — it is CPU-bound. A
per-process profile shows exactly where that CPU goes:

| process | role | %CPU (of 400%) |
|---|---|---|
| **`container.0`** (jdisc) | HTTP/2 + JSON parse + schema-validate + marshal to internal doc protocol | **110–170%** |
| `vespa-feed-client` | client-side JSON + HTTP (runs elsewhere in prod) | ~100% |
| **`vespa-proton-bin`** | **the actual insert: index + document store + WAL** | **~30–60%** |
| config-server / cluster-controller / distributor | admin + bucket routing | ~60% |

**The insert engine (proton) is the *lightest* major consumer.** The weight is
the stateless jdisc **container** tier marshalling every document — HTTP/2 →
JSON parse → validate each field against the schema → re-serialize into Vespa's
internal document/messagebus binary → route to proton → marshal the ack back.
That is *why* the schema and durability A/Bs came back flat: proton — which does
the indexing and the fsync — was never the bottleneck; it has headroom. The cost
is the document-API pipeline in front of it. In-process in-memory SQLite pays
none of that per-document marshalling, which is the entire ~10× gap — not the
schema, not durability, not the write.

Why the fsync was free when Vespa's own guide quotes a **60× win** from disabling
it: that figure is on **network-attached storage (EBS/NAS)**, where an fsync is a
network round trip. On local SSD the fsync is cheap *and* proton's group commit
amortizes it across the ~100 in-flight ops, so the cost that dominates on NAS is
noise here. `sync-transactionlog=false` is therefore a real lever **only on cloud
block storage** (a relay's durability is weak anyway — clients resend unacked
events), and noise on local disk.

### Config levers, reviewed

| lever | measured / status | verdict for this store |
|---|---|---|
| drop indexes (summary-only schema) | +5% ingest | **no** — trivial write win, and it removes all query ability |
| `sync-transactionlog=false` | 0% local SSD; up to 60× on EBS/NAS (Vespa docs) | **only on network storage** — legit for relay-grade durability there |
| `visibility-delay > 0` | not run | **trap** — batches index commits for feed throughput but delays visibility; the store's single-writer dedup/supersession does query-then-write and needs read-your-writes, so this breaks correctness |
| `numthreadspersearch` | 1 (above) | already throughput-optimal for concurrent serving; raise only for latency-critical single-query deployments |
| `paged` attributes | not run | **scale** lever, not speed — mmap/disk-backed attributes let the corpus grow past RAM (the corpus-past-SQLite story), at read cost |
| match-phase early-terminate | not run | **trap** — approximate; caps `totalCount` and can miss the newest, breaking exact-newest-N REQ semantics |
| feeding concurrency / feed-client conns | 1.0 / 8×256 | already maxed (services.xml + `VespaFeed`) |

**Bottom line: no single-node config knob meaningfully speeds ingest here** — the
cost is the jdisc container tier's per-document marshalling, not a tunable, and
not the write engine. The real ingest lever is **horizontal scale of the
*stateless container* tier**: in a real deployment the container and content
pools are separate node sets scaled independently, and feed CPU lives in the
container tier — so a feed-heavy relay adds container nodes while proton (which
has headroom here) stays on the content nodes. Our single all-in-one dev
container collapses container + content + admin (+ the client, in the profiled
run) onto 4 cores, so the container tier starves everything while proton idles at
~half a core — Vespa's worst-case shape, and why single-node ingest understates
it. Harness: `SchemaIngestProbe` (`BENCH_SCHEMA_INGEST=1`)
feeds against whatever schema is deployed, so the schema and `sync-transactionlog`
variants are reproducible by deploying the corresponding app package first.

### NIP-50 two-phase ranking: MEASURED at 489k — real but modest; not the default

The corpus-size precondition from the study below was finally met (489k docs;
"nostr" matches 100k), so the two-phase profile was built and gated properly:
`text2` in the schema (phase 1 = `relevance()` minus its two expensive
within-band tie-breakers — band-exact by construction; phase 2 = the full
tuned `relevance()` over the top 1,000 per node, `ranking.rerankCount`
overridable per query), judged by the new `BENCH_RANK_QUALITY` harness
(overlap@10/50 + Kendall-τ vs the single-phase ground truth, per term class,
with latency tails).

**Quality: PASSED.** Every single-word class — common, rare, short — is
IDENTICAL (overlap 1.00, τ 1.00). Multi-word terms show exactly the predicted
proximity effect at the window edge: 2 of 4 terms at overlap@10 0.80 with
τ ≥ 0.95 and membership ≥ 0.86@50. (The typo class matched nothing on kind-1
content — its gram net covers profile/title fields, so that class needs
kind-0 queries to bite.)

**Performance: MISSED the ≥2× bar.** Consistent wins — 14 of 16 terms faster,
median ~10–25%, best −29% ("bitcoin" 135.6 → 95.7ms p50), multi-word tails
tightened most (p99 320 → 270ms) — but nowhere near 2×. The instructive
finding is WHY: search at this scale is **match-bound, not rank-bound**. The
first phase still pays full matching (weakAnd + gram OR-trees over 100k
postings), and that, not the ranking math, is the floor. The scale curve's
search degradation is therefore mostly *match-set growth*, and the next real
lever would be match-phase approximation — a recall trade, a different and
heavier decision than reranking.

Verdict per the pre-declared criteria: **`text` stays the default**
(single-phase, exact tuned order). `text2` remains in the schema — inert
unless a query names it — so any operator can re-run
`BENCH_RANK_QUALITY=1` on their corpus and flip if a 10–25% median win with
the measured multi-word top-10 drift is the right trade for them. The
harness is permanent: no future ranking change ships without it.

### The original study (30k, 2026-07): two-phase studied, not shipped

Search is the slowest query (ranking-bound: `relevance()` runs over every match —
~2,700 hits for a common term). A two-phase profile (cheap bm25-sum first-phase,
then `relevance()` reranking the top 200) was measured against the current
single-phase `text` profile on the corpus. It **reordered results** — the top-50
overlapped 49–50/50 but the top-10 changed for 4 of 5 terms — while the speedup
was **marginal and noisy at this scale** (6→4 ms one term, 5→7 ms another). So it
trades the tuned relevance for a speedup that only materializes on far larger
match sets. **Not shipped**: it needs a corpus large enough for the win to appear
*and* a relevance-quality regression harness (representative signed data) to
prove the reranking is acceptable — search relevance is a headline feature, not
overhead to cut blind.

## Allocation and GC on a production corpus (2026-10-26)

vespa-relay over this store, profiled with JFR (`settings=profile`, allocation samples by
stack) on a 4-core box beside a single-node Vespa (`VESPA_MEM_LIMIT=7g`), relay `-Xmx4g`. The
corpus is a 364k-event slice of search.brainstorm.world (150k kind 1, 60k kind 0, 10k kind 3,
60k reactions/zaps/lists, 84k of the canonical provider's 30382s, 550 10040s). Ingest: the
whole slice published over 4 sockets, 500 EVENTs in flight each, onto a fresh Vespa. Reads:
20,000 seeded queries over 16 sockets, every filter lensed through the canonical observer, an
equal mix of follow feed (500 authors, limit 200), note search, profile search, thread,
profile batch, notifications, global (limit 500) and COUNT. Bytes are JFR's per-thread
allocation totals over the measured window.

**What the profile showed.** Reads allocated 1.9 MB per query and G1 paused 927 times in 235 s,
404 of those humongous-allocation cycles: every response was read whole into one `String`
(`okhttp3.ResponseBody.string`), and a 500-hit page is a megabyte, past half of G1's 2 MiB
region. Ingest allocated 122 KB per event; its largest owners were the feed client's response
decoding (21%: Jetty asks for gzip, so each ~150-byte ack came back gzipped and was inflated
with a fresh `Inflater` and an unpooled 8 KiB buffer) and the trust ledger's bulk write-ahead
(about 12%: past 64 subjects it read the whole `projection-dirty` marker, merged and put it
back, at a cost growing with the marker rather than the batch).

| change | where |
|---|---|
| responses held as okio segments, decoded as a stream (`decodeFromStream`); `body()` only for errors and the tree paths | `VespaHttp.HttpResp`, `searchRoot`, `queryRoot`, gets, visits |
| query body written in one pass with `JsonChars`, sized for the yql and every param | `VespaEventIndex.queryBody` |
| `Accept-Encoding: identity` on the feed client | `VespaFeed` |
| a document's plain cell adds as one update (as `removeCells` already grouped removals); the ledger's write-ahead always cell adds, never the read-merge-put | `VespaReputationIndex.updateCells`, `ProjectionLedger.insuring` |
| reputation put and cell bodies written with `JsonChars` | `ReputationDoc.feedJson`, `VespaReputationIndex` |
| YQL `in` lists, tag clauses and joins built in one presized buffer; quoting char by char | `EventYql` |
| the recency shape key hashed as it is written, never built as one string | `RecencyWindowMemory.keyOf` |

Same box, same corpus, same seeded queries, both arms served identical event counts per shape:

| run | arm | wall | allocated | GC events | humongous cycles | total pause |
|---|---|---:|---:|---:|---:|---:|
| reads, 20k queries | before | 237 s | 39.1 GB | 944 | 217 | 10.6 s |
| | after | **214 s** | **22.3 GB** | **173** | **0** | **1.5 s** |
| ingest, 364k events | before | 618 s | 44.6 GB | 779 | 86 | 9.9 s |
| | after | **462 s** | **20.1 GB** | **232** | **0** | **3.6 s** |

Ingest also cut CPU on both sides: relay 503 → 388 s, Vespa 1,234 → 1,024 s (the container no
longer gzips an ack per document). Per read shape, latency dropped 6-16%. After the ingest the
trust state was checked whole: the marker drained to nothing and 83,874 reputation documents
stood for the slice's 83,873 card subjects.

**The write through OkHttp.** The per-document feed client is Jetty's: on top of the body we
write, each document costs a `getBytes`, a gzip into a fresh `Deflater` (`VESPA_FEED_COMPRESSION`),
Jetty's request buffers and a Jackson parser for its ack. The bundled batch handler
(`VESPA_FEED_BATCH`) already went through `VespaHttp`'s OkHttp client, but built each batch as one
string: a hundred follow lists are megabytes, three humongous copies a batch. It now streams each
document's body into the socket (`VespaBatchFeed.operations`). The same ingest, each arm on a
fresh Vespa (the feed client arm also has `EventDoc.feedJson` sized for its near arrays):

| write path | wall | relay CPU | Vespa CPU | allocated | GC events | humongous cycles |
|---|---:|---:|---:|---:|---:|---:|
| feed client, `/document/v1` | 470 s | 396 s | 1,034 s | 19.0 GB | 283 | 1 |
| batch handler, 100 per request, one string | 350 s | 235 s | 807 s | 18.9 GB | 436 | 86 |
| batch handler, 100 per request, streamed | **351 s** | **223 s** | **824 s** | **10.7 GB** | 298 | 2 |

Against the feed client the streamed batch path takes a quarter off the wall clock, 44% off the
relay's CPU, a fifth off Vespa's and 44% off the relay's allocation, so it is now the default
(`VESPA_FEED_BATCH` unset means 100; `0` writes one put per request). The feed client stays: it
is the fallback for every document the handler does not confirm, and replacing it outright would
mean rebuilding what it does that the batch path does not need, its adaptive throttle,
per-document ordering of operations on one id (the trust cell updates rely on it), and a pool of
HTTP/2 connections where OkHttp multiplexes one per host.

**What is left** on the read path is proportional to the bytes served: the summary strings
decoded per hit (13%), the frame quartz builds per event and Ktor's UTF-8 encode of it (21%
together), and the response segments themselves. Taking it further means a frame written as
bytes from the decoded summary, an API change across quartz's `sendRaw` and the relay's writer.

## CI correctness gate

`VespaParityIT` (`:benchmark`) stands up a real Vespa via testcontainers, ingests
the corpus, and asserts this store matches Quartz's SQLite store on the whole
NIP-01 battery — the gate the in-memory reference can't provide (only a real
Vespa exercises YQL, the streaming decode, the get fast path, and reconstruction
end to end; the empty-`sig` bug was real-Vespa-only). It is tagged `integration`,
excluded from the fast default build, run by a dedicated CI job with
`-Pintegration`, and self-skips where no Docker daemon is present.

## Correctness parity (SQLite ↔ this store)

The benchmark is also a **correctness gate**: `StoreParity` runs quartz's
conformance battery (`StoreConformance`, `nip01Core.store.conformance`, since
quartz 2.9.0; it replaced this module's own `ParityCheck`, every filter of which
it holds) against Quartz's SQLite store and this store loaded with the identical
corpus, and asserts they return the
**same event ids, in the same newest-first order, with the same counts** across a
battery of NIP-01 filters (kind scans, author timelines, id sets, `#p`/`#e`/`#d`
tags, `tagsAll`, `since`/`until` windows, multi-filter unions,
replaceable/deletion effects, and the list-shaped follow-feed / id-set /
wide-tag filters). Each check names the STORE-* rules it exercises, so a FAIL
line lists the suspect rules. The corpus advances
`created_at` by a positive step per event, so timestamps are distinct and the
newest-first order is a total order — the comparison is exact, not best-effort.
The benches run it over the workload they loaded (`NostrCorpus`): SQLite ↔
in-memory reference always, and SQLite ↔ **real Vespa** when `BENCH_VESPA_URL`
is set. The CI gates run it over quartz's `ConformanceCorpus`, which also
re-offers events, deletes by address and deletes deletions: `StoreParityTest`
(in-memory, every unit build) and `VespaParityIT` (real Vespa). NIP-50 `search`
is excluded (relevance ordering is engine-defined; FTS5 and BM25 legitimately
differ).

Current status: **156/156 checks agree** on `ConformanceCorpus(4000)` (quartz 2.28.0;
155/155 before its union-with-the-empty-filter check; 127/127 on
the old `ParityCheck` battery before quartz 2.9.0).

### Random filters (`FuzzParityIT`, 2026-11-25)

The battery is fixed filters; `FuzzParityIT` draws them at random (ids, authors, kinds,
tags, `since`/`until` on tie seconds, limits, unions of up to three) over
`ConformanceCorpus(20000)` plus two squashed bursts (10k notes at ~10 a second, 5k at
~100 a second),
and runs each filter several times so the recency path's learned state is exercised warm
as well as cold. The answer it expects is exact: each filter's whole SQLite match set,
ordered newest first and lowest id first within a second, cut to its limit, unioned (SQLite
leaves same-second order unspecified, STORE-F08, so its own limited read is not the
reference). 13,000 filters over three seeds, in both read modes (one query and id-first):
**no difference**. It found one bug, in the reference: Quartz's SQLite store dropped a
`{}` filter from a union (`[{}, {kinds:[30023]}]` matched only the long-form notes),
fixed in vitorpamplona/quartz#155 (STORE-F10); the test reports SQLite's own count as
`SQLITE-COUNT` lines and does not trust it.

### A NIP-09 divergence the parity gate surfaced

Building this harness turned up a spec-compliance difference. NIP-09 says:

> "Publishing a deletion request event against a deletion request has no effect."

Given N (note), D1 (kind 5 deleting N), D2 (kind 5 deleting D1):

- **This store keeps `[D1, D2]`** — D2 targeting the deletion D1 is a no-op, per
  spec. (`Deletions.applyDeletion` skips kind-5/kind-62 targets.)
- **Quartz's SQLite store kept `[D2]`** until 2.9.0 — it had no such guard and
  erased D1, **violating NIP-09**.

Quartz fixed it upstream (2.9.0, "a kind 5 against a kind 5 or a kind 62 has no
effect in the SQLite and fs stores"). Until then `NostrCorpus` had its deletions
target real *non-deletion* events, keeping the parity gate a clean pass; it still
does, since its output is what every number here was measured on, while the
conformance corpus the CI gates use now carries the case (STORE-D05).

## Where to hammer performance (framework optimization targets)

1. **Push ingest onto `batchInsert`.** The single biggest win, already available:
   ~47× fewer round-trips (§1). Any syncer/relay path still calling `insert()` in a
   loop against Vespa is leaving ~7× wall-clock on the table. Consider making the
   per-event `insert()` documentation warn against bulk use, or coalescing bursts.
2. **Trim the per-event read fan-out — DONE (`GuardOwners`).** The store now
   tracks the owners with any stored tombstone/vanish (two grouping queries at
   load, maintained on every guard written, self-disabling at the engine's
   group cap) and skips both admission probes for everyone else; the bulk path
   queries guards only for flagged owners. Measured: **reads/event 3.26 →
   1.73** on the benchmark corpus (whose 4%-deletion mix flags many of its
   400 authors — realistic deleter densities sit near 1.1), round-trips/event
   4.26 → 2.80, parity 127/127. Single-stream insert latency is UNCHANGED
   (counterbalanced A/B, all runs within 2%) — the probes ran concurrently
   with the dup get, so this win is engine READ CAPACITY, not per-op latency:
   it pays under concurrent load, exactly where the mixed bench showed reads
   and writes fighting. The cache is now **opt-in**, scoped by
   `WriterTopology`: the default `SHARED_STRICT` caches nothing and probes
   every insert, because skipping a probe is a pure read optimization whose
   only failure is serving a deleted event. These numbers were measured with
   the load-once cache — reproduce them with `open(writers = SINGLE_WRITER)`.
   Measured ingest cost of the default is in §2bb: **~−4.5% on per-event
   `insert()` (143 → 137 ev/s), and nothing measurable on `batchInsert`.**
   `SHARED` gives the same per-insert skip as `SINGLE_WRITER` plus a periodic
   corpus rebuild; a harness run longer than one interval pays that scan's read
   load concurrently with whatever it is measuring.
3. **Real-Vespa single-node ingest is COMPUTE-bound, not throttle-bound**
   (see the ingest stage profile above): the feed-window knobs are exhausted;
   chunk ~1000 × 2 streams is this box's ceiling and the remaining levers are
   topology (docs/scaling.md).
4. **At corpus scale the binding constraint stops being CPU and becomes
   attribute MEMORY** — 456 B/doc resident, and two fields (`id`, `tag_index`)
   are 58% of it. The levers, their measured-savings model and what each costs
   the query paths are in [docs/attribute-memory.md](../docs/attribute-memory.md);
   measure first with `attribute_memory.py`.

## BUG found while benchmarking — now fixed (correctness, real Vespa)

`EventDoc.fromSummary` read `fields.getValue("sig")`, which **throws** when `sig`
is absent. Real Vespa **omits empty-string fields from query summaries**, so any
stored event with `sig == ""` — i.e. **every unsigned rumor**, which this store is
explicitly designed to hold (NIP-59 inner events, drafts) — came back from
`search()` as a dropped hit, and the query returned *nothing*. `count()`
(grouping) is unaffected, which masked it. `MockVespaEngine` never caught this
because it echoes empty fields back verbatim; only a real Vespa omits them.

**Fixed** in this branch — `sig` is now tolerant like `content`/`owner` already
were (`fields["sig"]?.jsonPrimitive?.content ?: ""`), with a regression test in
`EventDocTest` that reconstructs a rumor whose empty `sig` the summary dropped.

The corpus here signs its events (128-hex fake signature) so the benchmark
measures the common signed path; the fix is what makes *rumor* queries work
against real Vespa.

# vespa-eventstore

A [Vespa](https://vespa.ai)-backed [Quartz](https://github.com/vitorpamplona/quartz) Event Store that filters and ranks everything — REQs, COUNTs, and NIP-50 search — through each connecting user's **NIP-85 web of trust**.

## Features

- **NIP-01 Storage & Retrieval**
    - Stores Nostr events and retrieves them using Nostr filters.

- **Replaceable Events**
    - Enforces a unique constraint by kind and pubkey.
    - Old versions are removed when newer versions arrive.
    - Old versions are blocked if newer versions already exist.
    - Same `created_at`: NIP-01 lexical-id tiebreaker (lowest id wins).

- **Addressable Events**
    - Enforces a unique constraint by kind, pubkey, and d-tag.
    - Old versions are removed when newer versions arrive.
    - Old versions are blocked if newer versions already exist.
    - Same `created_at`: NIP-01 lexical-id tiebreaker (lowest id wins).

- **Ephemeral Events**
    - Ephemeral events are never stored.

- **NIP-40 Expirations**
    - Deletes expired events.
    - Blocks expired events from being re-inserted.

- **NIP-09 Deletion Events**
    - Deletes by event id.
    - Deletes by address up to and including the deletion's `created_at` (newer versions are kept).
    - Blocks deleted events from being re-inserted.
    - Only the original author's deletions take effect; cross-author kind-5s are stored but inert.
    - GiftWraps are deleted by p-tag.

- **NIP-62 Right to Vanish**
    - Deletes all of a user's events up to the request's `created_at`.
    - Blocks vanished events from being re-inserted.
    - GiftWraps are deleted by p-tag.

- **NIP-45 Counts**
    - Counts records matching Nostr filters.

- **NIP-50 Full Text Search**
    - Banded BM25 relevance (match-quality tiers, IDF weighting, trigram typo-recall) ranks results.
    - Observer-centric ranking weights results by NIP-85 user scores.
    - The observer gate: a resolved observer turns plain recall into a trusted-only feed (`include:spam` opts out).
    - Indexes are updated on replaceables, deletions, vanishes, and expirations.

- **NIP-77 Negentropy**
    - Exposes negentropy id snapshots so a relay built on the store can reconcile with peers.

- **NIP-91 AND operator for tags**
    - Matches events carrying two or more required tags at the same time.

### Search grammar

Extensions travel inside the `search` string. `sort:` picks the ordering,
`filter:` moves the trust floor, `include:spam` removes it — the three are
orthogonal and stack freely. Unknown extensions are ignored, and `scheme://…`
tokens stay part of the search text:

| Token | Effect |
|---|---|
| `observer:<64-hex>` | Rank through this pubkey's web of trust. With no observer resolved (see below) trust ranking is impossible: searches fall back to pure-text relevance and every trust token below quietly no-ops. |
| `sort:rank` / `sort:rank:asc` | Trust-order within match tiers (descending / ascending). |
| `sort:followers` | Verified-follower-count order within match tiers. |
| `sort:text` | Force pure-text relevance, ignoring the observer. |
| `sort:recent` | Chronological search: the same match set, ordered `created_at desc` like a plain NIP-01 filter, still gated by the observer's floor. Match quality is not consulted — a weak match from a minute ago sits above a perfect one from yesterday. |
| `sort:links` / `sort:links:<strength>` | PROTOTYPE. The default relevance order, then the top 100 hits rescored by the events that LINK to each (`e` to its id, `a` to its address) from authors the observer's web of trust clears at the read's floor: scored per PERSON — each kind +1 (a NIP-56 report −1), each repeat of a kind worth half the one before, at most 5 per person, times that person's trust (rank / 100), the hit's own author left out, a zap counted for the zapper its `P` tag names — and the engine's score × (1 + |links|)^(±strength), clamped to ×⅓…×3 so engagement reorders near-ties but never overpowers a better text match; strength 0.5 by default (×2 at 3 fully trusted people, the ceiling at 8). One extra grouping query per page; a read asking for fewer than 100 is recalled at 100, rescored, and cut back, so a hit just below the limit can be lifted in. No resolved observer: the token no-ops. See `store/.../search/LinkRerank.kt` and benchmark/README.md, "Trusted links per search hit". |
| `filter:rank:gte:N` / `filter:rank:gt:N` | Raise the trust floor from the default 2 to N (0–100 scale) — a pure filter, the ordering is untouched. |
| `include:spam` | Turn off the default trust floor. An explicit `filter:rank:` floor always survives it. |
| `-word` | Google-style exclusion: drop hits containing the word. Exact-match only — the typo/prefix tolerance the positive terms enjoy never widens an exclusion (though the prose fields stem, so `-runs` also drops `running` there) — and hyphenated exclusions (`-e-cash`) exclude the adjacent phrase. A query of *only* exclusions is plain newest-first recall minus the words (the observer gate still applies), and events search can't see (non-searchable kinds) are never excluded. |
| `:shortcode:` | A NIP-30 custom emoji, searched as the picture it is: a word that is entirely a shortcode matches the accounts and events whose own `emoji` tags DECLARE that badge, never the word inside it (and `verified` never matches the badge). Undeclared runs are ordinary text, so a clock (`8:30:45`) is untouched; quoting (`":verified:"`) asks for the literal text instead. `-:verified:` excludes badge wearers. |
| `"exact phrase"` | Google-style quotes: the words must appear adjacently, in order. Exact-match only — quoting a single word (`"vitor"`) is the opt-out from typo/prefix matching (not from prose-field stemming). Unlike exclusions, phrases are search text: a phrase-only query is a relevance-ranked search with the normal trust/spam treatment. `-"exact phrase"` excludes the phrase. An unclosed quote runs to the end; quotes protect extension-shaped tokens (`"sort:rank"` is a phrase, not a sort). A phrase Vespa refuses to run is run as close as it allows: more than five of one word in a row is cut to five, and one word more than ten times splits the phrase into pieces that must all match (adjacency kept within each). |
| emoji | Searchable like words: `⚡` alone finds the notes carrying it, `zap ⚡` requires both, `-🔥` excludes. Each emoji is its own word (`zap⚡` is `zap` and `⚡`); a skin tone is ignored (`👍🏽` finds every 👍), and so is the colour selector where it stands alone (`❤️` finds a plain ❤) — glued to a letter or digit it is part of the word, as written (`1️⃣`, `⚡️zap`). Other symbols — currency (`₿`, `$`), math (`∞`), punctuation — are in no index: dropped from a search, and a search of only those matches nothing. |
| `language:pt` / `language:es` | Also match the other forms of each word in a Portuguese or Spanish body (singular and plural, gender), ranked below the forms typed. Notes are stemmed only when they read as that language. Any other value is ignored. |
| `word*` | Accepted and ignored: a word of three letters or more already matches as a prefix (`bitco` finds `bitcoin`), so a trailing star adds nothing. A star inside a word separates it, as the indexer did (`f*ck` searches `f` and `ck`); the same goes for a stray quote character. |

**Where the observer comes from.** The `observer:` token is only one of two
sources. The embedding relay can also supply an observer out-of-band — Quartz's
`StoreQueryContext` coroutine context element — which is how "this connection is
NIP-42-authenticated as X" (or an operator-wide default lens) reaches the store
without touching the client's query. An explicit `observer:` token wins over the
context observer: scores are public, so any client may rank through any lens.
Every behavior below keys off the *resolved* observer, whichever source it came
from — on an authenticated connection, `pizza` behaves like
`pizza observer:<your-hex>`, and `sort:text` is how that connection opts back
out of personalization.

**The observer gate.** Supplying an observer — either way — opts the *whole
request* into that lens, plain NIP-01 filters included: non-search queries keep
their newest-first order but drop authors the observer trusts below the floor
(2 by default, `filter:rank:` to move it, `include:spam` to lift it). Recall
without a resolved observer is never gated — an anonymous REQ sees everything —
and internal sync paths (sweeps, the store's own diffs) never resolve one. Two
paths answer to the same lens as the page itself: a NIP-77 snapshot holds exactly
the set its filter's REQ serves on the same connection — the `observer:` token,
else the connection's NIP-42 identity, `include:spam` waiving the floor of either
(quartz's relay takes the NEG-OPEN snapshot under the caller's `StoreQueryContext`
and caches it per caller; a mirror that signs in and wants the whole corpus puts
`include:spam` on its NEG-OPENs and REQs alike; a snapshot is never served partial,
so on a degraded cluster any NEG-OPEN fails where its REQ is served from what the
cluster can still search, and one that reads a lens also fails while its lens lookup
cannot read every 10040 — a termless `include:spam` reads none and never looks one up) — and `liveGate()` holds a
subscription's live events to the same floor its stored page was served through. The
live gate looks the observer's lens up per event, not once at the REQ, so a
subscription that outlives a 10040 (a list published after it opened, or moved to
another provider) follows the list its next stored page would read.

**Keeping NEG-OPEN snapshots across writes.** Quartz's `LiveEventStore` caches a
NEG-OPEN's snapshot and drops it only on a write that could change the filter's set;
`FilterLocality` is this store's half of that decision, and a relay passes both
predicates straight through, as the last two arguments of quartz 2.28.0's five-argument
constructor (`LiveEventStore(store, ingest, LiveEventStore.DEFAULT_MAX_HELD_BEFORE_EOSE,
FilterLocality::writeIsFilterLocal, FilterLocality::searchIsFilterLocal)`). `writeIsFilterLocal` is false for what can move the
gate — a card (30382), a provider list (10040), a vanish, and a deletion unless it names
only addresses of other kinds — and every such write drops every snapshot.
`searchIsFilterLocal` keeps a search filter's snapshot only where the search narrows by
the event itself or by that gate: termless `observer:`, `include:spam`, `filter:rank:`,
`sort:recent`, `-word` exclusions, `language:` and every ignored extension (`domain:`,
`nsfw:`, `sentiment:`, an unknown `sort:`) at any limit, and a termless trust `sort:`
without one. Any text is rejected (the drop-limit and the ranking read bm25 corpus
statistics, which every write moves), as are a trust `sort:` with a limit (its cut falls
inside rank ties) and `sort:links` (reactions and reports cut its page).

How they combine (`<hex>` = a 64-hex observer pubkey; the examples assume no
context observer, so the token is the only source):

| Example `search` string | What you get |
|---|---|
| *(no `search` field)* | Plain NIP-01: newest first, no ranking, no gate. |
| `observer:<hex>` *(no terms)* | The observer gate: newest first, but only authors the observer trusts ≥ 2. (An authenticated connection gets this on every plain filter without any search string.) |
| `include:spam` *(no terms)* | Opts a plain filter back out of the gate — full ungated recall even with an observer resolved. |
| `pizza` | Pure text relevance — no observer resolved, so no trust and no spam floor. |
| `pizza observer:<hex>` | **The default:** text score × the observer's web-of-trust curve; authors below trust 2 dropped as spam. |
| `pizza observer:<hex> include:spam` | Same order, floor off — low-trust authors rank low instead of disappearing. |
| `pizza observer:<hex> filter:rank:gte:20` | Same default order, floor raised to 20. |
| `pizza observer:<hex> sort:rank` | Token matches first, ordered by author trust inside each match tier. |
| `pizza observer:<hex> sort:followers` | Token matches first, most-followed authors first inside each tier. |
| `pizza -pineapple` | Text relevance for `pizza`, minus every hit that contains `pineapple`. |
| `-pineapple observer:<hex>` | No terms left: the observer-gated feed, minus every searchable hit containing `pineapple`. |
| `"new york" pizza` | Hits must contain the adjacent phrase `new york`; `pizza` still matches loosely and drives relevance alongside it. |
| `"pizza" observer:<hex>` | Exactly the token `pizza` (typo/prefix matching off), ranked through the observer's web of trust like any search. |
| `pizza -"pineapple ham"` | `pizza` hits, minus those containing the adjacent phrase `pineapple ham` — `pineapple` or `ham` alone is fine. |
| `pizza sort:text` | Pure text relevance even when an observer resolved (token or connection) — the un-personalized view. |
| `pizza observer:<hex> sort:recent` | Every `pizza` hit from an author trusted ≥ 2, newest first — search results ordered exactly like a feed. |
| `pizza sort:recent` | No observer: the same chronological page, ungated. |
| `pizza observer:<hex> sort:links` | The default page, reordered among its top 100 by the replies, reactions, reposts, zaps and labels each hit drew from authors trusted ≥ 2, minus the reports. |
| `sort:rank observer:<hex>` | No terms: the trust firehose — everything, ordered by author trust. |
| `filter:rank:gte:50 observer:<hex>` | No terms: newest-first feed of authors the observer trusts at ≥ 50. |

### Where trust comes from (NIP-85)

The scores behind every trust behavior above are NIP-85 events the store
ingests like any other:

1. The observer's **kind 10040** names a trust provider — a service pubkey.
   The entry is per dimension: `30382:rank` picks the service whose scores
   gate and order (`sort:rank`, the floors, the observer gate), and
   `30382:followers` may name a *different* service for `sort:followers`.
2. That service signs **kind 30382** cards: the d-tag is the subject pubkey,
   the rank tag its 0–100 score. Only cards signed by a service that some
   stored 10040 names are projected; a popular provider's cards are stored
   once, under its own key, however many users name it.
3. The store folds the cards into per-subject **reputation tensors**
   (subject → {service: score}) as they are written, one cell per card —
   queries never scan 30382s. At query time the observer's 10040 is resolved
   to the service it names per dimension (the lens), and the author's cell
   under that service is the `user_score()` the profiles gate and sort on, so
   the per-query cost is one tensor-cell lookup per candidate, independent of
   how large the observer's network is (300k ranked keys costs the same as
   300). Re-signing a 10040, or pointing it at a provider some list already
   names, writes nothing; see `docs/service-keyed-trust.md`.

Three consequences worth knowing:

- **Listed is not enough — the score must clear the floor.** A subject the
  service ranked at 0 or 1 is in the d-tag list but below the default floor
  of 2, so the gate drops it.
- **Switching providers is a query-time resolution, but only as fresh as the
  stored cards.** Replacing a 10040 moves the lens at once: the old service's
  scores stop counting and the new one's take over with no cell rewritten. A
  service no list named before has its stored cards walked into cells once
  (minutes for a 300k-card key, in the background). But the store never
  fetches the new service's 30382s itself — until they are ingested, the
  observer's lens finds no cells and, with the observer still resolved, gated
  feeds return **nothing** (the gate fails closed here, unlike the no-observer
  case). When a 10040 changes, sync the named service's 30382 corpus promptly.
- **Cards from a service nobody named are dead storage.** A mirror that syncs
  30382s by kind pulls every scoring service on the network, not just the ones
  its users trust, and those cards can never become a cell for any observer.
  `store.sweepOrphanScores()` deletes the cards of every signer no 10040
  delegates kind 30382 to under any metric (a `30382:hops` provider is kept) (`dryRun = true` first, to see how
  much it would free). It is an operator action, never automatic, and it
  refuses to run at all while no 10040 is readable — that state is
  indistinguishable from a corpus mirrored before its provider lists, where
  sweeping would delete every score you hold.

## What's searchable

A search matches on the content and some tags of each event, and different fields
carry different weight: a **primary** field (a title or name) outweighs a
**secondary** field (a summary, description, or hashtags), which outweighs the
**body** (the event's `content`). Profiles (kind 0) are split into their own
name and identity fields. When you supply an observer, the matches are weighted
and spam-gated by that observer's web of trust.

Matching is **language-neutral**: text is folded and tokenized but never stemmed,
so a note is findable by its own words whatever language it is written in. (Vespa
stems a field by its document's language while a query carries none, so stemming
there would silently make every non-English note unreachable — see the
`stemming: none` note in `schemas/event.sd`.) Scripts the engine does not
segment, CJK above all, used to be unreachable inside a body entirely. They are
now reachable **from three characters up**, through the body's trigram index —
trigrams need no word segmentation, so they route around the gap rather than
closing it (the exact path still cannot reach inside an unsegmented run). One
trigram is enough for Han, kana and Hangul, where three characters is usually a
word; Latin text needs two. A great deal of ordinary Chinese and Japanese
vocabulary is *two* characters — 東京, 会社 — which yields no trigram at all and
stays unreachable in a body. CJK *names* are unaffected and always worked, since
they ride the prefix attributes rather than the tokenizer.

**`language:pt` and `language:es`** add one lower tier: the other forms of a word
(`eleição` finds *eleições*, `luz` finds *luces*). The store stems Portuguese and
Spanish bodies itself, with Lucene's light stemmers, into columns of their own
(`search_text_pt`, `search_text_es`), so Vespa's own stemming stays off and nothing
above changes. A note gets stems only when its function words name one of the two
languages, which a short headline may not do. A hit through a stem alone ranks
below one holding the word as typed. Other languages are ignored by the token, and
a store fed before these columns existed fills them with `reindexFullTextSearch()`, which
re-puts the notes that read as Portuguese or Spanish (on every walk, since nothing can read
the columns back to see them current).

**Partial words** reach every field, but by two different routes. Names, titles,
subjects, hashtags and identity handles carry prefix and typo matching (`vitorp`
finds *Vitor Pamplona*, one typo is forgiven), served by attribute columns. A
**body** — a note's content, an article's prose — is reached by substring instead
(`testin` finds *Testing*), served by a trigram index and matched as a phrase, so
it covers the whole post at any length with no cap on how deep the word sits. The
trade is that a body match is a substring rather than an anchored prefix, so
`testin` also finds *Protesting*, and typos in a body are not forgiven. A body is
deliberately given no attribute column: it is filled on nearly every document, so
one would cost more RAM than the entire rest of the schema and would still only
reach a post's first few dozen words — see `docs/attribute-memory.md`.

The kinds it indexes and the fields it reads from each (highest weight first).
Kinds with no title to split out are indexed by their one text field as the body —
usually `content`, sometimes a reason or a query Quartz reads out of it; on every
kind, hashtags also fold into the secondary tier and `location` tags into the
place column. URLs listed below fill the website column a profile's website does:

| Kind(s) | What it is | Indexed fields |
| --- | --- | --- |
| **0** | profile | name, display name, about, NIP-05, lightning address, website |
| **1** | note | subject, hashtags, content |
| **9** | relay chat message (NIP-C7) | content |
| **11** | thread | title, content |
| **14** | private chat message (NIP-17) | subject, content |
| **15** | private file message (NIP-17) | summary (the content is the encrypted file's URL) |
| **24** | public message | content |
| **40 / 41** | public chat channel | name, about |
| **42** | public-chat channel message (NIP-28) | content |
| **43 / 44** | public-chat hide message / mute user (NIP-28) | the reason |
| **3302** | chat message edit (Concord CORD-02) | content |
| **40002** | Buzz stream chat message | content |
| **40003** | Buzz stream message edit | content (the replacement text) |
| **40006 / 40007** | Buzz scheduled message / reminder | content |
| **40008** | Buzz diff message | description (the diff itself is not indexed) |
| **40099** | Buzz system message (relay-signed channel change) | topic, purpose, public reason — one body, read from the JSON content |
| **40901** | Buzz channel summary | name, about + topic + purpose |
| **45001 / 45003** | Buzz forum post / comment | content |
| **1010** | note modification / edit | summary, content |
| **1068** | poll (NIP-88) | option labels, content |
| **1111** | comment (NIP-22) | content |
| **1163** | profile-gallery entry | summary |
| **20** | picture | title, image alt texts, content |
| **21 / 22 / 34235 / 34236** | video (normal / short / horizontal / vertical) | title, chapter (`segment`) titles, content |
| **39307** | video text track — captions, subtitles, chapters (NIP-71) | the words of each cue (WebVTT or SRT; no header, timings, cue settings or markup) |
| **1063** | file | summary, content |
| **1065** | file-storage header | summary, content (the caption) |
| **31337** | audio track | subject |
| **1808** | audio header | content |
| **36787** | music track | title, artist + album, content |
| **34139** | music playlist | title, description, content |
| **54** | podcast episode | title, description, content |
| **10154** | podcast show | title, description, website URLs |
| **30054** | Podcasting-2.0 episode (only an episode's shape: drss.io's listening-progress records share the kind and are not searchable) | title, description + host/guest names + soundbite titles, content |
| **30055** | Podcasting-2.0 trailer | title, content |
| **31341** | drss.io show | name |
| **30100** | drss.io feed list | title, feed titles |
| **30101 / 30102 / 30104** | drss.io list folder / event list / provenance folder | title |
| **31985** | drss.io provenance record | the note, source URL |
| **2003** | torrent | title, file names, content, tracker URLs |
| **2004** | torrent comment | content |
| **9802** | highlight | comment + context (or, with no `context` tag, the quote's prefix and suffix), content |
| **30311** | live event | title, summary, content, streaming URL |
| **1313** | live clip | title, content |
| **1311** | live-stream chat message | content |
| **1312** | live-stream raid | content |
| **30617** | git repository | name, description, content, homepage + clone URLs |
| **1621 / 1618** | git issue / pull request | subject, content |
| **1617** | git patch | content |
| **1622** | git reply | content |
| **1624** | git cover note | content |
| **1630 / 1631 / 1632 / 1633** | git status (open / applied / closed / draft) | content |
| **1337** | code snippet | name, description + language + extension + runtime, content, repo URL |
| **30817** | NIP-on-Nostr document | title, content |
| **32267** | software application | name, summary, content, app + repository URLs |
| **30023** | long-form article | title, summary + hashtags, content |
| **30024** | long-form draft | title, summary + hashtags, content |
| **30818** | wiki article | title, summary, content |
| **818** | wiki merge request | content |
| **31 / 33** | external / prompt citation | title, summary + author + publisher (33: + model), content |
| **32** | hardcopy citation | title + chapter title, summary + author + editor + journal + publisher, content |
| **30040 / 30041** † | publication index / content | title + author + summary — or title, content |
| **30045** † | bookshelf directory | title, summary, content |
| **30142** | learning resource | title + alternate name, summary + alternate description + author + subject / type / level labels, content |
| **32176** † | Blossom piece index | title, summary, content |
| **31987** | relay review | content |
| **34259** | entity rating | content |
| **30402** | classified listing | title, summary, content |
| **30405** ‡ | product collection (Open Markets) | title, summary + hashtags, content |
| **30406** ‡ | shipping option (Open Markets) | title, carrier, content |
| **31555** | product review (Open Markets) | content |
| **31924** | calendar | title, content |
| **31922 / 31923** | calendar date / time slot | title, summary, content |
| **31925** | calendar RSVP | content |
| **30312** | meeting space | room, summary, content, streaming endpoint |
| **30313** | meeting room | title, summary |
| **34550** | community | name, description + rules, content |
| **39000** | group (NIP-29) | name, about |
| **9002 / 9007** | group-metadata edit / group creation (NIP-29) | name, about |
| **39003** | group roles (NIP-29) | role names + descriptions |
| **9021 / 9022** | group join / leave request (NIP-29) | content (the reason) |
| **33534** | relay member role (NIP-43) | label, description |
| **31990** | app handler | name, display name, about, NIP-05, lightning address, website (the kind-0 profile fields) |
| **11316** | ContextVM server announcement | server name, about |
| **10100** | Buzz agent profile | name, display name |
| **30175** | Buzz agent persona | display name, description, system prompt |
| **30177** | Buzz managed agent | name, system prompt |
| **30176** | Buzz agent team | name, description, instructions |
| **30178** | Buzz team catalog entry | team name + member display names, description, instructions + member system prompts |
| **30620** | Buzz workflow definition | name, content |
| **46030 / 46031** | Buzz workflow approval grant / deny | content (the approver's note) |
| **43001 – 43006** | Buzz agent job request / accepted / progress / result / cancel / error | content |
| **30621** | Buzz project (a group of git repositories) | name (or its slug), description |
| **45010** | Buzz artifact revision (a task, a project card, …) | title, content (unless it is JSON) |
| **40100** | Buzz channel canvas | content |
| **30184** | OpenAgents extension listing | title + slug, description |
| **3184** | OpenAgents extension release | package slug, version |
| **30180** | OpenAgents capability | `package/component` path + operation ids, summary, interface id |
| **48106** | Buzz huddle guidelines | content |
| **42000** | Buzz product feedback | content |
| **9035 / 9036 / 8002 / 8003** | Buzz identity archive / unarchive request, and the relay's archived / unarchived notice | content (the reason) |
| **15128 / 35128** | website | title, description, source URL |
| **5128** | website snapshot | title, description, source URL |
| **15129 / 35129 / 5129** | napplet root / named / snapshot | title, description, source URL |
| **11333 / 33331** | Cyberspace avatar / object (an SNO 3-D shape) | name (the content is geometry, not indexed) |
| **38192** | PlayStation-1 memory-card save | title, summary + region + filename |
| **64** | chess game (NIP-64, PGN) | the PGN's event, site, player, team, annotator, opening and variation names, the PGN's `{comments}` — never the moves |
| **30066 / 30068** | live chess move / draw offer (NIP-64) | content (the move comment or message) |
| **30009** | badge | name, description, content |
| **30008** | badge set (NIP-58) | title, description |
| **30030** | emoji pack | title (or name), description + emoji shortcodes (the content is the NIP-44 ciphertext of the private emojis, never indexed) |
| **30031** | sticker pack | title, description + sticker shortcodes |
| **30017 / 30018 / 30019 / 30020** | marketplace stall / product / config / auction (NIP-15) | name, description |
| **1022** | auction bid confirmation (NIP-15) | the seller's message |
| **38383** | P2P order (NIP-69) | maker name, currency + payment methods |
| **38385** ‡ | Mostro instance info (NIP-69) | instance name, accepted fiat currencies |
| **9041** | zap goal | summary, content |
| **33863** | fundraiser | title, content |
| **9734 / 9735** | zap request / receipt (NIP-57) | content (9735: the embedded zap request's comment) |
| **9321** | nutzap (NIP-61) | content |
| **8333** | onchain zap (NIP-BC) | content |
| **6969** | zap poll | option labels, content |
| **9736 / 9737** | BOLT12 zap / intent (NIP-B1) | content |
| **30315** | user status (NIP-38) | content |
| **1985** | label (NIP-32) | label values, content |
| **5** | deletion request (NIP-09) | content (the reason) |
| **62** | request to vanish (NIP-62) | content |
| **30000 / 39089** | people list / follow pack | title (30000: or name), description |
| **31992** | slash command (NIP-CD) | title, command, description |
| **1577** | gas station name (OpenFumes) | name |
| **1575** | gas price pledge (OpenFumes) | content (its note) |
| **30029** | mute set (NIP-51) | title, description (its `t` tags are hashtags to mute, not topics, so they take no hashtag role; its `word` tags are never indexed) |
| **10003 / 30001** | bookmark list (current / legacy) | title (10003: or the legacy `name`) |
| **30003** | bookmark set | title or name, description |
| **30015** | interest set | title, description + hashtags |
| **30004 / 30005 / 30006 / 30267** | article / video / picture / app curation sets | title (30267: or name), description |
| **30063** | release artifact set (NIP-51) / software release (NIP-82) | title, description, release notes (NIP-82 only: a NIP-51 set may keep encrypted items in its content) |
| **30002 / 39092** | relay set / media starter pack | title, description |
| **39701** | web bookmark | title, description, the bookmarked URL |
| **31890** | custom feed definition | title |
| **9998 / 39998** | decentralized list header (immutable / editable) | names + titles (singular, plural), description + comments, hashtags; every value of every tag the list NIP does not define as text, prose first (`author`, `subject`, …), then the keywords (usernames, codes, numbers: `github-username`, `isbn`, `lang`), and NIP-32 `l` labels; URLs as website. Out: single-letter tags but `t` and `l`, NIP-wide metadata (`alt`, `client`, `imeta`, media URLs, …), Nostr references (64-hex ids, addresses, bech32, relay URLs) and values starting with `{` |
| **9999 / 39999** | decentralized list item (immutable / editable) | name + title, description + comments, hashtags; every value of every tag the list NIP does not define as text, prose first (`author`, `subject`, …), then the keywords (usernames, codes, numbers: `github-username`, `isbn`, `lang`), and NIP-32 `l` labels; URLs as website. Out: single-letter tags but `t` and `l`, NIP-wide metadata (`alt`, `client`, `imeta`, media URLs, …), Nostr references (64-hex ids, addresses, bech32, relay URLs) and values starting with `{` |
| **30382** | contact card / relationship | petname, summary + topics as hashtags (the encrypted half is never indexed) |
| **30392 / 30393 / 30394 / 30395** | trusted list of pubkeys / events / addressables / external ids | title |
| **30296 / 30297** | interactive story prologue / scene | title, summary + option labels, content |
| **1301 / 33401** | workout record / exercise template (a 33401 with `format_units` or `equipment`) | title, content |
| **33401** | Catallax task proposal (shares the kind with the exercise template; `EventFactory` splits them by tags, and one that is neither is not indexed) | title, description + requirements |
| **33400** | Catallax arbiter | name, about + policy |
| **33402** | workout template | title, content |
| **30301 / 30302** ‡ | Kanban board / card | title, description |
| **30301** ‡ | reproducible-build verification (WalletScrutiny) | description, the report |
| **36767** | profile theme | title, description |
| **5050 / 5100 / 5250** | NIP-90 DVM job requests (text / image / speech generation) | the prompt or text inputs (5100: + negative prompt) |
| **5302 / 5303** | NIP-90 content / people search request | the search query |
| **5901** | NIP-90 OP_RETURN request | the text to inscribe on-chain |
| **11871 / 31873** | attestor proficiency / recommendation | description |
| **31871 / 31872** | attestation / attestation request | content |
| **38000** ‡ | mint recommendation (NIP-87) | content |
| **38000** † ‡ | ballot | election, answers |
| **38000** ‡ | prediction market | question (title), description + outcome labels + resolution + cancel reason, the social post |
| **2473** | bird detection (Birdstar) | species + common name, alt |
| **12473** | Birdex species collection | summary + species names |
| **1315** | road event report (Roadstr) | content |
| **37516** † | geocache listing (NIP-CC) | cache name, content |
| **37517** † | geocache curation list (NIP-CC) | title, description, content |
| **7516** | geocache found log (NIP-CC) | content |

† **No tier split.** Upstream's `SearchFieldExtractor` has no branch for these kinds, so the
catch-all puts the kind's whole `indexableContent()` — title, summary and body alike — in the
**body**. A title on one of them is therefore reached by substring like prose, without the
prefix and typo matching a primary field carries, and it does not outweigh the rest of the
event. The tag-derived roles are unaffected: the catch-all runs through the same funnel, so
hashtags still fold into the secondary tier and `location` tags into the place column. Plenty of
other kinds above also take the catch-all — every row whose only field is `content`, a reason, a
query or a prompt — and they are not marked, because their one field is a body and lands where
it belongs.

What no extractor reads yet is a kind's own URLs and identifiers, and on a few kinds that is
what it would be searched by: a citation's `doi` and cited `u`rl, a learning resource's content
url, a relay review's `relay` url (31987), a Blossom piece index's `url` and `blossom` servers
(32176). The names around them are covered now — a citation's author, editor, journal, publisher
and model, and a learning resource's author and its schema.org `about` /
`learningResourceType` / `educationalLevel` labels, all index as keywords on the secondary tier.
`IndexableFields` already has a role for a URL (kind 30617 fills it with its clone URLs, 39701
with the bookmarked page), so each of these is one upstream extractor line away.

‡ **Kind 38000 is shared, and Quartz picks the class by tags.** A `k` naming a mint kind
(or, on old events with no `k`, a mint `u` or `a`) makes a mint recommendation; else an
`election` makes a ballot; else a `market`, two or more `outcome`s, or `type` + `end` makes a
prediction market; anything else is junk that Quartz parses as an unrecognized 38000 and does
not index. On a large relay that last group is most of the kind: `d`-only "sybil test votes".
They stay addressable, so supersession and NIP-09 by `d` still apply. They are just never found
by search. Of the three classes, only the prediction market is split into tiers: its question
(from the `data` JSON, the `title` tag or a JSON `content`, in that order) is the title, its
description, outcome labels, resolution and cancel reason sit beside it, and `content` is the
body only when it is a plain post rather than JSON and no description supersedes it.

The same rule splits a few more shared numbers, each by its own tags, with the rest parsed as an
unrecognized event that stays addressable and is never indexed: 30405 is a product collection
only with a `title` or a product `a`, and 30406 a shipping option only with a `title`,
`service` or `country` — Shopstr's tagless encrypted carts and its escrow records reuse both
numbers; 30301 is a reproducible-build verification with `i` + `status`, else a Kanban board
with a `title` or a named `col` (an encrypted planner app shares it), and 30302 a Kanban card
only with a `title` or an `a` naming a board (Fieldbook writes team memberships there); 38385 is
Mostro instance info only with a `z` of `info` or a `mostro_version` (Paygress publishes on it
too).

Anything Quartz parses to a `SearchableEvent` is indexed, current or future. The
authoritative mapping is
[`store/…/SearchExtractors.kt`](store/src/main/kotlin/com/nosfabrica/vespa/eventstore/mapping/SearchExtractors.kt).

A NIP-30 `:shortcode:` the event itself declares is not text in any of these
roles: it leaves the field it decorated and indexes as one synthetic term on the
secondary tier, so a badge is searchable as a badge (`:verified:`) and never as
the word inside it. Extraction is derived data — a corpus fed before a change
here is repaired by `reindexFullTextSearch()`, with no resync.

## Quick start

Vespa is a prerequisite, like a database — stand one up, then point the store at it.

```kotlin
dependencies {
    implementation("com.nosfabrica.vespa.eventstore:store:1.0.1")

    // Optional: the wire-level test double (MockVespaEngine); InMemoryEventIndex ships in the engine artifact itself,
    // so your own tests run with no Vespa instance.
    testImplementation(testFixtures("com.nosfabrica.vespa.eventstore:engine:1.0.1"))
}
```

Published to Maven Central under the `com.nosfabrica.vespa.eventstore` group.

```kotlin
import com.nosfabrica.vespa.eventstore.VespaEventStore

// Connects, and on a fresh Vespa deploys the bundled schema (autoDeploy, default on).
VespaEventStore.open("http://localhost:8080").use { store ->

    // Store anything — signed events OR unsigned rumors. The store never verifies
    // signatures (many Nostr events are rumors); verify at your ingress if you need to.
    store.insert(event)
    store.batchInsert(events)          // bulk fast path

    // Plain NIP-01 filter — newest first.
    store.query<Event>(Filter(kinds = listOf(1), authors = listOf(pk)))

    // NIP-50 search — pure-text relevance, no trust needed.
    store.query<Event>(Filter(kinds = listOf(0), search = "vitor"))

    // Trust-ranked — just name the observer lens in the search string.
    store.query<Event>(Filter(kinds = listOf(0), search = "vitor observer:<64-hex>"))

    // Or supply the lens out-of-band (how a relay passes the NIP-42 login):
    // searches rank through it, plain filters become trusted-only feeds (the
    // observer gate — newest first, below-floor authors dropped; include:spam
    // opts a query out), and an explicit observer: token overrides it.
    withContext(StoreQueryContext(setOf(authedPubkey))) {
        store.query<Event>(Filter(kinds = listOf(0), search = "vitor"))
    }
}
```

For a commit snapshot, JitPack works:
`com.github.NosFabrica.vespa-eventstore:store:<commit>`.

## Three things to know

- **Supplying an observer gates recall.** A query with a resolved observer —
  `observer:` token or `StoreQueryContext` — only returns authors that lens
  trusts at the floor or above, plain filters included (newest-first order is
  kept). Don't pass a lens on reads that must see everything; `include:spam`
  opts a single query out. On a serving cluster whose schema predates the
  gate's rank profiles, the gate fails open (plain ungated recall) until the
  schema is redeployed — `deployIfAbsent` never redeploys on its own.
- **The store never verifies signatures.** It stores whatever you hand it — signed
  events *and* unsigned rumors (NIP-59 inner events, drafts). Verifying signed
  network input is the caller's job, at ingress.
- **The schema ships with the code.** The Vespa application package is bundled into
  the `:engine` jar and `open(autoDeploy = true)` deploys it to a fresh Vespa on first
  run — so the schema and the query builder can never drift. An operator who owns
  deployment out of band can pass `autoDeploy = false` — that is also the path to a
  multi-node cluster: [`docs/scaling.md`](docs/scaling.md) is the operator guide
  (own the topology, keep the schemas verbatim, name every container endpoint in
  `open(endpoints = …)`, or `feedEndpoints` / `queryEndpoints` for separate feed and
  query container clusters).

## Where the resources go

`metrics()` is the structured, cumulative record behind an operator dashboard —
counters and gauges, never ratios, so a window is the difference between two
snapshots and sampling it consumes nothing.

```kotlin
val m = store.metrics()

// Which activity spent the engine time, and how many port calls it took per
// document it actually needed. A high calls/doc is the store talking to Vespa
// more than the work justifies.
m.ports.sortedByDescending { it.nanos }.forEach {
    println("${it.activity} ${it.call}  ${it.calls} calls  ${it.nanos / 1e9}s  ${it.callsPerDoc} calls/doc")
}

// Why writes were rejected, per the closed set of reasons (duplicate/replaced/blocked/…),
// over the denominator that makes them a rate.
println("${m.admitted} admitted of ${m.offered} offered")

// What the engine itself did: matched vs served, per rank profile, plus coverage.
m.engine.forEach { println("${it.profile}: ${it.docsMatched} matched → ${it.hitsServed} served") }

// Who and what is driving the load (bounded-memory sketches), and the slowest reads.
m.topObservers; m.topTerms; m.slowReads
```

Pair it with `IngestStats.snapshot()` for the write path's per-stage split, and
`IngestStats.blockedSplit()` for what a stalled writer was queued *behind* —
lock wait attributed to the work that was holding, which is the difference
between "ingest waited 41 s" and a fix. `open(slowQueryThresholdMillis = …)`
sets the slow-read ring's cut-off.

The instrumentation is designed to be cheap enough to leave on: see
[`docs/telemetry.md`](docs/telemetry.md) for the model, the measured CPU and
memory cost of every counter, and what is deliberately *not* measured here
(Vespa's own resource use, which the metrics proxy already reports).

## Repository layout

Three Gradle modules, and inside each a package order that is asserted rather than assumed
(`ModuleBoundariesTest` — a new package fails the build until the layer table names it):

```
engine/   the index port and its Vespa binding
          text/ async/ app/   shared leaves (near-text, bounded fan-out, the bundled Vespa app + deployer)
          doc/ query/         document shapes, then the EventQuery -> YQL compiler
          .                    EventIndex / ReputationIndex / ScoredHit — the PORT
          metrics/            the meter, cost ledger, ingest stats, degraded reads
          memory/ client/     its two implementations (in-memory spec; the real Vespa client)
store/    relay policy on top
          runtime/ mapping/   leaves: writer topology + worker failures; Filter -> EventQuery, search extraction
          ingest/ trust/ search/   the write path, the NIP-85 projection, reference expansion
          .                    the FACADE: only what a consumer names — VespaEventStore.open(),
                               NostrSemanticsStore, RejectedException, EngineReads, TrustHealth,
                               LiveGate, ScoredSearch
benchmark/  not published — harness/ bench/ probe/ load/, plus the integration gates
```

Read a module bottom-up: nothing in a lower row imports a higher one. Two tests in `:store` keep
it that way — `ModuleBoundariesTest` (the layer order, and tests filed beside their subjects) and
`PortDecoratorsTest` (every `EventIndex` decorator forwards every port member, since several have
default bodies a decorator would otherwise silently answer with).

## Developer Setup

Make sure to have the following pre-requisites installed:
1. Java 25+ (JDK 25)
2. IntelliJ IDEA CE or Android Studio

Kotlin 2.4 / JDK 25. Quartz (`com.vitorpamplona.quartz:quartz`) and its crypto-kmp,
libschnorr256k1-kotlin and negentropy-kmp are released on Nostr + Blossom only, pinned to a
release in `gradle/libs.versions.toml`; a project depending on this store needs the
[Magpie](https://github.com/vitorpamplona/magpie) settings plugin serving `com.vitorpamplona.quartz`,
`com.vitorpamplona.crypto`, `com.vitorpamplona.schnorr256k1` and `com.vitorpamplona.negentropy`, as
`settings.gradle.kts` does here.

On first build the project installs the repo's git hooks (`.git-hooks` →
`.git/hooks`) so [Spotless](https://github.com/diffplug/spotless) runs on commit
and the tests run on push, mirroring Amethyst.

## Building

Build the library (compile + tests + `spotlessCheck`):
```bash
./gradlew build
```

Fix the formatting issues the linter flags:
```bash
./gradlew spotlessApply
```

## Testing

Run the full test suite:
```bash
./gradlew test
```

`InMemoryEventIndex` (in the engine artifact) and the `:engine` testFixtures (`MockVespaEngine`) let the tests
run with no Vespa instance up, so `./gradlew test` needs nothing external.

## Publishing

Publishing uses the [vanniktech Maven Publish](https://github.com/vanniktech/gradle-maven-publish-plugin)
plugin (the same one Quartz ships to Central with).

Install GnuPG and generate a signing key. Use `--full-generate-key`, not
`--gen-key`: only the former lets you choose RSA 4096 and an expiry.

```bash
gpg --full-generate-key
```

Then read back the *long* key id — `gpg --list-keys` prints a short form that
the commands below will not accept:

```bash
gpg --list-secret-keys --keyid-format=long
```

Distribute the public key. Central verifies each signature against the public
keyservers, so a release fails until this has propagated (a few minutes):

```bash
gpg --keyserver keyserver.ubuntu.com --send-keys <key-id>
```

Generate a **User Token** on Maven Central (Portal → View Account → Generate
User Token). This is not your portal login — the plugin wants the token's
generated username/password pair, and the login pair fails with a 401.

Export the private key. Both the full armored block and a stripped single-line
form are accepted: the plugin passes the value straight to Gradle's
`useInMemoryPgpKeys`, which parses either.

```bash
# Full armored block — for GitHub secrets, which hold multi-line values fine.
gpg --export-secret-keys --armor <key-id>

# Stripped to one line — for gradle.properties, which cannot hold a multi-line
# value. Drops the BEGIN/END armor lines and the trailing CRC.
gpg --export-secret-keys --armor <key-id> | grep -v '^-----' | grep -v '^=' | tr -d '\n'
```

To publish from local, add the following fields to your `~/.gradle/gradle.properties` file:

```properties
mavenCentralUsername=<token username>
mavenCentralPassword=<token password>
signingInMemoryKey=<private key, stripped to one line>
signingInMemoryKeyPassword=<gpg key passphrase>
```

Then run:

```bash
./gradlew publishAllPublicationsToMavenCentral --no-configuration-cache
```

To publish from GitHub Actions, add the same four values as repository secrets:

```properties
SONATYPE_USERNAME=<token username>
SONATYPE_PASSWORD=<token password>
SIGNING_PRIVATE_KEY=<private key, armored>
SIGNING_PASSWORD=<gpg key passphrase>
```

GitHub secrets are write-only — you cannot read one back out. Keep the private
key and its passphrase somewhere recoverable, or a future release will have to
be signed by a new key. (That is survivable: Central does not require the same
key across releases, and already-published artifacts stay verifiable as long as
the old public key remains on the keyservers.)

- **CI** (`.github/workflows/build.yml`) runs `./gradlew build` on every push and PR to `main`.
- **Release** (`.github/workflows/create-release.yml`) publishes to Maven Central on a
  `v*` tag via `./gradlew publishAllPublicationsToMavenCentral`.

Bump the version in `gradle/libs.versions.toml` (`app`), then just tag the release
version starting with `v` (`vX.Y.Z`) and push the tag.

## Contributing

Issues can be logged on [GitHub issues](https://github.com/NosFabrica/vespa-eventstore/issues). [Pull requests](https://github.com/NosFabrica/vespa-eventstore/pulls) are very welcome.

By contributing to this repository, you agree to license your work under the MIT license. Any work contributed where you are not the original author must contain its license header with the original author(s) and source.

# Contributors

<a align="center" href="https://github.com/NosFabrica/vespa-eventstore/graphs/contributors">
  <img src="https://contrib.rocks/image?repo=NosFabrica/vespa-eventstore" />
</a>

# MIT License

<pre>
Copyright (c) 2026 NosFabrica

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
</pre>

#!/usr/bin/env python3
"""The corpus and cases SentenceProbe reads (docs/semantic-search-plan.md §8). Read-only REQs, about a minute.

    python3 benchmark/embedding/sentence_corpus.py <dir>     # writes corpus.json, cards.json, cases.json

Needs: websockets. Feed corpus.json and cards.json to a LOCAL Vespa with :benchmark:exportLoad, never the live relay.

Real articles, notes and #asknostr notes under the canonical lens, their authors' kind 30382 cards and the lens's
kind 10040, so trust and recency rank as in production. A case is an article's own title, or the first 14 words
of its summary, cut out of the stored event; the right answer is that article. No judge is involved.
"""
import asyncio, collections, json, random, re, sys, time
from pathlib import Path

import websockets

URL = "wss://search.brainstorm.world/"
OBSERVER = "460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c"
PROVIDER = "7d7ffd720b907fe597a7f454afe02f2dc1eca440baa029e9117b1c3209839377"
DAY = 86400
PER_AUTHOR = 6
CASES = 900


async def ask(gate, f):
    async with gate, websockets.connect(URL, max_size=None) as ws:
        await ws.send(json.dumps(["REQ", "a", f]))
        events = []
        while True:
            m = json.loads(await asyncio.wait_for(ws.recv(), 90))
            if m[0] == "EVENT":
                events.append(m[2])
            elif m[0] in ("EOSE", "CLOSED"):
                return events


def tag(event, name):
    return next((t[1] for t in event["tags"] if t[0] == name and len(t) > 1), "").strip()


async def main(out: Path):
    out.mkdir(parents=True, exist_ok=True)
    gate, now, lens = asyncio.Semaphore(6), int(time.time()), f"observer:{OBSERVER} sort:recent"

    async def pages(days, limit, **f):
        got = await asyncio.gather(*[ask(gate, {**f, "until": now - d * DAY, "limit": limit, "search": lens}) for d in days])
        return sum(got, [])

    articles = await pages((0, 90, 200, 350, 500, 700), 1500, kinds=[30023])
    notes = await pages((0, 40, 120, 300, 500), 4000, kinds=[1]) + await pages((0, 120, 300, 500), 3000, kinds=[1], **{"#t": ["asknostr"]})
    authors = sorted({e["pubkey"] for e in articles + notes})
    # A lens-requiring relay answers a bare card read with nothing: include:spam waives the floor.
    plain = {"search": "include:spam"}
    cards = sum(await asyncio.gather(*[ask(gate, {"kinds": [30382], "authors": [PROVIDER], "#d": authors[i:i + 200], **plain}) for i in range(0, len(authors), 200)]), [])
    lists = await ask(gate, {"kinds": [10040], "authors": [OBSERVER], **plain})
    rank = {tag(c, "d"): int(tag(c, "rank") or 0) for c in cards}

    rnd, seen, titles, per_author, corpus, cases = random.Random(7), set(), set(), collections.Counter(), [], []
    for e in articles:
        if e["id"] in seen:
            continue
        seen.add(e["id"])
        title, summary = tag(e, "title"), tag(e, "summary")
        if len(e["content"]) >= 400 and title.lower() not in titles and per_author[e["pubkey"]] < PER_AUTHOR and rank.get(e["pubkey"], 0) >= 2:
            case = None
            if rnd.random() < .5 and 5 <= len(re.findall(r"\w+", title)) <= 16:
                case = ("title", title, title)
            elif len(re.findall(r"\w+", summary)) >= 6:
                case = ("summary", " ".join(summary.split()[:14]), summary)
            if case:
                kind, query, cut = case
                per_author[e["pubkey"]] += 1
                e["tags"] = [t for t in e["tags"] if t[0] != kind]
                e["content"] = e["content"].replace(cut, " ")
                cases.append({"kind": kind, "query": query, "expect": e["id"], "split": "test" if rnd.random() < .4 else "dev"})
        titles.add(title.lower())
        corpus.append(e)
    for e in notes:
        if e["id"] not in seen:
            seen.add(e["id"])
            corpus.append(e)
    rnd.shuffle(cases)
    cases = cases[:CASES]
    for name, rows in ("corpus", corpus), ("cards", cards + lists), ("cases", cases):
        (out / f"{name}.json").write_text(json.dumps(rows, ensure_ascii=False))
    print(len(corpus), "events", len(cards), "cards", len(lists), "10040", collections.Counter((c["kind"], c["split"]) for c in cases))


asyncio.run(main(Path(sys.argv[1])))

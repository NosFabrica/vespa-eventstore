#!/usr/bin/env python3
"""Do sentence-shaped queries need embeddings? A test that needs no judge (docs/semantic-search-plan.md §3).

    python3 benchmark/embedding/title_body_eval.py capture <dir>              # read-only, about a minute
    python3 benchmark/embedding/title_body_eval.py eval <dir> <model.onnx> <tokenizer.json>

Needs: websockets, numpy, onnxruntime, tokenizers<0.22. Model: intfloat/multilingual-e5-small (its onnx/ folder).

Known-item retrieval over real long-form articles (kind 30023) the lens trusts. The query is the author's own
title, or the first 14 words of their summary; both are cut out of the indexed body, and the one right answer
is the article they came from. No grade is involved, so no model can favour its own kind (search-evaluation.md §5.3).

It compares CANDIDATE RULES and SCORES in plain Python. It has no trust, no recency, no name bands and no fuzzy
or prefix matching, so it says which signal finds the article, not what production's page would look like. Titles
and summaries share words with their article, which favours BM25 over the embedding.
"""
import asyncio, collections, json, math, random, re, sys, time
from pathlib import Path

URL = "wss://search.brainstorm.world/"
OBSERVER = "460c25e682fda7832b52d1f22d3d22b3176d972f60dcdc3212ed8c92ef85065c"
STOP = set("a an the and or of to in on for with is are was were be been it its this that these those how what why when "
           "where who which do does did i you we they he she my your our their from by at as about can should would will "
           "not no if into than then so but have has had there here vs de la el en y que los las un una der die das und ist".split())
words = lambda s: re.findall(r"\w+", s.lower())


async def capture(out: Path):
    import websockets

    async def page(until):
        async with websockets.connect(URL, max_size=None) as ws:
            await ws.send(json.dumps(["REQ", "a", {"kinds": [30023], "until": until, "limit": 1500, "search": f"observer:{OBSERVER} sort:recent"}]))
            events = []
            while True:
                m = json.loads(await asyncio.wait_for(ws.recv(), 90))
                if m[0] == "EVENT":
                    events.append(m[2])
                elif m[0] in ("EOSE", "CLOSED"):
                    return events

    now, seen, titles, per = int(time.time()), {}, set(), collections.Counter()
    for events in await asyncio.gather(*[page(now - d * 86400) for d in (0, 90, 200, 350, 500, 700)]):
        for e in events:
            tag = lambda n: next((t[1] for t in e["tags"] if t[0] == n and len(t) > 1), "").strip()
            title = tag("title")
            if e["id"] in seen or len(e["content"]) < 400 or per[e["pubkey"]] >= 25 or title.lower() in titles:
                continue
            per[e["pubkey"]] += 1
            titles.add(title.lower())
            seen[e["id"]] = {"id": e["id"], "title": title, "summary": tag("summary"), "content": e["content"]}
    out.mkdir(parents=True, exist_ok=True)
    (out / "articles.json").write_text(json.dumps(list(seen.values())))
    print(f"{len(seen)} articles by {len(per)} authors")


def evaluate(out: Path, model: str, tokenizer: str):
    import numpy as np, onnxruntime as ort
    from tokenizers import Tokenizer

    articles = json.loads((out / "articles.json").read_text())

    def body(a):
        b = a["content"]
        for s in (a["title"], a["summary"]):
            if len(s) > 8:
                b = re.sub(re.escape(s), " ", b, flags=re.I)
        return re.sub(r"\s+", " ", re.sub(r"!\[[^\]]*\]\([^)]*\)|https?://\S+|nostr:\S+", " ", b)).strip()

    bodies = [body(a) for a in articles]
    n = len(bodies)
    tok, session = Tokenizer.from_file(tokenizer), ort.InferenceSession(model, providers=["CPUExecutionProvider"])
    names = [i.name for i in session.get_inputs()]

    def embed(texts, max_tokens):
        tok.enable_truncation(max_tokens)
        tok.enable_padding()
        vectors = np.zeros((len(texts), 384), np.float32)
        order = sorted(range(len(texts)), key=lambda i: len(texts[i]))
        for k in range(0, len(order), 16):
            batch = order[k:k + 16]
            enc = tok.encode_batch([texts[i] for i in batch])
            feed = {"input_ids": np.array([e.ids for e in enc], np.int64), "attention_mask": np.array([e.attention_mask for e in enc], np.int64)}
            feed["token_type_ids"] = np.zeros_like(feed["input_ids"])
            hidden, mask = session.run(None, {x: feed[x] for x in names})[0], feed["attention_mask"][..., None]
            v = (hidden * mask).sum(1) / mask.sum(1)
            vectors[batch] = v / np.linalg.norm(v, axis=1, keepdims=True)
        return vectors

    started = time.time()
    docs = embed(["passage: " + b[:2500] for b in bodies], 256)
    print(f"{n} articles embedded (first 256 tokens) in {time.time() - started:.0f}s")

    tf = [collections.Counter(words(b)) for b in bodies]
    length = np.array([sum(c.values()) for c in tf])
    postings = collections.defaultdict(list)
    for i, c in enumerate(tf):
        for w, k in c.items():
            postings[w].append((i, k))

    def bm25(ws):
        score = np.zeros(n)
        for w in ws:
            p = postings.get(w, [])
            idf = math.log(1 + (n - len(p) + 0.5) / (len(p) + 0.5))
            for i, k in p:
                score[i] += idf * k * 2.2 / (k + 1.2 * (0.25 + 0.75 * length[i] / length.mean()))
        return score

    def holding(ws):
        count = np.zeros(n, int)
        for w in ws:
            for i, _ in postings.get(w, []):
                count[i] += 1
        return count

    def top(score, k):
        mask = np.zeros(n, bool)
        best = np.argsort(-score)[:k]
        mask[best] = score[best] > 0
        return mask

    rr = lambda r: np.where(r < 10, 1 / (r + 1.0), 0)

    def report(name, queries):
        ranks, share = collections.defaultdict(list), collections.defaultdict(list)
        for (gold, text), v in zip(queries, embed(["query: " + q for _, q in queries], 64)):
            every = set(words(text))
            content = [w for w in every if w not in STOP] or list(every)
            lexical, dense, count = bm25(every), docs @ v, holding(content)
            hybrid = lexical / max(lexical.max(), 1e-9) + (dense - dense.mean()) / dense.std() / 8
            all_words, near, any_word = holding(every) == len(every), top(dense, 100), top(lexical, 100)
            for rule, match, score in (
                ("every word (today's rule), BM25", all_words, lexical),
                ("every content word, BM25", count == len(content), lexical),
                ("2/3 of content words, BM25", count >= max(1, math.ceil(len(content) * 2 / 3)), lexical),
                ("half of content words, BM25", count >= max(1, math.ceil(len(content) / 2)), lexical),
                ("any word, top 100 by BM25", any_word, lexical),
                ("any word, top 100, + embedding rerank", any_word, hybrid),
                ("embedding alone", np.ones(n, bool), dense),
                ("every word U nearest 100, hybrid", all_words | near, hybrid),
                ("any word top 100 U nearest 100, hybrid", any_word | near, hybrid),
            ):
                ranks[rule].append(int((score[match] > score[gold]).sum()) if match[gold] else 999)
                share[rule].append(match.mean())
        base, rng = rr(np.array(ranks["any word, top 100 by BM25"])), np.random.default_rng(1)
        print(f"\n{name}: {len(queries)} queries\n  {'':40s}  S@1   S@10  MRR@10  vs BM25 any-word [95% CI]   matched")
        for rule, r in ranks.items():
            r = np.array(r)
            d = rr(r) - base
            boot = [d[rng.integers(0, len(d), len(d))].mean() for _ in range(1000)]
            print(f"  {rule:40s} {np.mean(r < 1):.3f} {np.mean(r < 10):.3f} {rr(r).mean():.3f}   {d.mean():+.3f} "
                  f"[{np.percentile(boot, 2.5):+.3f}, {np.percentile(boot, 97.5):+.3f}]   {np.mean(share[rule]):.1%}")

    random.seed(7)
    usable = [(i, a) for i, a in enumerate(articles) if len(bodies[i]) > 400]
    by_title = [(i, a["title"]) for i, a in usable if 3 <= len(words(a["title"])) <= 14]
    by_summary = [(i, " ".join(a["summary"].split()[:14])) for i, a in usable
                  if len(a["summary"].split()) >= 8 and a["summary"][:40].lower() not in a["content"].lower()]
    random.shuffle(by_title)
    random.shuffle(by_summary)
    report("TITLE finds its article", by_title[:900])
    report("SUMMARY finds its article", by_summary[:700])


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "capture":
        asyncio.run(capture(Path(sys.argv[2])))
    elif len(sys.argv) == 5 and sys.argv[1] == "eval":
        evaluate(Path(sys.argv[2]), sys.argv[3], sys.argv[4])
    else:
        sys.exit(__doc__)

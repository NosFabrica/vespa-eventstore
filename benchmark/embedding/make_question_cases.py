#!/usr/bin/env python3
"""Write benchmark/rank_cases_questions.json: topics that are QUESTIONS, the shape no other topic file holds.

    python3 benchmark/embedding/make_question_cases.py > benchmark/rank_cases_questions.json

Every query is a question a person asked on Nostr, word for word (hashtags, links and emoji cut), found among the
notes tagged #asknostr and similar and chosen by reading the QUESTIONS only: no search page was looked at. A
question that names nobody and that a stored document could answer was kept; small talk was not. A third are not
in English. `need` is the reading of the question a grader needs, not what the asker confirmed.

Its own file, as rank_cases_broad.json is: a mean over rank_cases.json must not move because topics were added.
Every third topic is held out (`split: test`, docs/search-evaluation.md §3.4).

What these do NOT test: a query that avoids the document's own words. That needs a person to read a document
and ask for it from memory; a model writing them would be writing the exam it sits (§5.3).
"""

import json

# (language, first 8 hex of the asking note, the question, what would answer it)
QUESTIONS = [
    ("en", "00000182", "Is it possible to flash an old Chromebook with Linux?", "installing Linux on a Chromebook"),
    ("en", "0000060e", "Are books about programing languages still relevant?", "whether programming books are still worth reading"),
    ("en", "00000c43", "How can you verify that seed generation on a hardware wallet has enough entropy?", "checking a hardware wallet's seed entropy (dice rolls, audits)"),
    ("en", "000016d1", "What is the best excel alternative for Linux?", "spreadsheet programs for Linux"),
    ("en", "00005095", "wtf is a chat control?", "Chat Control, the EU message-scanning proposal"),
    ("en", "0000dff1", "Is there such a thing as a seed phrase back for a Nostr nsec?", "backing up a Nostr key as seed words (NIP-06 or similar)"),
    ("en", "004e20fc", "Are there Nostr alternatives to substack?", "long-form or newsletter publishing on Nostr"),
    ("en", "00a7dbeb", "What's that best self hosted option for running a relay and a blossom server?", "self-hosting a relay and a Blossom media server"),
    ("en", "01a4196f", "Noobie Nostr questions but what does this purple tag on Amethyst mean?", "what Amethyst's badges or tags on a note mean"),
    ("en", "0342bab2", "Are you RF profiling your house to detect rogue devices, anon?", "finding unknown radio devices at home"),
    ("en", "03477906", "Are there any ecash wallets/mints currently supporting bolt 12?", "BOLT12 support in ecash wallets or mints"),
    ("en", "0382016f", "how to revoke nwc in rizful wallet?", "revoking a Nostr Wallet Connect connection, in Rizful or in general"),
    ("en", "03f024af", "What will come first: the digitization of humanity or gene editing?", "the future of mind uploading or human gene editing"),
    ("en", "046d2754", "Do you ever notice the effects of Atmospheric Pressure?", "how air pressure affects how people feel"),
    ("en", "049a4b43", "Question. Does anyone know of a relation between eating lots of meat and gout?", "meat, purines and gout"),
    ("en", "04a462f4", "In detail, also ELI5, what does the broadcast button do?", "what broadcasting a note to relays does"),
    ("en", "00002955", "Is there a good visualisation of all active Nostr relays and how much notes they accepted?", "relay statistics or maps"),
    ("en", "00000262", "For a personal relay - what solution is preferred nowadays?", "software for a personal relay"),
    ("en", "00000030", "How do you all buy LN with monero?", "swapping Monero for lightning bitcoin"),
    ("en", "0000e190", "Have you all noticed that the Bitcoin that satoshi gifted us, has completely lost its way?", "the argument that Bitcoin has left its original purpose"),
    ("en", "00006cc6", "Is robosats legit for fiat to btc?", "experience with, or explanation of, RoboSats"),
    ("en", "000088c3", "Is an \"nsite\" or \"nsyte\" or whatever kind of redundant with a Tor hidden service?", "what nsites are, against Tor hidden services"),
    ("en", "0000d1c0", "What is currently the convenient and not cost exploding TEE option for private AI?", "private AI in trusted execution environments"),
    ("en", "015845b4", "Is there at least a remote possibility to reflash adaptations for an ECU at home?", "reflashing a car's ECU oneself"),
    ("en", "000054f9", "Best way to cook scallops?", "cooking scallops"),
    ("en", "0000742c", "Dual GPU build vs Mac Studio vs DGX spark?", "hardware for running models locally"),
    ("en", "0a8f5c99", "Constantly moving bitcoin as a quantum mitigation strategy?", "protecting bitcoin from quantum computers"),
    ("en", "04f36975", "easiest way to stream a podcast on Nostr?", "live-streaming or podcasting over Nostr"),
    ("en", "12d74be2", "Anyone built a RPi blockclock with an e-ink display?", "building a bitcoin block clock with a Raspberry Pi and e-ink"),
    ("en", "17fd1008", "Web of trust could replace governments, on a bitcoin standard?", "web of trust as a way to organise society"),
    ("en", "1ebc4185", "An iOS solution for signing with an extension instead of nsec?", "signing Nostr events on iOS without pasting a key"),
    ("en", "21c0bde1", "Anybody built a good RAG system?", "building retrieval-augmented generation"),
    ("en", "223d270e", "Anyone have experience with Bitkey 2 of 3 multisig?", "Bitkey, or 2-of-3 multisig custody"),
    ("en", "25a9d5f0", "anyone got a tutorial on bitchat + cashu?", "using ecash in bitchat"),
    ("en", "25cfab15", "Best desktop nostr client (for kind1 social feeds)?", "desktop Nostr clients"),
    ("en", "2c65dd14", "Anyone here using Radicle for hosting your code?", "Radicle, peer-to-peer code hosting"),
    ("en", "0e5e3d6d", "Best way to share YouTube videos and non YouTube music on Nostr?", "sharing video and music on Nostr"),
    ("en", "000000fd", "People, exist some template to document a new NIP?", "how to write or propose a NIP"),
    ("en", "0000d14e", "Is it true that the FAA has issued a nation wide ground stop?", "news of an FAA ground stop"),
    ("en", "00005fec", "Is it in any way not recommendable to run knots 29.2?", "running Bitcoin Knots, and its risks"),
    ("pt", "000000a4", "O que você acha necessário numa VPS para um relay?", "VPS requirements for running a Nostr relay"),
    ("pt", "00000129", "Ao tirar o CIN (Identidade Digital) o que pode dar errado?", "Brazil's CIN identity card and its problems"),
    ("pt", "d5b9da8c", "Como fazer para todo que eu posto no twitter venha pro NOSTR automático?", "mirroring Twitter posts to Nostr automatically"),
    ("pt", "7911f1c5", "Qual local LLM vocês utilizam?", "which local language models people run"),
    ("pt", "fd24d203", "Alguém aí sabe o nome do Sony Vegas na vida, só que gratuito e código-aberto?", "free, open-source video editors"),
    ("es", "9944c78c", "¿Cómo se gestionan la propiedad intelectual y los derechos de autor en Nostr?", "copyright and intellectual property on Nostr"),
    ("es", "2a8b59c3", "Como creen que deberia ser un pinterest en NOSTR?", "a Pinterest-like app on Nostr"),
    ("es", "685cbafd", "¿Dónde hay buenos cursos de Bitcoin en español en YouTube?", "Bitcoin courses in Spanish"),
    ("es", "5e5d9ef9", "¿Cómo está el mercado laboral para los empleos en el sector tecnológico en España?", "the technology job market in Spain"),
    ("es", "a0751e7d", "Una duda, ¿la cuenta PRIMAL NOTIFICATIONS es fake?", "whether the Primal Notifications account is genuine"),
    ("es", "2135cc79", "Bitcoin realmente es decentralizado cuando bosotros ya no podemos mibar las mobedas?", "whether Bitcoin mining is still decentralised (the typos are the asker's)"),
    ("de", "2ef296f7", "Kann man den Aurora App Store nicht mehr nutzen, ohne sich über Google anmelden zu müssen ?", "Aurora Store without a Google login"),
    ("de", "058d229e", "Sind die Daten von www.nostrzap.com zuverlässig?", "how reliable zap statistics are"),
    ("de", "a578e9c0", "Gibt es eine einundzwanzig Gruppe auf Mallorca?", "Einundzwanzig bitcoin meetups in Mallorca"),
    ("ja", "9aca6762", "128ビットPCは何故登場しないのか？", "why there are no 128-bit PCs"),
    ("ja", "9202a139", "消費税減税 家計の恩恵は限定的?", "whether a consumption tax cut helps Japanese households"),
    ("ja", "a86ec7db", "モンドセレクションって金賞以外あるの？", "the Monde Selection awards and their grades"),
    ("zh", "684f9805", "為什麼總感覺睡不飽？", "why one is always tired despite sleeping"),
    ("zh", "b3a4a92b", "如何繞過Android上的防火牆？", "getting around a firewall on Android"),
    ("zh", "88f28e42", "Nano Banana 和gemini是什么关系？", "how Nano Banana relates to Google's Gemini"),
]

NOTE = "QUESTIONS (2026-12-24): asked on Nostr in note %s, chosen before any page was seen (benchmark/embedding/make_question_cases.py)."


def main():
    cases = [
        {
            "query": query,
            "expect": "",
            "intent": "question",
            "lang": lang,
            "need": f"QUESTION: {need}. 3 = answers it, or is about exactly this; 2 = clearly helps with it; "
            "1 = the subject in passing; 0 = shares its words and not its subject, or is only the same question asked again. "
            "An answer in another language counts in full.",
            "split": "test" if i % 3 == 2 else "dev",
            "note": NOTE % source,
        }
        for i, (lang, source, query, need) in enumerate(QUESTIONS)
    ]
    print(json.dumps(cases, ensure_ascii=False, indent=1))


if __name__ == "__main__":
    main()

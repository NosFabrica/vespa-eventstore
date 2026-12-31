/*
 * Copyright (c) 2026 NosFabrica
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to use,
 * copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the
 * Software, and to permit persons to whom the Software is furnished to do so,
 * subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in all
 * copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS
 * FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR
 * COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN
 * AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION
 * WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.
 */
package com.nosfabrica.vespa.eventstore.mapping

import com.nosfabrica.vespa.eventstore.engine.doc.SearchFields
import com.nosfabrica.vespa.eventstore.engine.query.EventYql
import com.vitorpamplona.quartz.catallax.arbiter.CatallaxArbiterEvent
import com.vitorpamplona.quartz.experimental.citations.ExternalCitationEvent
import com.vitorpamplona.quartz.experimental.decentralizedLists.item.AddressableListItemEvent
import com.vitorpamplona.quartz.experimental.decentralizedLists.item.ListItemEvent
import com.vitorpamplona.quartz.experimental.fitness.workout.ExerciseTemplateEvent
import com.vitorpamplona.quartz.experimental.library.BookshelfDirectoryEvent
import com.vitorpamplona.quartz.experimental.library.LearningResourceEvent
import com.vitorpamplona.quartz.experimental.nip82SoftwareApps.application.SoftwareApplicationEvent
import com.vitorpamplona.quartz.experimental.predictionMarkets.PredictionMarketEvent
import com.vitorpamplona.quartz.experimental.ratings.RelayReviewEvent
import com.vitorpamplona.quartz.experimental.trustedLists.users.UserTrustedListEvent
import com.vitorpamplona.quartz.feedDefinition.FeedDefinitionEvent
import com.vitorpamplona.quartz.nip01Core.core.Event
import com.vitorpamplona.quartz.nip01Core.metadata.MetadataEvent
import com.vitorpamplona.quartz.nip09Deletions.DeletionRequestEvent
import com.vitorpamplona.quartz.nip10Notes.TextNoteEvent
import com.vitorpamplona.quartz.nip15Marketplace.product.ProductEvent
import com.vitorpamplona.quartz.nip15Marketplace.stall.StallEvent
import com.vitorpamplona.quartz.nip17Dm.messages.ChatMessageEvent
import com.vitorpamplona.quartz.nip23LongContent.LongFormContentEvent
import com.vitorpamplona.quartz.nip30CustomEmoji.pack.EmojiPackEvent
import com.vitorpamplona.quartz.nip34Git.repository.GitRepositoryEvent
import com.vitorpamplona.quartz.nip35Torrents.TorrentEvent
import com.vitorpamplona.quartz.nip51Lists.bookmarkList.BookmarkListEvent
import com.vitorpamplona.quartz.nip51Lists.muteSet.MuteSetEvent
import com.vitorpamplona.quartz.nip51Lists.releaseArtifactSet.ReleaseArtifactSetEvent
import com.vitorpamplona.quartz.nip71Video.textTrack.TextTrackEvent
import com.vitorpamplona.quartz.nip84Highlights.HighlightEvent
import com.vitorpamplona.quartz.nip85TrustedAssertions.users.UserAssertionEvent
import com.vitorpamplona.quartz.nip89AppHandlers.definition.AppDefinitionEvent
import com.vitorpamplona.quartz.nip99Classifieds.ClassifiedsEvent
import com.vitorpamplona.quartz.nip99Classifieds.collection.ProductCollectionEvent
import com.vitorpamplona.quartz.nip99Classifieds.review.ProductReviewEvent
import com.vitorpamplona.quartz.nip99Classifieds.shipping.ShippingOptionEvent
import com.vitorpamplona.quartz.nipB0WebBookmarks.WebBookmarkEvent
import com.vitorpamplona.quartz.nipC0CodeSnippets.CodeSnippetEvent
import com.vitorpamplona.quartz.nipCCGeocaching.listing.GeocacheListingEvent
import com.vitorpamplona.quartz.nipCDSlashCommands.definition.SlashCommandEvent
import com.vitorpamplona.quartz.nipXXPodcasting20.episode.Podcasting20EpisodeEvent
import com.vitorpamplona.quartz.openfumes.pledge.FuelPledgeEvent
import com.vitorpamplona.quartz.openfumes.stationName.FuelStationNameEvent
import com.vitorpamplona.quartz.utils.EventFactory
import kotlin.test.Test
import kotlin.test.assertEquals

class SearchExtractorsTest {
    private val alice = "a1".repeat(32)

    @Test
    fun `kind 0 decomposes into the Brainstorm profile group`() {
        val content = """{"name":"vitor","display_name":"Vitor P","about":"builds nostr","nip05":"vitor@vitorpamplona.com","lud16":"me@wallet.com","website":"https://vitorpamplona.com","picture":"https://x/y.jpg"}"""
        val fields = SearchExtractors.extract(MetadataEvent("1".repeat(64), alice, 1L, emptyArray(), content, ""))
        assertEquals(
            SearchFields(
                name = "vitor",
                displayName = "Vitor P",
                about = "builds nostr",
                nip05 = "vitor@vitorpamplona.com",
                lud16 = "me@wallet.com",
                website = "https://vitorpamplona.com",
            ),
            fields,
        )
    }

    /**
     * The guard behind [EventYql.BODYLESS_KINDS]: the query compiler omits
     * the body phrase for those kinds on the promise that their `search_text` is
     * always empty. Every kind in the set, through the FACTORY (what the store
     * path parses), with content carrying prose in every shape a body could be
     * pulled from — the profile JSON's bio, and a non-JSON body. If Quartz ever
     * gives one of them a body, this fails before a search loses its reach.
     */
    @Test
    fun `every body-less kind the query compiler trusts really extracts no body`() {
        for (kind in EventYql.BODYLESS_KINDS) {
            for (content in listOf("""{"name":"vitor","about":"dances the tarantella every night"}""", "dances the tarantella every night")) {
                val event = EventFactory.create<Event>("c".repeat(64), alice, 1L, kind, arrayOf(arrayOf("t", "tarantella")), content, "")
                assertEquals(null, SearchExtractors.extract(event).text, "kind $kind, content $content")
            }
        }
    }

    @Test
    fun `a declared shortcode is one term of its own, not a name token`() {
        // The reported shape: a bridged Mastodon profile whose display name
        // carries a custom-emoji badge, declared as one in the event's own
        // tags. Tokenized as text it put this account on the 130 000 name rung
        // for the word "verified"; as its own term it keeps the badge
        // findable, on the weak rung, as the badge it is.
        val content = """{"name":"DotardTed :verified:","about":"raw humanity :thinking: and more"}"""
        val tags = arrayOf(arrayOf("emoji", "verified", "https://static/verified.png"), arrayOf("emoji", "thinking", "https://static/think.png"))
        val fields = SearchExtractors.extract(MetadataEvent("5".repeat(64), alice, 1L, tags, content, ""))
        assertEquals("DotardTed", fields.name, "the picture leaves the name it decorated, whole and its own length")
        assertEquals("raw humanity and more", fields.about, "…in every field the event indexes")
        assertEquals("xemojiverified xemojithinking", fields.secondary, "both badges, once each, on the secondary tier")
    }

    @Test
    fun `a shortcode term is flattened to one alphanumeric token`() {
        // Vespa splits at `_` and `-` as readily as at `:`. An unflattened
        // `xemoji_official_verified` would index as three tokens, one of them
        // the bare `verified` this whole rewrite exists to remove.
        val content = """{"name":":official_verified: Em"}"""
        val tags = arrayOf(arrayOf("emoji", "official_verified", "https://static/ov.png"))
        val fields = SearchExtractors.extract(MetadataEvent("9".repeat(64), alice, 1L, tags, content, ""))
        assertEquals("Em", fields.name)
        assertEquals("xemojiofficialverified", fields.secondary)
    }

    @Test
    fun `a declared badge the text never wears indexes nothing`() {
        // Declaration is not use: an emoji tag left over from an edit names a
        // picture no field carries, and an unworn badge is not a badge.
        val content = """{"name":"DotardTed"}"""
        val tags = arrayOf(arrayOf("emoji", "verified", "https://static/verified.png"))
        val fields = SearchExtractors.extract(MetadataEvent("b".repeat(64), alice, 1L, tags, content, ""))
        assertEquals(SearchFields(name = "DotardTed"), fields)
    }

    @Test
    fun `the rewrite leaves one token boundary where the picture was`() {
        // The single-pass rewriter's whole job beyond removal: a badge between
        // two words leaves ONE space, a badge welded to a word still separates
        // it, and a bio's newlines survive — they are its paragraphs, and a
        // badge alone on a line must not weld them together.
        val content =
            """{"name":"a:verified:b","display_name":":verified:Em:verified:","about":"one :verified: two :verified::verified: three","website":"line1\n:verified:\nline2"}"""
        val tags = arrayOf(arrayOf("emoji", "verified", "https://static/v.png"))
        val fields = SearchExtractors.extract(MetadataEvent("d".repeat(64), alice, 1L, tags, content, ""))
        assertEquals("a b", fields.name, "two words, not one")
        assertEquals("Em", fields.displayName, "leading and trailing badges leave no edge whitespace")
        assertEquals("one two three", fields.about, "…and adjacent badges collapse to one boundary")
        assertEquals("line1\n\nline2", fields.website, "newlines are paragraphs, not spaces")
        assertEquals("xemojiverified", fields.secondary, "one badge, however many times it is worn")
    }

    @Test
    fun `a field with a colon but no badge is returned untouched`() {
        // The early exit the rewrite leans on, and the case that proves it does
        // not corrupt what it skips: this event DOES declare a badge, but these
        // fields carry colons that are not it.
        val content = """{"name":"8:30 stand-up","about":"see https://example.com/x :thinking:"}"""
        val tags = arrayOf(arrayOf("emoji", "verified", "https://static/v.png"))
        val fields = SearchExtractors.extract(MetadataEvent("e".repeat(64), alice, 1L, tags, content, ""))
        assertEquals("8:30 stand-up", fields.name)
        assertEquals("see https://example.com/x :thinking:", fields.about, "an undeclared code is not a picture")
        assertEquals(null, fields.secondary, "nothing was worn, so nothing is indexed")
    }

    @Test
    fun `an undeclared colon run is left exactly as it is`() {
        // `:[a-z0-9_]+:` is also what a clock looks like. Nothing here is
        // declared as an emoji, so nothing is a picture, and a regex would
        // have turned the first of these into "845".
        val content = """{"name":"8:30:45","about":"ratio 1:2:1 and :verified: said by nobody"}"""
        val fields = SearchExtractors.extract(MetadataEvent("6".repeat(64), alice, 1L, emptyArray(), content, ""))
        assertEquals("8:30:45", fields.name)
        assertEquals("ratio 1:2:1 and :verified: said by nobody", fields.about)
        assertEquals(null, fields.secondary, "nothing was declared, so nothing is a badge")
    }

    @Test
    fun `a name that is nothing but badges is still findable as its badge`() {
        // The reason this is a tokenization and not a deletion: deleting the
        // run deletes the account. The name is empty because it was a picture,
        // and the picture is what is left to find it by.
        val content = """{"name":":verified:","display_name":" :verified: "}"""
        val tags = arrayOf(arrayOf("emoji", "verified", "https://static/verified.png"))
        val fields = SearchExtractors.extract(MetadataEvent("7".repeat(64), alice, 1L, tags, content, ""))
        assertEquals(null, fields.name, "an empty name is absent, not blank")
        assertEquals(null, fields.displayName)
        assertEquals("xemojiverified", fields.secondary, "declared twice, indexed once")
    }

    @Test
    fun `a declared shortcode is rewritten in a titled kind too`() {
        val tags = arrayOf(arrayOf("d", "post"), arrayOf("title", "My :verified: Post"), arrayOf("emoji", "verified", "https://static/v.png"))
        val fields = SearchExtractors.extract(LongFormContentEvent("8".repeat(64), alice, 1L, tags, "body", ""))
        assertEquals("My Post", fields.primary)
        assertEquals("xemojiverified", fields.secondary, "the badge tier is the same for every kind")
    }

    @Test
    fun `badge terms ride beside a kind's own secondary tier, never over it`() {
        val tags =
            arrayOf(
                arrayOf("d", "post"),
                arrayOf("title", "My Post"),
                arrayOf("summary", "tl;dr :verified:"),
                arrayOf("t", "nostr"),
                arrayOf("emoji", "verified", "https://static/v.png"),
            )
        val fields = SearchExtractors.extract(LongFormContentEvent("c".repeat(64), alice, 1L, tags, "body", ""))
        assertEquals("tl;dr\nnostr\nxemojiverified", fields.secondary)
    }

    @Test
    fun `long-form decomposes into title, summary plus hashtags, content`() {
        val tags = arrayOf(arrayOf("d", "post"), arrayOf("title", "My Post"), arrayOf("summary", "tl;dr"), arrayOf("t", "nostr"), arrayOf("t", "search"))
        val fields = SearchExtractors.extract(LongFormContentEvent("2".repeat(64), alice, 1L, tags, "the whole article", ""))
        assertEquals(SearchFields(primary = "My Post", secondary = "tl;dr\nnostr search", text = "the whole article"), fields)
    }

    @Test
    fun `notes use the NIP-14 subject and hashtags`() {
        val tags = arrayOf(arrayOf("subject", "meetup"), arrayOf("t", "brazil"))
        val fields = SearchExtractors.extract(TextNoteEvent("3".repeat(64), alice, 1L, tags, "see you there", ""))
        assertEquals(SearchFields(primary = "meetup", secondary = "brazil", text = "see you there"), fields)
    }

    @Test
    fun `unmapped searchable kinds fall back to indexableContent in the tertiary tier`() {
        val fields = SearchExtractors.extract(ChatMessageEvent("4".repeat(64), alice, 1L, emptyArray(), "hello group", ""))
        assertEquals(SearchFields(text = "hello group"), fields)
    }

    /**
     * The eleven kinds the a8e8778265 Quartz pin added to the searchable set (31/32/33
     * citations, 818, 30040/30041, 30045, 30142, 31987, 32176, 34259) arrived with no
     * `SearchFieldExtractor` branch, so each took the catch-all: the whole
     * `indexableContent()`, TITLE INCLUDED, in the body. The 68268da413 pin gave the
     * citations and the learning resource branches (pinned below); the rest still take the
     * catch-all, which README's kind table marks with `†`, and these two are its witnesses.
     *
     * Built THROUGH THE FACTORY on purpose. Searchability on the store path is two
     * conditions, not one — the class must implement `SearchableEvent` AND `EventFactory`
     * must map the kind to it, because [EventDocConversion] only ever sees what the
     * factory parsed. Constructing the class directly would assert the first and prove
     * nothing about the second, which is the half a version bump actually moves.
     */
    @Test
    fun `kinds still on the catch-all index their whole content as body`() {
        val titled =
            EventFactory.create<Event>(
                "7".repeat(64),
                alice,
                1L,
                BookshelfDirectoryEvent.KIND,
                arrayOf(arrayOf("d", "shelf"), arrayOf("title", "Nostr 101"), arrayOf("summary", "the basics")),
                "read this first",
                "",
            )
        // Flat, not tiered: "Nostr 101" is body text here, reached by substring like prose.
        assertEquals(SearchFields(text = "Nostr 101\nthe basics\nread this first"), SearchExtractors.extract(titled))

        val bodyOnly =
            EventFactory.create<Event>("8".repeat(64), alice, 1L, RelayReviewEvent.KIND, emptyArray(), "fast, never drops a REQ", "")
        assertEquals(SearchFields(text = "fast, never drops a REQ"), SearchExtractors.extract(bodyOnly))
    }

    /**
     * What the 68268da413 pin moves, through the factory: two former catch-all kinds now
     * split into roles (a learning resource's title is a title again; a citation's author
     * and publisher are indexed at all), an emoji pack stops indexing its `content` — the
     * NIP-44 ciphertext of its private emojis — for its public shortcodes, kind 31890 is
     * finally built as the searchable class it always declared, and one of the 42 newly
     * searchable kinds (a deletion request's stated reason) lands as body.
     */
    @Test
    fun `the 68268da413 pin tiers former catch-all kinds and drops emoji-pack ciphertext`() {
        fun build(
            kind: Int,
            tags: Array<Array<String>>,
            content: String,
        ) = EventFactory.create<Event>("9".repeat(64), alice, 1L, kind, tags, content, "")

        assertEquals(
            SearchFields(primary = "Nostr 101", secondary = "the basics", text = "read this first"),
            SearchExtractors.extract(
                build(LearningResourceEvent.KIND, arrayOf(arrayOf("title", "Nostr 101"), arrayOf("summary", "the basics")), "read this first"),
            ),
        )
        assertEquals(
            SearchFields(primary = "On Relays", secondary = "the abstract\nAnn Author\nNostr Press", text = "full text"),
            SearchExtractors.extract(
                build(
                    ExternalCitationEvent.KIND,
                    arrayOf(
                        arrayOf("title", "On Relays"),
                        arrayOf("summary", "the abstract"),
                        arrayOf("author", "Ann Author"),
                        arrayOf("published_by", "Nostr Press"),
                    ),
                    "full text",
                ),
            ),
        )
        assertEquals(
            SearchFields(primary = "Cats", secondary = "cat faces\nmeow"),
            SearchExtractors.extract(
                build(
                    EmojiPackEvent.KIND,
                    arrayOf(
                        arrayOf("d", "cats"),
                        arrayOf("title", "Cats"),
                        arrayOf("description", "cat faces"),
                        arrayOf("emoji", "meow", "https://example.com/meow.png"),
                    ),
                    "AnEncryptedNip44PayloadThatMustNeverBeIndexed",
                ),
            ),
        )
        assertEquals(
            SearchFields(primary = "Morning Reads"),
            SearchExtractors.extract(build(FeedDefinitionEvent.KIND, arrayOf(arrayOf("d", "feed"), arrayOf("title", "Morning Reads")), "")),
        )
        assertEquals(
            SearchFields(text = "posted the wrong link"),
            SearchExtractors.extract(build(DeletionRequestEvent.KIND, arrayOf(arrayOf("e", "f".repeat(64))), "posted the wrong link")),
        )
        // The three branches the 0..65535 sample could not reach, which decided
        // three of the 61 reindex kinds by reading alone. A 38000 market: the
        // question leads, its outcome labels follow.
        assertEquals(
            SearchFields(primary = "Will it rain?", secondary = "Yes\nNo"),
            SearchExtractors.extract(
                build(
                    PredictionMarketEvent.KIND,
                    arrayOf(arrayOf("d", "m1"), arrayOf("market", "m1"), arrayOf("title", "Will it rain?"), arrayOf("outcome", "y", "Yes"), arrayOf("outcome", "n", "No")),
                    "",
                ),
            ),
        )
        // A 9802 highlight with no `context`: the quote selector's prefix and suffix stand in.
        assertEquals(
            SearchFields(secondary = "before the quote after it", text = "the quote"),
            SearchExtractors.extract(build(HighlightEvent.KIND, arrayOf(arrayOf("textquoteselector", "-", "before the quote", "after it")), "the quote")),
        )
        // A 10003 bookmark list named the legacy way.
        assertEquals(
            SearchFields(primary = "My Reads"),
            SearchExtractors.extract(build(BookmarkListEvent.KIND, arrayOf(arrayOf("name", "My Reads")), "")),
        )
    }

    /**
     * What the 2.45.0 pin moves: a Catallax arbiter (33400) is found by its name before what it says of
     * itself, and a 33401 is indexed only as a Catallax task or as an exercise template that says so.
     */
    @Test
    fun `the 2_45_0 pin indexes arbiters and drops a 33401 that is neither task nor exercise`() {
        fun fields(
            kind: Int,
            tags: Array<Array<String>>,
            content: String,
        ) = SearchExtractors.extract(EventFactory.create<Event>("7".repeat(64), alice, 1L, kind, tags, content, ""))

        assertEquals(
            SearchFields(primary = "Fair Judge", text = "Ten years of disputes\nBoth sides are heard"),
            fields(
                CatallaxArbiterEvent.KIND,
                arrayOf(arrayOf("d", "x")),
                """{"name":"Fair Judge","about":"Ten years of disputes","policy_text":"Both sides are heard"}""",
            ),
        )
        assertEquals(
            SearchFields(primary = "Back squat", text = "Bar on the shoulders"),
            fields(ExerciseTemplateEvent.KIND, arrayOf(arrayOf("d", "x"), arrayOf("title", "Back squat"), arrayOf("equipment", "barbell")), "Bar on the shoulders"),
        )
        assertEquals(
            SearchFields(primary = "Fix the roof", secondary = "catallax", text = "It leaks\nBring a ladder"),
            fields(
                ExerciseTemplateEvent.KIND,
                arrayOf(arrayOf("d", "x"), arrayOf("t", "catallax")),
                """{"title":"Fix the roof","description":"It leaks","requirements":"Bring a ladder"}""",
            ),
        )
        assertEquals(SearchFields(), fields(ExerciseTemplateEvent.KIND, arrayOf(arrayOf("d", "x"), arrayOf("title", "Chess night")), "Two players"))
    }

    /**
     * What the 2.42.0 pin moves: a NIP-CD slash command (31992) is found by its title and its trigger
     * before its description, an OpenFumes station name (1577) by the name, and a pledge (1575) by its note.
     */
    @Test
    fun `the 2_42_0 pin indexes slash commands, station names and pledges`() {
        fun fields(
            kind: Int,
            tags: Array<Array<String>>,
            content: String = "",
        ) = SearchExtractors.extract(EventFactory.create<Event>("7".repeat(64), alice, 1L, kind, tags, content, ""))

        assertEquals(
            SearchFields(primary = "Ban a user\nban", secondary = "Removes them from the group"),
            fields(
                SlashCommandEvent.KIND,
                arrayOf(arrayOf("d", "x"), arrayOf("command", "/ban"), arrayOf("title", "Ban a user"), arrayOf("description", "Removes them from the group")),
            ),
        )
        assertEquals(SearchFields(primary = "Posto Ipiranga"), fields(FuelStationNameEvent.KIND, arrayOf(arrayOf("name", "Posto Ipiranga"))))
        assertEquals(SearchFields(text = "diesel please"), fields(FuelPledgeEvent.KIND, emptyArray(), "diesel please"))
    }

    /**
     * What the 2.34.0 pin moves. A NIP-51 mute set (30029) becomes searchable on its title and
     * description; its `t` tags are hashtags to MUTE, so they take no hashtag role (a spam list
     * must not be found by the spam it lists), and its `word` tags are never indexed.
     */
    @Test
    fun `the 2_34_0 pin indexes a mute set without the hashtags and words it mutes`() {
        val muteSet =
            EventFactory.create<Event>(
                "7".repeat(64),
                alice,
                1L,
                MuteSetEvent.KIND,
                arrayOf(
                    arrayOf("d", "spam"),
                    arrayOf("title", "Airdrop spam"),
                    arrayOf("description", "coins nobody asked for"),
                    arrayOf("t", "freecoins"),
                    arrayOf("word", "giveaway"),
                ),
                "",
                "",
            )
        assertEquals(SearchFields(primary = "Airdrop spam", secondary = "coins nobody asked for"), SearchExtractors.extract(muteSet))
    }

    /**
     * Also the 2.34.0 pin: quartz's `emojis()` drops an `emoji` tag whose shortcode breaks NIP-30's
     * ASCII alphabet or whose url is not an image url, so such a tag declares no badge and its
     * `:run:` stays the words it is.
     */
    @Test
    fun `the 2_34_0 pin declares no badge for an emoji tag that is not an image`() {
        val content = """{"name":"Em :verified:"}"""
        val tags = arrayOf(arrayOf("emoji", "verified", "verified.png"))
        val fields = SearchExtractors.extract(MetadataEvent("8".repeat(64), alice, 1L, tags, content, ""))
        assertEquals("Em :verified:", fields.name)
        assertEquals(null, fields.secondary)
    }

    /**
     * What the e5bdf1bd37 pin moves: the OpenAgents kinds become searchable, read from their JSON
     * bodies. Real events, as relay.openagents.com serves them (the fixtures of Quartz's own
     * OpenAgentsEventsTest). Their `t` tags are protocol markers (`oa:ext:listing:v1`,
     * `oa:cap:v1`, ...), so none of them reaches a hashtag role: each tier holds only what the
     * body says.
     */
    @Test
    fun `the e5bdf1bd37 pin indexes the OpenAgents listing, release and capability`() {
        assertEquals(
            SearchFields(
                primary = "Explain this error (payment check)\nexplain-error-check",
                secondary =
                    "Reads a failing command's output, finds the file and line in your project it points at, " +
                        "and explains the likely cause and a likely fix.",
            ),
            SearchExtractors.extract(Event.fromJson(OPENAGENTS_LISTING)),
        )
        assertEquals(
            SearchFields(primary = "explain-error-check", secondary = "0.1.1"),
            SearchExtractors.extract(Event.fromJson(OPENAGENTS_RELEASE)),
        )
        assertEquals(
            SearchFields(
                primary = "x402/cjtest\ncjtest",
                secondary = "a paid nostr:openagents:1 resource (x402 exact/lnbtc)",
                text = "openagents.x402.native.v1",
            ),
            SearchExtractors.extract(Event.fromJson(OPENAGENTS_CAPABILITY)),
        )
    }

    /**
     * What the ce7f4db1b6 pin moves, through the factory. The Open Markets kinds 30405 / 30406
     * are tag-split: a collection or shipping option is searchable, while Shopstr's tagless
     * encrypted carts and escrow records on the same numbers stay addressable but index
     * nothing. A 31555 review takes the catch-all. And NIP-15 bodies are read leniently: a
     * product with no `id` and a string `price` failed the strict decode at 68268da413 and
     * indexed nothing, where it now indexes its name and description.
     */
    @Test
    fun `the ce7f4db1b6 pin indexes Open Markets kinds and reads NIP-15 bodies leniently`() {
        fun build(
            kind: Int,
            tags: Array<Array<String>>,
            content: String,
        ) = EventFactory.create<Event>("6".repeat(64), alice, 1L, kind, tags, content, "")

        assertEquals(
            SearchFields(primary = "Winter Gear", secondary = "warm things", text = "everything for the cold"),
            SearchExtractors.extract(
                build(
                    ProductCollectionEvent.KIND,
                    arrayOf(arrayOf("d", "winter"), arrayOf("title", "Winter Gear"), arrayOf("summary", "warm things")),
                    "everything for the cold",
                ),
            ),
        )
        assertEquals(
            SearchFields.NONE,
            SearchExtractors.extract(build(ProductCollectionEvent.KIND, arrayOf(arrayOf("d", "cart")), "AnEncryptedCartThatMustNeverBeIndexed")),
        )
        assertEquals(
            SearchFields(primary = "Standard", secondary = "Correios", text = "five to ten days"),
            SearchExtractors.extract(
                build(
                    ShippingOptionEvent.KIND,
                    arrayOf(arrayOf("d", "std"), arrayOf("title", "Standard"), arrayOf("service", "standard"), arrayOf("carrier", "Correios")),
                    "five to ten days",
                ),
            ),
        )
        assertEquals(
            SearchFields.NONE,
            SearchExtractors.extract(
                build(ShippingOptionEvent.KIND, arrayOf(arrayOf("d", "shopstr:p2pk-escrow:x"), arrayOf("type", "p2pk-escrow")), "AnEscrowRecord"),
            ),
        )
        assertEquals(
            SearchFields(text = "arrived fast, fits well"),
            SearchExtractors.extract(
                build(
                    ProductReviewEvent.KIND,
                    arrayOf(arrayOf("d", "a:30402:${"b".repeat(64)}:socks"), arrayOf("rating", "1", "thumb")),
                    "arrived fast, fits well",
                ),
            ),
        )
        assertEquals(
            SearchFields(primary = "Wool socks", secondary = "warm and soft"),
            SearchExtractors.extract(
                build(ProductEvent.KIND, arrayOf(arrayOf("d", "socks")), """{"name":"Wool socks","description":"warm and soft","price":"12"}"""),
            ),
        )
    }

    /**
     * The eight the 28bf170f92 pin adds — NIP-CC geocaching (7516 / 37516 / 37517), the
     * decentralized lists (9998 / 9999 / 39998 / 39999) and NIP-71 text tracks (39307) —
     * are new CLASSES upstream, not new implementors of old ones: until that pin the
     * factory parsed them as plain events, so every one stored before it carries no search
     * fields until `reindexFullTextSearch()` runs. The geocaching kinds still take the
     * catch-all, like the eleven above; this listing is their witness.
     */
    @Test
    fun `kinds newly searchable in the 28bf170f92 pin index their whole content as body`() {
        val listing =
            EventFactory.create<Event>(
                "9".repeat(64),
                alice,
                1L,
                GeocacheListingEvent.KIND,
                arrayOf(arrayOf("d", "gc1"), arrayOf("name", "Old Mill Cache")),
                "behind the waterwheel",
                "",
            )
        assertEquals(SearchFields(text = "Old Mill Cache\nbehind the waterwheel"), SearchExtractors.extract(listing))
    }

    /**
     * The 1cfb6e922f pin (amethyst #4215) closes three gaps the one before it left, and
     * these are the assertions that moved. A list item's title is a TITLE now and its `t`
     * values index once, in the secondary tier beside its description, where they used to
     * sit in the body as well. A text track indexes the words of its cues, not the WebVTT
     * document around them. A NIP-82 release is findable by its release notes, which Quartz's
     * SQLite store already indexed. All three are derived data: `reindexFullTextSearch()`
     * repairs a corpus fed before the pin.
     */
    @Test
    fun `lists split into roles, text tracks index their words, releases their notes`() {
        val item =
            EventFactory.create<Event>(
                "a".repeat(64),
                alice,
                1L,
                ListItemEvent.KIND,
                arrayOf(arrayOf("z", "podcasts"), arrayOf("title", "Bitcoin Audible"), arrayOf("description", "long reads, read aloud"), arrayOf("t", "bitcoin"), arrayOf("t", "podcast")),
                "",
                "",
            )
        assertEquals(
            SearchFields(primary = "Bitcoin Audible", secondary = "long reads, read aloud\nbitcoin podcast"),
            SearchExtractors.extract(item),
        )

        val track =
            EventFactory.create<Event>(
                "b".repeat(64),
                alice,
                1L,
                TextTrackEvent.KIND,
                arrayOf(arrayOf("d", "subtitles:v1")),
                "WEBVTT\n\n00:00.000 --> 00:02.000 align:start\n<v Roger>hello nostr",
                "",
            )
        assertEquals(SearchFields(text = "hello nostr"), SearchExtractors.extract(track))

        val release =
            EventFactory.create<Event>(
                "c".repeat(64),
                alice,
                1L,
                ReleaseArtifactSetEvent.KIND,
                arrayOf(arrayOf("d", "com.example.app@1.2.0"), arrayOf("i", "com.example.app"), arrayOf("version", "1.2.0"), arrayOf("title", "Example 1.2")),
                "fixes the offline sync crash",
                "",
            )
        assertEquals(SearchFields(primary = "Example 1.2", text = "fixes the offline sync crash"), SearchExtractors.extract(release))
    }

    /**
     * The d792ebc4bf pin (amethyst #4325) moves two kinds' derived fields, both repaired on an
     * existing corpus by `reindexFullTextSearch()`.
     *
     * Kind 38000 picks its class BY TAGS now. The d-only spam votes that are most of the kind on
     * a live relay used to parse as a mint recommendation and index their content. Now they parse
     * as an unrecognized 38000 and index nothing. A ballot sharing the number indexes its election
     * and answers on the catch-all body, and a real recommendation (a `k` naming a mint kind)
     * still indexes its content.
     *
     * A decentralized list's tags beyond its fixed fields (`author`, `subject`, …) are the TEXT
     * tier, below the title and description: the prose values first, then (since the 74c6a4a pin)
     * the keywords (`lang`, an ISBN). The NIP-31 `alt` restatement stays out.
     */
    @Test
    fun `kind 38000 splits by tags and lists index their other tags as text`() {
        fun k38000(
            id: Char,
            tags: Array<Array<String>>,
            content: String,
        ) = EventFactory.create<Event>(id.toString().repeat(64), alice, 1L, 38000, tags, content, "")

        assertEquals(SearchFields.NONE, SearchExtractors.extract(k38000('1', arrayOf(arrayOf("d", "x")), "sybil test vote")))
        assertEquals(
            SearchFields(text = "City Council 2026\nAlice Smith"),
            SearchExtractors.extract(k38000('2', arrayOf(arrayOf("d", "b1"), arrayOf("election", "City Council 2026")), """{"vote_choice":"Alice Smith"}""")),
        )
        assertEquals(
            SearchFields(text = "fast and reliable mint"),
            SearchExtractors.extract(k38000('3', arrayOf(arrayOf("d", "m1"), arrayOf("k", "38172")), "fast and reliable mint")),
        )

        val book =
            EventFactory.create<Event>(
                "4".repeat(64),
                alice,
                1L,
                ListItemEvent.KIND,
                arrayOf(
                    arrayOf("title", "Waking with Enemies"),
                    arrayOf("author", "Christopher Pike"),
                    arrayOf("subject", "Horror tales"),
                    arrayOf("lang", "eng"),
                    arrayOf("isbn", "9781534445145"),
                    arrayOf("alt", "Book: Waking with Enemies by Christopher Pike"),
                ),
                "",
                "",
            )
        assertEquals(SearchFields(primary = "Waking with Enemies", text = "Christopher Pike\nHorror tales\neng\n9781534445145"), SearchExtractors.extract(book))
    }

    /**
     * The 74c6a4a pin (quartz#121): every value of a tag the list NIP does not define is the
     * author's data. Its keywords (a username, a code) join the body after the prose, its URLs are
     * the website, and a NIP-32 `l` label is indexed. Nostr's own references, the `p` tag with its
     * relay hint and petname, the `L` namespace and a JSON object stay out. A reindex of the four
     * list kinds rolls it out.
     */
    @Test
    fun `a list item indexes its own tags as keywords but not nostr references`() {
        val pubkey = "b83a28b7e4e5d20bd960c5faeb6625f95529166b8bdb045d42634a2f35919450"
        val item =
            EventFactory.create<Event>(
                "5".repeat(64),
                alice,
                1L,
                AddressableListItemEvent.KIND,
                arrayOf(
                    arrayOf("d", "vcavallo-1i6dn0p"),
                    arrayOf("z", "39998:$pubkey:github-accounts"),
                    arrayOf("description", "Vinney Cavallo"),
                    arrayOf("github-username", "vcavallo"),
                    arrayOf("github-url", "https://github.com/vcavallo"),
                    arrayOf("L", "ISO-639-1"),
                    arrayOf("l", "en", "ISO-639-1"),
                    arrayOf("owner", pubkey),
                    arrayOf("metadata", "{\"pubkey\": \"$pubkey\"}"),
                    arrayOf("p", pubkey, "wss://relay.example.com", "Vinney"),
                ),
                "",
                "",
            )
        assertEquals(
            SearchFields(secondary = "Vinney Cavallo", text = "vcavallo\nen", website = "https://github.com/vcavallo"),
            SearchExtractors.extract(item),
        )
    }

    @Test
    fun `app handler metadata reuses the kind-0 profile columns`() {
        val content = """{"name":"Damus","display_name":"Damus App","about":"a nostr client","nip05":"_@damus.io","lud16":"tips@damus.io","website":"https://damus.io"}"""
        val fields = SearchExtractors.extract(AppDefinitionEvent("6".repeat(64), alice, 1L, emptyArray(), content, ""))
        assertEquals(
            SearchFields(
                name = "Damus",
                displayName = "Damus App",
                about = "a nostr client",
                nip05 = "_@damus.io",
                lud16 = "tips@damus.io",
                website = "https://damus.io",
            ),
            fields,
        )
    }

    @Test
    fun `git repositories route their web url to the affiliation website column`() {
        val tags = arrayOf(arrayOf("d", "repo"), arrayOf("name", "cool-repo"), arrayOf("description", "a git tool"), arrayOf("web", "https://cool.dev"))
        val fields = SearchExtractors.extract(GitRepositoryEvent("7".repeat(64), alice, 1L, tags, "", ""))
        assertEquals(SearchFields(primary = "cool-repo", secondary = "a git tool", website = "https://cool.dev"), fields)
    }

    @Test
    fun `web bookmarks route the bookmarked url to the website column`() {
        val tags = arrayOf(arrayOf("d", "example.com/article"), arrayOf("title", "Great Article"))
        val fields = SearchExtractors.extract(WebBookmarkEvent("8".repeat(64), alice, 1L, tags, "a description", ""))
        assertEquals(SearchFields(primary = "Great Article", secondary = "a description", website = "https://example.com/article"), fields)
    }

    @Test
    fun `software apps route homepage and repository urls to the website column`() {
        val tags = arrayOf(arrayOf("d", "com.example.app"), arrayOf("name", "Example App"), arrayOf("summary", "does things"), arrayOf("url", "https://example.com"), arrayOf("repository", "https://github.com/ex/app"))
        val fields = SearchExtractors.extract(SoftwareApplicationEvent("9".repeat(64), alice, 1L, tags, "", ""))
        assertEquals(SearchFields(primary = "Example App", secondary = "does things", website = "https://example.com\nhttps://github.com/ex/app"), fields)
    }

    @Test
    fun `hashtags and location are folded in systemically for every kind`() {
        val tags = arrayOf(arrayOf("title", "Sofa"), arrayOf("summary", "comfy"), arrayOf("location", "Berlin, DE"), arrayOf("t", "furniture"))
        val fields = SearchExtractors.extract(ClassifiedsEvent("a".repeat(64), alice, 1L, tags, "a used sofa", ""))
        assertEquals(
            SearchFields(primary = "Sofa", secondary = "comfy\nfurniture", text = "a used sofa", location = "Berlin, DE"),
            fields,
        )
    }

    @Test
    fun `torrents index file names in the secondary tier and trackers as website`() {
        val tags = arrayOf(arrayOf("title", "Ubuntu ISO"), arrayOf("file", "ubuntu-24.04.iso"), arrayOf("file", "readme.txt"), arrayOf("tracker", "udp://tracker.example.com:80"))
        val fields = SearchExtractors.extract(TorrentEvent("b".repeat(64), alice, 1L, tags, "linux distro", ""))
        assertEquals(
            SearchFields(primary = "Ubuntu ISO", secondary = "ubuntu-24.04.iso\nreadme.txt", text = "linux distro", website = "udp://tracker.example.com:80"),
            fields,
        )
    }

    @Test
    fun `code snippets index language and runtime keywords plus the repo url`() {
        val tags = arrayOf(arrayOf("name", "hello.py"), arrayOf("description", "prints hello"), arrayOf("l", "python"), arrayOf("extension", "py"), arrayOf("runtime", "python 3.11"), arrayOf("repo", "https://github.com/x/y"))
        val fields = SearchExtractors.extract(CodeSnippetEvent("c".repeat(64), alice, 1L, tags, "print('hello')", ""))
        assertEquals(
            SearchFields(primary = "hello.py", secondary = "prints hello\npython\npy\npython 3.11", text = "print('hello')", website = "https://github.com/x/y"),
            fields,
        )
    }

    @Test
    fun `a trusted list title fills the title column, not the body`() {
        // Upstream's `is TrustedListEvent ->` branch, seen from this side: the
        // title reaches `search_primary` and NOTHING else is indexed. Before the
        // b10be95a6e pin it landed in `text`, which cost the phrase the title
        // rung and the prefix/typo columns — the `Verified Human` regression.
        val tags =
            arrayOf(
                arrayOf("d", "tl-pin-podcaster"),
                arrayOf("title", "Podcaster"),
                arrayOf("metric", "pinned-tag-membership"),
                arrayOf("p", alice, "", "87"),
            )
        val fields = SearchExtractors.extract(UserTrustedListEvent("d".repeat(64), alice, 1L, tags, """{"members":[]}""", ""))
        assertEquals(SearchFields(primary = "Podcaster"), fields)
    }

    @Test
    fun `a contact card petname fills the title column and its topics ride the secondary`() {
        // The join policy is OURS, not upstream's: quartz hands back petname,
        // summary and the topics as a separate hashtag role, and THIS schema
        // folds hashtags into the secondary column beside the summary. So a
        // provider's petname competes on the name rung — which is the whole
        // point for a people search — and its topics stay searchable text
        // rather than becoming keywords.
        val tags =
            arrayOf(
                arrayOf("d", alice),
                arrayOf("petname", "Bramblecast"),
                arrayOf("summary", "vouched by two independent raters"),
                arrayOf("t", "podcast"),
                arrayOf("rank", "90"),
            )
        val fields = SearchExtractors.extract(UserAssertionEvent("e".repeat(64), alice, 1L, tags, "", ""))
        assertEquals(SearchFields(primary = "Bramblecast", secondary = "vouched by two independent raters\npodcast"), fields)
    }

    @Test
    fun `a contact card with only topics still indexes them`() {
        // The shape quartz's own UserAssertionEvent.build() produces: petname and
        // summary go in the NIP-44 content, so the public card carries nothing
        // but its topics. They must survive the fold into the secondary column
        // rather than collapsing the extraction to NONE.
        val tags = arrayOf(arrayOf("d", alice), arrayOf("t", "podcast"), arrayOf("t", "bitcoin"), arrayOf("rank", "90"))
        val fields = SearchExtractors.extract(UserAssertionEvent("f".repeat(64), alice, 1L, tags, "encrypted", ""))
        assertEquals(SearchFields(secondary = "podcast bitcoin"), fields)
    }

    /**
     * The `cecc3287b2` pin, seen from this side: 19 kinds that fell through
     * quartz's catch-all — which puts a whole `indexableContent()` in the body
     * tier — now split, so their titles reach `search_primary` and the title
     * band. Two of them here, one carrying its title inside a JSON blob and one
     * in tags, because a role that arrives is only useful if THIS wrapper
     * routes it to the column the schema ranks.
     */
    @Test
    fun `a marketplace stall's name fills the title column, not the body`() {
        val content = """{"id":"s1","name":"Vitor's Coffee","description":"beans from Minas","currency":"BRL"}"""
        val tags = arrayOf(arrayOf("d", "s1"), arrayOf("t", "coffee"))
        val fields = SearchExtractors.extract(StallEvent("10".repeat(32), alice, 1L, tags, content, ""))
        assertEquals(SearchFields(primary = "Vitor's Coffee", secondary = "beans from Minas\ncoffee"), fields)
    }

    @Test
    fun `a podcast episode title fills the title column, not the body`() {
        val tags = arrayOf(arrayOf("d", "ep1"), arrayOf("title", "Episode 42"), arrayOf("description", "on search"), arrayOf("t", "podcast"))
        val fields = SearchExtractors.extract(Podcasting20EpisodeEvent("11".repeat(32), alice, 1L, tags, "show notes", ""))
        assertEquals(SearchFields(primary = "Episode 42", secondary = "on search\npodcast", text = "show notes"), fields)
    }

    @Test
    fun `non-searchable kinds stay invisible`() {
        assertEquals(SearchFields.NONE, SearchExtractors.extract(Event("5".repeat(64), alice, 1L, 7, emptyArray(), "+", "")))
    }

    private companion object {
        const val OPENAGENTS_LISTING = """{"id":"cb0f3c8c64a4c0b97806758562994e421ceac48e28428a2f5aff9d628a65adcb","pubkey":"097201496ea40ca7adf5cf803910f46ea7d1ae073d52d84fe46bdf9be18b002d","created_at":1790996823,"kind":30184,"tags":[["d","explain-error-check"],["t","oa:ext:listing:v1"]],"content":"{\"v\":1,\"requires\":[],\"type\":\"listing\",\"package\":\"097201496ea40ca7adf5cf803910f46ea7d1ae073d52d84fe46bdf9be18b002d:explain-error-check\",\"state\":\"published\",\"release\":{\"id\":\"20407eadbdc045ad99f9e66e2577b025bb0a8dbcd2350fec63e04017471b36ee\",\"pubkey\":\"097201496ea40ca7adf5cf803910f46ea7d1ae073d52d84fe46bdf9be18b002d\",\"kind\":3184},\"title\":\"Explain this error (payment check)\",\"description\":\"Reads a failing command's output, finds the file and line in your project it points at, and explains the likely cause and a likely fix.\",\"meta\":{\"blobs\":[\"https://relay.openagents.com\"]}}","sig":"d55e9b26b07ad7802c4dbc2c067d49947ff2f72e5d7f584addb636ce8701724b6aa642d59fdb2ef53ebba6e4be1caadff78b6e39d15f207940155343714772fb"}"""
        const val OPENAGENTS_RELEASE = """{"id":"20407eadbdc045ad99f9e66e2577b025bb0a8dbcd2350fec63e04017471b36ee","pubkey":"097201496ea40ca7adf5cf803910f46ea7d1ae073d52d84fe46bdf9be18b002d","created_at":1790996823,"kind":3184,"tags":[["t","oa:ext:release:v1"]],"content":"{\"v\":1,\"requires\":[],\"type\":\"release\",\"package\":\"097201496ea40ca7adf5cf803910f46ea7d1ae073d52d84fe46bdf9be18b002d:explain-error-check\",\"version\":\"0.1.1\",\"manifest\":{\"digest\":\"sha256:7111701e793aa7496216716cb2343c4ae2dbdcb1feff55b1c2a21892efe87678\",\"size\":1244,\"media_type\":\"application/json\",\"schema\":\"openagents.package.v1\"}}","sig":"0bf6e7801b314c20e7d8dceef1ebeabcb30049b313e1b9a34a18bfd69a8821d3d829cafe8329f7aba21a1cf73ab864f8af102744d6b8a61ebc49cb26a384fab1"}"""
        const val OPENAGENTS_CAPABILITY = """{"id":"f48a9db3e4306797c25b0b96032fecc82b646efbe3d832a6f3de71fd4392cb10","pubkey":"4f71c67c02e9803b605ee5ad7759a3ff8dd212e4db9fcde0db8f5eeed8e3e3ae","created_at":1790568244,"kind":30180,"tags":[["d","cjtest"],["t","oa:cap:v1"],["t","oa:profile:adapter"],["t","oa:transport:nostr-cj"]],"content":"{\"v\":1,\"requires\":[\"oa-x402-v1\"],\"id\":\"4f71c67c02e9803b605ee5ad7759a3ff8dd212e4db9fcde0db8f5eeed8e3e3ae:x402/cjtest\",\"profile\":\"adapter\",\"summary\":\"a paid nostr:openagents:1 resource (x402 exact/lnbtc)\",\"input\":{\"digest\":\"sha256:d3f0fba059ab4261d970244b6e84ec893188daaea06713ea0169239d9db5e40a\",\"size\":44,\"media_type\":\"application/schema+json\"},\"output\":{\"digest\":\"sha256:d3f0fba059ab4261d970244b6e84ec893188daaea06713ea0169239d9db5e40a\",\"size\":44,\"media_type\":\"application/schema+json\"},\"effects\":{\"reads\":[],\"writes\":[],\"network\":[\"remote\"],\"process\":false,\"delegates\":false,\"spend\":false},\"minimum\":{},\"support\":{\"bounds\":{},\"cancellation\":\"unsupported\",\"idempotency\":\"none\",\"evidence\":[]},\"binding_contract\":{\"interface\":\"openagents.x402.native.v1\",\"transport\":\"nostr-cj\",\"operations\":[\"cjtest\"],\"remote\":{\"worker\":\"4f71c67c02e9803b605ee5ad7759a3ff8dd212e4db9fcde0db8f5eeed8e3e3ae\",\"relays\":[\"wss://relay.openagents.com\"]},\"x402\":{\"v\":\"openagents.x402-discovery.v1\",\"protocol\":\"x402-v2\",\"scheme\":\"exact\",\"asset\":\"BTC\",\"method\":\"bolt11\",\"flow\":\"upfront\",\"bindings\":[\"nostr:openagents:1\"],\"receivers\":[{\"network\":\"lnbtc:000000000933ea01ad0ee984209779ba\",\"pay_to\":\"0234ec9c1d85794e8b7f0aae04a1f257118aa267eb1c2ed8f58f7f6619f9a2ee0a\"}],\"merchant\":\"cjtest\",\"recovery\":\"native-record-v1\",\"recovery_contract\":null}}}","sig":"2361732a79751fce86ce5b9e6db7ed94e3ca56836392c49eb89a3b7e7399e896e7b122d95c5b13352c0d202551bcf0724b3ccf2ad531cb517c10bac00c7b1c04"}"""
    }
}

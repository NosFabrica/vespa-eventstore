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
package com.nosfabrica.vespa.eventstore.engine.app

/**
 * How the deployed schema keeps the event id in memory. `event.sd` ships [LONGS]; the other two are
 * that file with a few passages put back ([on]), for a cluster that holds documents written before it.
 *
 * MOVING A CLUSTER THAT HOLDS DOCUMENTS TAKES ALL FOUR, in order:
 *  - [STRING] to [BOTH] deploys the words. Vespa derives a field when a document is written, not when
 *    the field is deployed, so the stored ones get theirs by a backfill
 *    ([com.nosfabrica.vespa.eventstore.engine.client.IdWordsBackfill]).
 *  - [BOTH] to [READY], once no document lacks them, has every client match by the words.
 *  - [READY] to [LONGS] drops the string id. Its content nodes take a schema a moment before the
 *    query container does, and a query by string that arrives in between is answered with no hits and
 *    no error (measured, `IdWordsMigrationIT`): hence the step before, after which nobody sends one.
 *
 * `SchemaDeployer` refuses a step out of order, and takes the last two by itself when asked for
 * [LONGS]. The operator's side is in `docs/upgrading.md`.
 */
enum class IdForm {
    /** The 64-character string attribute, as every schema had it before the words. About 104 bytes a document. */
    STRING,

    /** The string attribute AND the words, matched by the string while documents without words remain. Costs both. */
    BOTH,

    /** [BOTH], matched by the words. */
    READY,

    /** The four words, `id` itself read from the document store. About 59 bytes a document. */
    LONGS,
    ;

    /** [eventSd], the shipped schema, in this form. */
    internal fun on(eventSd: String): String {
        if (this == LONGS) return eventSd

        // A passage that moved must fail the deploy, not ship a schema half in one form.
        fun String.swap(
            shipped: String,
            wanted: String,
            times: Int = 1,
        ): String {
            val found = split(shipped).size - 1
            check(found == times) { "event.sd holds the id passage below $found time(s), not $times: $name cannot be written\n$shipped" }
            return replace(shipped, wanted)
        }

        if (this != STRING) {
            // Whatever either schema's queries read is here, so neither rollout has a moment without it.
            val both =
                eventSd
                    .swap(ID_STORED, ID_ATTRIBUTE_NAMED)
                    .swap(SUMMARY_WORDS, "summary id {}\n        $SUMMARY_WORDS", 3)
                    .swap(WEIGHT_SUM, "rawScore(pubkey) + rawScore(id) + rawScore(id_hi)", 2)
            return if (this == BOTH) both.swap(ALIAS, "") else both
        }
        val stringId = eventSd.swap(ID_STORED, ID_ATTRIBUTE).swap(SUMMARY_WORDS, "summary id {}\n", 3).swap("rawScore(id_hi)", "rawScore(id)", 3)
        val from = stringId.indexOf(WORDS_BEGIN)
        val to = stringId.indexOf(WORDS_END)
        check(from in 0 until to) { "event.sd does not mark its id words with '$WORDS_BEGIN' and '$WORDS_END'" }
        return stringId.removeRange(from, to + WORDS_END.length)
    }

    companion object {
        /** Env var choosing the form a deploy ships: `string`, `both`, `ready` or `longs`. Unset keeps the serving one, and [LONGS] on a Vespa holding nothing. */
        const val ENV = "VESPA_ID_FORM"

        /** The YQL where of the documents that have no words. The leading `true` is what the negation subtracts from. */
        const val WITHOUT_WORDS = "true and !(range(id_hi, -Infinity, Infinity))"

        /** The form [raw] names, whatever its case; null when it names none. */
        fun parse(raw: String): IdForm? = entries.firstOrNull { it.name.equals(raw.trim(), ignoreCase = true) }

        /** The form [ENV]'s value [raw] asks for, null when unset; refused when it names none, since it decides what a deploy drops. */
        fun ofEnv(raw: String?): IdForm? = raw?.takeIf { it.isNotBlank() }?.let { requireNotNull(parse(it)) { "$ENV='$it' is not one of string, both, ready, longs" } }

        /** The form an `event.sd` is in, by what it declares. */
        fun of(eventSd: String): IdForm {
            val lines =
                eventSd
                    .lineSequence()
                    .map { it.trim() }
                    .filterNot { it.startsWith("#") }
                    .toList()
            return when {
                lines.any { it == ALIAS.trim() } -> if (lines.any { it == STRING_ALIAS }) READY else LONGS
                lines.any { it.startsWith("field id_hi ") } -> BOTH
                else -> STRING
            }
        }

        private const val ID_STORED = "field id type string {\n            indexing: summary\n            match { cased }\n        }"

        private const val ID_ATTRIBUTE =
            "field id type string {\n            indexing: attribute | summary\n            attribute: fast-search\n            match { cased }\n            dictionary { hash }\n        }"

        private const val STRING_ALIAS = "alias: id_string"

        /** With the alias that makes a query for it fail once it is gone (`IdWords.STRING_KEY`). */
        private val ID_ATTRIBUTE_NAMED = ID_ATTRIBUTE.removeSuffix("        }") + "            $STRING_ALIAS\n        }"

        private const val WEIGHT_SUM = "rawScore(pubkey) + rawScore(id_hi)"

        private const val SUMMARY_WORDS = "summary id_hi {}\n        summary id_1 {}\n        summary id_2 {}\n        summary id_3 {}\n"

        private const val ALIAS = "        alias: id_key\n"

        private const val WORDS_BEGIN = "# id-words-begin"

        private const val WORDS_END = "# id-words-end"
    }
}

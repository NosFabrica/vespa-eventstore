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
package com.nosfabrica.vespa.eventstore.engine

import com.nosfabrica.vespa.eventstore.engine.app.IdForm
import com.nosfabrica.vespa.eventstore.engine.query.IdWords
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put

/**
 * The id-word half of the YQL the client sends ([IdWords]), read back into the hex ids it was built
 * from, so [MockYql] and every test asserting on a request read one spelling whichever form the
 * schema is in. Strict: a clause that is not exactly what the client writes is left as it is, and
 * [MockYql] then refuses it.
 *
 * The words sent are the first and the last, so an id is completed from the [stored] ones; one that is
 * stored nowhere has zeros between, which matches nothing just as it did.
 */
internal object MockIdWords {
    private val STRING_MATCH = Regex("""\bid in \("[0-9a-f]{64}"|\bdotProduct\(id, |\bid contains \(\{prefix:true\}"|\bgroup\(id\)""")

    private val IN = Regex("""\(id_key in \(([-0-9L, ]+)\) and id_3 in \(([-0-9L, ]+)\)\)""")
    private val DOT = Regex("""\(dotProduct\(id_key, \{([^}]*)\}\) and id_3 in \(([-0-9L, ]+)\)\)""")
    private val WEIGHT = Regex(""""(-?\d+)": (-?\d+)""")
    private val PREFIX = Regex("""\((?:(?:id_key|id_[123]) = -?\d+L(?: and )?)*(?:range\((?:id_key|id_[123]), -?\d+L, -?\d+L\))?\)""")
    private val WORD = Regex("""= (-?\d+)L|, (-?\d+)L, (-?\d+)L\)""")

    private val GROUP_WORDS = IdWords.FIELDS.foldRight("output(count())") { field, inner -> "all(group($field) each($inner))" }
    private const val HAS_STRING = " and !(id_string contains \"-\")"
    private const val HAS_WORDS = " and !(id_key = -9223372036854775808L)"

    fun matchesByString(yql: String): Boolean = STRING_MATCH.containsMatchIn(yql)

    /** The name in [yql] a schema in [form] does not declare, which real Vespa answers with a 400; null when it declares all. */
    fun undeclared(
        yql: String,
        form: IdForm,
    ): String? =
        when {
            IdWords.KEY in yql && form != IdForm.LONGS && form != IdForm.READY -> IdWords.KEY
            IdWords.STRING_KEY in yql && form != IdForm.BOTH && form != IdForm.READY -> IdWords.STRING_KEY
            else -> null
        }

    /** [yql] naming ids by [IdWords.KEY], as the client built it before the rewrite. */
    fun toHex(
        yql: String,
        stored: () -> List<String>,
    ): String {
        val byEnds by lazy { stored().associateBy { it.take(16) + it.takeLast(16) } }

        fun id(
            hi: String,
            last: String,
        ): String = byEnds[hex(hi) + hex(last)] ?: (hex(hi) + "0".repeat(32) + hex(last))

        return yql
            .replace("$HAS_WORDS limit 0", " limit 0")
            .replace("$HAS_STRING limit 0", " limit 0")
            .replace(IdWords.STRING_KEY, "id")
            .replace(IN) { m ->
                val (hi, next) = m.destructured
                hi.split(", ").zip(next.split(", ")).joinToString(", ", "id in (", ")") { (a, b) -> "\"${id(a, b)}\"" }
            }.replace(DOT) { m ->
                val (weights, next) = m.destructured
                WEIGHT
                    .findAll(weights)
                    .toList()
                    .zip(next.split(", "))
                    .joinToString(", ", "dotProduct(id, {", "})") { (w, b) -> "\"${id(w.groupValues[1], b)}\": ${w.groupValues[2]}" }
            }.replace(PREFIX) { m -> if (IdWords.KEY in m.value) "id contains ({prefix:true}\"${prefix(m.value)}\")" else m.value }
            .replace(GROUP_WORDS, IdWords.GROUP_ID)
    }

    private fun hex(word: String): String = "%016x".format(word.removeSuffix("L").toLong())

    private fun prefix(clause: String): String =
        WORD.findAll(clause).joinToString("") { m ->
            val (whole, lo, hi) = m.destructured
            if (whole.isNotEmpty()) hex(whole) else hex(lo).commonPrefixWith(hex(hi))
        }

    /** The select list the client writes for an id class, which it sends as `*`. */
    fun selecting(
        yql: String,
        summaryClass: String?,
    ): String {
        val fields =
            when (summaryClass) {
                "dedup" -> "id"
                "idtime" -> "id, created_at"
                "idtimetag" -> "id, created_at, tag_index"
                else -> return yql
            }
        return yql.replaceFirst("select * from event ", "select $fields from event ")
    }

    /** [fields] of an attribute-only class with the id as [form] keeps it. */
    fun stored(
        fields: JsonObject,
        form: IdForm,
    ): JsonObject {
        val id = (fields["id"] as? JsonPrimitive)?.content
        if (form != IdForm.LONGS || id == null) return fields
        return JsonObject(words(id) + (fields - "id"))
    }

    private fun words(id: String): Map<String, JsonElement> = IdWords.FIELDS.withIndex().associate { (i, f) -> f to JsonPrimitive(IdWords.word(id, i)) }

    /** The grouplists real Vespa nests under a `created_at` group when [ids] are grouped by word. */
    fun grouped(ids: List<String>): JsonObject = grouped(ids, 0)

    private fun grouped(
        ids: List<String>,
        i: Int,
    ): JsonObject =
        buildJsonObject {
            put("id", "grouplist:${IdWords.FIELDS[i]}")
            put("label", IdWords.FIELDS[i])
            put(
                "children",
                JsonArray(
                    ids.groupBy { IdWords.word(it, i) }.map { (word, under) ->
                        buildJsonObject {
                            put("id", "group:long:$word")
                            put("value", word.toString())
                            if (i == IdWords.FIELDS.lastIndex) {
                                put("fields", buildJsonObject { put("count()", under.size) })
                            } else {
                                put("children", JsonArray(listOf(grouped(under, i + 1))))
                            }
                        }
                    },
                ),
            )
        }
}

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
package com.nosfabrica.vespa.eventstore.negentropy

import com.vitorpamplona.negentropy.Negentropy
import com.vitorpamplona.negentropy.storage.Bound
import com.vitorpamplona.negentropy.storage.HashedByteArray
import com.vitorpamplona.negentropy.storage.IStorage
import com.vitorpamplona.negentropy.storage.Id
import com.vitorpamplona.negentropy.storage.PrefixSumStorageVector
import com.vitorpamplona.negentropy.storage.StorageUnit
import kotlin.random.Random
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

/** [PackedNegentropyStorage] held to the library's own vector: same input, same answer to every question. */
class PackedNegentropyStorageTest {
    private class Item(
        val at: Long,
        val id: ByteArray,
    )

    /** Sizes on and around every boundary the layout has: a group of 16, a chunk of 1,024. */
    private val sizes = listOf(0, 1, 2, 15, 16, 17, 31, 32, 33, 65, 1_000, 1_023, 1_024, 1_025, 2_048, 2_081, 5_000)

    /** Each a way of drawing one timestamp and one id. */
    private val shapes: Map<String, (Random) -> Item> =
        mapOf(
            "spread over a month" to { r -> Item(1_790_000_000L + r.nextLong(2_600_000), r.nextBytes(32)) },
            "a few seconds, so most tie" to { r -> Item(1_790_000_000L + r.nextLong(3), r.nextBytes(32)) },
            "one second, ids alike to the last bytes" to { r -> Item(7, ByteArray(32) { if (it < 29) 0x7f else r.nextInt().toByte() }) },
            "ids that carry and sort as negative bytes" to { r -> Item(r.nextLong(50), ByteArray(32) { if (r.nextInt(8) == 0) r.nextInt().toByte() else -1 }) },
            "any timestamp, past 2^63 too" to { r -> Item(r.nextLong(), r.nextBytes(32)) },
        )

    private fun items(
        size: Int,
        random: Random,
        draw: (Random) -> Item,
    ): List<Item> {
        val seen = HashSet<HashedByteArray>()
        return generateSequence { draw(random) }.filter { seen.add(HashedByteArray(it.id)) }.take(size).toList()
    }

    private fun List<Item>.into(storage: IStorage): IStorage {
        forEachIndexed { i, it -> if (i % 2 == 0) storage.insert(it.at, Id(it.id)) else storage.insert(it.at, Id(it.id).toHexString()) }
        storage.seal()
        return storage
    }

    private fun eachPair(check: (label: String, items: List<Item>, packed: IStorage, library: IStorage, random: Random) -> Unit) {
        for ((shape, draw) in shapes) {
            for (size in sizes) {
                val random = Random(size * 31 + shape.hashCode())
                val items = items(size, random, draw)
                check("$size, $shape", items, items.into(PackedNegentropyStorage()), items.into(PrefixSumStorageVector()), random)
            }
        }
    }

    private fun StorageUnit.told() = timestamp to id.toHexString()

    /** Two indices of [size] in order, often at a boundary of the layout. */
    private fun range(
        size: Int,
        random: Random,
    ): Pair<Int, Int> {
        fun index() = if (random.nextBoolean()) random.nextInt(size + 1) else (random.nextInt(size / 16 + 1) * 16 + random.nextInt(-1, 2)).coerceIn(0, size)
        val a = index()
        val b = index()
        return minOf(a, b) to maxOf(a, b)
    }

    @Test
    fun `the items come out in the library's order`() =
        eachPair { label, _, packed, library, random ->
            assertEquals(library.size(), packed.size(), label)
            assertEquals(library.map { it.told() }, packed.map { it.told() }, label)
            assertEquals(library.map { it.told() }, (0 until packed.size()).map { packed.getItem(it).told() }, label)
            repeat(20) {
                val (begin, end) = range(packed.size(), random)
                assertEquals(library.map(begin, end) { it.told() }, packed.map(begin, end) { it.told() }, "$label [$begin, $end)")
                assertEquals(buildList { library.forEach(begin, end) { add(it.told()) } }, buildList { packed.forEach(begin, end) { add(it.told()) } }, "$label [$begin, $end)")
                val stop = begin + 5

                fun walked(storage: IStorage) =
                    buildList {
                        storage.iterate(begin, end) { item, index ->
                            add(index to item.told())
                            index < stop
                        }
                    }
                assertEquals(walked(library), walked(packed), "$label [$begin, $end)")
            }
        }

    @Test
    fun `every range has the library's fingerprint`() =
        eachPair { label, _, packed, library, random ->
            val whole = 0 to packed.size()
            for ((begin, end) in listOf(whole) + List(300) { range(packed.size(), random) }) {
                assertContentEquals(library.fingerprint(begin, end).bytes, packed.fingerprint(begin, end).bytes, "$label [$begin, $end)")
            }
        }

    @Test
    fun `a bound lands on the library's index, whatever its prefix and range`() =
        eachPair { label, items, packed, library, random ->
            fun bound(): Bound {
                val item = items.randomOrNull(random)
                val at = if (item == null || random.nextInt(4) == 0) random.nextLong() else item.at + random.nextLong(-1, 2)
                val prefix = (if (item == null || random.nextInt(4) == 0) random.nextBytes(32) else item.id).copyOf(random.nextInt(33))
                // A prefix one off an id's own, and one ending in the zeros a short prefix is padded with.
                if (prefix.isNotEmpty() && random.nextInt(3) == 0) prefix[prefix.lastIndex]++
                if (prefix.isNotEmpty() && random.nextInt(5) == 0) prefix[prefix.lastIndex] = 0
                return Bound(at, HashedByteArray(prefix))
            }
            for (bound in listOf(Bound(Bound.INFINITY), Bound(0)) + List(300) { bound() }) {
                val (begin, end) = range(packed.size(), random)
                for ((from, to) in listOf(0 to packed.size(), begin to end)) {
                    assertEquals(library.indexAtOrBeforeBound(bound, from, to), packed.indexAtOrBeforeBound(bound, from, to), "$label ${bound.timestamp}/${bound.prefix.toHexString()} [$from, $to)")
                }
            }
        }

    @Test
    fun `an id is found at the library's timestamp, sealed or not`() =
        eachPair { label, items, packed, library, random ->
            val asked = items.shuffled(random).take(20).map { Id(it.id) } + Id(random.nextBytes(32))
            for (id in asked) assertEquals(library.findTimestamp(id), packed.findTimestamp(id), label)
            assertEquals(-1, packed.findTimestamp(asked.last()), label)
        }

    /** One reconcile to its end: every message either side sent, and what the initiator learned. */
    private fun reconcile(
        initiator: IStorage,
        responder: IStorage,
        frameSizeLimit: Long,
    ): List<String> =
        buildList {
            val asking = Negentropy(initiator, frameSizeLimit)
            val answering = Negentropy(responder, frameSizeLimit)
            var message: ByteArray? = asking.initiate()
            while (message != null) {
                add(HashedByteArray(message).toHexString())
                val answer = answering.reconcile(message)
                add(HashedByteArray(answer.msg!!).toHexString())
                val learned = asking.reconcile(answer.msg!!)
                addAll(learned.sendIds.map { "have ${it.toHexString()}" })
                addAll(learned.needIds.map { "need ${it.toHexString()}" })
                message = learned.msg
            }
        }

    @Test
    fun `a whole reconcile sends the same bytes on either side`() {
        for ((shape, draw) in shapes) {
            for ((size, frame) in listOf(0 to 0L, 40 to 0L, 3_000 to 0L, 20_000 to 0L, 20_000 to 4_096L)) {
                val random = Random(size + shape.hashCode())
                val all = items(size, random, draw)
                for (missing in listOf(0.0, 0.001, 0.3)) {
                    val mine = all.filter { random.nextDouble() >= missing }
                    val theirs = all.filter { random.nextDouble() >= missing }
                    val expected = reconcile(mine.into(PrefixSumStorageVector()), theirs.into(PrefixSumStorageVector()), frame)
                    assertEquals(expected, reconcile(mine.into(PackedNegentropyStorage()), theirs.into(PackedNegentropyStorage()), frame), "$size, $shape, $missing missing, frame $frame")
                    val held = mine.map { Id(it.id).toHexString() }.toSet()
                    val other = theirs.map { Id(it.id).toHexString() }.toSet()
                    assertEquals(other - held, expected.filter { it.startsWith("need ") }.map { it.removePrefix("need ") }.toSet(), "the reconcile found every difference")
                }
            }
        }
    }

    @Test
    fun `a sealed set of any size costs under 48 bytes an id`() =
        eachPair { label, items, packed, _, _ ->
            // The first group's sum is all a set of a few ids has over its records.
            assertTrue((packed as PackedNegentropyStorage).heldBytes <= 32 + 48L * items.size, "$label: ${packed.heldBytes} bytes")
        }

    @Test
    fun `an item inserted twice fails the seal, an id at two times does not`() {
        val id = Id(ByteArray(32) { 9 })
        for (storage in listOf(PackedNegentropyStorage(), PrefixSumStorageVector())) {
            repeat(3) { storage.insert(it.toLong(), id) }
            storage.seal()
            assertEquals(3, storage.size())
            assertEquals(0, storage.findTimestamp(id))
            storage.unseal()
            storage.insert(1, id)
            assertEquals("duplicate item inserted", assertFailsWith<IllegalStateException> { storage.seal() }.message)
        }
    }

    @Test
    fun `it refuses what the library refuses, with its words`() {
        fun refusals(storage: IStorage): List<String?> {
            fun refusal(ask: () -> Any?) = runCatching(ask).exceptionOrNull()?.let { "${it::class.simpleName}: ${it.message}" }
            val id = Id(ByteArray(32) { 1 })
            val unsealed = listOf<() -> Any?>({ storage.getItem(0) }, { storage.map { it } }, { storage.map(0, 1) { it } }, { storage.forEach(0, 1) {} }, { storage.iterate(0, 1) { _, _ -> true } }, { storage.indexAtOrBeforeBound(Bound(1), 0, 1) }, { storage.fingerprint(0, 2) })
            val sizes = listOf<() -> Any?>({ storage.insert(1, "ab") }, { storage.insert(1, Id(ByteArray(31), ignoreCheck = true)) })
            storage.insert(1, id)
            val before = (unsealed + sizes).map(::refusal)
            storage.seal()
            val sealed = listOf<() -> Any?>({ storage.insert(2, id) }, { storage.insert(2, id.toHexString()) }, { storage.map(0, 2) { it } }, { storage.map(1, 0) { it } }, { storage.forEach(0, 2) {} }, { storage.iterate(0, 2) { _, _ -> true } }, { storage.indexAtOrBeforeBound(Bound(1), 0, 2) }, { storage.fingerprint(0, 2) }, { storage.fingerprint(1, 0) }, { storage.fingerprint(-1, 0) })
            return before + sealed.map(::refusal)
        }
        val packed = refusals(PackedNegentropyStorage())
        assertEquals(refusals(PrefixSumStorageVector()), packed)
        assertTrue(packed.none { it == null }, "$packed")
    }

    @Test
    fun `an index past the end is refused, and so is a fingerprint before the seal`() {
        for (storage in listOf(PackedNegentropyStorage(), PrefixSumStorageVector())) {
            repeat(1_024) { storage.insert(it.toLong(), Id(ByteArray(32) { 1 })) }
            assertFailsWith<Exception> { storage.fingerprint(0, 1_024) }
            storage.seal()
            assertFailsWith<IndexOutOfBoundsException> { storage.getItem(1_024) }
            assertFailsWith<IndexOutOfBoundsException> { storage.getItem(-1) }
        }
    }

    @Test
    fun `an id that is not hex is refused and leaves nothing behind`() {
        val storage = PackedNegentropyStorage()
        storage.insert(1, "AB".repeat(32))
        for (bad in listOf("g", "/", ":", "@", "`", "\u00e9", "\uff11")) {
            assertFailsWith<IllegalArgumentException> { storage.insert(2, "0".repeat(63) + bad) }
        }
        storage.seal()
        assertEquals(listOf(1L to "ab".repeat(32)), storage.map { it.told() })
    }

    @Test
    fun `an unsealed storage takes more and seals again`() =
        eachPair { label, items, packed, library, random ->
            val more = items(700, random, shapes.values.first())
            for (storage in listOf(packed, library)) {
                storage.unseal()
                more.into(storage)
            }
            assertEquals(items.size + 700, packed.size(), label)
            assertEquals(library.map { it.told() }, packed.map { it.told() }, label)
            assertContentEquals(library.fingerprint(0, library.size()).bytes, packed.fingerprint(0, packed.size()).bytes, label)
        }
}

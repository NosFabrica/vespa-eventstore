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

import com.vitorpamplona.negentropy.fingerprint.Fingerprint
import com.vitorpamplona.negentropy.fingerprint.FingerprintCalculator
import com.vitorpamplona.negentropy.storage.Bound
import com.vitorpamplona.negentropy.storage.IStorage
import com.vitorpamplona.negentropy.storage.Id
import com.vitorpamplona.negentropy.storage.StorageUnit
import java.lang.invoke.MethodHandles
import java.nio.ByteOrder
import java.util.Objects

/**
 * The sealed set one NEG-OPEN reconciles against, at 42 bytes an id: what a relay holds for every
 * session a peer leaves open. It answers exactly as the negentropy library's `PrefixSumStorageVector`
 * does (`PackedNegentropyStorageTest` holds the two side by side), which costs 72 bytes an id and,
 * on G1, up to 113.
 *
 * Three things make the difference:
 *
 * - **Sparse sums.** The library keeps the running 256-bit sum of the ids before EVERY id, 32 bytes
 *   each, so a range fingerprint is one subtraction. Here one is kept per [GROUP] ids and the few
 *   ids between it and the asked index are added back: at most [GROUP] / 2 at either end, which is
 *   less work than the SHA-256 each fingerprint ends in.
 * - **Chunks.** Everything sits in arrays of [CHUNK] ids. One flat array per column is a humongous
 *   object to G1 from half a region up, and each takes whole regions: the 640 KB id column of a
 *   20,000-id set occupied 1 MB. Chunks also grow without copying what is already there.
 * - **Sorted in place.** [seal] moves the records along the sort's cycles instead of gathering them
 *   into a second set of arrays, so building peaks at the set plus 8 bytes an id.
 *
 * A record is five longs: the timestamp, then the id as four big-endian words, so the byte order an
 * id sorts in is unsigned word order. Each group is headed by its sum, four little-endian words.
 *
 * Sealed, it is only read, so any number of sessions may share one; nothing here is a shared scratch
 * buffer. Not thread-safe before that.
 */
internal class PackedNegentropyStorage : IStorage {
    private var chunks = emptyArray<LongArray>()
    private var count = 0
    private var sealed = false

    /** The sum of every id: the one sum with no group after it to head. */
    private val total = LongArray(SUM)

    override fun insert(
        timestamp: Long,
        idHex: String,
    ) {
        check(!sealed) { "already sealed" }
        require(idHex.length == Id.SIZE * 2) { "Id with invalid size. Expected ${Id.SIZE * 2} hex chars, found ${idHex.length}" }
        // Decoded before the slot is taken: an id that is not hex leaves no record behind.
        val a = wordOf(idHex, 0)
        val b = wordOf(idHex, 16)
        val c = wordOf(idHex, 32)
        val d = wordOf(idHex, 48)
        append(timestamp, a, b, c, d)
    }

    override fun insert(
        timestamp: Long,
        id: Id,
    ) {
        check(!sealed) { "already sealed" }
        val bytes = id.bytes
        require(bytes.size == Id.SIZE) { "Id with invalid size. Expected ${Id.SIZE}, found ${bytes.size}" }
        append(timestamp, wordOf(bytes, 0), wordOf(bytes, 8), wordOf(bytes, 16), wordOf(bytes, 24))
    }

    private fun append(
        timestamp: Long,
        a: Long,
        b: Long,
        c: Long,
        d: Long,
    ) {
        val chunk = chunkFor(count)
        val at = offsetOf(count)
        chunk[at] = timestamp
        chunk[at + 1] = a
        chunk[at + 2] = b
        chunk[at + 3] = c
        chunk[at + 4] = d
        count++
    }

    /** The chunk record [index] goes to, with room for it: the first one doubles, so a small set stays small; the rest are made whole. */
    private fun chunkFor(index: Int): LongArray {
        val c = index ushr CHUNK_SHIFT
        if (c >= chunks.size) chunks = chunksOfSize(maxOf(1, c * 2))
        val held = chunks[c]
        if (offsetOf(index) + RECORD > held.size) chunks[c] = held.copyOf(if (c == 0) (held.size * 2).coerceIn(GROUP_LONGS, CHUNK_LONGS) else CHUNK_LONGS)
        return chunks[c]
    }

    /** The chunks there are, in an array for [size]; the ones to come are empty. */
    private fun chunksOfSize(size: Int): Array<LongArray> = Array(size) { if (it < chunks.size) chunks[it] else NONE }

    /** What the arrays hold, for the tests that hold it to its budget. */
    internal val heldBytes: Long get() = chunks.sumOf { it.size.toLong() * Long.SIZE_BYTES }

    override fun seal() {
        sealed = true
        moveInto(sortedOrder())
        // The last chunk ends with its last record.
        chunks = chunksOfSize((count + CHUNK - 1) ushr CHUNK_SHIFT)
        if (count > 0) chunks[chunks.lastIndex] = chunks.last().copyOf(offsetOf(count - 1) + RECORD)
        sumGroups()
        // After the sort equal items are neighbours.
        for (i in 1 until count) check(compareRecords(i - 1, i) != 0) { "duplicate item inserted" }
    }

    override fun unseal() {
        sealed = false
    }

    override fun size() = count

    override fun getItem(index: Int): StorageUnit {
        checkSealed()
        return unitAt(Objects.checkIndex(index, count))
    }

    override fun <T> map(run: (StorageUnit) -> T): List<T> {
        checkSealed()
        return List(count) { run(unitAt(it)) }
    }

    override fun <T> map(
        begin: Int,
        end: Int,
        run: (StorageUnit) -> T,
    ): List<T> {
        checkSealed()
        checkBounds(begin, end)
        return List(end - begin) { run(unitAt(begin + it)) }
    }

    override fun forEach(
        begin: Int,
        end: Int,
        run: (StorageUnit) -> Unit,
    ) {
        checkSealed()
        checkBounds(begin, end)
        for (i in begin until end) run(unitAt(i))
    }

    override fun iterate(
        begin: Int,
        end: Int,
        shouldContinue: (StorageUnit, Int) -> Boolean,
    ) {
        checkSealed()
        checkBounds(begin, end)
        for (i in begin until end) {
            if (!shouldContinue(unitAt(i), i)) break
        }
    }

    /** A walk, sealed or not, and the first of several timestamps for one id; -1 for an id not held. */
    override fun findTimestamp(id: Id): Long {
        val a = wordOf(id.bytes, 0)
        val b = wordOf(id.bytes, 8)
        val c = wordOf(id.bytes, 16)
        val d = wordOf(id.bytes, 24)
        for (i in 0 until count) {
            val chunk = chunkOf(i)
            val at = offsetOf(i)
            if (chunk[at + 1] == a && chunk[at + 2] == b && chunk[at + 3] == c && chunk[at + 4] == d) return chunk[at]
        }
        return -1
    }

    /**
     * The first index in [begin, end) whose item is not before [bound], or [end]. The bound's prefix
     * is compared padded with zeros to a whole id: no id sorts between the two, so the first item at
     * or after one is the first at or after the other.
     */
    override fun indexAtOrBeforeBound(
        bound: Bound,
        begin: Int,
        end: Int,
    ): Int {
        checkSealed()
        checkBounds(begin, end)
        val prefix = bound.prefix.bytes.let { if (it.size == Id.SIZE) it else it.copyOf(Id.SIZE) }
        val a = wordOf(prefix, 0)
        val b = wordOf(prefix, 8)
        val c = wordOf(prefix, 16)
        val d = wordOf(prefix, 24)
        var low = begin
        var high = end
        while (low < high) {
            val mid = (low + high) ushr 1
            if (compareTo(mid, bound.timestamp, a, b, c, d) < 0) low = mid + 1 else high = mid
        }
        return low
    }

    override fun fingerprint(
        begin: Int,
        end: Int,
    ): Fingerprint {
        check(begin in 0..end && end <= count) { "bad range" }
        if (begin == end) return FingerprintCalculator.ZERO_RANGE_FINGERPRINT
        checkSealed()
        val sum = LongArray(SUM)
        if (end - begin <= GROUP) {
            // No sum is nearer to both ends than they are to each other.
            for (i in begin until end) addId(sum, i)
        } else {
            sumBefore(end, sum)
            val before = LongArray(SUM)
            sumBefore(begin, before)
            subtract(sum, before)
        }
        return FingerprintCalculator.fingerprintOf(littleEndian(sum), end - begin)
    }

    // ---- the records ---------------------------------------------------------

    private fun chunkOf(index: Int): LongArray = chunks[index ushr CHUNK_SHIFT]

    /** Where record [index] starts in its chunk: past the groups before it, their sums and its own group's. */
    private fun offsetOf(index: Int): Int {
        val inChunk = index and (CHUNK - 1)
        return ((inChunk ushr GROUP_SHIFT) + 1) * SUM + inChunk * RECORD
    }

    /** Where the sum heading record [index]'s group starts in its chunk. */
    private fun sumOffsetOf(index: Int): Int = ((index and (CHUNK - 1)) ushr GROUP_SHIFT) * GROUP_LONGS

    private fun timestampOf(index: Int): Long = chunkOf(index)[offsetOf(index)]

    private fun unitAt(index: Int): StorageUnit {
        val chunk = chunkOf(index)
        val at = offsetOf(index)
        val id = ByteArray(Id.SIZE)
        for (word in 0 until ID_WORDS) BIG_ENDIAN.set(id, word * Long.SIZE_BYTES, chunk[at + 1 + word])
        return StorageUnit(chunk[at], Id(id))
    }

    /** Timestamps are unsigned: the library's bound past every item is 2^64 - 1. */
    private fun compareTo(
        index: Int,
        timestamp: Long,
        a: Long,
        b: Long,
        c: Long,
        d: Long,
    ): Int {
        val chunk = chunkOf(index)
        val at = offsetOf(index)
        return when {
            chunk[at] != timestamp -> java.lang.Long.compareUnsigned(chunk[at], timestamp)
            chunk[at + 1] != a -> java.lang.Long.compareUnsigned(chunk[at + 1], a)
            chunk[at + 2] != b -> java.lang.Long.compareUnsigned(chunk[at + 2], b)
            chunk[at + 3] != c -> java.lang.Long.compareUnsigned(chunk[at + 3], c)
            else -> java.lang.Long.compareUnsigned(chunk[at + 4], d)
        }
    }

    private fun compareRecords(
        x: Int,
        y: Int,
    ): Int {
        val chunk = chunkOf(y)
        val at = offsetOf(y)
        return compareTo(x, chunk[at], chunk[at + 1], chunk[at + 2], chunk[at + 3], chunk[at + 4])
    }

    // ---- sealing -------------------------------------------------------------

    /**
     * The record each sorted position takes, in the low [INDEX_BITS] of each long. Above them goes
     * the timestamp less the oldest, so sorting the longs sorts by time without touching a record;
     * then the ids within a second. Timestamps too far apart for that (one event dated past 2106 can
     * do it) are compared record by record.
     */
    private fun sortedOrder(): LongArray {
        val order = LongArray(count) { it.toLong() }
        if (count < 2) return order
        var oldest = timestampOf(0)
        var newest = oldest
        for (i in 1 until count) {
            val timestamp = timestampOf(i)
            if (less(timestamp, oldest)) oldest = timestamp
            if (less(newest, timestamp)) newest = timestamp
        }
        if (less(MAX_SPAN, newest - oldest)) {
            sortRun(order, LongArray(count), 0, count)
            return order
        }
        for (i in 0 until count) order[i] = ((timestampOf(i) - oldest) shl INDEX_BITS) or i.toLong()
        order.sort()
        sortWithinSeconds(order)
        return order
    }

    private fun sortWithinSeconds(order: LongArray) {
        var scratch = LongArray(0)
        var begin = 0
        while (begin < count) {
            val second = order[begin] ushr INDEX_BITS
            var end = begin + 1
            while (end < count && order[end] ushr INDEX_BITS == second) end++
            if (end - begin > INSERTION_RUN && scratch.size < end - begin) scratch = LongArray(end - begin)
            sortRun(order, scratch, begin, end)
            begin = end
        }
    }

    /**
     * Sorts [begin, end) of [order] by its records, with [scratch] for as many. Insertion for a short
     * run, merges for a long one: a merge sort's worst case is its usual one, and who signs the
     * events picks the second they share and, to a degree, their ids.
     */
    private fun sortRun(
        order: LongArray,
        scratch: LongArray,
        begin: Int,
        end: Int,
    ) {
        if (end - begin <= INSERTION_RUN) {
            for (i in begin + 1 until end) {
                val entry = order[i]
                var j = i - 1
                while (j >= begin && compareRecords(indexIn(order[j]), indexIn(entry)) > 0) {
                    order[j + 1] = order[j]
                    j--
                }
                order[j + 1] = entry
            }
            return
        }
        val mid = (begin + end) ushr 1
        sortRun(order, scratch, begin, mid)
        sortRun(order, scratch, mid, end)
        order.copyInto(scratch, 0, begin, mid)
        val lefts = mid - begin
        var left = 0
        var right = mid
        var at = begin
        while (left < lefts) {
            order[at++] = if (right < end && compareRecords(indexIn(order[right]), indexIn(scratch[left])) < 0) order[right++] else scratch[left++]
        }
    }

    /** Puts the record [order] names at each position there, one held aside per cycle. Uses [order] up. */
    private fun moveInto(order: LongArray) {
        val held = LongArray(RECORD)
        for (start in order.indices) {
            if (order[start] == PLACED || indexIn(order[start]) == start) continue
            chunkOf(start).copyInto(held, 0, offsetOf(start), offsetOf(start) + RECORD)
            var to = start
            while (true) {
                val from = indexIn(order[to])
                order[to] = PLACED
                if (from == start) break
                chunkOf(from).copyInto(chunkOf(to), offsetOf(to), offsetOf(from), offsetOf(from) + RECORD)
                to = from
            }
            held.copyInto(chunkOf(to), offsetOf(to))
        }
    }

    // ---- the sums ------------------------------------------------------------

    private fun sumGroups() {
        total.fill(0)
        for (i in 0 until count) {
            if (i and (GROUP - 1) == 0) total.copyInto(chunkOf(i), sumOffsetOf(i))
            addId(total, i)
        }
    }

    /** Into [sum]: the sum of the ids before [index], from whichever kept sum is nearer. */
    private fun sumBefore(
        index: Int,
        sum: LongArray,
    ) {
        val head = index and (GROUP - 1).inv()
        val next = minOf(head + GROUP, count)
        if (index < count && index - head <= next - index) {
            copySumAt(head, sum)
            for (i in head until index) addId(sum, i)
        } else {
            copySumAt(next, sum)
            for (i in index until next) subtractId(sum, i)
        }
    }

    /** Into [sum]: the sum kept for [index], a group's first record or the count. */
    private fun copySumAt(
        index: Int,
        sum: LongArray,
    ) {
        if (index == count) total.copyInto(sum) else chunkOf(index).copyInto(sum, 0, sumOffsetOf(index), sumOffsetOf(index) + SUM)
    }

    // The carry and the borrow are read off the top bits rather than compared for: on hashes they are
    // coin flips, and the mispredicted branches cost more than the sums.

    private fun addId(
        sum: LongArray,
        index: Int,
    ) {
        val chunk = chunkOf(index)
        val at = offsetOf(index) + 1
        var carry = 0L
        for (word in 0 until SUM) {
            val a = sum[word]
            val b = java.lang.Long.reverseBytes(chunk[at + word])
            val added = a + b + carry
            carry = ((a and b) or ((a or b) and added.inv())) ushr 63
            sum[word] = added
        }
    }

    private fun subtractId(
        sum: LongArray,
        index: Int,
    ) {
        val chunk = chunkOf(index)
        val at = offsetOf(index) + 1
        var borrow = 0L
        for (word in 0 until SUM) borrow = subtractWord(sum, word, java.lang.Long.reverseBytes(chunk[at + word]), borrow)
    }

    private fun subtract(
        sum: LongArray,
        other: LongArray,
    ) {
        var borrow = 0L
        for (word in 0 until SUM) borrow = subtractWord(sum, word, other[word], borrow)
    }

    /** Takes [b] and [borrow] from [sum]'s [word]; returns the borrow from the next. */
    private fun subtractWord(
        sum: LongArray,
        word: Int,
        b: Long,
        borrow: Long,
    ): Long {
        val a = sum[word]
        val left = a - b - borrow
        sum[word] = left
        return ((a.inv() and b) or ((a.inv() or b) and left)) ushr 63
    }

    private fun checkSealed() = check(sealed) { "not sealed" }

    private fun checkBounds(
        begin: Int,
        end: Int,
    ) = check(begin in 0..end && end <= count) { "bad range" }

    private companion object {
        /** Ids per kept sum: at 16 the sums cost two bytes an id. */
        const val GROUP_SHIFT = 4
        const val GROUP = 1 shl GROUP_SHIFT

        /** Ids per array: 42 KB of it, far under the 512 KB that is humongous in G1's smallest region. */
        const val CHUNK_SHIFT = 10
        const val CHUNK = 1 shl CHUNK_SHIFT

        const val SUM = 4
        const val ID_WORDS = 4
        const val RECORD = 1 + ID_WORDS
        const val GROUP_LONGS = SUM + GROUP * RECORD
        const val CHUNK_LONGS = CHUNK / GROUP * GROUP_LONGS

        val NONE = LongArray(0)

        /** An index is a non-negative Int; above it 32 bits of seconds keep the long positive. */
        const val INDEX_BITS = 31
        const val MAX_SPAN = (1L shl 32) - 1
        const val PLACED = -1L
        const val INSERTION_RUN = 16

        fun indexIn(entry: Long): Int = (entry and Int.MAX_VALUE.toLong()).toInt()

        fun less(
            a: Long,
            b: Long,
        ): Boolean = java.lang.Long.compareUnsigned(a, b) < 0

        private val BIG_ENDIAN = MethodHandles.byteArrayViewVarHandle(LongArray::class.java, ByteOrder.BIG_ENDIAN)
        private val LITTLE_ENDIAN = MethodHandles.byteArrayViewVarHandle(LongArray::class.java, ByteOrder.LITTLE_ENDIAN)

        /** Eight bytes from [at], big-endian. */
        fun wordOf(
            bytes: ByteArray,
            at: Int,
        ): Long = BIG_ENDIAN.get(bytes, at) as Long

        /** Sixteen hex digits from [at], big-endian. */
        fun wordOf(
            hex: String,
            at: Int,
        ): Long {
            var word = 0L
            for (k in 0 until 16) {
                val digit = hex[at + k].code.let { if (it < HEX.size) HEX[it].toInt() else -1 }
                require(digit >= 0) { "Not a valid hex: $hex" }
                word = (word shl 4) or digit.toLong()
            }
            return word
        }

        /** The value of each hex digit by its character code, -1 for anything else. */
        val HEX = ByteArray(128) { Character.digit(it, 16).toByte() }

        fun littleEndian(sum: LongArray): ByteArray {
            val bytes = ByteArray(Id.SIZE)
            for (word in 0 until SUM) LITTLE_ENDIAN.set(bytes, word * Long.SIZE_BYTES, sum[word])
            return bytes
        }
    }
}

/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*

/**
  * A bitmap of the integer keys of a build whose range isn't known up front
  * (`spilled_build_row_filter`), filled on one thread while the build routes its rows. It covers
  * the words of the range seen so far and grows with it, up to `maxBits` values; a key past that
  * drops it for good, and the filter is then the range alone.
  *
  * Its bytes are reserved in a child of `memory` before they are allocated, past the spill
  * threshold too (a refusal there would depend on what else the query holds at that moment), but
  * not past the query's limit or the pool's capacity: the bitmap is dropped instead
  * ([[MemoryContext.reserveIfRoom]]). Growing holds the old and the new array at once
  */
final class SpilledKeyBitmap(maxBits: Long, memory: MemoryContext):
  // bits(i) holds the keys of word `start + i`; a word is 64 values, the key's bits above the low 6
  private var bits: Array[Long]       = null
  private var start                   = 0L
  private var reserved: MemoryContext = null
  // The range seen (`lo > hi` before the first key)
  private var lo      = Long.MaxValue
  private var hi      = Long.MinValue
  private var dropped = false

  /** Whether the keys outgrew the bitmap, or its memory was refused */
  def isDropped: Boolean = dropped

  /** Make room for keys in [from, to]; false once dropped */
  def cover(from: Long, to: Long): Boolean =
    if dropped then
      return false
    val nlo = math.min(lo, from)
    val nhi = math.max(hi, to)
    // Negative when it overflows a Long: a range far beyond any bitmap
    val span = nhi - nlo
    if span < 0 || span >= maxBits then
      drop()
      return false
    val first = nlo >> 6
    val last  = nhi >> 6
    if bits == null || first < start || last >= start + bits.length then
      if !grow(first, last, downward = bits != null && first < start) then
        drop()
        return false
    lo = nlo
    hi = nhi
    true

  // Cover words [first, last], at least doubling, with the spare words on the side that grew
  private def grow(first: Long, last: Long, downward: Boolean): Boolean =
    val need = (last - first + 1).toInt
    val old  =
      if bits == null then
        0
      else
        bits.length
    val size = math.max(need.toLong, math.min(2L * old, maxBits / 64)).toInt
    val room = memory.child()
    if !room.reserveIfRoom(8L * size) then
      return false
    val next  = new Array[Long](size)
    val begin =
      if downward then
        last - size + 1
      else
        first
    if bits != null then
      // The words used so far lie within [first, last]; spare words are 0
      val from = math.max(start, begin)
      val to   = math.min(start + old, begin + size)
      System.arraycopy(bits, (from - start).toInt, next, (from - begin).toInt, (to - from).toInt)
      reserved.release()
    bits = next
    start = begin
    reserved = room
    true

  /** Set the bits of the keys at rows `rows(0 until n)` of `keys`, all within [from, to] */
  def add(keys: Vec, rows: Array[Int], n: Int, from: Long, to: Long): Unit =
    if cover(from, to) then
      val b = bits
      val s = start
      keys match
        case v: IntVec =>
          val a = v.values
          var j = 0
          while j < n do
            val x = a(rows(j)).toLong
            b(((x >> 6) - s).toInt) |= 1L << x
            j += 1
        case v: LongVec =>
          val a = v.values
          var j = 0
          while j < n do
            val x = a(rows(j))
            b(((x >> 6) - s).toInt) |= 1L << x
            j += 1
        case _ =>
          drop()

  private def drop(): Unit =
    dropped = true
    release()

  /** Free the bitmap and its reservation */
  def release(): Unit =
    bits = null
    if reserved != null then
      reserved.release()
      reserved = null

  /** The filter over every key added (of `n` rows), None when dropped or empty. Call it last */
  def filter(n: Int): Option[RowKeyFilter] =
    if dropped || bits == null then
      None
    else
      // Move the used words to the front instead of copying them to an array of their own
      val first = ((lo >> 6) - start).toInt
      val used  = ((hi >> 6) - (lo >> 6)).toInt + 1
      if first > 0 then
        System.arraycopy(bits, first, bits, 0, used)
        java.util.Arrays.fill(bits, used, bits.length, 0L)
      Some(RowKeyFilter.ofBits((lo >> 6) << 6, hi, bits, n))

end SpilledKeyBitmap

object SpilledKeyBitmap:
  /**
    * The most values a bitmap spans: [[RowKeyFilter.MaxLargeBitmapBits]], as for an in-memory
    * build, and at most the share of the spill threshold a Bloom filter takes
    * ([[JoinSpill.BloomFraction]], so less only below a 1 GB threshold)
    */
  def maxBits(memory: MemoryContext): Long = math.min(
    RowKeyFilter.MaxLargeBitmapBits,
    math.max(1L << 13, memory.spillThresholdBytes / JoinSpill.BloomFraction * 8)
  )

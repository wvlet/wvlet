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
package wvlet.lang.engine.catalog

import wvlet.lang.engine.exec.RowKeyFilter
import wvlet.lang.engine.vector.*

/** Statistics of a sampled column (column 0 of its batches), computed without boxing its values */
private[catalog] object ColumnSample:

  /**
    * The mean run of equal consecutive values, or None without rows. NULLs are equal to each other,
    * and each batch starts a run: the sampled row groups aren't adjacent
    */
  def meanRunLength(batches: Iterator[Batch]): Option[Double] = meanOf(batches.map(runsOf).toSeq)

  /** The rows of `b` and its runs of equal consecutive values */
  def runsOf(b: Batch): (Long, Long) =
    if b.size == 0 then
      (0L, 0L)
    else
      (b.size.toLong, 1 + changes(b.column(0), b.size))

  /** [[meanRunLength]] of batches whose [[runsOf]] are `counts` */
  def meanOf(counts: Seq[(Long, Long)]): Option[Double] =
    val runs = counts.map(_._2).sum
    Option.when(runs > 0)(counts.map(_._1).sum.toDouble / runs)

  /** The number of distinct non-NULL strings, counted by [[StringHashes]] */
  def distinctStrings(batches: Iterator[Batch]): Int =
    val seen = StringHashes()
    batches.foreach(b => seen.addAll(b.column(0), b.size))
    seen.size

  /**
    * The distinct 64-bit hashes of strings: a million distinct strings share a hash with a
    * probability of 3e-8, and a count one too low doesn't matter to an estimate
    */
  final class StringHashes:
    // Open addressing; 0 marks a free slot, so a hash of 0 is stored as 1
    private var slots = new Array[Long](1024)
    private var count = 0

    def size: Int = count

    def addAll(v: Vec, n: Int): Unit =
      v match
        case s: StrVec if s.holdsEntries =>
          // Only the entries that rows use are set
          s.entryStrings.foreach(add)
        case s: StrVec =>
          val bytes = s.bytesView
          if bytes == null then
            s.values.foreach(add)
          else
            var i = 0
            while i < n do
              val r = bytes.rowOf(i)
              if r >= 0 && !s.isNull(i) then
                add(hash(bytes.data, bytes.offsets(r), bytes.offsets(r + 1)))
              i += 1
        case _ =>
          (0 until n).foreach(i =>
            if !v.isNull(i) then
              add(v.get(i).toString)
          )

    def addAll(other: StringHashes): Unit = other
      .slots
      .foreach(h =>
        if h != 0 then
          add(h)
      )

    private def add(s: String): Unit =
      if s != null then
        val b = s.getBytes(java.nio.charset.StandardCharsets.UTF_8)
        add(hash(b, 0, b.length))

    private def add(h: Long): Unit =
      if insert(slots, h) then
        count += 1
        if count * 2 > slots.length then
          val larger = new Array[Long](slots.length * 2)
          slots.foreach(x =>
            if x != 0 then
              insert(larger, x)
          )
          slots = larger

    private def insert(table: Array[Long], h: Long): Boolean =
      val mask = table.length - 1
      var i    = h.toInt & mask
      while table(i) != 0 && table(i) != h do
        i = (i + 1) & mask
      val isNew = table(i) == 0
      table(i) = h
      isNew

    private def hash(data: Array[Byte], from: Int, until: Int): Long =
      // FNV-1a, with its bits mixed so that the low ones choose a slot
      var h = 0xcbf29ce484222325L
      var i = from
      while i < until do
        h = (h ^ (data(i) & 0xff)) * 0x100000001b3L
        i += 1
      val m = RowKeyFilter.mix(h)
      if m == 0 then
        1L
      else
        m

  end StringHashes

  /** How many of the first `n` rows differ from the row before them */
  private def changes(v: Vec, n: Int): Long =
    v match
      case x: LongVec =>
        val a = x.values
        countChanges(v, n)((i, j) => a(i) != a(j))
      case x: IntVec =>
        val a = x.values
        countChanges(v, n)((i, j) => a(i) != a(j))
      case x: StrVec if x.hasCodes =>
        val codes = x.codes
        // A row without a code (a PLAIN page after a dictionary) is compared by its string
        countChanges(v, n)((i, j) =>
          if codes(i) >= 0 && codes(j) >= 0 then
            codes(i) != codes(j)
          else
            x.get(i) != x.get(j)
        )
      case x: StrVec if x.bytesView != null =>
        val b = x.bytesView
        countChanges(v, n)((i, j) => !sameBytes(b.data, b.offsets, b.rowOf(i), b.rowOf(j)))
      case _ =>
        countChanges(v, n)((i, j) => v.get(i) != v.get(j))

  private def sameBytes(data: Array[Byte], offsets: Array[Int], a: Int, b: Int): Boolean =
    val from = offsets(a)
    val n    = offsets(a + 1) - from
    val at   = offsets(b)
    var i    = 0
    if offsets(b + 1) - at == n then
      while i < n && data(from + i) == data(at + i) do
        i += 1
      i == n
    else
      false

  /**
    * Consecutive ranges of `bytes`, each of one entry or of entries adding up to `budget` at most
    */
  def withinBudget(bytes: IndexedSeq[Long], budget: Long): IndexedSeq[Range] =
    val ranges = IndexedSeq.newBuilder[Range]
    var from   = 0
    while from < bytes.size do
      var sum   = bytes(from)
      var until = from + 1
      while until < bytes.size && sum + bytes(until) <= budget do
        sum += bytes(until)
        until += 1
      ranges += from until until
      from = until
    ranges.result()

  private inline def countChanges(v: Vec, n: Int)(inline differ: (Int, Int) => Boolean): Long =
    val nulls   = v.nulls
    var changes = 0L
    var i       = 1
    while i < n do
      if nulls == null then
        if differ(i, i - 1) then
          changes += 1
      else if nulls(i) != nulls(i - 1) || !nulls(i) && differ(i, i - 1) then
        changes += 1
      i += 1
    changes

end ColumnSample

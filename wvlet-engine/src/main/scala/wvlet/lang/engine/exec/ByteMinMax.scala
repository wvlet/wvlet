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
  * MIN, MAX, and any_value over rows held as bytes (`byte_min_max`): strings held as ASCII bytes
  * and binary values held as bytes are compared in place with each group's current value, and a
  * String or [[Blob]] is built only for a row that becomes a group's value.
  *
  * ASCII bytes order as their Strings do, so a String group value compares by its chars. Strings
  * with non-ASCII bytes are not taken: unsigned UTF-8 byte order differs from `String.compareTo`
  * for characters above the BMP. Binary values compare as unsigned bytes, as [[Blob.compare]] does
  */
object ByteMinMax:

  /**
    * Per accumulator: the batch row holding each group's value so far (-1 for none), and the groups
    * that have one. A row that becomes its group's value is copied out only at the batch's end, so
    * rows in increasing order (sorted keys) copy one value per group per batch, not one per row
    */
  final class Scratch:
    private[ByteMinMax] var rowOf: Array[Int]   = new Array[Int](0)
    private[ByteMinMax] var touched: Array[Int] = new Array[Int](0)

    private[ByteMinMax] def prepare(groups: Int, n: Int): Unit =
      if rowOf.length < groups then
        val a = new Array[Int](math.max(groups, rowOf.length * 2))
        java.util.Arrays.fill(a, -1)
        rowOf = a
      if touched.length < n then
        touched = new Array[Int](math.max(n, touched.length * 2))

  /**
    * Fold `n` rows of `v` into `objs` and `seen` by group (ids below `numGroups`), or return false
    * without reading `v` when its rows are not held as such bytes
    */
  def update(
      scratch: Scratch,
      objs: Array[Any],
      seen: Array[Boolean],
      numGroups: Int,
      groups: Array[Int],
      n: Int,
      v: Vec,
      isMax: Boolean,
      keepFirst: Boolean
  ): Boolean =
    v match
      case s: StrVec =>
        val hb = StrVec.asciiBytes(s)
        if hb == null then
          false
        else
          scratch.prepare(numGroups, n)
          val t =
            fold(scratch, seen, groups, n, s, hb.data, hb.offsets, isMax, keepFirst)(hb.rowOf(_))(
              (g, from, to) => compareAscii(hb.data, from, to, objs(g).asInstanceOf[String])
            )
          flush(scratch, t, hb.offsets)((g, from, to) => objs(g) = ascii(hb.data, from, to))
          true
      case o: ObjVec if o.ptype == PType.BinaryT =>
        val bb = o.binaryBytes
        if bb == null then
          false
        else
          scratch.prepare(numGroups, n)
          val t =
            fold(scratch, seen, groups, n, o, bb.data, bb.offsets, isMax, keepFirst)(i => i)(
              (g, from, to) => compareUnsigned(bb.data, from, to, objs(g).asInstanceOf[Blob].array)
            )
          flush(scratch, t, bb.offsets)((g, from, to) => objs(g) = blob(bb.data, from, to))
          true
      case _ =>
        false

  /** Mark each group's best row of the batch in the scratch; the number of groups marked */
  private inline def fold(
      scratch: Scratch,
      seen: Array[Boolean],
      groups: Array[Int],
      n: Int,
      v: Vec,
      d: Array[Byte],
      off: Array[Int],
      isMax: Boolean,
      keepFirst: Boolean
  )(inline sourceRow: Int => Int)(inline compareStored: (Int, Int, Int) => Int): Int =
    val rowOf   = scratch.rowOf
    val touched = scratch.touched
    var t       = 0
    var i       = 0
    while i < n do
      val r = sourceRow(i)
      if r >= 0 && !v.isNull(i) then
        val g    = groups(i)
        val from = off(r)
        val to   = off(r + 1)
        val best = rowOf(g)
        if best >= 0 then
          if !keepFirst then
            val c = compareRange(d, from, to, off(best), off(best + 1))
            if (isMax && c > 0) || (!isMax && c < 0) then
              rowOf(g) = r
        else if !seen(g) then
          seen(g) = true
          rowOf(g) = r
          touched(t) = g
          t += 1
        else if !keepFirst then
          val c = compareStored(g, from, to)
          if (isMax && c > 0) || (!isMax && c < 0) then
            rowOf(g) = r
            touched(t) = g
            t += 1
      i += 1
    t

  end fold

  /** Store the marked rows as their groups' values, and clear the marks */
  private inline def flush(scratch: Scratch, t: Int, off: Array[Int])(
      inline store: (Int, Int, Int) => Unit
  ): Unit =
    val rowOf   = scratch.rowOf
    val touched = scratch.touched
    var k       = 0
    while k < t do
      val g = touched(k)
      val r = rowOf(g)
      store(g, off(r), off(r + 1))
      rowOf(g) = -1
      k += 1

  /** Unsigned order of the bytes `d(aFrom until aTo)` and `d(bFrom until bTo)` */
  private def compareRange(d: Array[Byte], aFrom: Int, aTo: Int, bFrom: Int, bTo: Int): Int =
    val n = aTo - aFrom
    val m = bTo - bFrom
    val k = math.min(n, m)
    var i = 0
    while i < k do
      val c = (d(aFrom + i) & 0xff) - (d(bFrom + i) & 0xff)
      if c != 0 then
        return c
      i += 1
    n - m

  private def ascii(d: Array[Byte], from: Int, to: Int): String = String(
    d,
    from,
    to - from,
    java.nio.charset.StandardCharsets.ISO_8859_1
  )

  private def blob(d: Array[Byte], from: Int, to: Int): Blob = Blob.wrap(
    java.util.Arrays.copyOfRange(d, from, to)
  )

  /** The sign of `String.compareTo` between the ASCII bytes `d(from until to)` and `s` */
  private[exec] def compareAscii(d: Array[Byte], from: Int, to: Int, s: String): Int =
    val n = to - from
    val m = s.length
    val k = math.min(n, m)
    var i = 0
    while i < k do
      val c = d(from + i) - s.charAt(i)
      if c != 0 then
        return c
      i += 1
    n - m

  /** [[Blob.compare]] between the bytes `d(from until to)` and `b` */
  private[exec] def compareUnsigned(d: Array[Byte], from: Int, to: Int, b: Array[Byte]): Int =
    val n = to - from
    val k = math.min(n, b.length)
    var i = 0
    while i < k do
      val c = (d(from + i) & 0xff) - (b(i) & 0xff)
      if c != 0 then
        return c
      i += 1
    Integer.compare(n, b.length)

end ByteMinMax

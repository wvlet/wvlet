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
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets.UTF_8
import scala.util.Random

/**
  * MIN, MAX, and any_value with [[ByteMinMax]] fold rows held as bytes into the same values as
  * folding their Strings and Blobs
  */
class ByteMinMaxTest extends UniTest:
  private val rnd = Random(17)

  private val ascii    = "\u0000\u007fabzAZ09 -~"
  private val nonAscii = Seq("é", "\uffff", "😀", "\ud7ff", "日本")

  private def text(nonAsciiRows: Boolean): String =
    val n  = rnd.nextInt(5)
    val sb = StringBuilder()
    var i  = 0
    while i < n do
      if nonAsciiRows && rnd.nextInt(4) == 0 then
        sb.append(nonAscii(rnd.nextInt(nonAscii.size)))
      else
        sb.append(ascii.charAt(rnd.nextInt(ascii.length)))
      i += 1
    sb.toString

  private def bytesOf(rows: Array[String], nulls: Array[Boolean]): (Array[Byte], Array[Int]) =
    val enc = rows.map(s =>
      if s == null then
        Array.emptyByteArray
      else
        s.getBytes(UTF_8)
    )
    val offsets = new Array[Int](rows.length + 1)
    var i       = 0
    while i < rows.length do
      offsets(i + 1) = offsets(i) + enc(i).length
      i += 1
    (enc.flatten, offsets)

  /**
    * One batch: its rows, and makers of fresh vectors of them in every held form (a vector built
    * once drops its bytes, so each accumulator reads its own)
    */
  private case class Rows(rows: Array[String], nulls: Array[Boolean]):
    private val (data, offsets) = bytesOf(rows, nulls)
    private def isAscii         = data.forall(_ >= 0)

    def strings: Vec = StrVec(rows, nulls)

    // The rows with the first one NULL, as a view pads it
    def paddedStrings: Vec =
      if rows.length > 1 then
        val ns =
          if nulls == null then
            new Array[Boolean](rows.length)
          else
            nulls.clone()
        ns(0) = true
        StrVec(rows.updated(0, null), ns)
      else
        strings

    def heldBytes: Vec = StrVec.ofBytes(data, offsets, nulls, rows.length, ascii = isAscii)

    // A gathered view of a vector of twice the rows: rows at odd positions, padding first
    def view: Vec =
      val n     = rows.length
      val twice = Rows(
        rows.flatMap(r => Array("z", r)),
        if nulls == null then
          null
        else
          nulls.flatMap(x => Array(false, x))
      )
      val idx =
        Array.tabulate(n)(i =>
          if i == 0 && n > 1 then
            -1
          else
            2 * i + 1
        )
      twice.heldBytes.gather(idx, n)

    def blobs: Vec = ObjVec(
      PType.BinaryT,
      rows.map[AnyRef](s =>
        if s == null then
          null
        else
          Blob(s.getBytes(UTF_8))
      ),
      nulls
    )

    def binaryBytes: Vec = ObjVec.ofBinaryBytes(data, offsets, nulls, rows.length)

  end Rows

  // Rows in increasing or decreasing order, as sorted keys come, or in random order
  private def rowsOf(n: Int, nonAsciiRows: Boolean, withNulls: Boolean): Rows =
    val nulls  = Array.fill(n)(withNulls && rnd.nextInt(6) == 0)
    val texts0 = Array.fill(n)(text(nonAsciiRows))
    val texts  =
      rnd.nextInt(3) match
        case 0 =>
          texts0.sorted
        case 1 =>
          texts0.sorted.reverse
        case _ =>
          texts0
    val rows =
      Array.tabulate(n)(i =>
        if nulls(i) then
          null
        else
          texts(i)
      )
    Rows(
      rows,
      if withNulls then
        nulls
      else
        null
    )

  /** The results of folding `batches` with and without bytes, per group */
  private def fold(
      t: PType,
      batches: Seq[(Array[Int], Vec, Vec)],
      groups: Int,
      isMax: Boolean,
      keepFirst: Boolean
  ): (Seq[Any], Seq[Any]) =
    val plain = Aggregates.MinMax(t, isMax, keepFirst)
    val bytes = Aggregates.MinMax(t, isMax, keepFirst, bytes = true)
    plain.ensureGroups(groups)
    bytes.ensureGroups(groups)
    batches.foreach { (gs, p, b) =>
      plain.update(gs, gs.length, Array(p))
      bytes.update(gs, gs.length, Array(b))
    }
    val p = plain.result(groups)
    val b = bytes.result(groups)
    ((0 until groups).map(p.get), (0 until groups).map(b.get))

  private val sizes = Seq(0, 1, 1023, 1024, 1025, 3000)

  private def check(t: PType, forms: Rows => (Vec, Vec)): Unit =
    for
      isMax     <- Seq(true, false)
      keepFirst <- Seq(false, true)
      nonAscii  <- Seq(false, true)
      withNulls <- Seq(false, true)
    do
      val groups  = 1 + rnd.nextInt(5)
      val batches = sizes.map { n =>
        val rows   = rowsOf(n, nonAscii && rnd.nextBoolean(), withNulls)
        val gs     = Array.fill(n)(rnd.nextInt(groups))
        val (p, b) = forms(rows)
        (gs, p, b)
      }
      val (p, b) = fold(t, batches, groups, isMax, keepFirst)
      b shouldBe p

  test("fold strings held as bytes into the same values as their Strings") {
    check(PType.Str, r => (r.strings, r.heldBytes))
  }

  test("fold gathered views of strings held as bytes") {
    check(PType.Str, r => (r.paddedStrings, r.view))
  }

  test("fold batches held as bytes and as Strings into one group value") {
    check(
      PType.Str,
      r =>
        if rnd.nextBoolean() then
          (r.strings, r.strings)
        else
          (r.strings, r.heldBytes)
    )
  }

  test("fold binary values held as bytes into the same values as their Blobs") {
    check(PType.BinaryT, r => (r.blobs, r.binaryBytes))
  }

  test("compare ASCII bytes as their Strings and binary bytes as Blobs") {
    for _ <- 0 until 2000 do
      val a  = text(false)
      val b  = text(true)
      val ab = a.getBytes(UTF_8)
      Integer.signum(ByteMinMax.compareAscii(ab, 0, ab.length, b)) shouldBe
        Integer.signum(a.compareTo(b))
      val bb = b.getBytes(UTF_8)
      Integer.signum(ByteMinMax.compareUnsigned(ab, 0, ab.length, bb)) shouldBe
        Integer.signum(Blob(ab).compare(Blob(bb)))
  }

  test("read binary rows held as bytes as Blobs") {
    val r = rowsOf(100, nonAsciiRows = true, withNulls = true)
    val v = r.binaryBytes.asInstanceOf[ObjVec]
    v.binaryBytes shouldNotBe null
    val g = v.gather(Array(3, -1, 7), 3)
    (0 until 3).map(g.get) shouldBe Seq(r.blobs.get(3), null, r.blobs.get(7))
    v.binaryBytes shouldBe null
    (0 until 100).map(v.get) shouldBe (0 until 100).map(r.blobs.get)
  }

end ByteMinMaxTest

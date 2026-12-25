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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Integer casts to string written as ASCII bytes (`integer_text_bytes`) and their byte readers */
class IntegerTextBytesTest extends UniTest:
  private val longs = Array(
    0L,
    1L,
    -1L,
    9L,
    10L,
    -10L,
    99L,
    100L,
    123456789L,
    -987654321L,
    Int.MaxValue.toLong,
    Int.MinValue.toLong,
    999999999999999999L,
    1000000000000000000L,
    -1000000000000000000L,
    Long.MaxValue,
    Long.MinValue
  )

  private val nulls = longs.indices.map(_ % 5 == 3).toArray

  private def longVec: LongVec = LongVec(PType.Int64, longs, nulls)

  private def strings(v: Vec): Seq[String] = (0 until v.size).map(i =>
    if v.isNull(i) then
      null
    else
      v.asInstanceOf[StrVec].str(i)
  )

  test("write the same text as the String cast") {
    val bytes = IntegerTextBytes.cast(longVec, PType.Str, tryCast = false, checked = false)
    bytes.asInstanceOf[StrVec].holdsBytes shouldBe true
    StrVec.asciiBytes(bytes) shouldNotBe null
    strings(bytes) shouldBe strings(Kernels.cast(longVec, PType.Str, tryCast = false))
  }

  test("write the text of INTEGER values") {
    val ints  = Array(0, 7, -7, 2147483647, -2147483648, 1000)
    val v     = IntVec(PType.Int32, ints, null)
    val bytes = IntegerTextBytes.cast(v, PType.Str, tryCast = false, checked = false)
    strings(bytes) shouldBe ints.map(_.toString).toSeq
  }

  test("size the text as Long.toString") {
    longs.foreach(x => IntegerTextBytes.size(x) shouldBe x.toString.length)
  }

  test("compare bytes with a constant as Strings compare") {
    val bytes = IntegerTextBytes
      .cast(longVec, PType.Str, tryCast = false, checked = false)
      .asInstanceOf[StrVec]
    val plain = StrVec(strings(bytes).toArray, nulls)
    for
      y  <- Seq("0", "-1", "9223372036854775807", "-9223372036854775808", "", "1 ", "日本", "１")
      op <- Seq(CmpOp.Eq, CmpOp.Ne)
    do
      // A fresh byte vector each time: the String path drops the bytes of the one it reads
      val fresh = IntegerTextBytes.cast(longVec, PType.Str, tryCast = false, checked = false)
      val got   = Kernels.compareScalar(op, fresh, y, PType.Str)
      val exp   = Kernels.compareScalar(op, plain, y, PType.Str)
      (0 until got.size)
        .map(i => got.isNull(i) || got.get(i) == exp.get(i))
        .forall(identity) shouldBe true
      (0 until got.size).map(got.isNull) shouldBe (0 until exp.size).map(exp.isNull)
  }

  test("keep the bytes and the ASCII flag through a gather") {
    val bytes = IntegerTextBytes
      .cast(longVec, PType.Str, tryCast = false, checked = false)
      .asInstanceOf[StrVec]
    val idx = Array(16, 0, -1, 5, 5)
    val g   = bytes.gather(idx, idx.length)
    StrVec.asciiBytes(g) shouldNotBe null
    strings(g) shouldBe Seq("-9223372036854775808", "0", null, "-10", "-10")
  }

  test("encode ASCII bytes with to_utf8 as the String rows") {
    val bytes = IntegerTextBytes
      .cast(longVec, PType.Str, tryCast = false, checked = false)
      .asInstanceOf[StrVec]
    val col = ColRef(0, PType.Str, "s")
    val b   = Batch(Array(bytes), bytes.size)
    val out = Utf8Kernel.eval(col, b)
    val exp = strings(StrVec(strings(bytes).toArray, nulls))
    (0 until out.size).map(out.get) shouldBe exp.map(s => Option(s).map(Blob.utf8).orNull)
  }

  test("concatenate ASCII byte vectors with views and NULLs") {
    def text(xs: Long*): Vec = IntegerTextBytes.cast(
      LongVec(PType.Int64, xs.toArray, null),
      PType.Str,
      tryCast = false,
      checked = false
    )
    val a   = text(1L, -22L, 333L)
    val b   = text(4L, 55L).gather(Array(1, -1, 0), 3)
    val out = StrVec.concatAscii(Seq(a, b), 6)
    out shouldNotBe null
    strings(out) shouldBe Seq("1", "-22", "333", "55", null, "4")
    StrVec.concatAscii(Seq(a, StrVec(Array("x"), null)), 4) shouldBe null
  }

end IntegerTextBytesTest

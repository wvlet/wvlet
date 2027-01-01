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

/** Readers of ASCII byte vectors (`ascii_byte_readers`) give the values of the String path */
class AsciiByteReadersTest extends UniTest:
  private val longs = Array(0L, 7L, -7L, 10L, 123456789L, Long.MaxValue, Long.MinValue, 42L)
  private val nulls = longs.indices.map(_ % 4 == 2).toArray
  private val col   = ColRef(0, PType.Str, "s")

  // ASCII bytes, as integer_text_bytes writes them
  private def bytes: Vec = IntegerTextBytes.cast(
    LongVec(PType.Int64, longs, nulls),
    PType.Str,
    tryCast = false,
    checked = false
  )

  // The same text as Strings
  private def strings: Vec = Kernels.cast(LongVec(PType.Int64, longs, nulls), PType.Str, false)

  private def values(v: Vec): Seq[Any] = (0 until v.size).map(v.get)

  private def eval(e: VExpr, v: Vec): Seq[Any] = values(e.eval(Batch(Array(v), v.size)))

  private val kernels = Seq(
    AsciiByteReaders.Length,
    AsciiByteReaders.OctetLength,
    AsciiByteReaders.Sha256Hex,
    AsciiByteReaders.Md5Hex,
    AsciiByteReaders.Sha1Hex
  )

  test("read the same values from bytes as from Strings") {
    StrVec.asciiBytes(bytes) shouldNotBe null
    kernels.foreach { k =>
      val byBytes   = values(k.eval(col, Batch(Array(bytes), longs.length)))
      val byStrings = values(k.eval(col, Batch(Array(strings), longs.length)))
      byBytes shouldBe byStrings
      byBytes
        .zipWithIndex
        .foreach { (x, i) =>
          if nulls(i) then
            x shouldBe null
          else
            x shouldBe k.ofString(longs(i).toString)
        }
    }
  }

  test("count code points and UTF-8 bytes of non-ASCII Strings") {
    val text = Array("", "a", "日本", "\uD83D\uDE00x", null)
    val v    = StrVec(text, text.map(_ == null))
    values(AsciiByteReaders.Length.eval(col, Batch(Array(v), text.length))) shouldBe
      Seq(0L, 1L, 2L, 2L, null)
    values(AsciiByteReaders.OctetLength.eval(col, Batch(Array(v), text.length))) shouldBe
      Seq(0L, 1L, 6L, 5L, null)
    values(AsciiByteReaders.Sha256Hex.eval(col, Batch(Array(v), text.length))).take(3) shouldBe
      text.take(3).toSeq.map(Encoding.sha256)
  }

  test("read gathered byte rows") {
    val idx = Array(6, 0, 2, 5, 5)
    val g   = bytes.gather(idx, idx.length)
    StrVec.asciiBytes(g) shouldNotBe null
    kernels.foreach { k =>
      values(k.eval(col, Batch(Array(g), idx.length))) shouldBe
        values(k.eval(col, Batch(Array(strings.gather(idx, idx.length)), idx.length)))
    }
  }

  test("match IN lists by bytes as by Strings") {
    val lists = Seq(
      Set[Any]("7", "-7", "日本", "9223372036854775807"),
      Set[Any]("x"),
      Set[Any]("", "0", "42", "-9223372036854775808")
    )
    for
      vs      <- lists
      hasNull <- Seq(false, true)
      negate  <- Seq(false, true)
    do
      val plain = InList(col, vs, hasNull, negate)
      val ascii = plain.copy(asciiBytes = true)
      AsciiByteReaders.StringSet.of(vs).eval(bytes, longs.length, hasNull, negate) shouldNotBe null
      eval(ascii, bytes) shouldBe eval(plain, strings)
      eval(ascii, strings) shouldBe eval(plain, strings)
      ascii.display shouldBe plain.display
      ascii.id shouldBe plain.id
  }

end AsciiByteReadersTest

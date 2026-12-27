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

/**
  * Concatenation, `substring`, and `lower`/`upper` over ASCII bytes (`concat_bytes`,
  * `substring_bytes`, `case_map_bytes`) write the text their String paths write
  */
class AsciiBytesKernelTest extends UniTest:
  private val texts = Array[String](
    "",
    "a",
    "AbC",
    null,
    "hello World 42",
    "-9223372036854775808",
    "@[`{",
    null,
    "zZ_09"
  )

  /** `texts` as one ASCII bytes vector */
  private def bytesVec(xs: Array[String]): StrVec =
    val offsets = new Array[Int](xs.length + 1)
    val data    = Array.newBuilder[Byte]
    var at      = 0
    xs.indices
      .foreach { i =>
        if xs(i) != null then
          data ++= xs(i).getBytes("US-ASCII")
          at += xs(i).length
        offsets(i + 1) = at
      }
    val nulls = xs.map(_ == null)
    StrVec.ofBytes(data.result(), offsets, nulls, xs.length, ascii = true)

  // The rows in another order with repeats and a padding row (-1), as a gather leaves them
  private val idx = Array(4, 2, -1, 0, 4, 3, 8, 1, 5)

  private def vectors: Seq[(StrVec, Array[String])] =
    val v = bytesVec(texts)
    Seq(
      v                                              -> texts,
      v.gather(idx, idx.length).asInstanceOf[StrVec] ->
        idx.map(i =>
          if i < 0 then
            null
          else
            texts(i)
        )
    )

  private def strings(v: Vec): Seq[String] = (0 until v.size).map(i =>
    if v.isNull(i) then
      null
    else
      v.asInstanceOf[StrVec].str(i)
  )

  private def isAsciiBytes(v: Vec): Boolean = StrVec.asciiBytes(v) != null

  test("cut substrings of ASCII bytes as utf8Substring cuts the Strings") {
    for
      (v, xs) <- vectors
      start   <- Seq(-30L, -3L, -1L, 0L, 1L, 2L, 5L, 30L, Long.MaxValue)
      len     <- Seq(0L, 1L, 2L, 4L, 100L, Long.MaxValue)
    do
      val out = SubstringKernel(start, len, bytes = true).eval(v, v.size)
      isAsciiBytes(out) shouldBe true
      strings(out) shouldBe
        xs.toSeq
          .map(s =>
            if s == null then
              null
            else
              ScalarFunctions.utf8Substring(s, start, Some(len))
          )
  }

  test("map case of ASCII bytes as toLowerCase and toUpperCase") {
    val lower = AsciiBytesKernel(AsciiBytesKernel.Op.Lower, _ => null)
    val upper = AsciiBytesKernel(AsciiBytesKernel.Op.Upper, _ => null)
    val arg   = Seq(ColRef(0, PType.Str, "s"))
    vectors.foreach { (v, xs) =>
      val l = lower.evalBytes(arg, Array(v), v.size)
      val u = upper.evalBytes(arg, Array(v), v.size)
      isAsciiBytes(l) shouldBe true
      strings(l) shouldBe xs.toSeq.map(s => Option(s).map(_.toLowerCase).orNull)
      strings(u) shouldBe xs.toSeq.map(s => Option(s).map(_.toUpperCase).orNull)
    }
  }

  test("concatenate ASCII bytes and constants, with or without NULL rows") {
    val args = Seq(ColRef(0, PType.Str, "a"), Const("-", PType.Str), ColRef(1, PType.Str, "b"))
    vectors.foreach { (v, xs) =>
      val ys   = xs.reverse
      val w    = bytesVec(ys)
      val vs   = Array[Vec](v, Const("-", PType.Str).eval(Batch(Array[Vec](v), v.size)), w)
      val or   = AsciiBytesKernel(AsciiBytesKernel.Op.Concat, _ => null).evalBytes(args, vs, v.size)
      val skip = AsciiBytesKernel(AsciiBytesKernel.Op.ConcatSkipNulls, _ => null).evalBytes(
        args,
        vs,
        v.size
      )
      isAsciiBytes(or) shouldBe true
      strings(or) shouldBe
        xs.indices
          .map(i =>
            if xs(i) == null || ys(i) == null then
              null
            else
              s"${xs(i)}-${ys(i)}"
          )
      strings(skip) shouldBe
        xs.indices.map(i => s"${Option(xs(i)).getOrElse("")}-${Option(ys(i)).getOrElse("")}")
    }
  }

  test("leave other inputs to the String path") {
    val concat = AsciiBytesKernel(AsciiBytesKernel.Op.ConcatSkipNulls, _ => null)
    val v      = bytesVec(texts)
    val strs   = StrVec(Array("a", "b"), null)
    val col    = ColRef(0, PType.Str, "a")
    // A String vector, a non-ASCII constant, and a NULL constant for ||
    concat.evalBytes(Seq(col), Array(strs), 2) shouldBe null
    concat.evalBytes(Seq(col, Const("日", PType.Str)), Array(v, null), v.size) shouldBe null
    AsciiBytesKernel(AsciiBytesKernel.Op.Concat, _ => null).evalBytes(
      Seq(col, Const(null, PType.Str)),
      Array(v, null),
      v.size
    ) shouldBe null
    AsciiBytesKernel(AsciiBytesKernel.Op.Upper, _ => null).evalBytes(
      Seq(col),
      Array(strs),
      2
    ) shouldBe null
    SubstringKernel(1, 2, bytes = true).eval(strs, 2).holdsBytes shouldBe false
  }

end AsciiBytesKernelTest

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

class Utf8KernelTest extends UniTest:
  private val longs: Seq[java.lang.Long] = Seq(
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
    Long.MaxValue,
    Long.MinValue + 1,
    Long.MinValue,
    null
  ).map(x => x.asInstanceOf[java.lang.Long])

  private val ints: Seq[Integer] = Seq(0, 7, -7, 42, -100, Int.MaxValue, Int.MinValue, null).map(
    x => x.asInstanceOf[Integer]
  )

  private val strings: Seq[String] = Seq(
    "abc",
    "",
    null,
    "héllo",
    "日本語",
    "😀a",
    "ab\ud800c",
    "\u007f\u0080"
  )

  private def call(name: String, arg: VExpr): VExpr = ScalarFunctions.lookup(name, Seq(arg)).get

  private def nulls(xs: Seq[AnyRef]): Array[Boolean] = xs.map(_ == null).toArray

  private def longBatch: Batch = Batch(
    Array[Vec](
      LongVec(
        PType.Int64,
        longs
          .map(x =>
            if x == null then
              0L
            else
              x.longValue
          )
          .toArray,
        nulls(longs)
      )
    ),
    longs.size
  )

  private def intBatch: Batch = Batch(
    Array[Vec](
      IntVec(
        PType.Int32,
        ints
          .map(x =>
            if x == null then
              0
            else
              x.intValue
          )
          .toArray,
        nulls(ints)
      )
    ),
    ints.size
  )

  private def strBatch: Batch = Batch(
    Array[Vec](StrVec(strings.toArray, nulls(strings))),
    strings.size
  )

  private def results(e: VExpr, b: Batch): Seq[Any] =
    val v = e.eval(b)
    (0 until v.size).map(v.get)

  private def bytesOf(xs: Seq[AnyRef]): Seq[Any] = xs.map(x =>
    if x == null then
      null
    else
      Blob.utf8(x.toString)
  )

  private def check(name: String, arg: VExpr, b: Batch, expected: Seq[Any]): Unit =
    val plain  = call(name, arg)
    val kernel = Utf8Kernel.rewrite(plain)
    kernel shouldNotBe plain
    kernel.asInstanceOf[RowFn].f shouldBe Utf8Kernel
    results(kernel, b) shouldBe expected
    results(plain, b) shouldBe expected

  test("should write the digits of BIGINT values cast to string") {
    for name <- Seq("to_utf8", "encode") do
      check(name, CastExpr(ColRef(0, PType.Int64, "k"), PType.Str), longBatch, bytesOf(longs))
  }

  test("should write the digits of INTEGER values cast to string") {
    check("to_utf8", CastExpr(ColRef(0, PType.Int32, "k"), PType.Str), intBatch, bytesOf(ints))
  }

  test("should encode strings, ASCII or not, as UTF-8") {
    for name <- Seq("to_utf8", "encode") do
      check(name, ColRef(0, PType.Str, "s"), strBatch, bytesOf(strings))
  }

  test("should write the same bytes as Long.toString") {
    val r = scala.util.Random(42)
    for _ <- 0 until 10000 do
      val v = r.nextLong() >> r.nextInt(64)
      Utf8Kernel.ascii(v).toSeq shouldBe v.toString.getBytes("UTF-8").toSeq
  }

  test("should digest to_utf8 rows in the same pass") {
    val args = Seq(
      (CastExpr(ColRef(0, PType.Int64, "k"), PType.Str), longBatch),
      (CastExpr(ColRef(0, PType.Int32, "k"), PType.Str), intBatch),
      (ColRef(0, PType.Str, "s"), strBatch)
    )
    for
      (name, kernel) <- Seq("sha256_binary" -> Utf8Digest.Sha256, "md5_binary" -> Utf8Digest.Md5)
      (arg, b)       <- args
    do
      val plain = call(name, call("to_utf8", arg))
      val fused = Utf8Kernel.rewrite(plain)
      fused.asInstanceOf[RowFn].f shouldBe kernel
      val expected = results(plain, b)
      results(fused, b) shouldBe expected
      // The integer-text byte form of the cast reads the same rows
      val byBytes = IntegerTextBytes.rewrite(fused)
      (byBytes eq fused) shouldBe !arg.isInstanceOf[CastExpr]
      results(byBytes, b) shouldBe expected
  }

  test("should leave other functions to their row functions") {
    val plain = call("md5", ColRef(0, PType.Str, "s"))
    Utf8Kernel.rewrite(plain) shouldBeTheSameInstanceAs plain
  }

end Utf8KernelTest

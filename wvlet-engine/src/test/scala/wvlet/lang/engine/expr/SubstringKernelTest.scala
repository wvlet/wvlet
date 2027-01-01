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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class SubstringKernelTest extends UniTest:
  private val s = ColRef(0, PType.Str, "s")

  private val strings: Seq[String] = Seq(
    "0123456789abcdef",
    "abc",
    "a",
    "",
    null,
    "héllo wörld",
    "ÿ\u00ff\u0100x",
    // Multi-byte chars outside Latin-1, and surrogate pairs before, inside, and after the region
    "日本語テキスト",
    "😀abc",
    "a😀bc",
    "abc😀",
    "😀😀😀",
    "ab\ud800c",
    "\udc00abc"
  )

  private def substring(start: Long, len: Long): VExpr =
    ScalarFunctions
      .lookup("substring", Seq(s, Const(start, PType.Int64), Const(len, PType.Int64)))
      .get

  private def batch: Batch = Batch(
    Array[Vec](StrVec(strings.toArray, strings.map(_ == null).toArray)),
    strings.size
  )

  private def results(e: VExpr): Seq[Any] =
    val v = e.eval(batch)
    (0 until v.size).map(v.get)

  test("should give the same substrings as utf8Substring for every start and length") {
    for
      start <- -20L to 20L
      len   <- Seq(0L, 1L, 2L, 3L, 5L, 16L, 100L, Long.MaxValue)
    do
      val plain  = substring(start, len)
      val kernel = SubstringKernel.rewrite(plain)
      kernel shouldNotBe plain
      val expected = strings.map(x =>
        if x == null then
          null
        else
          ScalarFunctions.utf8Substring(x, start, Some(len))
      )
      results(kernel) shouldBe expected
      results(plain) shouldBe expected
  }

  test("should return a cached string for one-char Latin-1 results") {
    val kernel = SubstringKernel(3L, 1L)
    val a      = kernel.eval(StrVec(strings.toArray, strings.map(_ == null).toArray), strings.size)
    a.get(0) shouldBe "2"
    a.get(0).asInstanceOf[AnyRef] shouldBeTheSameInstanceAs
      kernel.eval(StrVec(Array("xy2"), null), 1).get(0).asInstanceOf[AnyRef]
  }

  test("should leave negative lengths and non-constant arguments to the row function") {
    // Compared as one instance: two lookups may hold different closures, which are never equal
    val negative = substring(1, -1)
    SubstringKernel.rewrite(negative) shouldBeTheSameInstanceAs negative
    intercept[WvletLangException] {
      results(SubstringKernel.rewrite(negative))
    }
    val dynamic =
      ScalarFunctions
        .lookup("substring", Seq(s, ColRef(1, PType.Int64, "k"), Const(1L, PType.Int64)))
        .get
    SubstringKernel.rewrite(dynamic) shouldBe dynamic
  }

  test("should compute the call's own arguments when they differ from the kernel's constants") {
    val k = SubstringKernel(2L, 1L)
    k.accepts(Seq(s, Const(2L, PType.Int64), Const(1L, PType.Int64))) shouldBe true
    k.accepts(Seq(s, Const(3L, PType.Int64), Const(1L, PType.Int64))) shouldBe false
    k(Array[Any]("abcd", 3L, 2L)) shouldBe "cd"
  }

end SubstringKernelTest

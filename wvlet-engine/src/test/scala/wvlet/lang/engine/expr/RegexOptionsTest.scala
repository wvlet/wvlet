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

/** The regexp functions and their options give DuckDB's results on every platform */
class RegexOptionsTest extends UniTest:
  import RegexCases.*

  private def const(v: Any): Const =
    v match
      case null =>
        Const(null, PType.Null)
      case l: Long =>
        Const(l, PType.Int64)
      case s =>
        Const(s, PType.Str)

  private def lookup(name: String, args: Seq[VExpr]): VExpr = ScalarFunctions.lookup(name, args).get

  private def value(e: VExpr): Any = e.eval(Batch.ofRows(1)).get(0)

  test("give DuckDB's results") {
    val wrong = (valid ++ folding).flatMap { c =>
      val v =
        try
          value(lookup(c.name, c.args.map(const)))
        catch
          case e: Throwable =>
            s"failed: ${e}"
      Option.when(v != c.expected)(s"${c.name}${c.args.mkString("(", ", ", ")")} gave ${v}")
    }
    wrong shouldBe Nil
  }

  test("match long texts and long classes case-insensitively") {
    val text    = "a😀".repeat(20000)
    val letters = (0x4e00 until 0x4e00 + 10000).map(_.toChar).mkString
    val failed  = Seq(
      text                -> "(?i)[^,]+",
      "ıI".repeat(20000)  -> "(?i)[iı]+",
      "iI".repeat(20000)  -> "(?i)i+",
      "日😀".repeat(20000) -> "(?i)\\W+",
      "ss".repeat(20000)  -> "(?i)\\w+",
      letters             -> s"(?i)[${letters}]+"
    ).filter { (s, p) =>
      try
        value(lookup("regexp_extract", Seq(s, p).map(const))) != s
      catch
        case _: Throwable =>
          true
    }
    failed.map(_._2.take(20)) shouldBe Nil
  }

  test("keep a limited number of compiled patterns") {
    val n       = RegexOptions.MaxPatterns * 3
    val matched = (0 until n).count { i =>
      value(lookup("regexp_matches", Seq(s"id${i}", s"^id${i}$$").map(const))) == true
    }
    matched shouldBe n
    (RegexOptions.Default.keptPatterns <= RegexOptions.MaxPatterns) shouldBe true
  }

  test("keep the last pattern of a call, and read each row's own from a column") {
    val patterns = RegexOptions().patternsOfCall
    patterns("^a") shouldBeTheSameInstanceAs patterns("^a")
    Seq("^a", "^b", "^a", "^a", "^b").map(p => patterns(p).pattern) shouldBe
      Seq("^a", "^b", "^a", "^a", "^b")
  }

  test("fail where DuckDB does") {
    val accepted = failing.filter { (name, args) =>
      try
        value(lookup(name, args.map(const)))
        true
      catch
        case _: WvletLangException =>
          false
    }
    accepted shouldBe Nil
  }

  test("reject unknown, NULL, and non-constant options when binding") {
    for (name, args) <- withOptions do
      val fixed                     = args.map(const)
      def message(o: VExpr): String =
        intercept[WvletLangException] {
          lookup(name, fixed :+ o)
        }.getMessage
      for o <- invalidOptions do
        message(Const(o, PType.Str)) shouldContain "Unrecognized"
      // A third NULL of regexp_extract is a group
      message(Const(null, PType.Str)) shouldContain "must not be NULL"
      message(ColRef(0, PType.Str, "o")) shouldContain "constant"
      message(Const(true, PType.Bool)) shouldContain "string"
      if name == "regexp_replace" then
        value(lookup(name, fixed :+ const("g"))) shouldBe "ABC"
      else
        message(const("g")) shouldContain "regexp_replace"
  }

  test("read a constant expression as options") {
    val o = CastExpr(const("i"), PType.Str)
    value(lookup("regexp_matches", Seq(const("ABC"), const("abc"), o))) shouldBe true
  }

  test("tell options apart in signatures") {
    val s    = ColRef(0, PType.Str, "s")
    val sigs = Seq("", "i", "l", "s", "il").map(o =>
      lookup("regexp_matches", Seq(s, const("a"), const(o))).display
    )
    sigs.distinct.size shouldBe sigs.size
    // Also when the options are an expression
    val cast = lookup("regexp_matches", Seq(s, const("a"), CastExpr(const("i"), PType.Str))).display
    cast shouldBe sigs(1)
  }

end RegexOptionsTest

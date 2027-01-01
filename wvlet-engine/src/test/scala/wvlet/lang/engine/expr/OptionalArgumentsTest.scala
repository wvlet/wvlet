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

case class OptionalCase(name: String, args: Seq[Any], expected: Any)

/** Results of optional arguments, checked on each platform and against DuckDB */
object OptionalCases:
  val valid: Seq[OptionalCase] = Seq(
    OptionalCase("trim", Seq("xxaxyx", "xy"), "a"),
    OptionalCase("ltrim", Seq("xxaxyx", "xy"), "axyx"),
    OptionalCase("rtrim", Seq("xxaxyx", "xy"), "xxa"),
    OptionalCase("trim", Seq("😀a😀", "😁"), "😀a😀"),
    OptionalCase("trim", Seq("😀a", "😀"), "a"),
    OptionalCase("ltrim", Seq("😀a😀", "😁"), "😀a😀"),
    OptionalCase("rtrim", Seq("a😀", "😀"), "a"),
    OptionalCase("ltrim", Seq("a-b", "a-c"), "b"),
    OptionalCase("ltrim", Seq("abc", ""), "abc"),
    OptionalCase("rtrim", Seq("aaa", "a"), ""),
    OptionalCase("ltrim", Seq("a", null), null),
    OptionalCase("rtrim", Seq(null, "a"), null),
    OptionalCase("trunc", Seq(0.29, 2L), 0.28),
    OptionalCase("trunc", Seq(4.35, 2L), 4.34),
    OptionalCase("trunc", Seq(-1.2345, 2L), -1.23),
    OptionalCase("trunc", Seq(22.25, -1L), 20.0),
    OptionalCase("trunc", Seq(1.5, 400L), 1.5),
    OptionalCase("trunc", Seq(1.5, -308L), 0.0),
    OptionalCase("trunc", Seq(1.5, -309L), 1.5),
    OptionalCase("trunc", Seq(1.5, -400L), 1.5),
    OptionalCase("trunc", Seq(1e300, 20L), 1e300),
    OptionalCase("trunc", Seq(1.55, "1"), 1.5),
    OptionalCase("trunc", Seq(12345L, -2L), 12300L),
    OptionalCase("trunc", Seq(-12399L, -2L), -12300L),
    OptionalCase("trunc", Seq(12345L, 9L), 12345L),
    OptionalCase("trunc", Seq(9223372036854775807L, -18L), 9000000000000000000L),
    OptionalCase("trunc", Seq(5L, -19L), 0L),
    OptionalCase("trunc", Seq(5L, null), null),
    OptionalCase("list_sort", Seq(Seq(3L, 1L, null, 2L), "desc"), Seq(3L, 2L, 1L, null)),
    OptionalCase(
      "list_sort",
      Seq(Seq(3L, 1L, null, 2L), "ASC", "nulls first"),
      Seq(null, 1L, 2L, 3L)
    ),
    OptionalCase(
      "array_sort",
      Seq(Seq(3L, 1L, null, 2L), "DESCENDING", "nulls_first"),
      Seq(null, 3L, 2L, 1L)
    ),
    OptionalCase(
      "list_sort",
      Seq(Seq(3L, 1L, null, 2L), "order_default", "default"),
      Seq(1L, 2L, 3L, null)
    ),
    OptionalCase("list_sort", Seq(Seq(3L, 1L, null, 2L), null), null),
    OptionalCase("list_sort", Seq(Seq(3L, 1L, null, 2L), "asc", null), null),
    OptionalCase(
      "list_reverse_sort",
      Seq(Seq(3L, 1L, null, 2L), "nulls last"),
      Seq(3L, 2L, 1L, null)
    ),
    OptionalCase(
      "array_reverse_sort",
      Seq(Seq(3L, 1L, null, 2L), "NULLS FIRST"),
      Seq(null, 3L, 2L, 1L)
    ),
    OptionalCase("list_reverse_sort", Seq(Seq(3L, 1L, null, 2L), null), null),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, 2L), Seq(1L, 3L, 5L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 2L, 4L, 2L), Seq(2L, 4L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, -1L), Seq()),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 5L, 1L, -1L), Seq(5L, 4L, 3L, 2L, 1L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), -1L, -5L, -2L), Seq(5L, 3L, 1L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 0L, 100L, 2L), Seq(1L, 3L, 5L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 4L, 2L, 1L), Seq()),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 100L, -100L, -2L), Seq(5L, 3L, 1L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, 9L), Seq(1L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, 9223372036854775807L), Seq(1L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 4L, 2L, -1L), Seq(4L, 3L, 2L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 5L, 0L, -2L), Seq(5L, 3L, 1L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 0L, 5L, -1L), Seq()),
    OptionalCase(
      "list_slice",
      Seq(Seq(1L, 2L, 3L, 4L, 5L), 5L, 1L, -9223372036854775807L),
      Seq(5L)
    ),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 3L, 1L, 0L), Seq()),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 4294967297L, 4294967298L), Seq()),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), -4294967297L, 2L), Seq(1L, 2L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, -4L), Seq(1L, 2L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 0L, -1L), Seq(1L, 2L, 3L, 4L, 5L)),
    OptionalCase("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, null), null),
    OptionalCase("array_length", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L), 5L),
    OptionalCase("array_length", Seq(Seq(1L, 2L, 3L, 4L, 5L), null), null)
  )

  /** The trims without characters remove space separators only */
  val spaces: Seq[OptionalCase] =
    val removed = (Seq(0x20, 0xa0, 0x1680, 0x202f, 0x205f, 0x3000) ++ (0x2000 to 0x200a)).map(
      _.toChar
    )
    val kept = ((0x01 to 0x1f) ++ Seq(0x7f, 0x85, 0x180e, 0x200b, 0x2028, 0x2029, 0x2060, 0xfeff))
      .map(_.toChar)
    val padding = removed.mkString
    (removed.map(c => (c.toString, "")) ++ kept.map(c => (c.toString, c.toString))).flatMap {
      (c, left) =>
        Seq(
          OptionalCase("trim", Seq(s"${c}a${c}b${c}"), s"${left}a${c}b${left}"),
          OptionalCase("ltrim", Seq(s"${c}a${c}"), s"${left}a${c}"),
          OptionalCase("rtrim", Seq(s"${c}a${c}"), s"${c}a${left}")
        )
    } ++
      Seq(
        OptionalCase("trim", Seq(s"${padding}a${padding}"), "a"),
        OptionalCase("trim", Seq(" \t a \n "), "\t a \n"),
        OptionalCase("trim", Seq(" 😀 "), "😀"),
        OptionalCase("ltrim", Seq(padding), ""),
        OptionalCase("rtrim", Seq(padding), ""),
        OptionalCase("trim", Seq(""), ""),
        OptionalCase("trim", Seq(null), null),
        OptionalCase("ltrim", Seq(null), null)
      )

  val failing: Seq[(String, Seq[Any])] = Seq(
    ("ltrim", Seq("a", 1L)),
    ("rtrim", Seq(1L, "1")),
    ("trunc", Seq(1.5, 1.6)),
    ("list_sort", Seq(Seq(3L, 1L, null, 2L), "up")),
    ("list_sort", Seq(Seq(3L, 1L, null, 2L), " desc ")),
    ("list_sort", Seq(Seq(3L, 1L, null, 2L), "asc", "first")),
    ("list_sort", Seq(Seq(3L, 1L, null, 2L), 1L)),
    ("list_sort", Seq(Seq(3L, 1L, null, 2L), "desc", "desc")),
    ("list_reverse_sort", Seq(Seq(3L, 1L, null, 2L), "desc")),
    ("list_reverse_sort", Seq(Seq(3L, 1L, null, 2L), "asc", "nulls last")),
    ("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, 0L)),
    ("list_slice", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L, 5L, 1.6)),
    ("array_length", Seq(Seq(1L, 2L, 3L, 4L, 5L), 2L)),
    ("array_length", Seq(Seq(1L, 2L, 3L, 4L, 5L), 0L)),
    ("array_length", Seq("abc", 1L)),
    ("len", Seq(Seq(1L, 2L, 3L, 4L, 5L), 1L))
  )

end OptionalCases

class OptionalArgumentsTest extends UniTest:
  import OptionalCases.*

  private def const(v: Any): Const =
    v match
      case null =>
        Const(null, PType.Null)
      case l: Long =>
        Const(l, PType.Int64)
      case d: Double =>
        Const(d, PType.Float64)
      case s: String =>
        Const(s, PType.Str)
      case other =>
        Const(other, PType.AnyT)

  private def value(name: String, args: Seq[Any]): Any = ScalarFunctions
    .lookup(name, args.map(const))
    .get
    .eval(Batch.ofRows(1))
    .get(0)

  test("give DuckDB's results") {
    val wrong = (valid ++ spaces).flatMap { c =>
      val v =
        try
          value(c.name, c.args)
        catch
          case e: Throwable =>
            s"failed: ${e}"
      Option.when(v != c.expected)(s"${c.name}${c.args.mkString("(", ", ", ")")} gave ${v}")
    }
    wrong shouldBe Nil
  }

  test("fail where DuckDB does") {
    val accepted = failing.filter { (name, args) =>
      try
        value(name, args)
        true
      catch
        case _: WvletLangException =>
          false
    }
    accepted shouldBe Nil
  }

  test("tell calls that differ in a constant argument apart") {
    val x                                        = ColRef(0, PType.AnyT, "x")
    val d                                        = ColRef(0, PType.Decimal(10, 4), "d")
    def idOf(name: String, args: VExpr*): ExprId = ScalarFunctions.lookup(name, args).get.id
    def s(v: String): VExpr                      = Const(v, PType.Str)
    val ids                                      = Seq(
      idOf("list_sort", x),
      idOf("list_sort", x, s("desc")),
      idOf("list_sort", x, s("asc"), s("nulls first")),
      idOf("list_sort", x, s("desc"), s("nulls first")),
      idOf("trunc", d, Const(1L, PType.Int64)),
      idOf("trunc", d, Const(2L, PType.Int64)),
      idOf("trunc", d, Const(-1L, PType.Int64)),
      idOf("trunc", d, Const(-2L, PType.Int64))
    )
    ids.distinct.size shouldBe ids.size
  }

end OptionalArgumentsTest

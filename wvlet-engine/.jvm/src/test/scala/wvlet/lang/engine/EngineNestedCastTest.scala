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
package wvlet.lang.engine

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.expr.NestedCasts
import wvlet.lang.engine.expr.NestedCasts.Shape
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.lang.engine.vector.PType
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import scala.collection.immutable.ListMap

/** Casts to MAP and STRUCT types convert keys, values, and fields as DuckDB does */
class EngineNestedCastTest extends UniTest:
  private val runner = DifferentialRunner()

  private def results(q: String): (String, String) = runner.results(
    KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
  )

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = results(q)
      // The engine doesn't type MAP and STRUCT values: compare their values
      def values(r: String) = r.substring(r.indexOf(": ") + 2)
      val same              =
        if e.startsWith("untyped") then
          values(d) == values(e)
        else
          d == e
      Option.when(!same)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("casts to MAP convert keys and values") {
    check(
      "select cast(MAP{'3':3} as MAP(INT,INT)) x",
      "select cast(MAP{'k':1.5} as MAP(VARCHAR, DECIMAL(4,2))) x",
      "select try_cast(MAP{'a':100000} as MAP(VARCHAR, SMALLINT)) x",
      // A key that fails makes the map NULL, a value only itself
      "select try_cast([MAP{'a':1}, MAP{'3':3}, MAP{'b':2}] AS MAP(INT,INT)[]) x",
      "select try_cast(MAP{'1':'z', '2':'3'} as MAP(INT,INT)) x"
    )
    results("select cast(MAP{'a':100000} as MAP(VARCHAR, SMALLINT)) x")._2 shouldContain
      "out of the range"
    results("select cast(MAP{'1':1,'01':2} as MAP(INT,INT)) x")._2 shouldContain
      "Map keys must be unique"
  }

  test("a MAP can't be cast to a STRUCT") {
    for q <- Seq(
        "select cast(MAP{'a':1} as STRUCT(a INT)) x",
        "select cast([MAP{'a':1}] as STRUCT(a INT)[]) x",
        "select cast(m as STRUCT(a INT)) x from (select MAP{'a':1} as m)"
      )
    do
      val (d, e) = results(q)
      d shouldContain "Unimplemented type for cast"
      e shouldContain "A value of type"
    check("select try_cast(MAP{'a':1} as STRUCT(a INT)) x")
  }

  test("a TRY_CAST of a VARIANT to a list is NULL when any element fails") {
    check(
      "select try_cast([['bad'], ['2']]::variant as INTEGER[][]) x",
      "select try_cast([['1'], ['bad'], ['3']]::variant as INTEGER[][]) x",
      "select try_cast([['1'], ['3']]::variant as INTEGER[][]) x",
      // Not from a VARIANT, only the element is NULL
      "select try_cast(['bad', '2'] as INTEGER[]) x"
    )
  }

  // The SQL parser's STRUCT type: each field as its text
  private def shape(fields: String*): Shape = NestedCasts.shapeOf(
    DataType.GenericType(
      DataType.parse("struct").typeName,
      fields.toList.map(f => DataType.UnresolvedTypeParameter(f, None))
    ),
    _ => ""
  )

  private val s = ListMap("a" -> 100000, "b" -> 1)

  test("casts to STRUCT pair fields by name") {
    val reordered = shape("b BIGINT", "a SMALLINT")
    intercept[WvletLangException] {
      NestedCasts.cast(s, reordered, tryCast = false, whole = false)
    }
    NestedCasts.cast(s, reordered, tryCast = true, whole = false) shouldBe
      ListMap("b" -> 1L, "a" -> null)
    NestedCasts.cast(s, shape("b SMALLINT", "a BIGINT"), tryCast = false, whole = false) shouldBe
      ListMap("b" -> 1, "a" -> 100000L)
    NestedCasts.cast(s, shape("a BIGINT", "b BIGINT", "c BIGINT"), false, false) shouldBe
      ListMap("a" -> 100000L, "b" -> 1L, "c" -> null)
    NestedCasts.cast(s, shape("b SMALLINT"), false, false) shouldBe ListMap("b" -> 1)
    NestedCasts.cast(s, shape("B BIGINT"), false, false) shouldBe ListMap("B" -> 1L)
    // No matching member fails, even for a TRY_CAST
    intercept[WvletLangException] {
      NestedCasts.cast(s, shape("z INTEGER"), tryCast = true, whole = false)
    }
    val list = Shape.ListOf(reordered)
    intercept[WvletLangException] {
      NestedCasts.cast(List(s), list, tryCast = false, whole = false)
    }
    NestedCasts.cast(List(s), Shape.ListOf(shape("b SMALLINT", "a BIGINT")), false, false) shouldBe
      List(ListMap("b" -> 1, "a" -> 100000L))
  }

  test("a STRUCT field type the engine can't read is not supported") {
    intercept[WvletLangException] {
      shape("x Y int")
    }.statusCode.name shouldBe "NOT_IMPLEMENTED"
    shape("m map(varchar, int[])", "s struct(x int)") shouldBe
      Shape.StructOf(
        List("m", "s"),
        List(
          Shape.MapOf(Shape.Scalar(PType.Str, ""), Shape.ListOf(Shape.Scalar(PType.Int32, ""))),
          Shape.StructOf(List("x"), List(Shape.Scalar(PType.Int32, "")))
        )
      )
  }

end EngineNestedCastTest

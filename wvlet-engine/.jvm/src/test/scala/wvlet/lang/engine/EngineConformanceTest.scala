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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal

/**
  * Tests the comparison itself: next to DuckDB's value, an injected engine value of the same class
  * must match, and one of another class, which mostly prints alike, must not
  */
class EngineConformanceTest extends UniTest:
  import PType.*

  private val conformance     = EngineConformance("spec/basic", Nil, _ => ())
  override def afterAll: Unit = conformance.close()

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def matches(expr: String, v: Any, t: PType): Boolean =
    val unit = CompilationUnit.fromWvletString(s"select sql\"${expr}\" as v")
    val c    = compiler.compileSingleUnit(unit)
    c.hasFailures shouldBe false
    given Context = c.context
    val q         = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context])
    val r         =
      conformance.compareResult(expr, q) {
        EngineResult(
          Schema(IndexedSeq(Field("v", t))),
          Seq(Batch(Array(Vec.fromValues(t, Seq(v))), 1))
        )
      }
    // A rejected query would match anything, and a broken injected value nothing
    if r.message.startsWith("skipped") || r.message.startsWith("engine error") then
      fail(r.message)
    r.matched

  private val same: Seq[(String, Any, PType)] = Seq(
    ("1", 1L, Int64),
    ("cast(1 as bigint)", 1, Int32),
    ("cast(1 as hugeint)", 1L, Int64),
    ("cast(1 as hugeint)", JBigDecimal("1"), Decimal(38, 0)),
    ("cast(1 as smallint)", 1, AnyT),
    ("cast(1.5 as float)", 1.5, Float64),
    ("cast(1 as decimal(10,1))", JBigDecimal("1.0"), Decimal(10, 1)),
    ("'1'", "1", AnyT),
    ("'1'", "1", Str),
    ("true", true, AnyT),
    ("date '2024-01-01'", 19723, Date),
    ("timestamp '1970-01-01 00:00:01'", 1000000L, Timestamp),
    ("timestamptz '1970-01-01 00:00:01+00'", 1000000L, TimestampTz),
    ("cast(null as integer)", null, AnyT),
    ("[1, null]", Seq(1, null), AnyT),
    ("[cast(1 as bigint)]", Seq(1L), AnyT),
    ("[[1]]", Seq(Seq(1)), AnyT),
    ("['it''s']", Seq("it's"), AnyT),
    ("[1.50]", Seq(JBigDecimal("1.5")), AnyT),
    ("map([1], [2])", Map(1 -> 2), AnyT),
    ("struct_pack(b := 1, a := 'x')", Map("a" -> "x", "b" -> 1), AnyT)
  )

  private val different: Seq[(String, Any, PType)] = Seq(
    ("1", "1", Str),
    ("1", "1", AnyT),
    ("1", 1.0, Float64),
    ("1", JBigDecimal("1"), Decimal(10, 0)),
    ("cast(1 as hugeint)", 1.0, Float64),
    ("cast(1 as double)", 1L, Int64),
    ("cast(1 as decimal(10,0))", 1L, Int64),
    ("'1'", 1L, AnyT),
    ("'true'", true, AnyT),
    ("true", "true", AnyT),
    ("date '2024-01-01'", "2024-01-01", Str),
    ("'2024-01-01'", 19723, Date),
    ("'1970-01-01 00:00:01'", 1000000L, Timestamp),
    ("cast(null as integer)", "null", AnyT),
    ("'[1]'", Seq(1), AnyT),
    ("[1]", "[1]", Str),
    ("[1]", Seq("1"), AnyT),
    ("['1']", Seq(1), AnyT),
    ("[1]", Seq(1L), AnyT),
    ("[1]", Seq(1.0), AnyT),
    ("[1]", Seq(JBigDecimal("1")), AnyT),
    ("[true]", Seq("true"), AnyT),
    ("[[1]]", Seq(Seq("1")), AnyT),
    ("[]", Seq(""), AnyT),
    ("['a, b']", Seq("a", "b"), AnyT),
    ("['a'', ''b']", Seq("a", "b"), AnyT),
    ("[null]", Seq("NULL"), AnyT),
    ("map([1], [2])", Map("1" -> 2), AnyT),
    ("map([1], [2])", Map(1 -> "2"), AnyT),
    ("struct_pack(a := 1)", Map("a" -> "1"), AnyT)
  )

  private def show(c: (String, Any, PType)): String =
    s"${c._1} and ${Option(c._2).map(_.getClass.getSimpleName).orNull} ${c._2} (${c._3})"

  test("should accept equal values of the same class") {
    same.filterNot(matches(_, _, _)).map(show) shouldBe Nil
  }

  test("should reject values of another class") {
    different.filter(matches(_, _, _)).map(show) shouldBe Nil
  }

end EngineConformanceTest

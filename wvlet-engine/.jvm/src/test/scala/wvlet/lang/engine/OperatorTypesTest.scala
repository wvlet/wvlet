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
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import java.sql.SQLException

/** The types that the Typer gives a flow's arithmetic are those of DuckDB's results */
class OperatorTypesTest extends UniTest:
  private val operands = List(
    "1::int",
    "1::long",
    "1::float",
    "1::double",
    "1.5",
    "2",
    "3000000000",
    "'2024-01-01'::date",
    "'2024-01-01 00:00:00'::timestamp",
    "'10:00:00'::time",
    "'1 hour'::duration"
  )

  /** The Typer's type of an expression, a decimal without its width */
  private def typeOf(e: String): String =
    val unit = CompilationUnit.fromWvletString(s"select ${e} as x")
    Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."))).compileSingleUnit(unit)
    EngineTPCHBench.queryOf(unit).get.relationType.fields.head.dataType match
      case _: DataType.DecimalType =>
        "decimal"
      case t =>
        t.typeDescription

  private val duckdbNames = Map("integer" -> "int", "bigint" -> "long", "interval" -> "duration")

  test("type + - * / % as DuckDB does, where it takes the operands") {
    val conn = DuckDB.connect()
    try
      def duckdbTypeOf(e: String): Option[String] =
        val sql = e.replace("::long", "::bigint").replace("::duration", "::interval")
        // A failed statement can't run another query
        val stmt = conn.createStatement()
        try
          val rs = stmt.executeQuery(s"select typeof(${sql})")
          rs.next()
          val name = rs.getString(1).toLowerCase
          Some(duckdbNames.getOrElse(name, name.replaceFirst("\\(.*", "")))
        catch
          case _: SQLException =>
            None
        finally
          stmt.close()
      val typed =
        for
          op <- List("+", "-", "*", "/", "%")
          l  <- operands
          r  <- operands
          e = s"${l} ${op} ${r}"
          t <- duckdbTypeOf(e)
        yield (e, t)
      (typed.size > 250) shouldBe true
      typed.filter((e, t) => typeOf(e) != t).map((e, t) => s"${e}: ${typeOf(e)}, not ${t}") shouldBe
        Nil
    finally
      conn.close()
  }

  private val row =
    "from [['10:00:00'::time, '2024-01-01'::date, 7, 2, 1.5, 2.26::double]] as t(c, d, i, j, p, f)\n"

  for (flow, sql) <- List(
      (
        "select d + c as a, c + d as b",
        "select timestamp '2024-01-01 10:00', timestamp '2024-01-01 10:00'"
      ),
      (
        "select c + '1 hour'::duration as a, c - '11 hours'::duration as b, '1 hour'::duration + c as e",
        "select time '11:00', time '23:00', time '11:00'"
      ),
      ("where c > '09:00:00'\nselect c", "select time '10:00'"),
      ("select i / j as a, (i / j).to_string as b", "select 3.5e0, '3.5'"),
      ("select half(i) as a, exact(i) as b", "select 4, 3.5e0"),
      ("select i.xor(j) as a, 12.xor(10) as b, (i / j).mod(2) as e", "select 5, 6, 1.5e0"),
      ("select v as a, v.abs as b", "select -3.5e0, 3.5e0"),
      ("select text(p, f) as a", "select '3.76'")
    )
  do
    test(s"flow: ${flow.replace("\n", " | ")}") {
      val defs =
        """def half(n: int): int = n / 2
          |def exact(n: int): double = n / 2
          |val v = -(7 / 2)
          |def text(p: decimal, f: double): string = p + f
          |""".stripMargin
      val expected = FlowRows.duckdb(sql)
      FlowRows.engine(s"${defs}${row}${flow}") shouldBe expected
      FlowRows.generated(s"${defs}${row}${flow}") shouldBe expected
    }

end OperatorTypesTest

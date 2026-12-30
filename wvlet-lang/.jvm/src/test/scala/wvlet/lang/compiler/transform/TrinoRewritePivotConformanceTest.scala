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
package wvlet.lang.compiler.transform

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of PIVOT to GROUP BY (formal/, exported by `lake exe
  * pivot-traces`) against [[TrinoRewritePivot]]. The model proves that the rewritten query keeps
  * the rows of the pivot; this test checks that the rule writes the grouping keys, the columns, and
  * the FILTER clauses that the model does. `PivotAgreementTest` in wvlet-runner compares the rows
  */
class TrinoRewritePivotConformanceTest extends UniTest:

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        fail(s"Expected a string: ${other.toJSON}")

  private val cases: List[Map[String, JSONValue]] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/compiler/transform/pivot-traces.json")
        )
      )(_.mkString)
    arr(obj(JSON.parse(text))("cases")).map(obj)

  private case class Item(name: String, sql: String)

  private def items(c: Map[String, JSONValue], key: String): List[Item] = arr(c(key))
    .map(obj)
    .map(i => Item(str(i("name")), str(i("sql"))))

  private def sqlOf(e: Expression): String = SqlGenerator(
    CodeFormatterConfig(sqlDBType = DBType.Trino, fitToLine = true, maxLineWidth = 100000)
  ).print(e).replaceAll("\\s+", " ").replace(")filter", ") filter")

  private def itemOf(name: NameExpr, e: Expression): Item = Item(
    if name.isEmpty then
      ""
    else
      name.leafName
    ,
    sqlOf(e)
  )

  /** The grouping keys and the select items of the group by that the rule makes of the pivot */
  private def rewritten(query: String): (List[Item], List[Item]) =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    val unit     = CompilationUnit.fromWvletString(query)
    compiler.compileSingleUnit(unit)
    groupByOf(unit, query)

  private def groupByOf(unit: CompilationUnit, query: String): (List[Item], List[Item]) =
    val found = List.newBuilder[(List[Item], List[Item])]
    unit
      .resolvedPlan
      .traverse {
        case p: Pivot =>
          fail(s"The pivot stays: ${query}")
        case Project(g: GroupBy, items, _) =>
          found += (
            (
              g.groupingKeys.map(k => itemOf(k.name, k.child)),
              items.map {
                case s: SingleColumn =>
                  itemOf(s.nameExpr, s.expr)
                case other =>
                  fail(s"Unexpected item ${other}: ${query}")
              }
            )
          )
      }
    found.result() match
      case List(one) =>
        one
      case other =>
        fail(s"Expected one group by, but found ${other.size}: ${query}")

  test("write the group by of the model for every pivot") {
    cases.size shouldBe 365
    val wrong = cases.flatMap { c =>
      val query          = str(c("query"))
      val expected       = (items(c, "keys"), items(c, "keys") ++ items(c, "columns"))
      val (keys, select) = rewritten(query)
      Option.when((keys, select) != expected)(
        s"${query}\n  expected: ${expected}\n  actual:   ${(keys, select)}"
      )
    }
    wrong.take(5).foreach(w => warn(w))
    wrong.size shouldBe 0
  }

  // Wvlet has no syntax for the FILTER clause of a call, which the rule also extends. A function's
  // SQL template can have one, as text
  test("extend the FILTER clause of a call in the plan") {
    val query    = "from [['a', 1]] as t(s, k)\npivot on s in ('a', null)\nagg count(*)"
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    val unit     = CompilationUnit.fromWvletString(query)
    val context  = compiler.compileSingleUnit(unit).context
    val k        = UnquotedIdentifier("k", NoSpan)
    val own      = Or(
      Eq(k, LongLiteral(1, "1", NoSpan), NoSpan),
      Eq(k, LongLiteral(2, "2", NoSpan), NoSpan),
      NoSpan
    )
    unit.resolvedPlan = unit
      .resolvedPlan
      .transformUpExpressions { case f: FunctionApply =>
        f.copy(filter = Some(own))
      }
    unit.dbTypeOverride = Some(DBType.Trino)
    TrinoRewritePivot.run(unit, context.withCompilationUnit(unit))
    groupByOf(unit, query)._2.map(_.sql) shouldBe
      List(
        "count(*) filter (where (k = 1 or k = 2) and s = 'a')",
        "count(*) filter (where (k = 1 or k = 2) and s is null)"
      )
  }

end TrinoRewritePivotConformanceTest

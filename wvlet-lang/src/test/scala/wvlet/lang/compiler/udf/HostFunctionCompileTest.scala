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
package wvlet.lang.compiler.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.NativeExpression
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/** Declarations of host-registered functions, and calls of them, in the compiler */
class HostFunctionCompileTest extends UniTest:
  private val declarations =
    """def score(text: string): double = native
      |def tokens(text: string): (token: string, pos: int) = native
      |""".stripMargin

  private def compile(query: String, dbType: DBType, hostUnit: Boolean = true): String =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = dbType)
    )
    val fnUnit =
      if hostUnit then
        CompilationUnit.ofHostFunctions(declarations)
      else
        CompilationUnit.fromWvletString(declarations)
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileMultipleUnits(List(fnUnit), unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  private def functionDefs(text: String, hostUnit: Boolean): List[FunctionDef] =
    val unit =
      if hostUnit then
        CompilationUnit.ofHostFunctions(text)
      else
        CompilationUnit.fromWvletString(text)
    val defs = List.newBuilder[FunctionDef]
    ParserPhase
      .parseOnly(unit)
      .traverse { case t: TopLevelFunctionDef =>
        defs += t.functionDef
      }
    defs.result()

  test("should parse a row return type and mark host declarations") {
    val defs = functionDefs(declarations, hostUnit = true)
    defs.map(_.name.name) shouldBe List("score", "tokens")
    defs(1).retType match
      case Some(s: DataType.SchemaType) =>
        s.columnTypes.map(_.name.name) shouldBe List("token", "pos")
      case other =>
        fail(s"Unexpected return type: ${other}")
    defs
      .flatMap(_.expr)
      .collect { case n: NativeExpression =>
        n.hostFunction
      } shouldBe List(true, true)
    functionDefs(declarations, hostUnit = false)
      .flatMap(_.expr)
      .collect { case n: NativeExpression =>
        n.hostFunction
      } shouldBe List(false, false)
  }

  test("should reject a row type without columns") {
    val e = intercept[WvletLangException] {
      functionDefs("def f(x: int): () = native", hostUnit = false)
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
  }

  test("should type a call of a host function on the Wvlet engine") {
    val sql = compile("from [['a']] as t(text) select score(text) as s", DBType.Wvlet)
    sql shouldContain "select score(\"text\") as s"
  }

  test("should keep a script path relative to the declaring file's folder") {
    val unit = CompilationUnit(
      wvlet
        .lang
        .compiler
        .SourceFile(
          wvlet.lang.compiler.MemoryFile("models/q.wv", "def f(x: int): int = native 'udf/f.py'")
        )
    )
    val scripts = List.newBuilder[Option[String]]
    ParserPhase
      .parseOnly(unit)
      .traverse { case t: TopLevelFunctionDef =>
        t.functionDef
          .expr
          .foreach {
            case n: NativeExpression =>
              scripts += n.script
            case _ =>
          }
      }
    scripts.result() shouldBe List(Some("models/udf/f.py"))
    functionDefs("def f(x: int): int = native '/opt/udf/f.py'", hostUnit = false)
      .flatMap(_.expr)
      .collect { case n: NativeExpression =>
        n.script
      } shouldBe List(Some("/opt/udf/f.py"))
  }

  test("should reject a host function call on another engine") {
    for dbType <- Seq(DBType.DuckDB, DBType.Trino) do
      val e = intercept[WvletLangException] {
        compile("from [['a']] as t(text) select score(text) as s", dbType)
      }
      e.getMessage shouldContain "runs only on the Wvlet engine"
      val t = intercept[WvletLangException] {
        compile("from [['a']] as t(text) apply tokens(text)", dbType)
      }
      t.getMessage shouldContain "runs only on the Wvlet engine"
  }

  test("should reject DISTINCT in a host function call instead of dropping it") {
    val e = intercept[WvletLangException] {
      compile("from [['a']] as t(text) select score(distinct text) as s", DBType.Wvlet)
    }
    e.getMessage shouldContain "DISTINCT is not supported in the function score"
  }

  test("should apply only host table functions") {
    // A bare `= native` def stays a compiler or target-database function
    val e = intercept[WvletLangException] {
      compile("from [['a']] as t(text) apply tokens(text)", DBType.Wvlet, hostUnit = false)
    }
    e.getMessage shouldContain "Only a user-defined table function"
  }

  test("should find calls below the last operator of a subquery") {
    def callsUdf(condition: String): Boolean =
      val unit = CompilationUnit.fromWvletString(
        s"from [['a']] as t(x) where x in (from [['a']] as u(text) | where ${condition} | select text)"
      )
      Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet))
        .compileMultipleUnits(List(CompilationUnit.ofHostFunctions(declarations)), unit)
        .reportAllErrors
      val filters = List.newBuilder[Expression]
      unit
        .resolvedPlan
        .traverse { case f: Filter =>
          filters += f.filterExpr
        }
      val inFilter = UdfCalls.in(filters.result().head)
      UdfCalls.inPlan(unit.resolvedPlan) shouldBe inFilter
      inFilter

    callsUdf("score(text) > 0.5") shouldBe true
    callsUdf("text = 'a'") shouldBe false
  }

end HostFunctionCompileTest

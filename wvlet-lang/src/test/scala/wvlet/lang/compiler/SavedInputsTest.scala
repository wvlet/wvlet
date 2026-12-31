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
package wvlet.lang.compiler

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.PrintedSql
import wvlet.lang.compiler.parser.PrintedWvlet
import wvlet.lang.model.expr.DotRef
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * The texts that the fuzz tests of the JVM found, on every platform: a regular expression or a
  * nesting depth that works on the JVM may fail on Scala.js. See design/testing.md
  */
class SavedInputsTest extends UniTest:
  private val dir = IOPath.parse("wvlet-lang/src/test/resources/fuzz")

  private def replay(target: String)(check: String => Unit): Unit =
    val files = FileSystem.list(dir.resolve(target))
    files.nonEmpty shouldBe true
    files.foreach { f =>
      try
        check(FileSystem.readString(f))
      catch
        case e: WvletLangException if !CompiledText.isCrash(e) =>
        case e: Throwable                                      =>
          fail(s"${target}/${f.fileName}: ${e}")
    }

  private def parse(text: String, isSql: Boolean): Unit =
    def unit = CompiledText.unitOf(text, isSql)
    ParserPhase.parseIntact(unit).errors.filter(CompiledText.isCrash(_)).foreach(e => throw e)
    ParserPhase.parseOnly(unit)

  private def failOn(result: PrintedSql.Result): Unit =
    result match
      case p: PrintedSql.Problem =>
        fail(s"${p.kind}: ${p.detail}")
      case _ =>

  private def compile(text: String, isSql: Boolean): Unit = CompiledText
    .dialects
    .foreach { db =>
      try
        CompiledText.compile(text, isSql, db, _ => ())
      catch
        case e: WvletLangException if !CompiledText.isCrash(e) =>
    }

  test("should parse the saved texts") {
    replay("wv-parse")(parse(_, isSql = false))
    replay("sql-parse")(parse(_, isSql = true))
    replay("type-parse")(DataTypeParser.parse(_))
  }

  test("should print the saved texts") {
    replay("wv-print")(s => failOn(PrintedWvlet.problemOf(CompilationUnit.fromWvletString(s))))
    replay("sql-convert")(s => failOn(PrintedWvlet.problemOf(CompilationUnit.fromSqlString(s))))
    replay("sql-print")(s => failOn(PrintedSql.problemOf(s)))
  }

  test("should compile the saved texts") {
    replay("wv-compile")(compile(_, isSql = false))
    replay("sql-compile")(compile(_, isSql = true))
  }

  private def nested(open: String, inner: String, close: String): Int => String =
    n => s"${open * n}${inner}${close * n}"

  private val deepTexts = List[Int => String](
    n => s"select ${nested("(", "1", ")")(n)}",
    n => s"select ${nested("f(", "1", ")")(n)}",
    n => s"select ${nested("[", "1", "]")(n)}",
    n => s"from t select a${" + 1" * n}",
    n => s"from t select a${".b" * n}",
    n => s"from t select a${", a" * n}",
    n => s"from t where a in (1${", 1" * n})",
    n => s"from t${"\nwhere a = 1" * n}",
    nested("from {", "from t", "}")
  )

  private def endsWell(depths: Int*)(run: String => Unit): Unit =
    for
      text <- deepTexts
      n    <- depths
    do
      SmallStack.errorOf(text(n))(run(text(n))) match
        case null                                                                   =>
        case e: WvletLangException if !CompiledText.isCrash(e, isDeepText = n > 50) =>
        case e                                                                      =>
          fail(s"${n} levels of ${text(1)}: ${e}")

  test("should end a deep or long text in SQL or an error") {
    endsWell(50, 900, 20000)(CompiledText.compile(_, isSql = false, DBType.DuckDB, _ => ()))
  }

  test("should format a deep or long text or end in an error") {
    endsWell(50, 900, 5000, 20000) { s =>
      WvletGenerator().print(ParserPhase.parseOnly(CompilationUnit.fromWvletString(s)))
    }
  }

  // Scala Native ends the process when some recursions run out of stack
  test("should walk over a deep or long text") {
    endsWell(50, 900, 5000, 20000) { s =>
      val nodes = ParserPhase.parseOnly(CompilationUnit.fromWvletString(s)).collectAllNodes
      nodes
        .collect { case r: DotRef =>
          r
        }
        .take(3)
        .foreach { r =>
          r.nameParts.size shouldBe r.toWvletAttributeName.split('.').length
          r.toSQLAttributeName shouldBe r.nameParts.mkString(".")
        }
    }
  }

end SavedInputsTest

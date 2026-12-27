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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

import java.io.File
import java.lang.reflect.InvocationTargetException
import java.net.URLClassLoader

/**
  * Hive's own parser accepts the SQL generated for Hive from the TPC-H and TPC-DS queries. This
  * checks the syntax only: no query runs.
  *
  * Pending unless `HIVE_PARSER_LIB` names the folder of `.github/scripts/fetch-hive-parser.sh`. The
  * daily tests run it; see design/testing.md
  */
class HiveSyntaxTest extends UniTest:
  /** Hive's `ParseDriver.parse`, on a class path of its own. Returns the error, if any */
  private lazy val hiveParser: Option[String => Option[String]] = sys
    .env
    .get("HIVE_PARSER_LIB")
    .map { dir =>
      val jars   = Option(File(dir).listFiles()).toArray.flatten.filter(_.getName.endsWith(".jar"))
      val loader = URLClassLoader(jars.map(_.toURI.toURL), ClassLoader.getPlatformClassLoader)
      val driver = loader.loadClass("org.apache.hadoop.hive.ql.parse.ParseDriver")
      val parse  = driver.getMethod("parse", classOf[String])
      sql =>
        try
          parse.invoke(driver.getConstructor().newInstance(), sql)
          None
        catch
          case e: InvocationTargetException =>
            Some(e.getCause.toString)
    }

  private def errorOf(sql: String): Option[String] = hiveParser
    .getOrElse(ignore("Set HIVE_PARSER_LIB to check the SQL for Hive with Hive's parser"))
    .apply(sql)

  test("tell what Hive can't parse") {
    errorOf("select a as `b c` from t") shouldBe None
    errorOf("select a as \"b c\" from t").getOrElse("") shouldContain "ParseException"
  }

  for (dir, queries) <- Seq("spec/sql/tpc-h" -> 22, "spec/sql/tpc-ds" -> 99) do
    test(s"generate SQL that Hive can parse from ${dir}") {
      errorOf("select 1") shouldBe None
      val compiler = Compiler(
        CompilerOptions(sourceFolders = List(dir), workEnv = WorkEnv(dir), dbType = DBType.Hive)
      )
      val units = compiler.localCompilationUnits.filter(_.sourceFile.fileName.endsWith(".sql"))
      units.size shouldBe queries
      val errors = units.flatMap { unit =>
        val result = compiler.compileSingleUnit(unit)
        val sql    = GenSQL.generateSQL(unit)(using result.context)
        errorOf(sql.linesIterator.filterNot(_.startsWith("--")).mkString("\n")).map(e =>
          s"${unit.sourceFile.fileName}: ${e}"
        )
      }
      errors.mkString("\n") shouldBe ""
    }

  test("generate SQL that Hive can parse from CTEs in subqueries") {
    errorOf("select 1") shouldBe None
    val errors = (HiveCTEs.queries ++ HiveCTEs.inserts).flatMap { q =>
      val sql = HiveCTEs.hiveSQL(q)
      errorOf(sql.linesIterator.filterNot(_.startsWith("--")).mkString("\n")).map(e =>
        s"${sql}: ${e}"
      )
    }
    errors.mkString("\n") shouldBe ""
  }

  test("generate table values that Hive can parse") {
    errorOf("select 1") shouldBe None
    val sql = List(
      "select * from (values (1, 10), (2, 20)) as t(id, x)",
      "select * from (values (1, 10)) as t",
      "select * from (values 1, 2) as t(id)",
      "select * from (values 1, 2) as t(\"my id\")",
      "select t.id from (values (1)) as t(id) join (values (1, 2)) as u(id, x) on t.id = u.id",
      "with t(id, x) as (values (1, 10)) select id from t",
      "with t as (select * from (values (1, 10)) as v(id, x)) select id from t",
      "select id from (values (1)) as t(id) where id in (select x from (values (2)) as u(x))",
      "select id from (values (1)) as t(id) union all select id from (values (2)) as u(id)",
      "insert into z values (1, 2), (3, 4)"
    ).map(CompilationUnit.fromSqlString)
    val flows = List(
      "from [[1, 10], [2, 20]] as t(id, x) select id",
      "from [[1, 10], [2, 20]] as t(id, x) where id > 1",
      "from [[1, 10], [2, 20]]",
      "val t(id, x) = [[1, 10], [2, 20]]\nfrom t select id",
      "val t(id:int, x:string) = []\nfrom t",
      "val t(id:int, x:string) = []\nfrom t as u(a, b) select a"
    ).map(CompilationUnit.fromWvletString)
    val errors = (sql ++ flows).flatMap { unit =>
      val generated = HiveCTEs
        .generate(unit)
        .linesIterator
        .filterNot(_.startsWith("--"))
        .mkString("\n")
      errorOf(generated).map(e => s"${unit.sourceFile.getContentAsString}\n${generated}: ${e}")
    }
    errors.mkString("\n\n") shouldBe ""
  }

end HiveSyntaxTest

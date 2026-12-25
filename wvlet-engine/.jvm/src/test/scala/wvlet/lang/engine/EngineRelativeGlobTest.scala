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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.util.Using

/**
  * Relative paths in queries are resolved against the engine's base folder (the CLI's working
  * folder), not the process's current folder
  */
class EngineRelativeGlobTest extends UniTest:
  private val work = Paths.get("target/engine-test/relative-glob").toAbsolutePath
  private val dir  = work.resolve("data")

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def run(e: WvletEngine, query: String): Seq[String] =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    e.execute(GenSQL.expand(q, summon[Context])).rows.map(_.mkString(",")).toSeq.sorted

  private val engine: WvletEngine =
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        for (n, f) <- Seq(1 -> "a", 2 -> "b") do
          st.execute(
            s"copy (select ${n} as n) to '${dir.resolve(s"${f}.parquet")}' (format parquet)"
          )
      }
    }
    WvletEngine(baseDir = work.toString)

  test("should read a relative glob under the base folder") {
    run(engine, "select n from 'data/*.parquet'") shouldBe Seq("1", "2")
  }

  test("should read a glob of the base folder's own files") {
    run(WvletEngine(baseDir = dir.toString), "select n from '*.parquet'") shouldBe Seq("1", "2")
  }

  test("should report a glob that matches no file as not found") {
    val e = intercept[WvletLangException] {
      run(engine, "select n from 'data/*-missing.parquet'")
    }
    e.statusCode shouldBe StatusCode.FILE_NOT_FOUND
  }

end EngineRelativeGlobTest

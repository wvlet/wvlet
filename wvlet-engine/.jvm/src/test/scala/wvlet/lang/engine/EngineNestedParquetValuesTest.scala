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
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.util.Using

/** Struct fields read from Parquet hold the same values as top-level columns of their type */
class EngineNestedParquetValuesTest extends UniTest:
  private val dir = Paths.get("target/engine-test/nested-parquet-values").toAbsolutePath

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def run(query: String): Seq[String] =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    engine.execute(GenSQL.expand(q, summon[Context])).rows.map(_.mkString(",")).toSeq

  private val engine: WvletEngine =
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        st.execute(
          s"copy (select {'i': (i + 18446744073709551605)::ubigint} as s from range(11) tbl(i)) to '${dir
              .resolve("ubigint-large.parquet")}' (format parquet)"
        )
        for t <- Seq("float", "ubigint") do
          st.execute(
            s"copy (select {'i': i::${t}} as s from range(11) tbl(i)) to '${dir.resolve(
                s"${t}.parquet"
              )}' (format parquet)"
          )
      }
    }
    WvletEngine(baseDir = dir.toString)

  test("min and max of structs compare FLOAT and UBIGINT fields as numbers") {
    run("select min(s)['i'], max(s)['i'] from 'float.parquet'") shouldBe Seq("0.0,10.0")
    run("select min(s)['i'], max(s)['i'] from 'ubigint.parquet'") shouldBe Seq("0,10")
    run("select s['i'] from 'ubigint.parquet' order by s desc limit 1") shouldBe Seq("10")
    run("select min(s)['i'], max(s)['i'] from 'ubigint-large.parquet'") shouldBe
      Seq("18446744073709551605,18446744073709551615")
  }

end EngineNestedParquetValuesTest

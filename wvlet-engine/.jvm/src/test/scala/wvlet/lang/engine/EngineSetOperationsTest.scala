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
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.uni.test.UniTest

import java.sql.DriverManager

/**
  * SQL set operations, run on the engine and printed back to SQL, against DuckDB running the
  * original text
  */
class EngineSetOperationsTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def duckdb(sql: String): Seq[Seq[String]] =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val rs   = conn.createStatement().executeQuery(sql)
      val n    = rs.getMetaData.getColumnCount
      val rows = List.newBuilder[Seq[String]]
      while rs.next() do
        rows += (1 to n).map(i => String.valueOf(rs.getObject(i)))
      rows.result()
    finally
      conn.close()

  private val queries = Seq(
    "select x + 10 as x from (select 1 as x) union all select 5",
    "select x + 10 as x from (values (1), (5)) t(x) except select 5",
    "select x + 10 as x from (values (1), (5)) t(x) intersect select 11",
    "select x from (values (1), (2)) t(x) where x > 1 except select 2",
    "select 1 as x except select 1 union all select 1",
    "select 1 as x except (select 1 union all select 1)",
    "select 1 as x union all select 1 union select 2",
    "select 1 as x union all (select 1 union select 1)",
    "select 1 as x union all select 1 union all select 2",
    "select 1 as x union all select 2 intersect select 3",
    "(select 1 as x union all select 2) intersect select 2",
    "select 1 as x except select 2 intersect select 1",
    "select 1 as x except select 2 except select 1",
    "select 1 as x except (select 2 except select 1)",
    "select 1 as x union distinct select 1",
    "select 1 as x union all select 3 order by x desc limit 1",
    "(select x from (values (1), (2)) t(x) order by x limit 1) union all select 5",
    "select 5 as x union all (select x from (values (1), (2)) t(x) order by x desc limit 1)",
    "select * from ((select 1 as x) union all select 2 order by x desc limit 1) t",
    "with a as (select 1 as x union all select 2) select x from a except select 1",
    "select count(*) as x from (select 1 as y union select 1) s union all select 7",
    "select 1 as x union all (select 2 except select 1 union all select 3)",
    "select 1 as x union all (select 1 union select 2 union all select 3)",
    "select 1 as x union all (select 2 intersect select 2 union all select 3)",
    "(with a as (select 1 as x) select x from a union all select 2) intersect select 2",
    "(with a as (select 1 as x) select x from a limit 1) union all select 5",
    "select 2 as x union all (with a as (select 1 as x) select x from a)"
  )

  // Wvlet operands whose ORDER BY / LIMIT is below the node the operand ends with
  private val wvletQueries = Seq(
    "from [[2], [1]] as t(x) order by x limit 1 select x concat { from [[5]] as u(x) }" ->
      Seq(1, 5),
    "from [[5]] as u(x) concat { from [[2], [1]] as t(x) order by x limit 1 select x }" ->
      Seq(1, 5),
    "from [[2], [1]] as t(x) order by x limit 1 test _.size should be 1 concat { from [[5]] as u(x) }" ->
      Seq(1, 5),
    "from [[1]] as t(x) concat { from [[2]] as t(x) } select as y intersect { from [[2]] as u(x) }" ->
      Seq(2)
  )

  for (q, expected) <- wvletQueries do
    test(q) {
      val unit           = CompilationUnit.fromWvletString(q)
      val r              = compiler.compileSingleUnit(unit)
      given ctx: Context = r.context
      val rel            = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
      val printed        = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.DuckDB)).print(rel)
      debug(printed)
      duckdb(printed).flatten.sorted shouldBe expected.map(_.toString)
    }

  for q <- queries do
    test(q) {
      val expected       = duckdb(q).map(_.toString).sorted
      val unit           = CompilationUnit.fromSqlString(q)
      val r              = compiler.compileSingleUnit(unit)
      given ctx: Context = r.context
      val rel            = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
      val rows           = WvletEngine().execute(rel).rows.map(_.map(String.valueOf)).toSeq
      rows.map(_.toVector.toString).sorted shouldBe expected

      val printed = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.DuckDB)).print(rel)
      duckdb(printed).map(_.toString).sorted shouldBe expected
    }

end EngineSetOperationsTest

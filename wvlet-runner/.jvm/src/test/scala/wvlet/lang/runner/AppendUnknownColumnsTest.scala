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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/**
  * Appends of queries whose columns only the database knows. Raw SQL in spec/basic would count as
  * untyped plans in TyperCoverageCheck
  */
class AppendUnknownColumnsTest extends UniTest:
  private val workEnv             = WorkEnv(path = ".", logLevel = logger.getLogLevel)
  private val profile             = Profile.defaultDuckDBProfile
  private val dbConnectorProvider = ConnectorProvider(workEnv)
  private val queryExecutor       = QueryExecutor(dbConnectorProvider, profile, workEnv)

  override def afterAll: Unit =
    queryExecutor.close()
    dbConnectorProvider.close()

  private def run(query: String): QueryResult =
    val compiler = Compiler(CompilerOptions(workEnv = workEnv))
    compiler.setDefaultCatalog(queryExecutor.getDBConnector(profile).getCatalog("memory", "main"))
    val unit          = CompilationUnit.fromWvletString(query)
    val compileResult = compiler.compileSingleUnit(unit)
    val result        = queryExecutor.executeSingle(unit, compileResult.context)
    result.getError.foreach(e => throw e)
    result

  private def lastRows(result: QueryResult): List[List[String]] =
    def tables(r: QueryResult): List[TableRows] =
      r match
        case l: QueryResultList =>
          l.list.toList.flatMap(tables)
        case t: TableRows =>
          List(t)
        case _ =>
          Nil
    tables(result).last.rows.map(_.values.map(v => String.valueOf(v)).toList).toList

  test("append raw SQL to the columns of the same names") {
    val sources = List(
      "from sql\"select 20 as q, 10 as p\"",
      "from sql\"select 20 as q, 10 as p;\"",
      "from sql\"select 20 as q, 10 as p -- a comment\"",
      "from sql\"select 20 as q, 10 as p; -- a comment\"",
      "from sql\"with a as (select 20 as q, 10 as p) select * from a order by q\"",
      "from sql\"select 20 as q, 10 as p\"\nselect *",
      "from sql\"select 20 as q, 10 as p\" as r\nselect r.*",
      "from sql\"select 20 as q, 10 as p\" as r\nwhere r.p > 0",
      "from sql\"select 20 as q, 10 as p\" as r\nlimit 1"
    )
    for (source, i) <- sources.zipWithIndex do
      val rows = lastRows(run(s"""from [[0, 1]] as t(p, q)
          |save to append_raw_${i}
          |
          |${source}
          |append to append_raw_${i}
          |
          |from append_raw_${i}
          |order by p""".stripMargin))
      (source, rows) shouldBe (source, List(List("0", "1"), List("10", "20")))
  }

  test("append raw SQL by name in a flow stage") {
    lastRows(run("""from [[0, 1]] as t(p, q)
        |save to append_raw_flow
        |
        |flow append_raw_stage = {
        |  stage s1 = from sql"select 20 as q, 10 as p"
        |    append to append_raw_flow
        |}
        |
        |run flow append_raw_stage
        |
        |from append_raw_flow
        |order by p""".stripMargin)) shouldBe List(List("0", "1"), List("10", "20"))
  }

  test("append rows joined on the same columns in the order the database returns them") {
    lastRows(run("""from [[0, 0, 0]] as t(y, x, k)
        |save to append_raw_joined
        |
        |from [[1, 2]] as a(x, k)
        |join [[2, 3]] as b(k, y) on k
        |select *
        |append to append_raw_joined
        |
        |from append_raw_joined
        |where k = 2""".stripMargin)) shouldBe List(List("3", "1", "2"))
  }

  test("append raw SQL to a declared table that doesn't exist yet by name") {
    lastRows(run("""table append_raw_new = {
        |  p: int
        |  q: int
        |}
        |
        |from sql"select 20 as q, 10 as p"
        |append to append_raw_new
        |
        |from append_raw_new""".stripMargin)) shouldBe List(List("10", "20"))
  }

  test("append raw SQL without the table's column names by position") {
    lastRows(run("""from [[0, 1]] as t(p, q)
        |save to append_raw_unnamed
        |
        |from sql"select 10, 20"
        |append to append_raw_unnamed
        |
        |from append_raw_unnamed
        |order by p""".stripMargin)) shouldBe List(List("0", "1"), List("10", "20"))
  }

  test("reject raw SQL when only some of its columns are the table's") {
    val e = intercept[WvletLangException](run("""from [[0, 1]] as t(p, q)
        |save to append_raw_partial
        |
        |from sql"select 20 as q, 10 as other"
        |append to append_raw_partial""".stripMargin))
    e.getMessage shouldContain "has no column other"
  }

  test("reject a keyed append with a column that the table doesn't have") {
    def append(source: String) =
      s"""from [[1, 'a']] as t(id, v)
        |save to append_keyed_extra
        |
        |${source}
        |append to append_keyed_extra on id
        |
        |from append_keyed_extra
        |order by id""".stripMargin
    val rows = "from [[1, 'b', 'x'], [2, 'c', 'y']] as t(id, v, note)"
    for source <- List(rows, "from sql\"select 1 as id, 'b' as v, 'x' as note\"") do
      val e = intercept[WvletLangException](run(append(source)))
      e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
      e.getMessage shouldContain "has no column note (columns: id, v)"
    lastRows(run(append(s"${rows}\nexclude note"))) shouldBe List(List("1", "b"), List("2", "c"))
  }

  test("keep the columns that raw SQL leaves out of a keyed append") {
    lastRows(run("""from [[1, 'a', 5]] as t(id, v, n)
        |save to append_keyed_fewer
        |
        |from sql"select 'b' as v, 1 as id"
        |append to append_keyed_fewer on id
        |
        |from append_keyed_fewer""".stripMargin)) shouldBe List(List("1", "b", "5"))
  }

  test("append to a table whose name is written in another case than it was created") {
    lastRows(run("""from [[1, 'a'], [2, 'b']] as t(id, v)
        |save to orders_in_lower_case
        |
        |from [[3, 'c']] as t(id, v)
        |append to MAIN.Orders_In_Lower_Case
        |
        |append to MAIN.Orders_In_Lower_Case on id {
        |  from [[2, 'z'], [4, 'd']] as t(id, v)
        |}
        |
        |from orders_in_lower_case
        |order by id""".stripMargin)) shouldBe
      List(List("1", "a"), List("2", "z"), List("3", "c"), List("4", "d"))
  }

  test("append to a file that doesn't exist yet") {
    val file = s"target/append-new-file-${wvlet.uni.util.ULID.newULIDString}.parquet"
    try
      run(s"from [[1]] as t(x) append to '${file}'")
      run(s"from [[2]] as t(x) append to '${file}'")
      lastRows(run(s"from '${file}' order by x")) shouldBe List(List("1"), List("2"))
    finally
      java.nio.file.Files.deleteIfExists(java.nio.file.Path.of(file))
  }

end AppendUnknownColumnsTest

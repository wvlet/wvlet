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
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** `zip::string` on a column of a CSV file reads the text in the file, on the wvlet engine */
class CsvTextCastTest extends UniTest:
  private val dir = Files.createTempDirectory("wvlet-csv-text")

  Files.writeString(
    dir.resolve("v.csv"),
    "k,amt,b,zip\n1,1.50,TRUE,007\n2,2.0,false,\n3,,true,\"010\"\n4,10.10,true,\"\"\n"
  )

  Files.writeString(dir.resolve("c.csv"), "code,zip\nUS,007\nJP,123\n")

  private val allOff = OptimizerOptions().withDisabled(Optimization.values.toSeq*)

  private def run(
      q: String,
      optimizer: OptimizerOptions,
      dbType: DBType,
      isSQL: Boolean
  ): Seq[Seq[Any]] =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir.toString), dbType = dbType)
    )
    if dbType == DBType.Wvlet then
      compiler.setDefaultCatalog(
        EngineCatalog.compileCatalog(
          EngineCatalog.CatalogName,
          fileSchema = WvletEngine(baseDir = dir.toString).fileSchema
        )
      )
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(q)
      else
        CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = compiler.contextOf(unit)
    val query          = EngineTPCHBench
      .queryOf(unit)
      .getOrElse(throw r.failureReport.values.headOption.getOrElse(Exception("No query")))
    WvletEngine(baseDir = dir.toString)
      .withOptimizer(optimizer)
      .execute(query)
      .rows
      .map(_.toSeq)
      .toSeq

  end run

  private def rows(q: String, isSQL: Boolean = false): Seq[Seq[Any]] =
    val out = run(q, OptimizerOptions(), DBType.Wvlet, isSQL)
    run(q, allOff, DBType.Wvlet, isSQL) shouldBe out
    out

  // The engine also runs parts of queries that are compiled for DuckDB, for which zip is a string
  private def column(q: String): Seq[Any] =
    val out = rows(q).map(_.head)
    run(q, OptimizerOptions(), DBType.DuckDB, false).map(_.head) shouldBe out
    out

  test("read the text of a number, a boolean, and quoted and empty values") {
    rows("from 'v.csv' select amt::string, b::string, zip::string") shouldBe
      Seq(
        Seq("1.50", "TRUE", "007"),
        Seq("2.0", "false", null),
        Seq(null, "true", "010"),
        Seq("10.10", "true", null)
      )
  }

  test("leave the other uses of the column as they were") {
    rows("from 'v.csv' select zip::string, zip + 1, zip::long, zip::double, amt * 2") shouldBe
      Seq(
        Seq("007", 8L, 7L, 7.0, 3.0),
        Seq(null, null, null, null, 4.0),
        Seq("010", 11L, 10L, 10.0, null),
        Seq(null, null, null, null, 20.2)
      )
    rows("from 'v.csv' where zip::string = '007'") shouldBe Seq(Seq(1L, 1.5, true, 7L))
    rows("from 'v.csv' select *, zip::string as z | where k = 1") shouldBe
      Seq(Seq(1L, 1.5, true, 7L, "007"))
  }

  test("read the text through the operators that pass the column on") {
    val queries = Seq(
      "from 'v.csv' where k > 0 order by k limit 1 select zip::string",
      "from 'v.csv' where k = 1 select k, zip as x | select x::string",
      "from 'v.csv' where k = 1 rename zip as x | select x::string",
      "from 'v.csv' where k = 1 exclude b shift zip select zip::string",
      "from 'v.csv' as t(a, b, c, d) where a = 1 select t.d::string",
      "from { from 'v.csv' where k = 1 } select zip::string",
      "from 'v.csv' where k = 1 select v.zip::string",
      "from 'v.csv' where k = 1 add zip as y | select y::string",
      "with t as { from 'v.csv' } from t where k = 1 select zip::string",
      "with t as { from 'v.csv' } with u as { from t where k = 1 } from u select zip::string",
      "with t as { from 'v.csv' } from t as a join t as b on a.k = b.k where a.zip::string = '007' select b.zip::string",
      "from 'v.csv' as a left join 'c.csv' as c on a.zip = c.zip where k = 1 select c.zip::string",
      "from 'v.csv' as a join 'c.csv' as c on zip where k = 1 select zip::string",
      "from 'c.csv' where zip::string in (from 'v.csv' where k = 1 select zip::string) select zip::string",
      "model m = { from 'v.csv' where k = 1 }\nfrom m select zip::string",
      "model m = { from 'v.csv' add zip::string as z }\nfrom m where k = 1 select z"
    )
    queries.foreach(q => (q, column(q)) shouldBe (q, Seq("007")))
  }

  test("group and aggregate the text") {
    rows("from 'v.csv' group by amt::string agg _.count as n | order by n, 1")
      .map(_.head)
      .toSet shouldBe Set("1.50", "2.0", "10.10", null)
    rows("from 'v.csv' group by b agg amt::string.max as m, amt.sum as s | order by b") shouldBe
      Seq(Seq(false, "2.0", 2.0), Seq(true, "10.10", 11.6))
    column("from 'v.csv' where k = 1 select distinct *, zip::string as z | select z") shouldBe
      Seq("007")
  }

  test("read the value where rows were grouped or combined, or the model is materialized") {
    val queries = Seq(
      "from 'v.csv' where k = 1 group by zip select zip::string",
      "from 'v.csv' where k = 1 | concat { from 'v.csv' where k > 9 } | select zip::string",
      "model m with { materialized: 'table' } = { from 'v.csv' where k = 1 }\nfrom m select zip::string"
    )
    queries.foreach(q => (q, column(q)) shouldBe (q, Seq("7")))
    column(
      "model m with { materialized: 'table' } = { from 'v.csv' where k = 1 add zip::string as z }\nfrom m select z::string"
    ) shouldBe Seq("007")
  }

  test("read the value in SQL, as DuckDB does") {
    rows("select cast(amt as varchar) from 'v.csv' where k = 1", isSQL = true) shouldBe
      Seq(Seq("1.5"))
  }

end CsvTextCastTest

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

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.*
import wvlet.lang.compiler.dispatch.EngineEligibility
import wvlet.lang.engine.catalog.BenchmarkCatalogs
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/** The queries of TPC-H and TPC-DS that may move, which `design/dispatch.md` lists */
class BenchmarkEligibilityTest extends UniTest:
  private def connector(tpe: String) = ConnectorConfig(
    tpe,
    tpe,
    catalog = Some("c"),
    schema = Some("s")
  ).withProperty(EngineEligibility.SharedTables, "x")

  private def catalogOf(bench: String, dbType: DBType): InMemoryCatalog =
    val c = InMemoryCatalog("c", Nil, dbType)
    c.createSchema(Catalog.TableSchema(Some("c"), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    BenchmarkCatalogs
      .tableNames(bench, "tiny")
      .get
      .foreach { t =>
        val d = BenchmarkCatalogs.tableDef(TableName(Some(bench), Some("tiny"), t)).get
        c.createTable(
          Catalog.TableDef(TableName(Some("c"), Some("s"), t), d.columns),
          Catalog.CreateMode.FAIL_IF_EXISTS
        )
      }
    c

  private def eligible(bench: String, from: String, to: String): List[String] =
    val queries =
      if bench == "tpch" then
        (1 to 22).map(i => s"q${i}" -> s"spec/tpch/q${i}.wv")
      else
        (1 to 99).map(i => s"q${i}" -> f"spec/tpcds/q${i}%02d.wv")
    val dbType = DBType.fromString(from)
    queries
      .filter { (name, path) =>
        val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
        c.setDefaultCatalog(catalogOf(bench, dbType))
        c.setDefaultSchema("s")
        val unit = CompilationUnit.fromWvletString(Files.readString(Paths.get(path)))
        val r    = c.compileSingleUnit(unit)
        // A query that doesn't compile isn't one that the check refuses
        s"${name}: ${r.hasFailures}" shouldBe s"${name}: false"
        val v =
          EngineEligibility.of(unit, connector(from), Seq(connector(to)))(using r.context).head
        debug(s"${bench} ${from}-${to} ${name}: ${v.reasons.mkString("; ")}")
        v.isEligible
      }
      .map(_._1)
      .toList

  test("list the TPC-H queries that may move") {
    eligible("tpch", "wvlet", "trino") shouldBe List("q5", "q6", "q13", "q19")
    eligible("tpch", "trino", "hive") shouldBe List("q4", "q12", "q13", "q16", "q21")
    eligible("tpch", "wvlet", "hive") shouldBe List("q13")
  }

  test("list the TPC-DS queries that may move") {
    eligible("tpcds", "wvlet", "trino") shouldBe List("q38", "q87", "q96")
    eligible("tpcds", "trino", "hive") shouldBe List("q25", "q38", "q69", "q76", "q87", "q96")
    eligible("tpcds", "wvlet", "hive") shouldBe List("q38", "q87", "q96")
  }

end BenchmarkEligibilityTest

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

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.KeyBound
import wvlet.lang.connector.KeyBounds
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.KeyAccess
import wvlet.lang.runner.connector.SharedKeyedTransaction
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.uni.test.UniTest

/** Wvlet queries reading the tables of an `oltp` connector with DuckDB as the active engine */
class OltpDuckDBQueryTest extends UniTest:
  private val workEnv = WorkEnv()
  private val duckdb  = ConnectorConfig(name = "duckdb", `type` = "duckdb", default = true)
  private val app     = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> """create table accounts (id bigint primary key, name text, balance bigint);
          |create index on accounts (name);
          |""".stripMargin
    )
  )

  private val profile  = Profile(name = "dev", connectors = Seq(duckdb, app))
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("memory"))
  )

  profile
    .connectors
    .foreach { c =>
      val catalogName = c.catalog.getOrElse(c.name)
      compiler.addConnectorCatalog(
        c.name,
        LazyCatalog(
          catalogName,
          c.dbType,
          () => ConnectorCatalogs.catalogOf(provider.getConnector(c), c, catalogName, "main")
        ),
        "main"
      )
    }

  compiler.setDefaultCatalog(
    ConnectorCatalogs.catalogOf(provider.getConnector(duckdb), duckdb, "memory", "main")
  )

  compiler.setDefaultSchema("main")

  private val store = provider.getConnector(app).keyedTables.get

  locally {
    val t = store.begin()
    Seq((1L, "alice", 100L), (2L, "bob", 200L), (3L, "carol", 300L), (4L, "dave", 400L)).foreach {
      (id, n, b) =>
        t.put("accounts", Array(id, n, b))
    }
    t.commit()
  }

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def rows(statement: String): Seq[String] =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    executor.executeSingle(unit, result.context).toTSV.linesIterator.drop(1).toSeq

  test("should answer key, range, index, and in-list filters on DuckDB") {
    rows("from app.accounts where id = 2 select name, balance") shouldBe Seq("bob\t200")
    rows("from app.accounts where id between 2 and 3 select name order by name") shouldBe
      Seq("bob", "carol")
    rows("from app.accounts where name = 'carol' select id") shouldBe Seq("3")
    rows("from app.accounts where id in (1, 4) select name order by name") shouldBe
      Seq("alice", "dave")
    rows("from app.accounts select sum(balance) as total") shouldBe Seq("1000")
  }

  test("should copy only the rows a key filter selects into DuckDB") {
    val table  = store.table("accounts").get
    val txn    = SharedKeyedTransaction(store)
    val db     = provider.getDBConnector(duckdb)
    val fields = table.columns.map((c, tpe) => NamedType(wvlet.lang.compiler.Name.termName(c), tpe))
    def staged(access: KeyAccess): Long =
      txn.acquire()
      try
        SourceTableStaging.stageKeyedTable(
          table,
          txn,
          access,
          db,
          "duckdb",
          "__wv_test_staged",
          fields
        )
      finally
        txn.release()
        db.execute("""drop table if exists "__wv_test_staged"""")
    staged(KeyAccess.Range(KeyBounds(Seq(2L)))) shouldBe 1L
    staged(KeyAccess.Range(KeyBounds(Nil, Some(KeyBound(3L, true)), None))) shouldBe 2L
    staged(KeyAccess.Index("name", "alice")) shouldBe 1L
    staged(KeyAccess.Keys(Seq(Seq(1L), Seq(4L)))) shouldBe 2L
    staged(KeyAccess.all) shouldBe 4L
  }

end OltpDuckDBQueryTest

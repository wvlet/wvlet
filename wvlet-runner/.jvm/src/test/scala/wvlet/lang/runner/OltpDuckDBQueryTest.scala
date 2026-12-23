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

  private def run(statement: String): Seq[String] =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)
    // A debug run evaluates `test` lines, as `wvlet run` does
    val all = flatten(executor.executeSingle(unit, result.context.withDebugRun(true)))
    all.flatMap(_.getError).headOption.foreach(throw _)
    all.lastOption.map(_.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList).getOrElse(Nil)

  private def error(statement: String): WvletLangException = intercept[WvletLangException](
    run(statement)
  )

  test("should reject views over another connector's tables") {
    def rejected(statement: String): Unit =
      val e = error(statement)
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "View v can't read app.accounts"
    rejected("from app.accounts where id = 1 save as view v")
    rejected("""model rich = {
        |  from app.accounts where balance >= 300
        |}
        |from rich save as view v""".stripMargin)
    rejected("from [[1]] as t(id) where id in (from app.accounts select id) save as view v")
    run("from [[1], [2]] as t(id) save to view_base")
    run("from view_base where id = 2 save as view own_view")
    rows("from own_view") shouldBe Seq("2")
  }

  test("should read OLTP tables through a model and save them to DuckDB tables") {
    rows("""model rich = {
        |  from app.accounts where balance >= 300 select id, name
        |}
        |from rich select name order by name""".stripMargin) shouldBe Seq("carol", "dave")
    rows("from app.accounts where id <= 2 select id, name save to oltp_saved") shouldBe Nil
    rows("from oltp_saved select name order by name") shouldBe Seq("alice", "bob")
    val db = provider.getDBConnector(duckdb)
    db.runQuery("select count(*) from duckdb_tables() where starts_with(table_name, '__wv_src_')") {
      rs =>
        rs.next()
        rs.getLong(1) shouldBe 0L
    }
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

  test("should commit a transaction block on OLTP tables while DuckDB is active") {
    run("""transaction {
        |  append to app.accounts on id {
        |    from [[10, 'erin', 50], [11, 'frank', 60]] as t(id, name, balance)
        |  }
        |  from app.accounts where id = 10 update balance = balance + 5
        |  from app.accounts where id between 10 and 11 select id, balance
        |  test _.size should be 2
        |}""".stripMargin)
    run("from app.accounts where id between 10 and 11 select balance order by id") shouldBe
      Seq("55", "60")
  }

  test("should discard a transaction block on DuckDB that fails or writes a DuckDB table") {
    error("""transaction {
        |  append to app.accounts on id { from [[12, 'gail', 70]] as t(id, name, balance) }
        |  from app.accounts where id = 12
        |  test _.size should be 0
        |}""".stripMargin).statusCode shouldBe StatusCode.TEST_FAILED
    val e = error("""transaction {
        |  append to app.accounts on id { from [[13, 'hank', 80]] as t(id, name, balance) }
        |  from [[1]] as t(x) save to oltp_block_t
        |}""".stripMargin)
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "writes only OLTP tables"
    run("from app.accounts where id between 12 and 13 select id") shouldBe Nil
  }

end OltpDuckDBQueryTest

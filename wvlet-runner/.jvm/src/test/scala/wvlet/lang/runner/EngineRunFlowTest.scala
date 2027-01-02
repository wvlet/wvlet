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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** `run flow` statements on the wvlet engine: argument binding and transaction blocks */
abstract class EngineRunFlowCases(warehouseProperty: String) extends UniTest:
  private val warehouse = s"target/engine-warehouse/flow-args-${System.nanoTime()}"
  private val workEnv   = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile   = WvletEngineProfiles.of(Map(warehouseProperty -> warehouse))
  private val engine    = profile.defaultEngine
  private val provider  = ConnectorProvider(workEnv)
  private val executor  = QueryExecutor(provider, profile, workEnv)
  private val compiler  =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(engine),
        engine,
        WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
        "main"
      )
    )
    c

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(text: String): Seq[Seq[Any]] =
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    val r      = executor.executeSingle(unit, result.context.withDebugRun(true))
    r.getError.foreach(throw _)
    r.lastTableRows.map(_.rows.map(_.values.toSeq)).getOrElse(Nil)

  test("keep a table's name in front of a column, which a parameter has too") {
    run("""from [[1], [5]] as t(id)
        |save to flow_ids""".stripMargin)
    run("""model flow_ids_model = {
        |  from flow_ids
        |}
        |flow Ids(flow_ids: int, flow_ids_model: int, u: int) = {
        |  stage a = from flow_ids
        |    | where flow_ids.id = flow_ids
        |    append to flow_ids_seen
        |  stage b = from flow_ids_model
        |    | where flow_ids_model.id = flow_ids_model
        |    append to flow_ids_seen
        |  stage c = from flow_ids
        |    | fork {
        |      stage d = from flow_ids as u
        |        | where u.id = u
        |        append to flow_ids_seen
        |    }
        |}
        |
        |run flow Ids(5, 1, 5)""".stripMargin)
    run("from flow_ids_seen\nselect id\norder by id") shouldBe Seq(Seq(1), Seq(5), Seq(5))
  }

  test("bind new arguments on every run of a flow") {
    run("""flow Recorded(x: int) = {
        |  stage s = from [[0]] as t(y)
        |    | select x as v
        |    append to flow_args_seen
        |}
        |
        |run flow Recorded(x = 1)
        |;
        |run flow Recorded(x = 2)""".stripMargin)
    run("run flow Recorded(x = 3)")
    run("from flow_args_seen\nselect v\norder by v") shouldBe Seq(Seq(1), Seq(2), Seq(3))
    // The summary of each run is a table only while its statement runs
    run("show tables").flatten.filter(_.toString.startsWith("__wv_flow_run")) shouldBe Nil
  }

  test("put texts together in an argument of a flow") {
    run("""flow Texts(x: string) = {
        |  stage s = from [[0]] as t(y)
        |    | select x as v
        |    append to flow_texts_seen
        |}
        |
        |run flow Texts(x = 'a' + '_b')
        |;
        |run flow Texts(x = s"c-${1}")""".stripMargin)
    run("from flow_texts_seen\nselect v\norder by v") shouldBe Seq(Seq("a_b"), Seq("c-1"))
  }

  // A database `db` holding the table `orders`, and the path of its folder
  private def withDatabase[A](db: String)(body: String => A): A =
    val path = s"${warehouse}-${db}-${System.nanoTime()}"
    run(s"""create database '${path}' as ${db}
        |
        |from [[1, 10]] as t(id, amount)
        |save to ${db}.main.orders""".stripMargin)
    body(path)

  // Appends an order to `db.orders`, then saves the total amount of the orders, which it reads
  // with the append, to `db.totals`
  private def flows(db: String): String =
    s"""flow add_order_${db}(new_id: int, new_amount: int) = {
      |  stage incoming = from [[0]] as t(x)
      |    | select new_id as id, new_amount as amount
      |  stage current = from ${db}.main.orders
      |  stage add = from incoming
      |    append to ${db}.main.orders
      |    depends on current
      |  stage total = from ${db}.main.orders
      |    | agg amount.sum as amount
      |    depends on add
      |  stage save_total = from total
      |    save to ${db}.main.totals
      |}
      |""".stripMargin

  test("commit the writes of a flow's stages with the transaction block") {
    val db = "flow_commit"
    withDatabase(db) { path =>
      val before = LogWarehouse.open(path).head
      run(s"""${flows(db)}
          |transaction {
          |  run flow add_order_${db}(new_id = 2, new_amount = 5)
          |  | where state != 'success'
          |  test _.size should be 0
          |}""".stripMargin)
      LogWarehouse.open(path).head shouldBe before + 1
      run(s"from ${db}.main.orders\nselect id\norder by id") shouldBe Seq(Seq(1), Seq(2))
      run(s"from ${db}.main.totals\nselect amount") shouldBe Seq(Seq(15))
    }
  }

  test("publish none of a flow's writes when a test in the block fails") {
    val db = "flow_discard"
    withDatabase(db) { path =>
      val before = LogWarehouse.open(path).head
      intercept[WvletLangException] {
        run(s"""${flows(db)}
            |transaction {
            |  run flow add_order_${db}(new_id = 2, new_amount = 5)
            |  | where state != 'success'
            |  test _.size should be 0
            |
            |  from ${db}.main.orders
            |  test _.size should be 5
            |}""".stripMargin)
      }
      LogWarehouse.open(path).head shouldBe before
      run(s"from ${db}.main.orders\nselect id") shouldBe Seq(Seq(1))
      intercept[WvletLangException] {
        run(s"from ${db}.main.totals")
      }
    }
  }

end EngineRunFlowCases

class EngineRunFlowTest extends EngineRunFlowCases("warehouse")

/** The flow's own stage tables go to the connector's L-Store database, apart from the block's */
class EngineRunFlowLStoreTest extends EngineRunFlowCases("lstore")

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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** Queries over an `oltp` connector whose tables are mirrored into the engine's L-Store database */
class OltpMirrorQueryTest extends UniTest:
  private val dir     = Files.createTempDirectory("oltp-mirror-query")
  private val lake    = dir.resolve("lake").toString
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)

  private val engine = ConnectorConfig(
    name = "wvlet",
    `type` = "wvlet",
    default = true,
    properties = Map("lstore" -> lake)
  )

  private val app = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl"    -> "create table stock (w_id int, item text, qty int, primary key (w_id, item));",
      "path"   -> dir.resolve("app").toString,
      "mirror" -> lake,
      "mirrorInterval" -> "20ms"
    )
  )

  private class Site(app: ConnectorConfig = app) extends AutoCloseable:
    private val profile  = Profile(name = "dev", connectors = Seq(engine, app))
    private val provider = ConnectorProvider(workEnv)
    private val printed  = StringBuilder()
    private val executor =
      new QueryExecutor(provider, profile, workEnv):
        override protected def printOutput(text: String): Unit = printed.append(text).append('\n')

    private val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("wvlet"))
    )

    compiler.addConnectorCatalog(
      app.name,
      LazyCatalog(
        app.name,
        app.dbType,
        () => ConnectorCatalogs.catalogOf(provider.getConnector(app), app, app.name, "main")
      ),
      "main"
    )

    compiler.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(provider.getConnector(engine), engine, "wvlet", "main")
    )

    compiler.setDefaultSchema("main")

    def run(statement: String): Seq[String] =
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
      val all = flatten(executor.executeSingle(unit, result.context.withDebugRun(true)))
      all.flatMap(_.getError).headOption.foreach(throw _)
      all.lastOption.map(_.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList).getOrElse(Nil)

    /** What `explain` prints for `query` */
    def explain(query: String): String =
      printed.clear()
      run(s"explain ${query}")
      printed.result()

    /** Runs `body` with every scan of an OLTP table on the row store */
    def onStore[A](body: => A): A =
      val session =
        provider.getConnector(engine) match
          case w: WvletEngineConnector =>
            w.session
          case other =>
            fail(s"Expected the wvlet engine connector: ${other}")
      session.setOptimizer(OptimizerOptions.fromSystem().withDisabled(Optimization.OltpMirrorScans))
      try body
      finally session.setOptimizer(OptimizerOptions.fromSystem())

    def awaitMirror(): Unit =
      val deadline = System.currentTimeMillis() + 60000
      var last     = ""
      while !last.contains("\"behind\":0") do
        if System.currentTimeMillis() > deadline then
          fail(s"The mirror didn't catch up: ${last}")
        Thread.sleep(5)
        last = run("call app.mirror_status() select content").mkString

    override def close(): Unit =
      executor.close()
      provider.close()

  end Site

  private def using[A](body: Site => A): A = using(app)(body)

  private def using[A](app: ConnectorConfig)(body: Site => A): A =
    val s = Site(app)
    try body(s)
    finally s.close()

  test("should show a profile's OLTP tables in its L-Store database, and tell the mirror's state") {
    using { s =>
      s.run(
        "append to app.stock on w_id, item { from [[1, 'pen', 5], [1, 'ink', 7], [2, 'pen', 9]] as t(w_id, item, qty) }"
      )
      s.run("from app.stock where w_id = 1 and item = 'ink' update qty = 6")
      s.awaitMirror()
      s.run("from stock select w_id, item, qty order by w_id, item") shouldBe
        Seq("1\tink\t6", "1\tpen\t5", "2\tpen\t9")
    }
    using { s =>
      s.run("from app.stock where w_id = 2 delete")
      s.awaitMirror()
      s.run("from stock select w_id, item, qty order by w_id, item") shouldBe
        s.run("from app.stock select w_id, item, qty order by w_id, item")
      s.run("call app.rebuild_mirror() select status") shouldBe Seq("ok")
      s.run("from stock select count(*) as n") shouldBe Seq("2")
    }
  }

  // Has more rows than a scan by key reads from the store, and a mirror that stays behind
  private def orders(name: String): ConnectorConfig = app.withProperties(
    Map(
      "ddl" ->
        """create table orders (w_id int, id int, item text, qty int, note text, primary key (w_id, id));
          |create index orders_item on orders (item);
          |create table items (item text, price int, primary key (item));""".stripMargin,
      "path"           -> dir.resolve(name).toString,
      "mirror"         -> dir.resolve(s"${name}-lake").toString,
      "mirrorInterval" -> "1h"
    )
  )

  // Rows of warehouses 0 to 9, whose qty depends on the id
  private def load(s: Site): Unit =
    s.run("""append to app.orders on w_id, id {
            |  from range(0, 60000) as t(n)
            |  select cast(n % 10 as int) as w_id, cast(n as int) as id, 'i' + cast(n % 50 as string) as item,
            |    cast(n % 7 as int) as qty, 'note' as note
            |}""".stripMargin)
    s.run("""append to app.items on item {
            |  from range(0, 50) as t(n) select 'i' + cast(n as string) as item, cast(n as int) as price
            |}""".stripMargin)
    // Copies every table as it is now; the next cut is an hour away
    s.run("call app.rebuild_mirror() select status") shouldBe Seq("ok")

  private val mirrorRead = "mirror at version"

  test("should read wide scans from the mirror and the newest changes") {
    using(orders("fresh")) { s =>
      load(s)
      s.run("from app.orders where w_id = 3 and id = 13 update qty = 1000")
      s.run("from app.orders where w_id = 4 and id = 24 delete")
      s.run(
        "append to app.orders { from [[99, 1, 'new', 5, null]] as t(w_id, id, item, qty, note) }"
      )
      val queries = Seq(
        "from app.orders group by w_id agg count(*) as n, sum(qty) as qty order by w_id",
        "from app.orders where qty > 5 select count(*) as n, max(qty) as qty",
        // Rows whose old version passes the filter, and the new one doesn't, and the reverse
        "from app.orders where qty < 7 and w_id = 3 select sum(qty) as qty, count(*) as n",
        "from app.orders where note is null select w_id, id, item",
        "from app.orders where item = 'new' or item = 'i4' group by item agg count(*) as n order by item",
        "from app.orders select count(*) as n",
        """from app.orders join app.items on orders.item = items.item
          |group by orders.w_id agg sum(orders.qty * items.price) as total order by w_id"""
          .stripMargin,
        "from app.orders where w_id not in (from app.orders where qty = 1000 select w_id) select count(*) as n",
        "from app.orders order by qty desc, w_id, id select w_id, id, qty limit 3"
      )
      queries.foreach { q =>
        val store = s.onStore(s.run(q))
        store.isEmpty shouldBe false
        (q, s.run(q)) shouldBe (q, store)
      }
      s.run(queries(1)) shouldBe Seq("8571\t1000")
      val plan = s.explain(queries.head)
      plan shouldContain mirrorRead
      plan shouldContain "3 keys changed"
      s.onStore(s.explain(queries.head)) shouldNotContain mirrorRead
    }
  }

  test("should choose the row store or the mirror for each scan") {
    using(orders("choice")) { s =>
      load(s)
      s.run("from app.orders where w_id = 3 and id = 13 update qty = 1000")
      def readsMirror(q: String): Boolean =
        val rows = s.run(q)
        (q, rows) shouldBe (q, s.onStore(s.run(q)))
        s.explain(q).contains(mirrorRead)
      Seq(
        "from app.orders select sum(qty) as qty"     -> true,
        "from app.orders where qty = 1000 select id" -> true,
        // Five of the ten warehouses
        "from app.orders where w_id < 5 select sum(qty) as qty"                    -> true,
        "from app.orders where w_id = 3 and id = 13 select qty"                    -> false,
        "from app.orders where w_id = 3 and id in (13, 23) select sum(qty) as qty" -> false,
        // One warehouse, or a part of it
        "from app.orders where w_id = 3 select sum(qty) as qty"              -> false,
        "from app.orders where w_id = 3 and id < 100 select sum(qty) as qty" -> false,
        "from app.orders where item = 'i13' select sum(qty) as qty"          -> false
      ).foreach((q, mirror) => (q, readsMirror(q)) shouldBe (q, mirror))
    }
  }

  test("should read a transaction block's own writes in wide scans") {
    using(orders("block")) { s =>
      load(s)
      val sum    = "from app.orders select sum(qty) as qty"
      val before = s.run(sum).head.toLong
      s.run("""transaction {
          |  from app.orders where w_id = 0 and id = 0 update qty = 500
          |  append to app.items { from app.orders select 'sum' as item, cast(sum(qty) as int) as price }
          |}""".stripMargin)
      s.run("from app.items where item = 'sum' select price") shouldBe Seq(s"${before + 500}")
      s.run(sum) shouldBe Seq(s"${before + 500}")
    }
  }

end OltpMirrorQueryTest

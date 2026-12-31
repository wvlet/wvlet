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
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import scala.collection.mutable.ListBuffer

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.concurrent.Await
import scala.concurrent.ExecutionContext
import scala.concurrent.Future
import scala.concurrent.blocking
import scala.concurrent.duration.*

/**
  * `transaction { … }` blocks of several runners on one [[ConnectorProvider]], as the sessions of
  * `wvlet server` are. Latches decide what runs while a block is open
  */
class ConcurrentTransactionTest extends UniTest:
  private given ExecutionContext = ExecutionContext.global
  private val workEnv            = WorkEnv(path = ".", logLevel = LogLevel.WARN)

  /** Opens a block's gate statement once: `reached` when the block is there, `resume` to go on */
  private class Gate:
    val reached      = CountDownLatch(1)
    val resume       = CountDownLatch(1)
    def pass(): Unit =
      reached.countDown()
      await(resume)

  private def await(latch: CountDownLatch): Unit =
    if !blocking(latch.await(60, TimeUnit.SECONDS)) then
      throw IllegalStateException("Timed out waiting for the other runner")

  /** A client session: its own compiler and executor on the shared connectors */
  private class Client(provider: ConnectorProvider, profile: Profile, oltpBlockRetries: Int = 0):
    // Runs at the next query result, which is the first query of a block
    @volatile
    var onNextResult: Option[() => Unit] = None

    private val executor =
      new QueryExecutor(
        provider,
        profile,
        workEnv,
        QueryExecutorConfig().withOltpBlockRetries(oltpBlockRetries)
      ):
        override protected def onResult(result: QueryResult): Unit =
          val hook = onNextResult
          onNextResult = None
          hook.foreach(_())

    private val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("memory"))
    )

    profile
      .connectors
      .foreach { c =>
        val name = c.catalog.getOrElse(c.name)
        compiler.addConnectorCatalog(
          c.name,
          LazyCatalog(
            name,
            c.dbType,
            () => ConnectorCatalogs.catalogOf(provider.getConnector(c), c, name, "main")
          ),
          "main"
        )
      }

    compiler.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        provider.getConnector(profile.defaultEngine),
        profile.defaultEngine,
        "wvlet",
        "main"
      )
    )

    compiler.setDefaultSchema("main")

    /** The schemas that statements compile against */
    def compileSchemas: Seq[String] = compiler.getDefaultCatalog.listSchemaNames

    /** Runs `body` at each query result, from the next one on */
    def onEveryResult(body: () => Unit): Unit =
      onNextResult = Some { () =>
        body()
        onEveryResult(body)
      }

    def run(statement: String): Seq[String] = results(statement)
      .lastOption
      .map(_.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList)
      .getOrElse(Nil)

    /** Runs `statement`, adding the rows that its last query sends to a sink to `sent` */
    def runInto(statement: String, sent: ListBuffer[Any]): Seq[QueryResult] =
      val sink: ResultSink =
        (_, next) =>
          var b = next()
          while b != null do
            (0 until b.nn.size).foreach(i => sent += b.nn.columns(0).get(i))
            b = next()
      executor.setFinalQueryOutput(PlanExecutor.FinalQueryOutput.Consumed(sink))
      try results(statement)
      finally executor.setFinalQueryOutput(PlanExecutor.FinalQueryOutput.Display)

    def results(statement: String): Seq[QueryResult] =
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
      all

    /**
      * Starts `statement`, and returns once its first query has run, with the rest held by `gate`
      */
    def startUntil(gate: Gate, statement: String): Future[Seq[String]] =
      onNextResult = Some(() => gate.pass())
      val f = Future(blocking(run(statement)))
      f.failed.foreach(_ => gate.reached.countDown())
      await(gate.reached)
      f

  end Client

  private def finish[A](f: Future[A]): A = Await.result(f, 60.seconds)

  private def withClients[A](engine: ConnectorConfig, others: ConnectorConfig*)(
      body: (Client, Client) => A
  ): A = withRetryingClients(0, engine, others*)(body)

  /** Clients that run an OLTP block again up to `retries` times, as server sessions do */
  private def withRetryingClients[A](
      retries: Int,
      engine: ConnectorConfig,
      others: ConnectorConfig*
  )(body: (Client, Client) => A): A =
    val profile  = Profile(name = "dev", connectors = engine +: others)
    val provider = ConnectorProvider(workEnv)
    try body(Client(provider, profile, retries), Client(provider, profile, retries))
    finally provider.close()

  private val memoryEngine = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)

  private def withLStore[A](body: (Client, Client, String) => A): A =
    val path = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val engine = memoryEngine.copy(properties = Map("lstore" -> path))
    withClients(engine) { (a, b) =>
      a.run("from [[1, 10]] as t(id, n) save to orders")
      a.run("from [[1, 10]] as t(id, n) save to items")
      body(a, b, path)
    }

  private def head(path: String): Long = LogWarehouse.open(path).head

  test("should run two OLTP blocks at the same time") {
    val app = ConnectorConfig(
      name = "app",
      `type` = "oltp",
      properties = Map("ddl" -> "create table kv (k bigint primary key, v text);")
    )
    withClients(memoryEngine, app) { (a, b) =>
      val gate    = Gate()
      val running = a.startUntil(
        gate,
        """transaction {
          |  from [[0]] as t(x)
          |  append to app.kv { from [[1, 'a']] as t(k, v) }
          |}""".stripMargin
      )
      try b.run("transaction {\n  append to app.kv { from [[2, 'b']] as t(k, v) }\n}")
      finally gate.resume.countDown()
      finish(running)
      a.run("from app.kv select k, v order by k") shouldBe Seq("1\ta", "2\tb")
    }
  }

  test("should run two L-Store blocks at the same time") {
    withLStore { (a, b, path) =>
      val before  = head(path)
      val gate    = Gate()
      val running = a.startUntil(
        gate,
        """transaction {
          |  from orders select id
          |  from [[2, 20]] as t(id, n) append to orders
          |}""".stripMargin
      )
      try b.run("transaction {\n  from [[3, 30]] as t(id, n) append to items\n}")
      finally gate.resume.countDown()
      finish(running)
      head(path) shouldBe before + 2
      b.run("from orders select id order by id") shouldBe Seq("1", "2")
      a.run("from items select id order by id") shouldBe Seq("1", "3")
    }
  }

  test("should re-run an L-Store block that conflicts with another runner's block") {
    withLStore { (a, b, _) =>
      val increment = "from orders select id, n + 1 as n save to orders"
      val gate      = Gate()
      val running = a.startUntil(gate, s"transaction {\n  from orders select n\n  ${increment}\n}")
      try b.run(s"transaction {\n  ${increment}\n}")
      finally gate.resume.countDown()
      finish(running)
      Seq(a, b).foreach(_.run("from orders select n") shouldBe Seq("12"))
    }
  }

  test("should commit another runner's write on its own while a block is open") {
    withLStore { (a, b, path) =>
      val before  = head(path)
      val gate    = Gate()
      val running = a.startUntil(
        gate,
        """transaction {
          |  from [[2, 20]] as t(id, n) append to orders
          |  from orders select id
          |  test _.size should be 99
          |}""".stripMargin
      )
      val during =
        try
          b.run("from [[3, 30]] as t(id, n) append to items")
          (head(path), b.run("from items select id order by id"))
        finally
          gate.resume.countDown()
      intercept[WvletLangException](finish(running))
      during shouldBe (before + 1, Seq("1", "3"))
      // The failed block discards its own write only
      Seq(a, b).foreach { c =>
        c.run("from items select id order by id") shouldBe Seq("1", "3")
        c.run("from orders select id order by id") shouldBe Seq("1")
      }
    }
  }

  test("should hide a block's uncommitted rows, tables, and columns from another runner") {
    withLStore { (a, b, _) =>
      val gate    = Gate()
      val running = a.startUntil(
        gate,
        """transaction {
          |  from [[7, 'x']] as t(id, name) save to orders
          |  from [[1]] as t(id) save to staged
          |  from orders select name
          |}""".stripMargin
      )
      val (rows, tables) =
        try (b.run("from orders select id, n"), b.run("show tables"))
        finally gate.resume.countDown()
      finish(running)
      rows shouldBe Seq("1\t10")
      tables.exists(_.contains("staged")) shouldBe false
      b.run("from orders select id, name") shouldBe Seq("7\tx")
      b.run("from staged select id") shouldBe Seq("1")
    }
  }

  test("should keep reading a block's starting version, plus its own writes") {
    withLStore { (a, b, _) =>
      val gate    = Gate()
      val running = a.startUntil(
        gate,
        """transaction {
          |  from [[2, 20]] as t(id, n) append to orders
          |  from orders select id
          |  from items select id
          |  test _.size should be 1
          |  from orders select id
          |  test _.size should be 2
          |}""".stripMargin
      )
      try b.run("from [[3, 30]] as t(id, n) append to items")
      finally gate.resume.countDown()
      finish(running)
      a.run("from items select id order by id") shouldBe Seq("1", "3")
    }
  }

  test("should lose no update when blocks and statements of two runners race") {
    withLStore { (a, b, _) =>
      val rounds                    = 15
      def committed(f: => Any): Int =
        try
          f
          1
        catch
          case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
            0
      val increment = "from orders select id, n + 1 as n save to orders"
      val blocks    = Future(
        blocking((1 to rounds).map(_ => committed(a.run(s"transaction {\n  ${increment}\n}"))).sum)
      )
      val others = Future(
        blocking {
          (1 to rounds)
            .map { i =>
              b.run(s"from [[${i + 1}, 0]] as t(id, n) append to items")
              committed(b.run(s"transaction {\n  ${increment}\n}"))
            }
            .sum
        }
      )
      val n = finish(blocks) + finish(others)
      Seq(a, b).foreach { c =>
        c.run("from orders select n") shouldBe Seq(s"${10 + n}")
        c.run("from items agg _.count as c") shouldBe Seq(s"${rounds + 1}")
      }
    }
  }

  test("should create the schemas of committed blocks only") {
    withLStore { (a, b, _) =>
      intercept[WvletLangException] {
        a.run(
          "transaction {\n  create schema s\n  from [[1]] as t(x)\n  test _.size should be 9\n}"
        )
      }
      b.compileSchemas.contains("s") shouldBe false
      a.run("transaction {\n  create schema s\n}")
      b.compileSchemas.contains("s") shouldBe true
      b.run("from [[1]] as t(id) save to s.events")
      a.run("from s.events select id") shouldBe Seq("1")
      intercept[WvletLangException](b.run("create schema s"))
    }
  }

  test("should share the database of a schema that a block creates") {
    val folder = s"target/engine-warehouse/${System.nanoTime()}-schemas"
    withClients(memoryEngine.copy(properties = Map("lstoreSchemas" -> folder))) { (a, b) =>
      a.run("transaction {\n  from [[1]] as t(id) save to staging.events\n}")
      b.run("from staging.events select id") shouldBe Seq("1")
      b.run("transaction {\n  from [[2]] as t(id) append to staging.events\n}")
      a.run("from staging.events select id order by id") shouldBe Seq("1", "2")
    }
  }

  private val counters = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map("ddl" -> "create table kv (k bigint primary key, n bigint);")
  )

  private val oltpIncrement = "from app.kv where k = 1 update n = n + 1"

  private def withCounter[A](retries: Int)(body: (Client, Client) => A): A =
    withRetryingClients(retries, memoryEngine, counters) { (a, b) =>
      a.run("append to app.kv { from [[1, 0]] as t(k, n) }")
      body(a, b)
    }

  private def counterOf(c: Client): Seq[String] = c.run("from app.kv where k = 1 select n")

  test("should re-run a conflicting OLTP block, keeping the results of its last run only") {
    withCounter(retries = 2) { (a, b) =>
      a.onNextResult = Some(() => b.run("from app.kv where k = 1 update n = n + 10"))
      val rows = a.results(
        s"transaction {\n  from app.kv where k = 1 select n\n  ${oltpIncrement}\n}"
      )
      rows.map(_.toTSV.linesIterator.toList) shouldBe Seq(List("n", "10"))
      counterOf(b) shouldBe Seq("11")
    }
  }

  test("should send the rows of an OLTP block's last query once, after its commit") {
    withCounter(retries = 2) { (a, b) =>
      a.onNextResult = Some(() => b.run("from app.kv where k = 1 update n = n + 10"))
      val sent    = ListBuffer.empty[Any]
      val results = a.runInto(
        s"transaction {\n  ${oltpIncrement}\n  from app.kv where k = 1 select n\n}",
        sent
      )
      sent.toSeq shouldBe Seq(11L)
      results.map(_.getClass.getSimpleName) shouldBe Seq("ConsumedRows")
    }
  }

  test("should send no rows of a block that fails") {
    withCounter(retries = 0) { (a, b) =>
      val sent = ListBuffer.empty[Any]
      a.onNextResult = Some(() => b.run("from app.kv where k = 1 update n = n + 10"))
      intercept[WvletLangException] {
        a.runInto(s"transaction {\n  ${oltpIncrement}\n  from app.kv where k = 1 select n\n}", sent)
      }.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      sent.toSeq shouldBe Nil
    }
  }

  test("should send the rows of a re-run L-Store block once") {
    withLStore { (a, b, _) =>
      val increment = "from orders select id, n + 1 as n save to orders"
      a.onNextResult = Some(() => b.run(increment))
      val sent    = ListBuffer.empty[Any]
      val results = a.runInto(s"transaction {\n  ${increment}\n  from orders select n\n}", sent)
      sent.toSeq shouldBe Seq(12L)
      results.size shouldBe 1
    }
  }

  test("should send only the rows of a loop's last iteration, also in a block") {
    withCounter(retries = 0) { (a, _) =>
      val loop = s"for i in [1, 2, 3] {\n  ${oltpIncrement}\n  from app.kv where k = 1 select n\n}"
      def sentBy(statement: String): Seq[Any] =
        val sent = ListBuffer.empty[Any]
        a.runInto(statement, sent)
        sent.toSeq
      sentBy(loop) shouldBe Seq(3L)
      sentBy(s"transaction {\n  ${loop}\n}") shouldBe Seq(6L)
      sentBy(
        s"for i in [1, 2] {\n  transaction {\n    ${oltpIncrement}\n    from app.kv where k = 1 select n\n  }\n}"
      ) shouldBe Seq(8L)
    }
  }

  /** How many times `block` ran when another client changes the counter during every run */
  private def runsOf(retries: Int, block: String): Int =
    withCounter(retries) { (a, b) =>
      a.run("from [[1]] as t(id) save to lookup")
      var runs = 0
      a.onEveryResult { () =>
        runs += 1
        b.run("from app.kv where k = 1 update n = n + 10")
      }
      val e = intercept[WvletLangException](a.run(block))
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      counterOf(b) shouldBe Seq(s"${runs * 10}")
      runs
    }

  test("should return the conflict of an OLTP block after its last re-run") {
    val block = s"transaction {\n  from app.kv where k = 1 select n\n  ${oltpIncrement}\n}"
    runsOf(3, block) shouldBe 4
    runsOf(0, block) shouldBe 1
  }

  test("should re-run an OLTP block whose subquery reads an OLTP table") {
    runsOf(
      1,
      s"transaction {\n  from app.kv where k in (from app.kv select k)\n  ${oltpIncrement}\n}"
    ) shouldBe 2
  }

  test("should not re-run an OLTP block that also reads another table") {
    runsOf(
      3,
      s"transaction {\n  from app.kv where k in (from lookup select id)\n  ${oltpIncrement}\n}"
    ) shouldBe 1
    runsOf(
      3,
      s"""transaction {
         |  from app.kv where k = 1 select n
         |  ${oltpIncrement}
         |  from lookup select id + 1 as k, 0 as n append to app.kv on k
         |}""".stripMargin
    ) shouldBe 1
  }

end ConcurrentTransactionTest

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

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.*
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.dispatch.EngineEligibility
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.trino.TestTrinoServer
import wvlet.uni.test.TestTag.Integration
import wvlet.uni.test.UniTest

/** Runs queries that may move, on real engines whose tables hold the same rows */
class EngineMoveTest extends UniTest:
  import EligibilityAgreementTest.createSchema
  import EligibilityAgreementTest.createTable
  import EligibilityAgreementTest.tables
  import EngineAgreement.*

  // Gives a history, and keeps what the runner reports
  private class Recorded(pastRuns: Seq[PastRun] = Nil, hasRoom: Boolean = true)
      extends QueryProgressMonitor:
    var engines  = List.empty[String]
    var moves    = List.empty[String]
    var restarts = List.empty[QueryOutcome]
    var isRun    = false
    var open     = 0

    override def reportProgress(metric: QueryMetric): Unit = {}
    override def templateScope: Option[TemplateScope]      = Some(TemplateScope("u", "p"))
    override def templateFound(t: QueryTemplate, f: PlanFeatures, isRun: Boolean): Unit =
      this.isRun = isRun

    override def history: Option[QueryHistory] =
      Option.when(isRun)(QueryHistory(PlanFeatures(), pastRuns))

    override def statementSent(e: QueryEngine): Unit              = engines :+= e.kind
    override def queryMoved(to: String, why: String): Unit        = moves :+= to
    override def queryRestarts(outcome: QueryOutcome): Unit       = restarts :+= outcome
    override def roomOn(connector: String): Option[AutoCloseable] =
      Option.when(hasRoom) {
        open += 1
        () => open -= 1
      }

  end Recorded

  private def shared(c: ConnectorConfig) = c.withProperty(EngineEligibility.SharedTables, "lake")

  private val wvlet = ConnectorConfig(name = "wvlet", `type` = "wvlet")

  private def slowOn(kind: String, fast: QueryEngine): Seq[PastRun] =
    val now  = System.currentTimeMillis()
    val slow =
      if kind == "wvlet" then
        QueryEngine.Local
      else
        QueryEngine.sql(kind, kind)
    Seq(slow -> 60_000L, fast -> 1000L, slow -> 60_000L, fast -> 1000L)
      .zipWithIndex
      .map { case ((e, ms), i) =>
        PastRun(e, QueryOutcome.FINISHED, i + 1L, now - 10_000, Some(ms))
      }

  private def withTrino(memory: Option[String] = None)(f: ConnectorConfig => Unit): Unit =
    val server =
      TestTrinoServer(memory.map("query.max-memory-per-node" -> _).toMap).withCustomMemoryPlugin
    try f(
        ConnectorConfig(
          name = "trino",
          `type` = "trino",
          user = Some("test"),
          password = Some(""),
          host = Some(server.address),
          catalog = Some("memory"),
          schema = Some("main"),
          properties = Map("useSSL" -> false)
        )
      )
    finally server.close()

  private def createTables(c: ConnectorConfig): Unit =
    val e = Engine(profileOf(c), path = s"target/engine-move/${c.name}")
    try e.execute(createSchema(c) ++ tables.flatMap(createTable(_, c.`type`)))
    finally e.close()

  /** An engine whose queries go to `origin`, with the tables also on the Wvlet engine */
  private def withEngine(origin: ConnectorConfig, others: ConnectorConfig*)(f: Engine => Unit) =
    val e = Engine(
      Profile("moves", origin.copy(default = true) +: others),
      path = "target/engine-move/work"
    )
    try
      if (origin +: others).exists(_.`type` == "wvlet") then
        val run = Recorded()
        val sql = tables.flatMap(createTable(_, "wvlet")).mkString("use wvlet\n", "\n", "\n")
        e.run(s"${sql}use ${origin.name}\n", monitor = run) match
          case Left(error) if error != "no rows" =>
            fail(error)
          case _ =>
      f(e)
    finally
      e.close()

  private val query = "from t where n > 0 group by d agg _.count as c order by d"

  private def rows(e: Engine, q: String, m: QueryProgressMonitor) =
    val r = e.run(q, monitor = m)
    if r.isLeft then
      fail(s"${r}: ${q}")
    canonical(r)

  // The in-process engine sends no statement
  private def sent(c: ConnectorConfig): List[String] = List(c.`type`).filterNot(_ == "wvlet")

  private def counts(e: Engine, q: String, m: QueryProgressMonitor) = e
    .run(q, monitor = m)
    .map(_.map(_.map(String.valueOf)))

  /** Checks that `query` moves from `origin` to `to`, and what keeps it where it is */
  private def checkMoves(origin: ConnectorConfig, to: ConnectorConfig): Unit =
    val target =
      if to.`type` == "wvlet" then
        QueryEngine.Local
      else
        QueryEngine.sql(to.`type`, to.name)
    val history = slowOn(origin.`type`, target)
    var here    = Option.empty[Any]
    withEngine(shared(origin), shared(to)) { e =>
      val stays = Recorded()
      here = Some(rows(e, query, stays))
      stays.moves shouldBe Nil
      stays.engines shouldBe sent(origin)

      val moves = Recorded(history)
      Some(rows(e, query, moves)) shouldBe here
      moves.moves shouldBe List(to.name)
      moves.engines shouldBe sent(to)
      moves.open shouldBe 0

      def staysFor(q: String, m: Recorded = Recorded(history)): Unit =
        rows(e, q, m)
        m.moves shouldBe Nil
        m.engines.distinct shouldBe sent(origin)
        m.open shouldBe 0
      staysFor(query, Recorded(history, hasRoom = false))
      // An engine that the script names, and forms whose rows may differ
      staysFor(s"use ${origin.name}\n${query}")
      staysFor("from t select a.approx_quantile(0.5) as m")
      staysFor("from t where n > 0 limit 1")
      staysFor(s"model m = { from t }\nfrom m where n > 0 group by d agg _.count as c order by d")
      // A selected part of the query, with its own rows
      val inner    = "from { from t where n > 0 group by d agg _.count as c }"
      val selected = Recorded(history)
      val part     = e.run(
        s"${inner}\ngroup by c\nagg _.count as k\norder by c",
        monitor = selected,
        selection = QuerySelection.Subquery,
        linePosition = LinePosition(1, 20)
      )
      selected.moves shouldBe Nil
      part.map(_.size) shouldBe e.run(inner).map(_.size)
      // The connection is the one from before
      staysFor(query, Recorded())
    }
    // The same without the admin's declaration
    withEngine(origin, shared(to)) { e =>
      val m = Recorded(history)
      Some(rows(e, query, m)) shouldBe here
      m.moves shouldBe Nil
      m.engines shouldBe sent(origin)
    }

  end checkMoves

  test("should run a query on the engine that was faster, with the same rows", Integration) {
    withTrino() { trino =>
      createTables(trino)
      checkMoves(trino, wvlet)
      checkMoves(wvlet, trino)
    }
  }

  test("should move queries between Trino and Hive", Integration) {
    if HiveTestEnv.address.isEmpty then
      skip(HiveTestEnv.missingMessage)
    val hive = HiveTestEnv.connectorConfig.copy(catalog = Some("hive"), schema = Some("main"))
    val e    = Engine(profileOf(hive.copy(schema = None)), path = "target/engine-move/database")
    try e.execute(List("create database if not exists main"))
    finally e.close()
    withTrino() { trino =>
      createTables(trino)
      createTables(hive)
      checkMoves(trino, hive)
      checkMoves(hive, trino)
      checkMoves(hive, wvlet)
    }
  }

  test("should run a query again on another engine when its own runs out of memory", Integration) {
    withTrino(Some("10MB")) { trino =>
      val e = Engine(profileOf(trino), path = "target/engine-move/trino")
      try e.execute(createSchema(trino) :+ """create table memory.main.big as
              |select a * 1000 + b as id
              |from unnest(sequence(0, 999)) as x(a) cross join unnest(sequence(0, 999)) as y(b)
              |""".stripMargin)
      finally e.close()
      val q =
        """from { from big group by id agg _.count as c }
          |group by c
          |agg _.count as n""".stripMargin
      val setUp =
        """use wvlet
          |from range(0, 1000000) as r(i) select i::long as id save to big
          |use trino""".stripMargin

      withEngine(shared(trino), shared(wvlet)) { e =>
        e.run(setUp)
        val m = Recorded()
        counts(e, q, m) shouldBe Right(Seq(Seq("1", "1000000")))
        m.engines shouldBe List("trino")
        m.moves shouldBe List("wvlet")
        m.restarts shouldBe List(QueryOutcome.OUT_OF_MEMORY)
        m.open shouldBe 0
        // It goes there at once when a past run says so
        val next = Recorded(
          Seq(
            PastRun(
              QueryEngine.sql("trino", "trino"),
              QueryOutcome.OUT_OF_MEMORY,
              1,
              System.currentTimeMillis() - 1000,
              Some(1000)
            )
          )
        )
        counts(e, q, next) shouldBe Right(Seq(Seq("1", "1000000")))
        (next.engines, next.moves, next.restarts) shouldBe (Nil, List("wvlet"), Nil)
      }
      // The control: with no engine that shares its tables, the query fails
      withEngine(trino, wvlet) { e =>
        e.run(q).left.map(_.contains("EXCEEDED")) shouldBe Left(true)
      }
    }
  }

end EngineMoveTest

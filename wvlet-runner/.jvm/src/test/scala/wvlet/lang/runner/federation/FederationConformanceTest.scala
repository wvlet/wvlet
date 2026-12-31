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
package wvlet.lang.runner.federation

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream
import java.math.BigDecimal as JBigDecimal

/**
  * TPC-H q1–q22 and a type matrix split across connectors, each compared with the same query on one
  * DuckDB connector (`oracle`) holding every table. `lineitem`, `orders`, and `partsupp` are on the
  * `facts` DuckDB connector, `customer`, `nation`, `part`, and `supplier` on `dims` (another
  * in-memory database, whose rows may ship), and `region` in an L-Store database imported on the
  * engine. Every case runs with the engine active and with `facts` active.
  *
  * To rerun the suite with a federation toggle off, extend this class passing `options` that turn
  * it off, and with an engine optimization off, passing `engine`. A `profileOf` may change the
  * profile; `wvlet` and `oracle` must stay its engine and oracle connectors
  */
abstract class FederationConformanceSuite(
    profileOf: Seq[ConnectorConfig] => Profile = FederationConformance.defaultProfile,
    options: FederationOptions = FederationOptions(),
    engine: Option[OptimizerOptions] = None
) extends UniTest:
  import FederationConformance.*

  private val dir =
    java.io.File(s"target/federation-conformance/${System.nanoTime()}").getAbsolutePath

  java.io.File(dir).mkdirs()

  private val workEnv  = WorkEnv(dir, logLevel = LogLevel.WARN)
  private val profile  = profileOf(connectors)
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  executor.setFederationOptions(options)
  // DuckDB connectors have no estimates yet: every partial aggregation counts as worth pushing
  executor.setPartEstimator((_, _, _) => Some(PartEstimate(rows = 2, groups = 1)))
  engine.foreach { o =>
    provider.getConnector(profile.connectors.find(_.name == "wvlet").get) match
      case w: WvletEngineConnector =>
        w.session.setOptimizer(o)
      case other =>
        fail(s"Expected the wvlet engine connector: ${other}")
  }

  private val threads = ThreadManager()
  private val runner  = WvletScriptRunner(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = profile,
      catalog = None,
      schema = None,
      precompileSourcePaths = false,
      resultLimit = Int.MaxValue
    ),
    executor,
    threads
  )

  private def connector(name: String) = provider.getDBConnector(
    profile.connectors.find(_.name == name).get
  )

  // TPC-H tiny tables, on their connectors and all of them on the oracle
  tables.foreach { (table, site) =>
    val load = s"create table ${table} as select * from '${dataDir}/${table}.parquet'"
    connector("oracle").execute(load)
    if site != lstore then
      connector(site).execute(load)
  }

  run(s"create database '${dir}/${lstore}' as ${lstore}")
  tables
    .collect { case (t, `lstore`) =>
      t
    }
    .foreach(t => run(s"from '${dataDir}/${t}.parquet'\nsave to ${lstore}.main.${t}"))

  // The type matrix: the same tables on their connectors and on the oracle
  matrixTables.foreach { (site, sql) =>
    connector(site).execute(sql)
    connector("oracle").execute(sql)
  }

  override def afterAll: Unit =
    runner.close()
    threads.close()
    provider.close()

  private def runResult(q: String): QueryResult =
    runner.runStatement(
      QueryRequest(query = q, querySelection = QuerySelection.All, isDebugRun = true)
    )(using QueryProgressMonitor.noOp)

  private def run(q: String): QueryResult =
    val result = runResult(q)
    result.getError.foreach(e => throw e)
    result

  /** The rows of a statement's last query, failing on its error */
  private def rowsOf(q: String): TableRows =
    def last(r: QueryResult): Option[TableRows] =
      r match
        case t: TableRows =>
          Some(t)
        case PlanResult(_, inner) =>
          last(inner)
        case QueryResultList(list) =>
          list.reverseIterator.flatMap(last).nextOption()
        case _ =>
          None
    val r = run(q)
    last(r).getOrElse(throw AssertionError(s"No rows from:\n${q}\nresult: ${r}"))

  private def explain(q: String): String =
    val out = ByteArrayOutputStream()
    Console.withOut(out)(run(s"explain ${q}"))
    out.toString

  private def onConnector[A](name: String)(body: => A): A =
    run(s"use ${name}")
    try body
    finally run("use wvlet")

  /**
    * Compare a federated query's rows with the oracle's, as multisets, or in order with `ordered`.
    * `oracleQuery` is the same query over the oracle's unqualified tables
    */
  private def assertSameRows(
      name: String,
      query: String,
      oracleQuery: String,
      ordered: Boolean = false,
      exact: Boolean = false
  ): Int =
    val expected = onConnector("oracle")(rowsOf(oracleQuery))
    val actual   =
      try
        rowsOf(query)
      catch
        case e: Throwable =>
          throw AssertionError(s"${name}: federated query failed: ${e.getMessage}\n${query}", e)
    val e = normalized(expected, ordered)
    val a = normalized(actual, ordered)
    if e.size != a.size then
      throw AssertionError(
        s"${name}: expected ${e.size} rows but got ${a.size}\nexpected: ${e.take(3)}\nactual:   ${a
            .take(3)}"
      )
    e.zip(a)
      .find((x, y) => !rowEquals(x, y, exact))
      .foreach { (x, y) =>
        throw AssertionError(s"${name}: row mismatch\nexpected: ${x}\nactual:   ${y}")
      }
    e.size

  // Each case runs with the engine active and with the `facts` DuckDB connector active
  private val actives = Seq("wvlet", "facts")

  private def eachActive(body: String => Unit): Unit = actives.foreach { active =>
    if active == "wvlet" then
      body(active)
    else
      onConnector(active)(body(active))
  }

  // The queries whose ORDER BY leaves no ties
  private val tpchTotalOrders = Set(
    "q1",
    "q2",
    "q4",
    "q5",
    "q7",
    "q8",
    "q9",
    "q12",
    "q13",
    "q15",
    "q16",
    "q20",
    "q21",
    "q22"
  )

  test("should run each TPC-H query split across connectors as on one DuckDB") {
    eachActive { active =>
      val counts = tpchQueries.map { (name, original) =>
        name ->
          assertSameRows(
            s"${name} (${active} active)",
            qualified(original),
            original,
            ordered = tpchTotalOrders.contains(name)
          )
      }
      // TPC-H tiny returns rows for every query; a suite comparing empty results would pass silently
      counts.count(_._2 > 0) shouldBe counts.size
      debug(counts.map((n, c) => s"${n}:${c}").mkString(" "))
    }
  }

  test("should federate queries reading several sites and run one-site queries whole") {
    eachActive { active =>
      tpchQueries.foreach { (name, original) =>
        val text = explain(qualified(original))
        // Tables of the imported database are the engine's
        val sites =
          tablesOf(original)
            .map(t =>
              if tables(t) == lstore then
                "wvlet"
              else
                tables(t)
            )
            .distinct
        sites match
          case Seq(s) if s == active =>
            text.contains("federated") shouldBe false
          case Seq(s) =>
            text shouldContain s"runs whole on ${s}"
          case _ =>
            text shouldContain "federated"
      }
    }
  }

  test("should sum decimal(38,10) values of another connector exactly") {
    eachActive { _ =>
      assertSameRows(
        "decimal sum",
        """from facts.amounts as a
          |join dims.accounts as c on a.k = c.k
          |group by c.name
          |select c.name, total = a.v.sum
          |order by name""".stripMargin,
        """from amounts as a
          |join accounts as c on a.k = c.k
          |group by c.name
          |select c.name, total = a.v.sum
          |order by name""".stripMargin,
        ordered = true,
        exact = true
      )
    }
  }

  test("should round-trip timestamps through a federated join") {
    eachActive { _ =>
      assertSameRows(
        "timestamp",
        """from facts.events as e
          |join dims.accounts as c on e.k = c.k
          |where e.ts >= '2026-01-01 00:00:00'::timestamp
          |select c.name, e.ts
          |order by name, ts""".stripMargin,
        """from events as e
          |join accounts as c on e.k = c.k
          |where e.ts >= '2026-01-01 00:00:00'::timestamp
          |select c.name, e.ts
          |order by name, ts""".stripMargin,
        ordered = true
      )
    }
  }

  test("should read remote timestamp with time zone values as instants") {
    eachActive { _ =>
      val r = rowsOf("""from facts.events as e
          |join dims.accounts as c on e.k = c.k
          |where c.name = 'a'
          |select e.tstz""".stripMargin)
      val v = r.rows.head.values.head.toString.replace(' ', 'T')
      java.time.OffsetDateTime.parse(v).toInstant shouldBe
        java.time.Instant.parse("2026-01-01T03:34:56Z")
      // Ordering and comparing on them runs on the engine, over instants
      assertSameRows(
        "timestamptz order",
        """from facts.events as e
          |join dims.accounts as c on e.k = c.k
          |where e.tstz > '2025-12-31 12:00:00+00:00'::timestamptz
          |select e.k
          |order by e.tstz""".stripMargin,
        """from events as e
          |join accounts as c on e.k = c.k
          |where e.tstz > '2025-12-31 12:00:00+00:00'::timestamptz
          |select e.k
          |order by e.tstz""".stripMargin,
        ordered = true
      )
    }
  }

  test("should keep NULL keys out of federated joins and not in") {
    eachActive { _ =>
      assertSameRows(
        "null join",
        "from facts.nullable as n join dims.keys as ks on n.k = ks.k select n.id, ks.k",
        "from nullable as n join keys as ks on n.k = ks.k select n.id, ks.k"
      )
      assertSameRows(
        "null left join",
        "from facts.nullable as n left join dims.keys as ks on n.k = ks.k select n.id, ks.k",
        "from nullable as n left join keys as ks on n.k = ks.k select n.id, ks.k"
      )
      // A NULL in the subquery makes `not in` unknown for every row: no rows
      assertSameRows(
        "not in with a NULL key",
        "from dims.keys as ks where ks.k not in (from facts.nullable select k) select ks.k",
        "from keys as ks where ks.k not in (from nullable select k) select ks.k"
      )
      // A NULL probe value is never `not in` a list without NULLs
      assertSameRows(
        "not in of a NULL value",
        "from facts.nullable as n where n.k not in (from dims.keys select k) select n.id",
        "from nullable as n where n.k not in (from keys select k) select n.id"
      )
    }
  }

  test("should join empty remote parts") {
    eachActive { _ =>
      assertSameRows(
        "empty part",
        "from facts.nothing as n join dims.keys as ks on n.k = ks.k select n.k",
        "from nothing as n join keys as ks on n.k = ks.k select n.k"
      )
      assertSameRows(
        "empty part, outer",
        "from dims.keys as ks left join facts.nothing as n on n.k = ks.k select ks.k, n.k as nk",
        "from keys as ks left join nothing as n on n.k = ks.k select ks.k, n.k as nk"
      )
      assertSameRows(
        "empty part, aggregate",
        "from facts.nothing as n join dims.keys as ks on n.k = ks.k select cnt = _.count",
        "from nothing as n join keys as ks on n.k = ks.k select cnt = _.count"
      )
    }
  }

  test("should apply a limit over a federated join") {
    eachActive { _ =>
      // In order: the order by keys are a total order
      assertSameRows(
        "ordered limit",
        """from facts.orders as o
          |join dims.customer as c on o.o_custkey = c.c_custkey
          |select o.o_orderkey, c.c_name
          |order by o_orderkey
          |limit 5""".stripMargin,
        """from orders as o
          |join customer as c on o.o_custkey = c.c_custkey
          |select o.o_orderkey, c.c_name
          |order by o_orderkey
          |limit 5""".stripMargin,
        ordered = true
      )
      // Without order by, any 5 joined rows are an answer: only the count is compared
      rowsOf("from facts.orders as o join dims.customer as c on o.o_custkey = c.c_custkey limit 5")
        .rows
        .size shouldBe 5
    }
  }

  /** The SQL of each part of a federated query's `explain`, by its connector */
  private def partsOf(q: String): Seq[(String, String)] = explain(q)
    .split("\n-- engine plan:")
    .head
    .split("-- part ")
    .toSeq
    .drop(1)
    .map { p =>
      p.takeWhile(_ != '(').split(" on ").last.trim.stripSuffix(":") -> p.dropWhile(_ != '\n').trim
    }

  private def on(o: FederationOption): Boolean = options.isEnabled(o)

  // A filter left above a join reads columns that a partial aggregation would group away
  private def partialAgg: Boolean =
    on(FederationOption.PartialAgg) && on(FederationOption.FilterPushdown)

  test("should push filters, columns, and limits of TPC-H queries into their parts") {
    def partsOfQuery(name: String) = partsOf(qualified(tpchQueries.find(_._1 == name).get._2))
    def part(parts: Seq[(String, String)], table: String): String = parts
      .collectFirst {
        case (_, sql) if sql.contains(s"from memory.main.${table}") =>
          sql
      }
      .getOrElse(fail(s"No part reads ${table}: ${parts}"))
    val q3      = partsOfQuery("q3")
    val q5      = partsOfQuery("q5")
    val q10     = partsOfQuery("q10")
    val filters = Seq(
      (q3, "customer", "c_mktsegment = 'BUILDING'"),
      (q3, "orders", "o_orderdate < cast('1995-03-15' as date)"),
      (q3, "lineitem", "l_shipdate > cast('1995-03-15' as date)"),
      (q5, "orders", "o_orderdate >= cast('1994-01-01' as date)"),
      (q10, "orders", "o_orderdate < cast('1994-01-01' as date)"),
      (q10, "lineitem", "l_returnflag = 'R'")
    )
    filters.foreach { (parts, table, filter) =>
      if on(FederationOption.FilterPushdown) then
        part(parts, table) shouldContain filter
      else
        part(parts, table) shouldNotContain "where"
    }
    val columns = Seq(
      (q3, "lineitem", "select l_orderkey, l_extendedprice, l_discount"),
      (q3, "customer", "select c_custkey"),
      (q5, "nation", "select n_nationkey, n_name, n_regionkey"),
      (
        q10,
        "customer",
        "select c_custkey, c_name, c_address, c_nationkey, c_phone, c_acctbal, c_comment"
      )
    )
    // With filters on the engine, a part also returns the columns they read
    columns.foreach { (parts, table, select) =>
      if table == "lineitem" && partialAgg then
        // q3 sums lineitem's columns per order inside its part
        part(parts, table) shouldContain "group by lineitem.l_orderkey"
      else if on(FederationOption.ColumnPruning) then
        part(parts, table) shouldContain select
      else
        part(parts, table) shouldContain "select *"
    }
    // q3 and q10 limit a cross-connector aggregation, which stays on the engine
    (q3 ++ q10).foreach((_, sql) => sql shouldNotContain "limit")
    val limited =
      """from { from facts.orders limit 5 } as o
        |join dims.customer as c on o.o_custkey = c.c_custkey
        |select o.o_orderkey, c.c_name""".stripMargin
    if on(FederationOption.LimitPushdown) then
      part(partsOf(limited), "orders") shouldContain "limit 5"
    else
      part(partsOf(limited), "orders") shouldNotContain "limit"
    rowsOf(limited).rows.size shouldBe 5
  }

  test("should ship small inputs into the part they join") {
    val q =
      """from facts.lineitem as l
        |join dims.supplier as s on l.l_suppkey = s.s_suppkey
        |join tpch_ref.main.region as r on r.r_regionkey = s.s_nationkey - 20
        |select s.s_name as s_name, l.l_quantity as qty
        |group by s_name
        |agg qty.sum as qty
        |order by s_name""".stripMargin
    val parts          = partsOf(q)
    val takesLocalRows = profile
      .connectors
      .exists(c => c.name == "facts" && c.properties.contains(DataBoundary.AcceptLocalRows))
    if on(FederationOption.ShipSmallSide) && !takesLocalRows then
      // `dims` ships its rows, and the L-Store table stays on the engine
      parts.size shouldBe 1
      parts.head._2 shouldContain "values"
      parts.head._2 shouldNotContain "region"
      explain(q) shouldContain
        "-- keeps the rows and join keys of tpch_ref.main.region out of facts"
    else if on(FederationOption.ShipSmallSide) then
      parts.size shouldBe 1
      parts.head._2 shouldContain "values"
      parts.head._2 shouldContain "group by"
      explain(q) shouldContain "-- ships"
    else
      parts.size shouldBe 2
      parts.foreach((_, sql) => sql shouldNotContain "values")
    eachActive { active =>
      val rows = assertSameRows(
        s"shipping (${active} active)",
        q,
        """from lineitem as l
          |join supplier as s on l.l_suppkey = s.s_suppkey
          |join region as r on r.r_regionkey = s.s_nationkey - 20
          |select s.s_name as s_name, l.l_quantity as qty
          |group by s_name
          |agg qty.sum as qty
          |order by s_name""".stripMargin
      )
      (rows > 0) shouldBe true
    }
  }

  /** The rows a federated query's parts return, counted on their connectors */
  private def fetchedRows(q: String): Long =
    partsOf(q)
      .map { (site, sql) =>
        connector(site).runQuery(s"select count(*) from (${sql}) as _wv_rows") { rs =>
          rs.next()
          rs.getLong(1)
        }
      }
      .sum

  private def withDisabled[A](option: FederationOption)(body: => A): A =
    executor.setFederationOptions(options.withDisabled(option))
    try body
    finally executor.setFederationOptions(options)

  private def withoutPartialAgg[A](body: => A): A = withDisabled(FederationOption.PartialAgg)(body)

  test("should aggregate TPC-H q3, q10, and q18 partially in their parts") {
    Seq("q3", "q10", "q18").foreach { name =>
      val q      = qualified(tpchQueries.find(_._1 == name).get._2)
      val parts  = partsOf(q)
      val before = withoutPartialAgg(fetchedRows(q))
      val after  = fetchedRows(q)
      // Unnamed aggregate items (q18's l_quantity.sum) keep their column names
      rowsOf(q).schema.fields.map(_.name.name) shouldBe
        withoutPartialAgg(rowsOf(q)).schema.fields.map(_.name.name)
      debug(s"${name}: ${before} -> ${after} rows\n${parts.mkString("\n")}")
      if partialAgg then
        parts.exists((_, sql) => sql.contains("group by")) shouldBe true
        if after >= before then
          fail(s"${name}: partial aggregation fetched ${after} rows, not fewer than ${before}")
      else if !on(FederationOption.PartialAgg) then
        after shouldBe before
    }
  }

  test("should keep aggregations that don't decompose over one input on the engine") {
    // count(distinct), aggregates reading both inputs, an outer join, a condition on an ungrouped
    // column, and no group by
    val queries =
      Seq("o.o_totalprice.count_distinct", "o.o_totalprice.sum, c.c_acctbal.sum").map { aggs =>
        s"""from facts.orders as o
         |join dims.customer as c on o.o_custkey = c.c_custkey
         |group by c.c_mktsegment
         |select c.c_mktsegment, ${aggs}""".stripMargin
      } ++
        Seq(
          """from dims.customer as c
        |left join facts.orders as o on o.o_custkey = c.c_custkey
        |group by c.c_mktsegment
        |select c.c_mktsegment, o.o_totalprice.sum""".stripMargin,
          """from facts.orders as o
        |join dims.customer as c on o.o_custkey = c.c_custkey and o.o_totalprice > c.c_acctbal
        |group by c.c_mktsegment
        |select c.c_mktsegment, o.o_totalprice.sum""".stripMargin,
          """from facts.orders as o
        |join dims.customer as c on o.o_custkey = c.c_custkey
        |select total = o.o_totalprice.sum""".stripMargin
        )
    queries.foreach { q =>
      val parts = partsOf(q)
      parts.isEmpty shouldBe false
      parts.foreach((_, sql) => sql shouldNotContain "group by")
      assertSameRows(q, q, q.replace("facts.", "").replace("dims.", ""))
    }
  }

  test("should fold partial sums, counts, minimums, maximums, and averages") {
    // Shipping customer would move the join into the orders part, leaving no join to aggregate below
    eachActive { _ =>
      withDisabled(FederationOption.ShipSmallSide) {
        val q =
          """from facts.orders as o
          |join dims.customer as c on o.o_custkey = c.c_custkey
          |where o.o_orderdate < '1994-01-01'::date
          |group by c.c_mktsegment
          |select c.c_mktsegment, s = o.o_totalprice.sum, n = o.o_comment.count, cnt = _.count,
          |  lo = o.o_orderdate.min, hi = o.o_totalprice.max, mean = o.o_totalprice.avg,
          |  k = o.o_shippriority.avg
          |order by c_mktsegment""".stripMargin
        if partialAgg then
          partsOf(q).exists((_, sql) => sql.contains("group by")) shouldBe true
        assertSameRows(
          "partial aggregates",
          q,
          q.replace("facts.", "").replace("dims.", ""),
          ordered = true
        )
      }
    }
  }

  test("should send a small build's keys to the remote probe part") {
    val q =
      // A semi join: shipping leaves it on the engine
      """from facts.orders as o
        |where o.o_custkey in (
        |  from dims.customer as c
        |  where c.c_mktsegment = 'BUILDING' and c.c_nationkey = 1
        |  select c.c_custkey
        |)
        |agg n = _.count""".stripMargin
    val plan = explain(q).split("\n-- engine plan:").last
    debug(plan)
    // Without estimates the build isn't known to be small, so its keys stay on the engine
    val keyFilters =
      engine.forall(_.isEnabled(Optimization.RemoteKeyFilters)) && on(FederationOption.RemoteStats)
    if keyFilters then
      plan shouldContain "join_filter=o_custkey"
    else
      plan shouldNotContain "join_filter"
    val unqualified = q.replace("dims.", "").replace("facts.", "")
    assertSameRows("key filters", q, unqualified) shouldBe 1
  }

  test("should send a small build's string keys to the remote probe part") {
    val q =
      """from facts.labels as l
        |where l.name in (from dims.label_keys as k select k.name)
        |agg n = _.count, total = l.v.sum""".stripMargin
    val plan = explain(q).split("\n-- engine plan:").last
    debug(plan)
    val keyFilters =
      engine.forall(_.isEnabled(Optimization.RemoteStringKeyFilters)) &&
        on(FederationOption.RemoteStats)
    if keyFilters then
      plan shouldContain "join_filter=name"
    else
      plan shouldNotContain "join_filter"
    val unqualified = q.replace("dims.", "").replace("facts.", "")
    assertSameRows("string key filters", q, unqualified) shouldBe 1
  }

end FederationConformanceSuite

/** The suite with every federation option at its default */
class FederationConformanceTest extends FederationConformanceSuite()

/** The suite with filters staying on the engine */
class FederationConformanceNoFilterPushdownTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.FilterPushdown)
    )

/** The suite with every column of each part read */
class FederationConformanceNoColumnPruningTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.ColumnPruning)
    )

/** The suite with small inputs read into the engine instead of shipped */
class FederationConformanceNoShipSmallSideTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.ShipSmallSide)
    )

/** The suite with the default data boundary: no connector takes rows of the L-Store table */
class FederationConformanceDefaultBoundaryTest
    extends FederationConformanceSuite(profileOf =
      connectors =>
        FederationConformance.defaultProfile(
          connectors.map(c => c.copy(properties = c.properties - DataBoundary.AcceptLocalRows))
        )
    )

/** The suite with limits staying on the engine */
class FederationConformanceNoLimitPushdownTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.LimitPushdown)
    )

/** The suite with no estimates of remote parts, so the engine orders joins without them */
class FederationConformanceNoRemoteStatsTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.RemoteStats)
    )

/** The suite with aggregations staying on the engine */
class FederationConformanceNoPartialAggTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.PartialAgg)
    )

/** The suite with DuckDB parts read as text rows instead of Parquet files */
class FederationConformanceNoParquetTransportTest
    extends FederationConformanceSuite(options =
      FederationOptions().withDisabled(FederationOption.ParquetTransport)
    )

/** The suite with remote probe parts reading every row, without the build's keys */
class FederationConformanceNoRemoteKeyFiltersTest
    extends FederationConformanceSuite(engine =
      Some(OptimizerOptions.fromSystem().withDisabled(Optimization.RemoteKeyFilters))
    )

/** The suite with remote probe parts reading every row, without the build's string keys */
class FederationConformanceNoRemoteStringKeyFiltersTest
    extends FederationConformanceSuite(engine =
      Some(OptimizerOptions.fromSystem().withDisabled(Optimization.RemoteStringKeyFilters))
    )

object FederationConformance:
  val dataDir: String = java.io.File("spec/tpch/data").getAbsolutePath
  val lstore: String  = "tpch_ref"

  /** The site of each TPC-H table: a connector name or the imported L-Store database */
  val tables: Map[String, String] = Map(
    "lineitem" -> "facts",
    "orders"   -> "facts",
    "partsupp" -> "facts",
    "customer" -> "dims",
    "nation"   -> "dims",
    "part"     -> "dims",
    "supplier" -> "dims",
    "region"   -> lstore
  )

  private def duckdb(name: String, properties: Map[String, Any] = Map.empty) = ConnectorConfig(
    name = name,
    `type` = "duckdb",
    catalog = Some("memory"),
    schema = Some("main"),
    properties = properties
  )

  /** The engine (default), the two connectors holding the split tables, and the oracle */
  val connectors: Seq[ConnectorConfig] = Seq(
    ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
    duckdb("facts", Map(DataBoundary.AcceptLocalRows -> true)),
    // Small `dims` tables ship into `facts` parts (federation_ship_small_side)
    duckdb("dims", Map("shipRows" -> true)),
    duckdb("oracle")
  )

  def defaultProfile(connectors: Seq[ConnectorConfig]): Profile = Profile(
    "federation-conformance",
    connectors
  )

  /** Tables of the type matrix, created on their connector and on the oracle */
  val matrixTables: Seq[(String, String)] = Seq(
    "facts" -> """create table amounts as select * from (values
        |  (1, 12345678901234567890.1234567891::decimal(38, 10)),
        |  (1, 0.0000000001::decimal(38, 10)),
        |  (2, -98765432109876543210.9876543210::decimal(38, 10)),
        |  (2, 98765432109876543210.0000000001::decimal(38, 10))
        |) t(k, v)""".stripMargin,
    "dims"  -> "create table accounts as select * from (values (1, 'a'), (2, 'b')) t(k, name)",
    "facts" -> """create table events as select * from (values
        |  (1, '2026-01-01 12:34:56.789012'::timestamp,
        |   '2026-01-01 12:34:56+09:00'::timestamptz),
        |  (2, '2025-12-31 23:59:59.999999'::timestamp,
        |   '2025-12-31 00:00:00+00:00'::timestamptz),
        |  (2, '2026-02-28 00:00:00'::timestamp, '2026-02-28 00:00:00-08:00'::timestamptz)
        |) t(k, ts, tstz)""".stripMargin,
    "facts" -> """create table nullable as select * from (values
        |  (1, 1), (2, null), (3, 3), (4, null)
        |) t(id, k)""".stripMargin,
    "dims" -> "create table keys as select * from (values (1), (2), (3)) t(k)",
    // String keys with a quote, a backslash, and non-ASCII text, among 100 other rows
    "facts" -> """create table labels as
        |select * from (values ('a', 1), ('b''s', 2), ('\', 3), ('東京', 4)) t(name, v)
        |union all select 'x' || range, range from range(100)""".stripMargin,
    "dims" -> (
      "create table label_keys as select * from " +
        "(values ('b''s'), ('\\'), ('東京'), ('none')) t(name)"
    ),
    "facts" -> "create table nothing as select * from (values (1)) t(k) where false"
  )

  /** TPC-H q1–q22 of spec/tpch, over unqualified table names */
  lazy val tpchQueries: Seq[(String, String)] = (1 to 22).map { i =>
    val name = s"q${i}"
    name -> String(java.nio.file.Files.readAllBytes(java.nio.file.Path.of(s"spec/tpch/${name}.wv")))
  }

  private val tableRef = s"(${tables.keys.mkString("|")})"

  // A table in a `from` list line, or after `from`/`join` on its own line, with an optional alias
  private val listItem   = s"""^(\\s*)${tableRef}(\\s+as\\s+\\w+)?(\\s*,)?\\s*$$""".r
  private val inlineFrom = s"""^(\\s*(?:from|(?:left\\s+)?join)\\s+)${tableRef}\\b(.*)$$""".r

  private def site(t: String): String =
    tables(t) match
      case `lstore` =>
        s"${lstore}.main"
      case s =>
        s

  /**
    * Qualify the table names of a spec/tpch query with their site. Column names (e.g. `nation` in
    * q9) are left alone: only lines of a `from` list and `from`/`join` lines are rewritten
    */
  def qualified(query: String): String =
    var inFromList = false
    query
      .linesIterator
      .map { line =>
        line match
          case inlineFrom(prefix, t, rest) =>
            inFromList = false
            s"${prefix}${site(t)}.${t}${rest}"
          case _ if line.trim == "from" =>
            inFromList = true
            line
          case listItem(indent, t, alias, comma) if inFromList =>
            s"${indent}${site(t)}.${t}${Option(alias).getOrElse("")}${Option(comma).getOrElse("")}"
          case _
              if inFromList && line.trim.nonEmpty && !line.trim.startsWith("{") &&
                !line.trim.startsWith("}") =>
            // A from list holds tables and `{ ... } as x` subqueries; any other line ends it
            inFromList = false
            line
          case _ =>
            line
      }
      .mkString("\n")

  /** The TPC-H tables a query reads */
  def tablesOf(query: String): Seq[String] =
    val q = qualified(query)
    tables.keys.filter(t => q.contains(s"${site(t)}.${t}")).toSeq

  private def numeric(v: Any): Option[JBigDecimal] =
    v match
      case null =>
        None
      case b: JBigDecimal =>
        Some(b)
      case b: BigDecimal =>
        Some(b.bigDecimal)
      case d: java.lang.Double if d.isNaN || d.isInfinite =>
        None
      case d: java.lang.Float if d.isNaN || d.isInfinite =>
        None
      case n: Number =>
        scala.util.Try(JBigDecimal(n.toString)).toOption
      case s: String =>
        scala.util.Try(JBigDecimal(s)).toOption
      case _ =>
        None

  private val timestamp     = """\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?""".r
  private val timestampText = java
    .time
    .format
    .DateTimeFormatter
    .ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS")

  // JDBC and the engine print the same timestamp differently (`00:00:00.0` and `00:00`)
  private def text(v: Any): String =
    v match
      case null =>
        "NULL"
      case t: java.sql.Timestamp =>
        t.toLocalDateTime.format(timestampText)
      case t: java.time.LocalDateTime =>
        t.format(timestampText)
      case other =>
        val s = other.toString
        if timestamp.matches(s) then
          java.time.LocalDateTime.parse(s.replace(' ', 'T')).format(timestampText)
        else
          s

  /** Rows as normalized values, in a canonical order unless `ordered` */
  def normalized(r: TableRows, ordered: Boolean): Seq[Seq[Any]] =
    val rows = r
      .positionalRows
      .getOrElse(r.rows.map(_.values.toIndexedSeq))
      .map(_.map(v => numeric(v).getOrElse(text(v))).toSeq)
    if ordered then
      rows
    else
      rows.sortBy(rowKey)

  private def rowKey(r: Seq[Any]): String = r
    .map {
      case b: JBigDecimal =>
        f"${b.doubleValue()}%.6e"
      case other =>
        other.toString
    }
    .mkString("\u0001")

  private def valueEquals(x: Any, y: Any, exact: Boolean): Boolean =
    (x, y) match
      case (a: JBigDecimal, b: JBigDecimal) =>
        a.compareTo(b) == 0 ||
        !exact && {
          val (da, db) = (a.doubleValue(), b.doubleValue())
          math.abs(da - db) <= 1e-9 * math.max(math.abs(da), math.abs(db)) ||
          math.abs(da - db) < 1e-12
        }
      case _ =>
        x == y

  def rowEquals(x: Seq[Any], y: Seq[Any], exact: Boolean = false): Boolean =
    x.size == y.size && x.zip(y).forall((a, b) => valueEquals(a, b, exact))

end FederationConformance

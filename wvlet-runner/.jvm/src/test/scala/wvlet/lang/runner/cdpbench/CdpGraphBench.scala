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
package wvlet.lang.runner.cdpbench

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.*
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryExecutorConfig
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ArrayBuffer

/**
  * Opt-in benchmark of ID unification with and without `connected_components`, over the identity
  * graph of generated cdp-bench people ([[CdpIdentityGraph]]). Every variant computes node →
  * component (its smallest node) and is checked against the in-memory union-find before timing:
  *
  *   - `A`: min-label passes on the engine (join the edges with the labels, merge, group by node,
  *     min label), each pass's result held as an in-memory table, until no label changes
  *   - `A_lstore`: the same passes through the runner, each saved to an L-Store database in its own
  *     transaction
  *   - `B`: `connected_components` with `union_find_components` on; `C`: with it off
  *   - `D_passes`: A's passes as DuckDB SQL; `D_recursive`: the operator's DuckDB SQL (`WITH
  *     RECURSIVE … USING KEY`)
  *
  * {{{
  * WVLET_CDP_GRAPH_BENCH=10000,100000 ./sbt "runnerJVM/testOnly *CdpGraphBench"
  * }}}
  *
  *   - `WVLET_CDP_GRAPH_BENCH`: comma-separated people counts; without it the class does nothing
  *   - `WVLET_CDP_GRAPH_BENCH_DIRTY`: `clean`, `dirty` (hubs injected), or `both` (default)
  *   - `WVLET_CDP_GRAPH_BENCH_VARIANTS`: comma-separated variants (default all)
  *   - `WVLET_CDP_GRAPH_BENCH_RUNS`: timed runs after one checked warm-up run (default 3)
  *   - `WVLET_CDP_GRAPH_BENCH_ROOT`: where graphs and databases go (default `target`)
  *   - `WVLET_CDP_GRAPH_BENCH_DUCKDB_MEMORY`: DuckDB's `memory_limit` (e.g. `2GB`; default
  *     DuckDB's)
  *
  * Writes `<root>/cdp-graph-bench/report-<time>.md`.
  */
class CdpGraphBench extends UniTest:

  test("time ID unification with and without connected_components") {
    sys.env.get("WVLET_CDP_GRAPH_BENCH") match
      case None =>
        ignore("Set WVLET_CDP_GRAPH_BENCH=<people,...> (e.g. 10000) to run the graph benchmark")
      case Some(spec) =>
        CdpGraphBench.run(
          spec.split(",").map(_.trim).filter(_.nonEmpty).map(_.toLong).toSeq,
          info(_)
        )
  }

end CdpGraphBench

object CdpGraphBench:
  val Variants = Seq("A", "A_lstore", "B", "C", "D_passes", "D_recursive")

  // Past this many passes, the passes are taken not to converge
  private val MaxPasses = 64

  /** One pass of the min-label loop: wall and rows of the pass, and labels it changed */
  case class Pass(ms: Double, checkMs: Double, rows: Long, changed: Long)

  /** One run of a variant: wall, process CPU, peak heap, and its passes (empty for one query) */
  case class Run(ms: Double, cpuMs: Double, heapBytes: Long, passes: Seq[Pass])

  /** Timings of one variant over one graph */
  case class Timing(graph: String, variant: String, runs: Seq[Run]):
    private def median(xs: Seq[Double]): Double =
      val s = xs.sorted
      if s.isEmpty then
        0
      else
        s(s.size / 2)

    def ms: Double       = median(runs.map(_.ms))
    def cpuMs: Double    = median(runs.map(_.cpuMs))
    def heapMB: Double   = runs.map(_.heapBytes).maxOption.getOrElse(0L) / 1e6
    def passes: Int      = runs.headOption.map(_.passes.size).getOrElse(0)
    def passMs(i: Int)   = median(runs.map(_.passes(i).ms))
    def checkMs(i: Int)  = median(runs.map(_.passes(i).checkMs))
    def passRows(i: Int) = runs.head.passes(i).rows
    def changed(i: Int)  = runs.head.passes(i).changed

  /** A compiled query and the context to execute it in */
  private case class Compiled(rel: Relation, ctx: Context)

  private def flag(name: String, default: String): String = sys.env.getOrElse(name, default)

  def run(people: Seq[Long], log: String => Unit): Unit =
    val root     = Paths.get(flag("WVLET_CDP_GRAPH_BENCH_ROOT", "target")).toAbsolutePath
    val runs     = flag("WVLET_CDP_GRAPH_BENCH_RUNS", "3").toInt
    val variants =
      flag("WVLET_CDP_GRAPH_BENCH_VARIANTS", Variants.mkString(",")).split(",").map(_.trim).toSeq
    variants
      .filterNot(Variants.contains)
      .foreach(v =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Unknown variant ${v}: use ${Variants.mkString(", ")}")
      )
    val shapes =
      flag("WVLET_CDP_GRAPH_BENCH_DIRTY", "both") match
        case "clean" =>
          Seq(false)
        case "dirty" =>
          Seq(true)
        case _ =>
          Seq(false, true)
    val reports = ArrayBuffer.empty[(CdpIdentityGraph, Seq[Timing])]
    for
      n     <- people
      dirty <- shapes
    do
      val g = CdpIdentityGraph.generate(n, dirty, root, log)
      reports += g -> bench(g, variants, runs, root, log)
      writeReport(root, runs, reports.toSeq, log)

  end run

  private def bench(
      g: CdpIdentityGraph,
      variants: Seq[String],
      runs: Int,
      root: Path,
      log: String => Unit
  ): Seq[Timing] =
    val engine = WvletEngine(baseDir = g.dir.toString)
    engine.catalog.registerParquet("edges", g.dir.resolve("edges").toString)
    engine.catalog.registerParquet("nodes", g.dir.resolve("nodes").toString)
    val q     = Queries(engine, g)
    val ufOff = engine.withOptimizer(
      engine.optimizer.withDisabled(Optimization.UnionFindComponents)
    )
    lazy val lstore                                        = LStorePasses(g, root)
    lazy val duck                                          = DuckPasses(g, q.duckdbComponentsSQL)
    def once(v: String): (Run, Iterator[(String, String)]) =
      v match
        case "A" =>
          q.passes()
        case "A_lstore" =>
          lstore.passes()
        case "B" =>
          q.components(engine)
        case "C" =>
          q.components(ufOff)
        case "D_passes" =>
          duck.passes()
        case "D_recursive" =>
          duck.components()
    try
      // A checked warm-up run of each variant, then timed runs alternating the variants' order
      variants.foreach { v =>
        val (r, rows) = once(v)
        g.mismatch(rows) match
          case Some(m) =>
            throw StatusCode.UNEXPECTED_STATE.newException(s"${g.label} ${v}: ${m}")
          case None =>
            log(f"${g.label} ${v}: warm-up ${r.ms}%.0f ms, output matches the union-find")
      }
      val timed = variants.map(v => v -> ArrayBuffer.empty[Run]).toMap
      (1 to runs).foreach { i =>
        val order =
          if i % 2 == 1 then
            variants
          else
            variants.reverse
        order.foreach { v =>
          System.gc()
          val (r, _) = once(v)
          timed(v) += r
          log(f"${g.label} ${v} run ${i}: ${r.ms}%.0f ms, cpu ${r.cpuMs}%.0f ms")
        }
      }
      variants.map(v => Timing(g.label, v, timed(v).toSeq))
    finally
      if variants.contains("A_lstore") then
        lstore.close()
      if variants.exists(_.startsWith("D_")) then
        duck.close()
    end try

  end bench

  private def measure[A](body: => A): (A, Run) =
    val t0             = System.nanoTime()
    val (a, cpu, heap) = CdpResources.measure(body)
    val ms             = (System.nanoTime() - t0) / 1e6
    (a, Run(ms, cpu * 1000, heap, Nil))

  private def nanosToMs(t0: Long): Double = (System.nanoTime() - t0) / 1e6

  private def pairs(r: EngineResult): Iterator[(String, String)] = r
    .rows
    .map(row => (String.valueOf(row(0)), String.valueOf(row(1))))

  private def count(r: EngineResult): Long = r
    .rows
    .nextOption()
    .map(_(0).toString.toLong)
    .getOrElse(0L)

  /** The engine variants: the min-label passes over in-memory tables, and the operator */
  private class Queries(engine: WvletEngine, g: CdpIdentityGraph):
    private val labelSchema = Schema(
      IndexedSeq(Field("node", PType.Str), Field("label", PType.Str))
    )

    private def source(name: String) = engine
      .catalog
      .find(name)
      .getOrElse(throw StatusCode.TABLE_NOT_FOUND.newException(name))

    private val tables = Seq(
      source("edges"),
      source("nodes"),
      MemTable("label_cur", labelSchema, Nil),
      MemTable("label_next", labelSchema, Nil)
    )

    private def compiler(dbType: DBType): Compiler =
      val c = Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(g.dir.toString), dbType = dbType)
      )
      c.setDefaultCatalog(EngineCatalog.toCompileCatalog(tables, dbType))
      c

    private def compile(c: Compiler, query: String): Compiled =
      val unit = CompilationUnit.fromWvletString(query)
      val r    = c.compileSingleUnit(unit)
      if r.hasFailures then
        throw r.failureException
      def find(e: ExecutionPlan): Option[Relation] =
        e match
          case ExecuteQuery(q: Relation) =>
            Some(q)
          case ExecuteTasks(ts) =>
            ts.iterator.flatMap(find).nextOption()
          case _ =>
            None
      find(unit.executionPlan) match
        case Some(q) =>
          Compiled(q, r.context)
        case None =>
          throw StatusCode.UNEXPECTED_STATE.newException(s"not a query: ${unit.executionPlan}")

    private val wv = compiler(DBType.Wvlet)

    private val label0 = compile(wv, "from nodes\n| select node, node as label")
    // One pass of cdp_identity_full: candidates from neighbors, merged with the current labels
    private val pass = compile(
      wv,
      """from label_cur
        |concat {
        |  from edges as e
        |  | join label_cur as l on e.dst = l.node
        |  | select e.src as node, l.label
        |}
        || group by node
        || agg label.min as label""".stripMargin
    )

    private val changedQuery = compile(
      wv,
      """from label_next as n
        || join label_cur as o on n.node = o.node
        || where n.label != o.label
        || agg _.count""".stripMargin
    )

    // Self edges list every node, as the passes' label0 does
    private val componentsQuery =
      """from edges
        |concat {
        |  from nodes
        |  | select node as src, node as dst
        |}
        || connected_components(src, dst)""".stripMargin

    private val cc = compile(wv, componentsQuery)

    /** The DuckDB SQL the compiler generates for the operator */
    lazy val duckdbComponentsSQL: String =
      val c = compile(compiler(DBType.DuckDB), componentsQuery)
      GenSQL.generateSQLFromRelation(c.rel, addHeader = false)(using c.ctx).sql

    private def exec(e: WvletEngine, c: Compiled): EngineResult = e.execute(c.rel)(using c.ctx)

    private def hold(name: String, r: EngineResult): Unit = engine
      .catalog
      .register(MemTable(name, labelSchema, r.batches))

    def passes(): (Run, Iterator[(String, String)]) =
      val ((last, ps), run) = measure {
        hold("label_cur", exec(engine, label0))
        val ps   = ArrayBuffer.empty[Pass]
        var last = Option.empty[EngineResult]
        while last.isEmpty do
          val t0   = System.nanoTime()
          val next = exec(engine, pass)
          val ms   = nanosToMs(t0)
          hold("label_next", next)
          val t1      = System.nanoTime()
          val changed = count(exec(engine, changedQuery))
          ps += Pass(ms, nanosToMs(t1), next.rowCount, changed)
          hold("label_cur", next)
          if changed == 0 then
            last = Some(next)
          else if ps.size >= MaxPasses then
            throw StatusCode.UNEXPECTED_STATE.newException(s"no fixpoint in ${MaxPasses} passes")
        (last.get, ps.toSeq)
      }
      // Drop the pass tables so B and C, timed on the same engine, don't carry them in heap
      engine.catalog.register(MemTable("label_cur", labelSchema, Nil))
      engine.catalog.register(MemTable("label_next", labelSchema, Nil))
      (run.copy(passes = ps), pairs(last))

    def components(e: WvletEngine): (Run, Iterator[(String, String)]) =
      val (r, run) = measure(exec(e, cc))
      (run, pairs(r))

  end Queries

  /** A's passes through the runner, each saved to an L-Store database in its own transaction */
  private class LStorePasses(g: CdpIdentityGraph, root: Path) extends AutoCloseable:
    private val base = root.resolve(s"cdp-graph-bench/lstore-${g.label}").toAbsolutePath
    CdpDataset.deleteTree(base)
    private val workDir: Path =
      val d = base.resolve("work")
      Files.createDirectories(d)
      Files.writeString(d.resolve("bench.wv"), "-- cdp graph bench work folder\n")
      d

    private val workEnv = WorkEnv(path = workDir.toString, logLevel = LogLevel.WARN)
    private val profile = Profile(
      name = "cdp-graph-bench",
      connectors = Seq(
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          properties = Map("warehouse" -> base.resolve("warehouse").toString)
        )
      )
    )

    private val engine   = profile.defaultEngine
    private val provider = ConnectorProvider(workEnv)
    private val executor = QueryExecutor(
      provider,
      profile,
      workEnv,
      QueryExecutorConfig().withFinalQueryAllRows(true)
    )

    private lazy val catalog = ConnectorCatalogs.catalogOf(
      executor.getConnector(engine),
      engine,
      WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
      "main"
    )

    private def execute(statements: String): Seq[QueryResult] =
      val c = Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
      )
      c.setDefaultCatalog(catalog)
      val unit = CompilationUnit.fromWvletString(statements)
      val res  = c.compileSingleUnit(unit)
      if res.hasFailures then
        throw res.failureException
      val flat = flatten(executor.executeSingle(unit, res.context))
      flat.flatMap(_.getError).headOption.foreach(throw _)
      flat

    private def flatten(r: QueryResult): Seq[QueryResult] =
      r match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)

    private def rows(statements: String): Seq[Seq[Any]] = execute(statements)
      .collect { case t: TableRows =>
        t
      }
      .lastOption
      .map(_.rows.map(_.values.toSeq))
      .getOrElse(Nil)

    private var round = 0

    def passes(): (Run, Iterator[(String, String)]) =
      // A fresh database per run, loaded outside the timed region
      round += 1
      val db = base.resolve(s"db-${round}")
      execute(s"create database '${db}' as g${round}")
      val w = s"g${round}.main"
      execute(s"""transaction {
          |  from '${g.dir.resolve("edges")}' save to ${w}.edges
          |  from '${g.dir.resolve("nodes")}' save to ${w}.nodes
          |}""".stripMargin)
      val (last, run) = measure {
        execute(s"""transaction {
            |  from ${w}.nodes
            |  select node, node as label
            |  save to ${w}.label_0
            |}""".stripMargin)
        val ps   = ArrayBuffer.empty[Pass]
        var i    = 0
        var done = false
        while !done do
          val t0 = System.nanoTime()
          execute(s"""transaction {
              |  from ${w}.label_${i}
              |  concat {
              |    from ${w}.edges as e
              |    join ${w}.label_${i} as l on e.dst = l.node
              |    select e.src as node, l.label
              |  }
              |  group by node
              |  agg label.min as label
              |  save to ${w}.label_${i + 1}
              |}""".stripMargin)
          val ms      = nanosToMs(t0)
          val t1      = System.nanoTime()
          val changed =
            rows(s"""from ${w}.label_${i + 1} as n
              |join ${w}.label_${i} as o on n.node = o.node
              |where n.label != o.label
              |agg _.count""".stripMargin).head.head.toString.toLong
          i += 1
          ps += Pass(ms, nanosToMs(t1), g.nodes.length, changed)
          done = changed == 0
          if !done && i >= MaxPasses then
            throw StatusCode.UNEXPECTED_STATE.newException(s"no fixpoint in ${MaxPasses} passes")
        ps.toSeq
      }
      val out = rows(s"from ${w}.label_${last.size}")
      CdpDataset.deleteTree(db)
      (run.copy(passes = last), out.iterator.map(r => (r(0).toString, r(1).toString)))

    end passes

    override def close(): Unit =
      executor.close()
      provider.close()
      CdpDataset.deleteTree(base)

  end LStorePasses

  /** The DuckDB variants, in-process over the same Parquet folders */
  private class DuckPasses(g: CdpIdentityGraph, componentsSQL: String) extends AutoCloseable:
    Class.forName("org.duckdb.DuckDBDriver")
    private val conn: Connection = DriverManager.getConnection("jdbc:duckdb:")
    sys
      .env
      .get("WVLET_CDP_GRAPH_BENCH_DUCKDB_MEMORY")
      .foreach(m => exec(s"set memory_limit = '${m}'"))

    exec(s"create view edges as select * from read_parquet('${g.dir.resolve("edges")}/*.parquet')")
    exec(s"create view nodes as select * from read_parquet('${g.dir.resolve("nodes")}/*.parquet')")

    private def exec(sql: String): Unit =
      val st = conn.createStatement()
      try st.execute(sql)
      finally st.close()

    private def query(sql: String): Seq[(String, String)] =
      val st = conn.createStatement()
      try
        val rs  = st.executeQuery(sql)
        val out = ArrayBuffer.empty[(String, String)]
        while rs.next() do
          out += ((rs.getString(1), rs.getString(2)))
        out.toSeq
      finally
        st.close()

    private def scalar(sql: String): Long =
      val st = conn.createStatement()
      try
        val rs = st.executeQuery(sql)
        rs.next()
        rs.getLong(1)
      finally
        st.close()

    def passes(): (Run, Iterator[(String, String)]) =
      val (ps, run) = measure {
        exec("create or replace table label_cur as select node, node as label from nodes")
        val ps   = ArrayBuffer.empty[Pass]
        var done = false
        while !done do
          val t0 = System.nanoTime()
          exec("""create or replace table label_next as
                 |select node, min(label) as label from (
                 |  select node, label from label_cur
                 |  union all
                 |  select e.src as node, l.label from edges e join label_cur l on e.dst = l.node
                 |) group by node""".stripMargin)
          val ms      = nanosToMs(t0)
          val t1      = System.nanoTime()
          val changed = scalar(
            "select count(*) from label_next n join label_cur o on n.node = o.node where n.label <> o.label"
          )
          ps += Pass(ms, nanosToMs(t1), scalar("select count(*) from label_next"), changed)
          exec("drop table label_cur")
          exec("alter table label_next rename to label_cur")
          done = changed == 0
          if !done && ps.size >= MaxPasses then
            throw StatusCode.UNEXPECTED_STATE.newException(s"no fixpoint in ${MaxPasses} passes")
        ps.toSeq
      }
      (run.copy(passes = ps), query("select node, label from label_cur").iterator)

    def components(): (Run, Iterator[(String, String)]) =
      val (rows, run) = measure(query(componentsSQL))
      (run, rows.iterator)

    override def close(): Unit = conn.close()

  end DuckPasses

  private def writeReport(
      root: Path,
      runs: Int,
      reports: Seq[(CdpIdentityGraph, Seq[Timing])],
      log: String => Unit
  ): Unit =
    val sb = StringBuilder()
    sb.append(s"# cdp graph bench (${runs} timed runs, median)\n\n")
    sb.append("| graph | nodes | edge rows | components | max component | p99 component |\n")
    sb.append("| --- | ---: | ---: | ---: | ---: | ---: |\n")
    reports.foreach { (g, _) =>
      sb.append(
        f"| ${g.label} | ${g.nodes.length}%,d | ${g.edgeRows}%,d | ${g
            .componentSizes
            .length}%,d | ${g.componentSizes.head}%,d | ${g.componentSizeAt(0.99)}%,d |\n"
      )
    }
    sb.append("\n| graph | variant | passes | wall (ms) | CPU (ms) | peak heap (MB) | vs A |\n")
    sb.append("| --- | --- | ---: | ---: | ---: | ---: | ---: |\n")
    reports.foreach { (g, ts) =>
      val a = ts.find(_.variant == "A").map(_.ms)
      ts.foreach { t =>
        val vs = a.map(x => f"${t.ms / x}%.3f").getOrElse("")
        sb.append(
          f"| ${g.label} | ${t.variant} | ${t.passes} | ${t.ms}%.0f | ${t.cpuMs}%.0f | ${t
              .heapMB}%.0f | ${vs} |\n"
        )
      }
    }
    sb.append("\n| graph | variant | pass | pass (ms) | check (ms) | rows | changed |\n")
    sb.append("| --- | --- | ---: | ---: | ---: | ---: | ---: |\n")
    reports.foreach { (g, ts) =>
      ts.filter(_.passes > 0)
        .foreach { t =>
          (0 until t.passes).foreach { i =>
            sb.append(
              f"| ${g.label} | ${t.variant} | ${i + 1} | ${t.passMs(i)}%.0f | ${t.checkMs(
                  i
                )}%.0f | ${t.passRows(i)}%,d | ${t.changed(i)}%,d |\n"
            )
          }
        }
    }
    val dir = root.resolve("cdp-graph-bench")
    Files.createDirectories(dir)
    val file = dir.resolve(
      s"report-${LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}.md"
    )
    Files.writeString(file, sb.toString)
    log(s"Report: ${file}\n${sb}")

  end writeReport

end CdpGraphBench

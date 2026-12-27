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

import wvlet.lang.compiler.Context
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.plan.*

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.collection.mutable

/**
  * A way to run a query that must not change its rows. `disabled` optimizations are turned off,
  * `properties` are set while the query runs, and it spills past `spillThreshold` bytes
  */
case class VerificationMode(
    name: String,
    disabled: Set[Optimization] = Set.empty,
    properties: Map[String, String] = Map.empty,
    spillThreshold: Option[Long] = None
):
  /** Run `body` with `target` in this mode */
  def run[A](target: WvletEngine)(body: WvletEngine => A): A =
    val tuned  = target.withOptimizer(target.optimizer.withDisabled(disabled.toSeq*))
    val engine = spillThreshold.map(tuned.withSpillThreshold).getOrElse(tuned)
    val saved  = properties.keys.map(k => k -> sys.props.get(k)).toMap
    properties.foreach((k, v) => sys.props(k) = v)
    try
      if properties.nonEmpty then
        VerificationMode.requireRead(properties)
      body(engine)
    finally
      saved.foreach {
        case (k, Some(v)) =>
          sys.props(k) = v
        case (k, None) =>
          sys.props.remove(k)
      }

  /** The settings to replay the mode by hand */
  def describe: String =
    val off = disabled.toSeq.map(_.name).sorted.mkString(",")
    s"${name} [disabled=${off} spillThreshold=${spillThreshold.getOrElse("default")} ${properties
        .map((k, v) => s"${k}=${v}")
        .mkString(" ")}]"

end VerificationMode

object VerificationMode:
  import Optimization.*

  /**
    * Set to run every mode (also over TPC-DS), and to rerun each query the conformance classes
    * compare in every mode: `WVLET_ENGINE_VERIFY=all`. Not for PR runs
    */
  def runAll: Boolean = sys.env.get("WVLET_ENGINE_VERIFY").contains("all")

  /** Partitions aggregations, joins, sorts, and windows at any size */
  val anySize: Map[String, String] =
    Seq(
      "partitionedAggMinRows",
      "partitionedJoinMinRows",
      "parallelSortMinRows",
      "parallelWindowMinRows"
    ).map(k => s"wvlet.engine.${k}" -> "1").toMap

  // Read by the operators, so that a renamed property fails instead of running the default mode
  private def minRows: Seq[Int] = Seq(
    exec.PartitionedAggOp.MinParallelRows,
    exec.JoinBuild.MinParallelRows,
    exec.SortOp.MinParallelRows,
    exec.WindowOp.MinParallelRows
  )

  private def requireRead(properties: Map[String, String]): Unit =
    require(minRows.forall(_ == 1), s"The operators don't run in parallel at any size: ${minRows}")
    require(
      exec.JoinSteps.pairs == properties.get(joinStepPairs).map(_.toInt).getOrElse(0),
      s"Joins take steps of ${exec.JoinSteps.pairs} pairs"
    )

  private val joinStepPairs = "wvlet.engine.joinStepPairs"

  /** Fails when a property is set already: the default mode's results would be another mode's */
  def requireNoneSet(): Unit = (anySize.keys ++ Seq(joinStepPairs)).foreach(k =>
    require(!sys.props.contains(k), s"${k} is set outside of a mode")
  )

  /** The same run again: what differs here is nondeterministic, not a mode's fault */
  val again: VerificationMode = VerificationMode("again")

  val parallelAnySize: VerificationMode = VerificationMode(
    "parallel at any size",
    Set.empty,
    anySize
  )

  /** A hash join stops after every 2 pairs and continues within its probe batch */
  val smallJoinSteps: VerificationMode = VerificationMode(
    "joins in steps of 2 pairs",
    Set.empty,
    anySize + (joinStepPairs -> "2")
  )

  val sequential: VerificationMode = VerificationMode("sequential", Set(Parallelize))

  /** Every spillable operator spills from its first batch */
  val spillFirstBatch: VerificationMode = VerificationMode(
    "spill from the first batch",
    Set.empty,
    anySize,
    Some(1L)
  )

  /** The larger holders spill part of their rows */
  val spill: VerificationMode = VerificationMode("spill", Set.empty, anySize, Some(256L << 10))

  /** No scan filter, row filter, runtime join filter, or column pruning */
  val noPruning: VerificationMode = VerificationMode(
    "no pruning",
    Set(
      PushScanFilters,
      ScanRowFilters,
      SelectiveScanRowFilters,
      KeySetRowGroups,
      PartitionRowFilters,
      DecimalFloatScanFilters,
      ColumnImpliedRowFilters,
      RuntimeJoinFilters,
      RowJoinFilters,
      BuildSideJoinFilters,
      ScanJoinRowFilters,
      PushDownCTEFilters,
      PruneColumns
    )
  )

  /**
    * Optimizations no mode turns off: without OR factoring, TPC-H q19's join has no equality key
    * and becomes a cross join of lineitem and part, so a run takes minutes.
    * EngineOptimizerToggleTest turns it off for the other queries. Without RangeJoinIndex, a join
    * on inequalities tests every pair of its rows, which takes minutes too. The others change
    * scheduling or accounting only, and without them an aggressive mode could exhaust the heap, or
    * hang (SpillTailLocalBuilds: tasks that hold every worker wait for builds queued behind them)
    */
  private val keptOn = Set(
    FactorOr,
    MemoryAccounting,
    FairTaskScheduling,
    FairCoordinators,
    LendRemoteWaits,
    BoundScanDecode,
    BoundNestedLoops,
    BoundHashJoins,
    RangeJoinIndex,
    SpillPartOutput,
    SpillTailLocalBuilds
  )

  private val toggles = Optimization.values.toSeq.filterNot(keptOn.contains)

  val unoptimized: VerificationMode = VerificationMode("unoptimized", toggles.toSet)

  /** About half of the optimizations off, chosen by `seed` */
  def randomToggles(seed: Int): VerificationMode =
    val r = scala.util.Random(seed)
    VerificationMode(s"random toggles ${seed}", toggles.filter(_ => r.nextBoolean()).toSet, anySize)

  def all: Seq[VerificationMode] =
    Seq(
      again,
      parallelAnySize,
      smallJoinSteps,
      sequential,
      spill,
      spillFirstBatch,
      noPruning,
      unoptimized
    ) ++ (
      1 to (
        if runAll then
          20
        else
          3
      )
    ).map(randomToggles)

  /** A table in batches of at most `rows` rows, without statistics, splits, or pruning */
  class SmallBatches(source: TableSource, rows: Int) extends TableSource:
    def name: String                          = source.name
    def schema: Schema                        = source.schema
    def scan(spec: ScanSpec): Iterator[Batch] = source
      .scan(spec.copy(filter = None, rowFilter = None))
      .flatMap(b => Iterator.range(0, b.size, rows).map(i => b.slice(i, i + rows)))

    override def uniqueKeys: Seq[Seq[String]] = source.uniqueKeys
    override def noNulls(c: String): Boolean  = source.noNulls(c)

  /** Write the TPC-H sample tables to `dir` in row groups of 2048 rows */
  def writeSmallRowGroups(dir: String): Unit =
    Files.createDirectories(Paths.get(dir))
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try EngineTPCHBench
        .tables
        .foreach { t =>
          EngineTPCHBench.execute(
            conn,
            s"copy (select * from 'spec/tpch/data/${t}.parquet') to '${dir}/${t}.parquet' (format parquet, row_group_size 2048)"
          )
        }
    finally conn.close()

  /** The TPC-H sample tables stored in other ways, as catalogs */
  def tpchLayouts(): Seq[(String, EngineCatalog)] =
    val tables = EngineTPCHBench.tables
    val dir    = Paths.get("target/engine-test/verification-layouts").toAbsolutePath
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    def write(path: String, sql: String, opts: String): Unit =
      Files.createDirectories(Paths.get(path).getParent)
      EngineTPCHBench.execute(conn, s"copy (${sql}) to '${path}' (format parquet${opts})")
    try tables.foreach { t =>
        val src = s"select * from 'spec/tpch/data/${t}.parquet'"
        write(s"${dir}/plain/${t}.parquet", src, ", dictionary_size_limit 1, compression zstd")
        (0 until 3).foreach { i =>
          write(
            s"${dir}/files/${t}/part-${i}.parquet",
            s"select * exclude (rn) from (select *, row_number() over () as rn from 'spec/tpch/data/${t}.parquet') where rn % 3 = ${i}",
            ""
          )
        }
      }
    finally conn.close()
    writeSmallRowGroups(s"${dir}/rowgroups")
    def catalog(path: String => String): EngineCatalog =
      val c = EngineCatalog()
      tables.foreach(t => c.registerParquet(t, path(t), BenchmarkKeys.tpch(t)))
      c
    val small = EngineCatalog()
    tables.foreach { t =>
      small.register(SmallBatches(catalog(x => s"spec/tpch/data/${x}.parquet").get(t), rows = 61))
    }
    Seq(
      "small row groups"   -> catalog(t => s"${dir}/rowgroups/${t}.parquet"),
      "plain strings"      -> catalog(t => s"${dir}/plain/${t}.parquet"),
      "folder of files"    -> catalog(t => s"${dir}/files/${t}"),
      "batches of 61 rows" -> small
    )

  end tpchLayouts

end VerificationMode

/** What happened to one query in one mode */
enum VerificationOutcome:
  /** Same rows as the default mode, and as DuckDB when it runs the query */
  case Compared,
    ComparedToDefaultOnly

  /** Equal, but to no rows: no evidence about values */
  case Empty
  case Skipped(reason: String)
  case Failed(message: String)

/** Counts of the outcomes per mode, with the reason of every skip */
class VerificationReport(title: String):
  import VerificationOutcome.*
  private val outcomes = mutable
    .LinkedHashMap
    .empty[String, mutable.Buffer[(String, VerificationOutcome)]]

  def add(mode: String, query: String, o: VerificationOutcome): Unit =
    outcomes.getOrElseUpdate(mode, mutable.Buffer.empty) += query -> o

  def failures(mode: String): Seq[String] =
    outcomes
      .getOrElse(mode, Nil)
      .collect { case (q, Failed(m)) =>
        s"${q} [${mode}]: ${m}"
      }
      .toSeq

  /**
    * The queries of the mode compared with the default mode and DuckDB, with some rows. Queries
    * compared with the default mode only don't count: if DuckDB rejected every query, a wrong
    * result of every mode would pass
    */
  def compared(mode: String): Int = outcomes.getOrElse(mode, Nil).count((_, o) => o == Compared)

  def summary: String = outcomes
    .map { (mode, os) =>
      def n(o: VerificationOutcome) = os.count(_._2 == o)
      val skips                     = os
        .collect { case (_, Skipped(r)) =>
          r
        }
        .groupBy(identity)
        .map((r, qs) => s"${qs.size} ${r}")
      s"${title}, ${mode}: ${n(Compared)} compared, ${n(
          ComparedToDefaultOnly
        )} to the default mode only, ${n(Empty)} empty, ${skips.mkString(
          "skipped (",
          "; ",
          ")"
        )}, ${failures(mode).size} failed"
    }
    .mkString("\n")

  /** Write the summary and each query's outcome to target/verification-modes */
  def write(): Unit =
    val dir = Paths.get("target/verification-modes")
    Files.createDirectories(dir)
    val details = outcomes.flatMap((m, os) => os.map((q, o) => s"${m}\t${q}\t${o}"))
    Files.writeString(
      dir.resolve(s"${title.replaceAll("[^A-Za-z0-9]+", "-")}.txt"),
      (summary +: details.toSeq).mkString("\n") + "\n"
    )

end VerificationReport

/**
  * Runs a conformance's queries in other modes, comparing each result with the default mode's raw
  * values and with DuckDB's rows
  */
class ModeVerifier(conformance: EngineConformance):
  import VerificationOutcome.*

  /** The default mode's result of a query */
  def default(q: Relation, target: WvletEngine = conformance.engine)(using
      Context
  ): Either[Throwable, EngineResult] =
    try
      Right(target.execute(q))
    catch
      case e: Exception =>
        Left(e)

  /**
    * The outcome of a query the default mode fails on: skipped only when DuckDB rejects it too
    * (e.g. it reads a table that another statement of the file creates)
    */
  def failedByDefault(q: Relation, e: Throwable)(using Context): VerificationOutcome =
    val duck = conformance.compareResult("", q)(throw e)
    if duck.message.startsWith("skipped") then
      Skipped("DuckDB and the default mode reject it")
    else
      Failed(s"the default mode fails: ${e}")

  /** How the rows differ, also in the order of the keys of an ORDER BY at the end of the query */
  private def diff(q: Relation, base: EngineResult, res: EngineResult): Option[String] = RawRows
    .diff(base, res)
    .orElse(RawRows.orderDiff(base, res, sortColumns(q, base)))

  /** The output columns that are the leading sort keys of the query's last operators */
  private def sortColumns(q: Relation, r: EngineResult): Seq[Int] =
    q match
      case s: Sort =>
        s.orderBy
          .map(_.sortKey)
          .map {
            case n: NameExpr =>
              r.schema.names.indexWhere(_.equalsIgnoreCase(n.leafName))
            case _ =>
              -1
          }
          .takeWhile(_ >= 0)
      case l: Limit =>
        sortColumns(l.child, r)
      case b: Query =>
        sortColumns(b.child, r)
      case t: TestRelation =>
        sortColumns(t.child, r)
      case _ =>
        Nil

  def check(
      name: String,
      q: Relation,
      default: Either[Throwable, EngineResult],
      run: () => EngineResult
  )(using Context): VerificationOutcome =
    lazy val determinism = conformance.determinism(q)
    default match
      case Left(e) =>
        failedByDefault(q, e)
      case Right(_) if determinism != conformance.Determinism.Full =>
        Skipped("nondeterministic (samples, or a native function)")
      case Right(base) =>
        try
          val res = run()
          diff(q, base, res) match
            case Some(d) =>
              Failed(s"differs from the default mode: ${d}")
            case None =>
              val duck = conformance.compareResult(name, q)(res)
              if duck.message.startsWith("skipped") then
                if res.numRows == 0 then
                  Empty
                else
                  ComparedToDefaultOnly
              else if !duck.matched then
                Failed(s"differs from DuckDB: ${duck.message}")
              else if res.numRows == 0 then
                Empty
              else
                Compared
        catch
          case e: Exception =>
            Failed(s"engine error: ${e}")

  end check

  /**
    * The modes in which the query's rows differ from the default mode's, which the caller compared
    * with DuckDB's
    */
  def failures(q: Relation, target: WvletEngine, ordered: Boolean)(using Context): Seq[String] =
    val base = default(q, target)
    VerificationMode
      .all
      .flatMap { m =>
        base
          .toOption
          .filter(_ => conformance.determinism(q) == conformance.Determinism.Full)
          .flatMap { b =>
            try
              val res = m.run(target)(_.execute(q))
              diff(q, b, res).orElse(
                Option.when(ordered)(b.schema.fields.indices).flatMap(RawRows.orderDiff(b, res, _))
              )
            catch
              case e: Exception =>
                Some(s"engine error: ${e}")
          }
          .map(d => s"${m.describe}: ${d}")
      }

end ModeVerifier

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
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ListBuffer

/**
  * One epoch of the clock: arrivals in (prevCutoff, cutoff] are sealed as epoch `epoch`. Times are
  * UTC epoch seconds
  */
case class CdpEpoch(epoch: Int, prevCutoff: Long, cutoff: Long)

/**
  * What a cdp-bench run reads and how it runs: a dataset folder (`customers.csv`,
  * `snapshot_events.csv`, `stream_events.csv`) named by `fixtureId`, a clock of `epochs` batches of
  * `intervalSec` from `origin`, and the policy parameters of the workload. Every value is recorded
  * with the run's metrics.
  */
case class CdpRun(
    fixtureId: String,
    dataDir: String,
    origin: LocalDateTime,
    intervalSec: Long,
    epochs: Int,
    windowSec: Long,
    waitSec: Long
):
  /** The clock: epoch `b` seals the arrivals in (origin + (b-1) interval, origin + b interval] */
  def clock: Seq[CdpEpoch] =
    val start = origin.toEpochSecond(ZoneOffset.UTC)
    (1 to epochs).map(b => CdpEpoch(b, start + (b - 1) * intervalSec, start + b * intervalSec))

  def withFixtureId(id: String): CdpRun       = copy(fixtureId = id)
  def withDataDir(dir: String): CdpRun        = copy(dataDir = dir)
  def withOrigin(time: LocalDateTime): CdpRun = copy(origin = time)
  def withIntervalSec(sec: Long): CdpRun      = copy(intervalSec = sec)
  def withEpochs(n: Int): CdpRun              = copy(epochs = n)
  def withWindowSec(sec: Long): CdpRun        = copy(windowSec = sec)
  def withWaitSec(sec: Long): CdpRun          = copy(waitSec = sec)

/**
  * One measured step of a cdp-bench run. `status` is `executed`, `failed`, or `rejected` (a
  * transaction that published nothing); `dbVersion` is the database's head version after the step
  * on branch `main`
  */
case class CdpStepMetric(
    arm: String,
    epoch: Int,
    step: String,
    status: String,
    compileMs: Double,
    executeMs: Double,
    dbPath: String,
    dbVersion: Long
)

/**
  * Drives the cdp-bench Flows of `spec/cdp-bench/flows` over one L-Store database for one arm
  * (`incremental` or `full`). It only offers batches, runs each epoch's flows in transaction
  * blocks, and records versions and timings; the workload itself is the Flows.
  */
class CdpBenchArm(val arm: String, val dbPath: String, val run: CdpRun) extends AutoCloseable:
  import CdpBenchArm.*

  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile = Profile(
    name = s"cdp-bench-${arm}",
    connectors = Seq(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        properties = Map("warehouse" -> s"${dbPath}-warehouse")
      )
    )
  )

  private val engine   = profile.defaultEngine
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler =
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

  /** Metrics of the steps run so far, in order */
  val metrics: ListBuffer[CdpStepMetric] = ListBuffer.empty

  private val prepFlow =
    arm match
      case "incremental" =>
        "cdp_prep_incremental"
      case "full" =>
        "cdp_prep_full"
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown cdp-bench arm: ${other}")

  /** The latest version of the database on branch main */
  def head: Long = LogWarehouse.open(dbPath).head

  /**
    * Compile and run statements after the flow definitions. Returns the flattened results and the
    * compile and execute times in milliseconds; throws the first error
    */
  def execute(statements: String): (Seq[QueryResult], Double, Double) =
    val unit = CompilationUnit.fromWvletString(s"${flowsText}\n${statements}")
    val t0   = System.nanoTime()
    val res  = compiler.compileSingleUnit(unit)
    if res.hasFailures then
      throw res.failureException
    val t1     = System.nanoTime()
    val result = executor.executeSingle(unit, res.context.withDebugRun(true))
    val t2     = System.nanoTime()
    val flat   = flatten(result)
    flat.flatMap(_.getError).headOption.foreach(throw _)
    (flat, (t1 - t0) / 1e6, (t2 - t1) / 1e6)

  /** Rows of the last query of `statements`, as sequences of values in column order */
  def rows(statements: String): Seq[Seq[Any]] =
    val (results, _, _) = execute(statements)
    results
      .collect { case t: TableRows =>
        t
      }
      .lastOption
      .map(_.rows.map(_.values.toSeq))
      .getOrElse(Seq.empty)

  private def step(epoch: Int, name: String)(statements: String): Unit =
    try
      val (_, c, e) = execute(statements)
      metrics += CdpStepMetric(arm, epoch, name, "executed", c, e, dbPath, head)
    catch
      case e: WvletLangException =>
        metrics += CdpStepMetric(arm, epoch, name, "rejected", 0, 0, dbPath, head)
        throw e

  /**
    * Create the database, bind the dataset's files and the clock to the raw tables, and normalize
    * them with `cdp_init`, at one version
    */
  def init(): Unit =
    checkFixture(run)
    val clockFile = Paths.get(s"${dbPath}-clock.csv")
    Files.writeString(
      clockFile,
      run
        .clock
        .map(e => s"${e.epoch},${e.prevCutoff},${e.cutoff}")
        .mkString("epoch,prev_cutoff_sec,cutoff_sec\n", "\n", "\n")
    )
    def load(name: String, table: String): String =
      s"from '${dataFile(run.dataDir, name)}' save to cdp.main.${table}"
    execute(s"create database '${dbPath}' as cdp")
    step(0, "init")(s"""transaction {
        |  ${load("customers", "raw_customers")}
        |  ${load("snapshot_events", "raw_snapshot_events")}
        |  ${load("stream_events", "raw_stream_events")}
        |  from '${clockFile}' save to cdp.main.clock
        |  ${flowSucceeds("cdp_init")}
        |}""".stripMargin)

  /** The source simulator lands the epoch's arrivals; not part of the measured workload */
  def offer(e: CdpEpoch): Unit =
    step(e.epoch, "offer")(
      flowSucceeds(s"cdp_offer(prev_cutoff = ${e.prevCutoff}, cutoff = ${e.cutoff})")
    )

  /**
    * Seal and prepare one epoch in one transaction. A replayed epoch is refused by the
    * batch-progress check, so its writes are discarded
    */
  def prep(e: CdpEpoch, extraAudit: String = ""): Long =
    step(e.epoch, "prep")(
      s"""transaction {
        |  from cdp.main.batch_progress
        |  where epoch = ${e.epoch} and phase = 'prepared'
        |  test _.size should be 0
        |
        |  ${flowSucceeds(
          s"${prepFlow}(epoch = ${e.epoch}, prev_cutoff = ${e.prevCutoff}, cutoff = ${e
              .cutoff}, window_sec = ${run.windowSec})"
        )}
        |
        |  from cdp.main.events
        |  group by event_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |  ${extraAudit}
        |}""".stripMargin
    )
    head

  /**
    * Run the journey and statistics of one prepared epoch in one transaction. The block reads the
    * database at the version it starts on, which the caller checks is the epoch's prep version
    */
  def journey(e: CdpEpoch, extraAudit: String = ""): Long =
    step(e.epoch, "journey")(
      s"""transaction {
        |  from cdp.main.batch_progress
        |  where epoch = ${e.epoch} and phase = 'journey'
        |  test _.size should be 0
        |
        |  from cdp.main.batch_progress
        |  where epoch = ${e.epoch} and phase = 'prepared'
        |  test _.size should be 1
        |
        |  ${flowSucceeds(
          s"cdp_journey(epoch = ${e.epoch}, cutoff = ${e.cutoff}, wait_sec = ${run.waitSec})"
        )}
        |
        |  from cdp.main.intents
        |  group by customer_id, action
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp.main.journey_state
        |  group by customer_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |  ${extraAudit}
        |}""".stripMargin
    )
    head

  end journey

  override def close(): Unit =
    executor.close()
    provider.close()

end CdpBenchArm

object CdpBenchArm:
  /** The folder of the cdp-bench sources, relative to the repository root */
  val specDir: String = "spec/cdp-bench"

  /**
    * The file of a dataset table: `<name>.csv`, `<name>.parquet`, or a `<name>` folder of Parquet
    * files, in that order. CSV and Parquet bind to the same raw tables
    */
  def dataFile(dataDir: String, name: String): Path = Seq(s"${name}.csv", s"${name}.parquet", name)
    .map(Paths.get(dataDir, _))
    .find(Files.exists(_))
    .getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"cdp-bench dataset ${dataDir} has no ${name} table")
    )

  /**
    * Refuse a dataset folder that isn't the run's fixture: its manifest must name the run's fixture
    * ID, and a folder of Parquet files must have a manifest. A CSV fixture without one is named by
    * its folder
    */
  def checkFixture(run: CdpRun): Unit =
    val dir = Paths.get(run.dataDir)
    CdpDataset.readManifest(dir).flatMap(CdpDataset.field(_, "fixture_id")) match
      case Some(id) if id == run.fixtureId =>
      case Some(id)                        =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"cdp-bench dataset ${dir} is fixture ${id}, not the requested ${run.fixtureId}"
          )
      case None if Files.exists(dir.resolve("customers.csv")) =>
      case None                                               =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"cdp-bench dataset ${dir} has no ${CdpDataset.manifestFile} naming ${run.fixtureId}"
          )

  lazy val flowsText: String = Files.readString(Paths.get(specDir, "flows", "cdp_bench.wv"))

  // `run flow` returns one row per stage; the step fails unless every stage succeeded
  private def flowSucceeds(call: String): String =
    s"""run flow ${call}
       |  | where state != 'success'
       |  test _.size should be 0""".stripMargin

  private def flatten(r: QueryResult): Seq[QueryResult] =
    r match
      case l: QueryResultList =>
        l.list.flatMap(flatten)
      case p: PlanResult =>
        flatten(p.result)
      case other =>
        Seq(other)

  /** Read a fixture CSV of `spec/cdp-bench` as rows of strings, without the header */
  def readCsv(relativePath: String): (Seq[String], Seq[Seq[String]]) =
    val lines  = Files.readAllLines(Paths.get(specDir, relativePath)).toArray.toSeq.map(_.toString)
    val header = lines.head.split(",", -1).toSeq
    (header, lines.tail.filter(_.nonEmpty).map(_.split(",", -1).toSeq))

  /** UTC epoch seconds of a `yyyy-MM-dd HH:mm:ss` time of a fixture file */
  def epochSec(time: String): Long = LocalDateTime
    .parse(time.replace(' ', 'T'))
    .toEpochSecond(ZoneOffset.UTC)

  /**
    * The tiny fixture with the parameters its expected files are derived for: six epochs of 30
    * minutes from 09:00, a 60-minute cohort window, and a 60-minute journey wait
    */
  val tinyRun: CdpRun = CdpRun(
    fixtureId = "cdp-bench-tiny-v2",
    dataDir = s"${specDir}/tiny-v2",
    origin = LocalDateTime.parse("2026-03-02T09:00:00"),
    intervalSec = 30 * 60,
    epochs = 6,
    windowSec = 60 * 60,
    waitSec = 60 * 60
  )

  /**
    * A run over a generated dataset: its manifest gives the fixture ID and the origin, and the
    * clock covers the horizon with epochs of `intervalSec`
    */
  def generatedRun(dataDir: Path, intervalSec: Long, windowSec: Long, waitSec: Long): CdpRun =
    val m = CdpDataset
      .readManifest(dataDir)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"cdp-bench dataset ${dataDir} has no ${CdpDataset.manifestFile}")
      )
    def f(name: String): String = CdpDataset
      .field(m, name)
      .getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException(s"manifest of ${dataDir} has no ${name}")
      )
    val horizonSec = f("horizon_days").toLong * 86400L
    CdpRun(
      fixtureId = f("fixture_id"),
      dataDir = dataDir.toString,
      origin = LocalDateTime.parse(f("origin").replace(' ', 'T')),
      intervalSec = intervalSec,
      epochs = (horizonSec / intervalSec).toInt,
      windowSec = windowSec,
      waitSec = waitSec
    )

  end generatedRun

  /** A fresh database folder under target/ for one arm of one run */
  def newDbPath(runId: String, arm: String): String =
    val p: Path = Paths.get("target", "cdp-bench", runId, arm)
    Files.createDirectories(p.getParent)
    p.toString

  /**
    * Write the step metrics of a run as TSV next to its databases, and the run's dataset and
    * parameters in `run.tsv`
    */
  def writeMetrics(runId: String, run: CdpRun, rows: Seq[CdpStepMetric]): Path =
    val p = Paths.get("target", "cdp-bench", runId, "metrics.tsv")
    Files.createDirectories(p.getParent)
    Files.writeString(
      p.resolveSibling("run.tsv"),
      Seq(
        "fixture_id"   -> run.fixtureId,
        "data_dir"     -> run.dataDir,
        "origin"       -> run.origin.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
        "interval_sec" -> run.intervalSec,
        "epochs"       -> run.epochs,
        "window_sec"   -> run.windowSec,
        "wait_sec"     -> run.waitSec
      ).map((k, v) => s"${k}\t${v}").mkString("", "\n", "\n")
    )
    val header = "arm\tepoch\tstep\tstatus\tcompile_ms\texecute_ms\tdb_path\tbranch\tdb_version"
    val body   = rows.map(m =>
      f"${m.arm}\t${m.epoch}\t${m.step}\t${m.status}\t${m.compileMs}%.1f\t${m.executeMs}%.1f\t${m
          .dbPath}\tmain\t${m.dbVersion}"
    )
    Files.writeString(p, (header +: body).mkString("", "\n", "\n"))
    p

end CdpBenchArm

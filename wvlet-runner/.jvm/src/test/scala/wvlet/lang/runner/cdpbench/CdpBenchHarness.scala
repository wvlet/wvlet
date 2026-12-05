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
import scala.collection.mutable.ListBuffer

/** One epoch of the clock: arrivals in (prevCutoff, cutoff] are sealed as epoch `epoch` */
case class CdpEpoch(epoch: Int, prevCutoff: Int, cutoff: Int)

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
class CdpBenchArm(val arm: String, val dbPath: String) extends AutoCloseable:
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
  def run(statements: String): (Seq[QueryResult], Double, Double) =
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
    val (results, _, _) = run(statements)
    results
      .collect { case t: TableRows =>
        t
      }
      .lastOption
      .map(_.rows.map(_.values.toSeq))
      .getOrElse(Seq.empty)

  private def step(epoch: Int, name: String)(statements: String): Unit =
    try
      val (_, c, e) = run(statements)
      metrics += CdpStepMetric(arm, epoch, name, "executed", c, e, dbPath, head)
    catch
      case e: WvletLangException =>
        metrics += CdpStepMetric(arm, epoch, name, "rejected", 0, 0, dbPath, head)
        throw e

  /** Create the database and load the initial snapshot at one version */
  def init(): Unit =
    run(s"create database '${dbPath}' as cdp")
    step(0, "init")(s"""transaction {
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
          s"${prepFlow}(epoch = ${e.epoch}, prev_cutoff = ${e.prevCutoff}, cutoff = ${e.cutoff})"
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
    step(e.epoch, "journey")(s"""transaction {
        |  from cdp.main.batch_progress
        |  where epoch = ${e.epoch} and phase = 'journey'
        |  test _.size should be 0
        |
        |  from cdp.main.batch_progress
        |  where epoch = ${e.epoch} and phase = 'prepared'
        |  test _.size should be 1
        |
        |  ${flowSucceeds(s"cdp_journey(epoch = ${e.epoch}, cutoff = ${e.cutoff})")}
        |
        |  from cdp.main.intents
        |  group by profile_id, action
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp.main.journey_state
        |  group by profile_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |  ${extraAudit}
        |}""".stripMargin)
    head

  override def close(): Unit =
    executor.close()
    provider.close()

end CdpBenchArm

object CdpBenchArm:
  /** The folder of the cdp-bench sources, relative to the repository root */
  val specDir: String = "spec/cdp-bench"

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

  /** The clock of the tiny fixture */
  def tinyClock: Seq[CdpEpoch] = readCsv("tiny-v1/clock.csv")
    ._2
    .map(r => CdpEpoch(r(0).toInt, r(1).toInt, r(2).toInt))

  /** A fresh database folder under target/ for one arm of one run */
  def newDbPath(runId: String, arm: String): String =
    val p: Path = Paths.get("target", "cdp-bench", runId, arm)
    Files.createDirectories(p.getParent)
    p.toString

  /** Write the step metrics of a run as TSV next to its databases */
  def writeMetrics(runId: String, rows: Seq[CdpStepMetric]): Path =
    val p = Paths.get("target", "cdp-bench", runId, "metrics.tsv")
    Files.createDirectories(p.getParent)
    val header = "arm\tepoch\tstep\tstatus\tcompile_ms\texecute_ms\tdb_path\tbranch\tdb_version"
    val body   = rows.map(m =>
      f"${m.arm}\t${m.epoch}\t${m.step}\t${m.status}\t${m.compileMs}%.1f\t${m.executeMs}%.1f\t${m
          .dbPath}\tmain\t${m.dbVersion}"
    )
    Files.writeString(p, (header +: body).mkString("", "\n", "\n"))
    p

end CdpBenchArm

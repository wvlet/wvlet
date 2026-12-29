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
package wvlet.lang.engine.distributed

import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryHistory
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.engine.dispatch.DispatchOptions
import wvlet.lang.engine.dispatch.DispatchPolicy
import wvlet.lang.engine.dispatch.DispatchRequest
import wvlet.lang.engine.dispatch.EngineCandidate
import wvlet.lang.engine.dispatch.PredictionBasis
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.DeletedLogTable
import wvlet.lang.engine.catalog.lstore.LogTable
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.runtime.SharedCTE
import wvlet.uni.cloud.parquet.ParquetFilter

/** Where a query runs: on the local engine, or on a cluster */
enum ExecutionMode:
  case Local
  case Distributed

  /** Run both at once and keep the first to finish */
  case Race

/**
  * How [[ModeSelector]] chooses a query's engine and exchange durability (`design/distributed.md`,
  * Mode selection).
  *
  * A query runs on the cluster only when its pruned input is at least `distributeBytes` and the
  * cluster is expected to finish it sooner. The local engine is expected to take the input bytes
  * over `scanBytesPerMilli` per thread on `localThreads` threads (by default the engine's); the
  * cluster `clusterStartMillis` plus `clusterCost` times that work over the cluster's threads
  * (`clusterThreads`, by default what the cluster reports). A distributed query runs `durable` when
  * it is expected to take at least `durableMillis` and the cluster has an exchange store, `none`
  * otherwise. The defaults are fitted to TPC-H and TPC-DS runs (`design/distributed.md`, Mode
  * selection). With racing allowed (`distributed_race_local`), a query whose two estimates are
  * within `raceBand` of each other runs on both at once, past `distributeBytes`. `mode` and
  * `durability` override the choice
  */
final case class ModeOptions(
    mode: Option[ExecutionMode] = None,
    durability: Option[ExchangeDurability] = None,
    distributeBytes: Long = 32L << 30,
    scanBytesPerMilli: Double = 2_200_000,
    clusterCost: Double = 3.2,
    clusterStartMillis: Double = 750,
    durableMillis: Double = 3_600_000,
    raceBand: Double = 1.5,
    localThreads: Option[Int] = None,
    clusterThreads: Option[Int] = None,
    learning: ModeLearning = ModeLearning.On
):
  require(scanBytesPerMilli > 0, s"A scan rate must be positive: ${scanBytesPerMilli}")
  require(clusterCost > 0, s"A cluster cost must be positive: ${clusterCost}")

  def withMode(m: ExecutionMode): ModeOptions       = copy(mode = Some(m))
  def noMode(): ModeOptions                         = copy(mode = None)
  def withPlacement(p: QueryPlacement): ModeOptions =
    p match
      case QueryPlacement.Auto =>
        noMode()
      case QueryPlacement.Local =>
        withMode(ExecutionMode.Local)
      case QueryPlacement.Cluster =>
        withMode(ExecutionMode.Distributed)

  def withDurability(d: ExchangeDurability): ModeOptions = copy(durability = Some(d))
  def noDurability(): ModeOptions                        = copy(durability = None)
  def withDistributeBytes(n: Long): ModeOptions          = copy(distributeBytes = n)
  def withScanBytesPerMilli(rate: Double): ModeOptions   = copy(scanBytesPerMilli = rate)
  def withClusterCost(cost: Double): ModeOptions         = copy(clusterCost = cost)
  def withClusterStartMillis(ms: Double): ModeOptions    = copy(clusterStartMillis = ms)
  def withRaceBand(band: Double): ModeOptions            = copy(raceBand = band)
  def withDurableMillis(ms: Double): ModeOptions         = copy(durableMillis = ms)
  def withLocalThreads(n: Int): ModeOptions              = copy(localThreads = Some(n))
  def noLocalThreads(): ModeOptions                      = copy(localThreads = None)
  def withClusterThreads(n: Int): ModeOptions            = copy(clusterThreads = Some(n))
  def noClusterThreads(): ModeOptions                    = copy(clusterThreads = None)
  def withLearning(l: ModeLearning): ModeOptions         = copy(learning = l)

end ModeOptions

/** Whether the past runs of a query change where it runs, if nothing forces its mode */
enum ModeLearning:
  case Off
  case On

  /** Also run a repeated query where it hasn't run yet, to learn how long it takes there */
  case Trials

object ModeOptions:
  /** Every query on the cluster, at the cluster's durability: how a cluster ran before D8 */
  val distributed: ModeOptions = ModeOptions().withMode(ExecutionMode.Distributed)

/**
  * The bytes a plan reads after partition and row-group pruning: the sum of its scans' split bytes
  * ([[wvlet.lang.engine.catalog.ScanSplits.bytes]], a Parquet row group's decode estimate), or the
  * estimated rows times the read columns' widths for a source that doesn't split. `unknown` counts
  * scans with neither. A shared CTE's body counts once
  */
final case class InputSize(bytes: Long, scans: Int, unknown: Int):
  def +(o: InputSize): InputSize = InputSize(bytes + o.bytes, scans + o.scans, unknown + o.unknown)

object InputSize:
  val empty: InputSize = InputSize(0, 0, 0)

  def of(plan: RuntimePlan, footerCache: Boolean = true): InputSize =
    scansOf(plan).map(s => scan(s.source, s.read, s.filter, footerCache)).foldLeft(empty)(_ + _)

  /** The scans of `plan`, with those of a shared CTE's body once */
  private[engine] def scansOf(plan: RuntimePlan): Seq[RuntimePlan.Scan] =
    val seen = java.util.IdentityHashMap[SharedCTE, java.lang.Boolean]()
    def loop(p: RuntimePlan): Seq[RuntimePlan.Scan] =
      p match
        case s: RuntimePlan.Scan =>
          Seq(s)
        case RuntimePlan.CTERef(cte, _) =>
          if seen.put(cte, java.lang.Boolean.TRUE) == null then
            loop(cte.body)
          else
            Nil
        case _ =>
          p.children.flatMap(loop)
    loop(plan)

  private def scan(
      source: TableSource,
      read: Option[IndexedSeq[Int]],
      filter: Option[ParquetFilter],
      footerCache: Boolean
  ): InputSize =
    val names = read.map(_.map(source.schema(_).name))
    val split =
      if catalogSized(source) then
        None
      // Only sources another process can re-open: splitting a shared result would compute it
      else if source.canSplit && source.descriptor.isDefined then
        source
          .scanSplits(ScanSpec(names, filter, footerCache = footerCache))
          .flatMap { s =>
            try Option.when(s.bytes.nonEmpty)(s.bytes.sum)
            finally s.close()
          }
      else
        None
    split.orElse(estimated(source, read)) match
      case Some(b) =>
        InputSize(b, 1, 0)
      case None =>
        InputSize(0, 1, 1)

  // A table whose catalog knows its files' rows is sized without opening their footers
  private def catalogSized(source: TableSource): Boolean =
    source match
      case l: LogTable =>
        l.catalogStats
      case d: DeletedLogTable =>
        d.catalogStats
      case _ =>
        false

  private def estimated(source: TableSource, read: Option[IndexedSeq[Int]]): Option[Long] =
    val fields = read.getOrElse(source.schema.fields.indices)
    source
      .estimatedRows
      .map(rows => rows * fields.map(i => MemoryContext.valueBytes(source.schema(i).ptype)).sum)

end InputSize

/**
  * A query's engine and exchange durability, with the estimates they came from, for EXPLAIN and
  * logs. `durability` is None when the query keeps the cluster's (a forced mode without a forced
  * durability). `forced` says the options chose the mode, and `noWorkers` that the cluster had
  * none. `learned` is what the past runs of the query say, if it has any
  */
final case class ModeDecision(
    mode: ExecutionMode,
    durability: Option[ExchangeDurability],
    input: InputSize,
    localMillis: Double,
    clusterMillis: Double,
    forced: Boolean,
    noWorkers: Boolean = false,
    learned: Option[String] = None
):
  def explain: String =
    val how     = f"local ${localMillis}%.0f ms, cluster ${clusterMillis}%.0f ms"
    val unknown =
      if input.unknown > 0 then
        s", ${input.unknown} of ${input.scans} scans unsized"
      else
        ""
    val workers =
      if noWorkers then
        "; no live worker"
      else
        ""
    val d = durability.fold("the cluster's")(_.toString.toLowerCase)
    if forced && durability.isDefined && input.scans > 0 then
      f"${mode.toString.toLowerCase}, durability ${d} (forced; input ${input
          .bytes} bytes${unknown}, cluster ${clusterMillis}%.0f ms)"
    else if forced then
      s"${mode.toString.toLowerCase}, durability ${d} (forced)"
    else
      s"${mode.toString.toLowerCase}, durability ${d} (input ${input
          .bytes} bytes${unknown}; ${how}${workers})${learned.fold("")(l => s"; learned: ${l}")}"

end ModeDecision

/**
  * Chooses where a query runs and at which durability (`design/distributed.md`, Mode selection):
  * from its pruned input ([[InputSize]]), the local engine's `localThreads` and the cluster's
  * `clusterThreads` (0: no live worker, so every query not forced runs locally), and whether the
  * cluster has an exchange store for `durable`. With `races`, queries near the threshold race the
  * local engine against the cluster. With `sizesForced`, a query forced to the cluster without a
  * durability gets it by its expected time too, instead of the cluster's. `waitMillis` is how long
  * a query waits for the first worker to start
  */
class ModeSelector(
    options: ModeOptions,
    localThreads: Int,
    clusterThreads: Int,
    hasExchangeStore: Boolean,
    footerCache: Boolean = true,
    races: Boolean = false,
    sizesForced: Boolean = false,
    waitMillis: Double = 0
):
  // Whether the expected time also gives the durability of a query forced to the cluster
  private val sizedDurability =
    options.mode.isEmpty ||
      sizesForced &&
      hasExchangeStore && options.durability.isEmpty && !options.mode.contains(ExecutionMode.Local)

  private val local   = options.localThreads.getOrElse(localThreads).max(1)
  private val cluster = options.clusterThreads.getOrElse(clusterThreads).max(1)

  private val noWorkers = options.clusterThreads.getOrElse(clusterThreads) <= 0

  /** The expected milliseconds of reading `bytes` on the local engine */
  def localMillis(bytes: Long): Double = bytes / (options.scanBytesPerMilli * local)

  /** The expected milliseconds of reading `bytes` on the cluster, with the wait for a worker */
  def clusterMillis(bytes: Long): Double = waitMillis + runMillis(bytes)

  private def runMillis(bytes: Long): Double =
    options.clusterStartMillis + bytes * options.clusterCost / (options.scanBytesPerMilli * cluster)

  /**
    * The decision for `plan`. Its input (which reads its scans' footers) is sized only when the
    * mode or the durability depends on it
    */
  def decide(plan: RuntimePlan): ModeDecision = decide(
    if sizedDurability then
      InputSize.of(plan, footerCache)
    else
      InputSize.empty
  )

  def decide(input: InputSize): ModeDecision =
    val l      = localMillis(input.bytes)
    val c      = clusterMillis(input.bytes)
    val chosen = options
      .mode
      .getOrElse(
        if noWorkers || input.bytes < options.distributeBytes then
          ExecutionMode.Local
        else if races && math.max(l, c) <= options.raceBand * math.min(l, c) then
          ExecutionMode.Race
        else if c < l then
          ExecutionMode.Distributed
        else
          ExecutionMode.Local
      )
    // Only a forced race is chosen without racing: it runs on the cluster
    val mode =
      if chosen == ExecutionMode.Race && !races then
        ExecutionMode.Distributed
      else
        chosen
    val durability = options.durability.orElse(Option.when(sizedDurability)(durabilityOf(mode, c)))
    ModeDecision(mode, durability, input, l, c, forced = options.mode.isDefined, noWorkers)

  end decide

  private def durabilityOf(mode: ExecutionMode, clusterMillis: Double): ExchangeDurability =
    if mode != ExecutionMode.Local && hasExchangeStore && clusterMillis >= options.durableMillis
    then
      ExchangeDurability.Durable
    else
      ExchangeDurability.None

  /**
    * `d`, changed by what the past runs of the query say: never a forced mode, and nothing without
    * a worker to compare with. `read` is what the whole query reads, with the subqueries that the
    * plan of `d` no longer has, as they were computed while planning
    */
  def learn(
      d: ModeDecision,
      history: QueryHistory,
      now: Long,
      read: Option[InputSize] = None
  ): ModeDecision =
    if d.forced || noWorkers || options.learning == ModeLearning.Off || history.runs.isEmpty then
      d
    else
      val input   = read.getOrElse(d.input)
      val isSized = input.unknown == 0
      val policy = DispatchPolicy(DispatchOptions(trials = options.learning == ModeLearning.Trials))
      val default =
        if d.mode == ExecutionMode.Distributed then
          QueryEngine.Cluster
        else
          QueryEngine.Local
      val choice = policy.choose(
        DispatchRequest(
          default,
          Seq(
            EngineCandidate(QueryEngine.Local, Option.when(isSized)(localMillis(input.bytes))),
            EngineCandidate(
              QueryEngine.Cluster,
              Option.when(isSized)(runMillis(input.bytes)),
              startMillis = options.clusterStartMillis,
              waitMillis = waitMillis
            )
          ),
          history.features.copy(inputBytes = Option.when(isSized)(input.bytes)),
          history.runs,
          Nil,
          now,
          history.tried
        )
      )
      val mode =
        if choice.engine == QueryEngine.Cluster then
          ExecutionMode.Distributed
        // The past runs don't tell which is faster, and the cluster didn't fail
        else if d.mode == ExecutionMode.Race && choice.engine == default &&
          choice
            .predictions
            .find(_.engine == QueryEngine.Cluster)
            .exists(_.basis != PredictionBasis.OwnRuns)
        then
          ExecutionMode.Race
        else
          ExecutionMode.Local
      val millis =
        choice.predictions.find(_.engine == QueryEngine.Cluster).fold(d.clusterMillis)(_.millis)
      d.copy(
        mode = mode,
        durability = options.durability.orElse(Some(durabilityOf(mode, millis))),
        learned = Some(choice.explain)
      )

  end learn

  /**
    * The decision for a query before its plan is known, for the subqueries computed while planning:
    * by its past runs, on the input of the latest one. None without past runs
    */
  def learnAhead(history: QueryHistory, now: Long): Option[ModeDecision] = history
    .runs
    .maxByOption(_.number)
    .map { last =>
      val input = last.features.inputBytes.fold(InputSize(0, 1, 1))(InputSize(_, 1, 0))
      val d     = decide(input)
      // The size rule decides for each part, so a large query may have run on the local engine
      val mode =
        if history.runs.forall(_.engine == QueryEngine.Cluster) then
          d.mode
        else
          ExecutionMode.Local
      learn(d.copy(mode = mode), history, now)
    }
    .filter(_.learned.isDefined)

end ModeSelector

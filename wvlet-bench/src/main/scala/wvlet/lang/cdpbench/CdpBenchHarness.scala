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
package wvlet.lang.cdpbench

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.FlowExecutor
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryExecutorConfig
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter
import scala.collection.mutable.ListBuffer
import scala.jdk.CollectionConverters.*
import scala.util.hashing.MurmurHash3

/**
  * One epoch of the clock: arrivals in (prevCutoff, cutoff] are sealed as epoch `epoch`. Times are
  * UTC epoch seconds
  */
case class CdpEpoch(epoch: Int, prevCutoff: Long, cutoff: Long)

/**
  * What a cdp-bench run reads and how it runs: a dataset folder (`customers.csv`,
  * `snapshot_events.csv`, `stream_events.csv`) named by `fixtureId`, a clock of `epochs` batches of
  * `intervalSec` from `origin`, and the policy parameters of the workload: the cart window, the
  * journeys' wait, and the frequency cap (at most `capCount` intents per customer in `capSec`).
  * `attributeDefs` gives the computed attributes (default: the base ones over the cart window).
  * `targetLagSec` bounds how stale a stage's output may get on the replay clock; the run reports
  * how often each strategy meets it. `audiences` is the number of audiences: the base ones plus
  * audiences curated from the dataset's statistics, unless `audienceRules` gives the rules.
  * `mergePolicy` picks an attribute's value across sources and merged customers: `event_time`
  * (latest by event time), `arrival` (latest by arrival), or `source_priority` (attribute updates
  * over the CRM, then by event time). `retentionVersions` sets the database's retention to that
  * many versions and no days, so automatic expiry deletes retired files during the run (default:
  * the database's 7 days). `journeyDefs` gives the journeys strategy `B`'s tick evaluates (default:
  * the reminder and recovery journeys as definitions). `simCadences` are the tick cadences, in
  * epochs, at which the journey simulation runs `B`'s definitions on branches of its database.
  * `activityCap` is the number of ranks the activities table keeps per profile. `segmentWindow` is
  * the time-window semantics of `B`'s segment queries (see [[CdpSegmentQueries]]).
  * `segmentComplexity` bounds the groups and conditions of curated audiences (see
  * [[CdpSegmentComplexity]]). `segmentProbe` runs each of `B`'s segment count queries alone after
  * every epoch, outside the measured steps. `ruleChurn` adds, edits, and retires audiences during
  * the run ([[CdpRuleStream]]), unless `ruleStream` gives the changes to replay. `probes` runs the
  * exploratory queries of agents defining those audiences after each epoch on `probeTarget`, `main`
  * or a `branch` per session ([[CdpProbeStream]]): before each add, a size probe per condition,
  * overlaps with up to `probeOverlaps` live audiences, and a what-if count, a what-if diff before
  * each edit, and `probeBackgroundPerDay` distribution probes. Every value is recorded with the
  * run's metrics.
  */
case class CdpRun(
    fixtureId: String,
    dataDir: String,
    origin: LocalDateTime,
    intervalSec: Long,
    epochs: Int,
    windowSec: Long,
    waitSec: Long,
    capSec: Long,
    capCount: Int,
    targetLagSec: Long,
    audiences: Int = CdpAudienceRules.baseCount,
    audienceRules: Option[Seq[CdpAudienceRule]] = None,
    attributeDefs: Option[Seq[CdpAttributeDef]] = None,
    mergePolicy: String = CdpRun.defaultMergePolicy,
    retentionVersions: Option[Int] = None,
    journeyDefs: Option[Seq[CdpJourneyDef]] = None,
    simCadences: Seq[Int] = Seq(2),
    activityCap: Int = CdpRun.defaultActivityCap,
    keyPriority: Seq[String] = CdpRun.defaultKeyPriority,
    mergeIterations: Int = CdpRun.defaultMergeIterations,
    mergeIterationsIncremental: Int = CdpRun.defaultMergeIterationsIncremental,
    fixpointPasses: Int = CdpRun.defaultFixpointPasses,
    segmentWindow: String = "cutoff",
    segmentComplexity: CdpSegmentComplexity = CdpSegmentComplexity.simple,
    segmentProbe: Boolean = false,
    ruleChurn: CdpRuleChurn = CdpRuleChurn.none,
    ruleStream: Option[Seq[CdpRuleChange]] = None,
    probes: Boolean = false,
    probeTarget: String = "main",
    probeOverlaps: Int = 3,
    probeBackgroundPerDay: Double = 4
):
  /** The clock: epoch `b` seals the arrivals in (origin + (b-1) interval, origin + b interval] */
  def clock: Seq[CdpEpoch] =
    val start = origin.toEpochSecond(ZoneOffset.UTC)
    (1 to epochs).map(b => CdpEpoch(b, start + (b - 1) * intervalSec, start + b * intervalSec))

  def withFixtureId(id: String): CdpRun                      = copy(fixtureId = id)
  def withDataDir(dir: String): CdpRun                       = copy(dataDir = dir)
  def withOrigin(time: LocalDateTime): CdpRun                = copy(origin = time)
  def withIntervalSec(sec: Long): CdpRun                     = copy(intervalSec = sec)
  def withEpochs(n: Int): CdpRun                             = copy(epochs = n)
  def withWindowSec(sec: Long): CdpRun                       = copy(windowSec = sec)
  def withWaitSec(sec: Long): CdpRun                         = copy(waitSec = sec)
  def withCapSec(sec: Long): CdpRun                          = copy(capSec = sec)
  def withCapCount(n: Int): CdpRun                           = copy(capCount = n)
  def withTargetLagSec(sec: Long): CdpRun                    = copy(targetLagSec = sec)
  def withAudiences(n: Int): CdpRun                          = copy(audiences = n)
  def withMergePolicy(p: String): CdpRun                     = copy(mergePolicy = p)
  def withActivityCap(n: Int): CdpRun                        = copy(activityCap = n)
  def withSegmentWindow(m: String): CdpRun                   = copy(segmentWindow = m)
  def withSegmentComplexity(c: CdpSegmentComplexity): CdpRun = copy(segmentComplexity = c)
  def withSegmentProbe(probe: Boolean): CdpRun               = copy(segmentProbe = probe)
  def withRuleChurn(c: CdpRuleChurn): CdpRun                 = copy(ruleChurn = c)
  def withRuleStream(changes: Seq[CdpRuleChange]): CdpRun    = copy(ruleStream = Some(changes))
  def noRuleStream(): CdpRun                                 = copy(ruleStream = None)
  def withProbes(on: Boolean): CdpRun                        = copy(probes = on)
  def withProbeTarget(t: String): CdpRun                     = copy(probeTarget = t)
  def withProbeOverlaps(n: Int): CdpRun                      = copy(probeOverlaps = n)
  def withProbeBackgroundPerDay(n: Double): CdpRun           = copy(probeBackgroundPerDay = n)
  def withKeyPriority(keys: Seq[String]): CdpRun             =
    // Extraction joins every identifier to its key's priority, so a missing key type would drop
    // its identifiers from the graph
    require(
      keys.sorted == CdpRun.defaultKeyPriority.sorted,
      s"key priority must order exactly ${CdpRun.defaultKeyPriority.mkString(", ")}"
    )
    copy(keyPriority = keys)

  def withMergeIterations(n: Int): CdpRun            = copy(mergeIterations = n)
  def withMergeIterationsIncremental(n: Int): CdpRun = copy(mergeIterationsIncremental = n)
  def withFixpointPasses(n: Int): CdpRun             = copy(fixpointPasses = n)

  /** A Wvlet statement that saves the key priority to `cdp.main.unify_keys` (1 leads first) */
  def keyPriorityStatement: String =
    val rows = keyPriority.zipWithIndex.map((k, i) => s"['${k}', ${i + 1}]").mkString(", ")
    s"from [${rows}] as t(key_type, priority)\nsave to cdp.main.unify_keys"

  /** A statement that saves the run values the models of [[CdpAutoModels]] read, one row */
  def modelParamsStatement: String =
    s"""from [['${mergePolicy}', ${activityCap}, ${windowSec}]]
       |  as t(merge_policy, activity_cap, window_sec)
       |save to cdp.main.auto_params""".stripMargin

  def withRetentionVersions(n: Int): CdpRun = copy(retentionVersions = Some(n))
  def noRetentionVersions(): CdpRun         = copy(retentionVersions = None)

  def withJourneyDefs(defs: Seq[CdpJourneyDef]): CdpRun = copy(journeyDefs = Some(defs))
  def noJourneyDefs(): CdpRun                           = copy(journeyDefs = None)

  def withSimCadences(cadences: Seq[Int]): CdpRun = copy(simCadences = cadences)

  /** The journeys strategy `B`'s tick evaluates (default: the reminder and recovery journeys) */
  def journeys: Seq[CdpJourneyDef] = journeyDefs.getOrElse(CdpJourneyDefs.base(waitSec))

  def withAudienceRules(rules: Seq[CdpAudienceRule]): CdpRun = copy(audienceRules = Some(rules))
  def noAudienceRules(): CdpRun                              = copy(audienceRules = None)

  def withAttributeDefs(defs: Seq[CdpAttributeDef]): CdpRun = copy(attributeDefs = Some(defs))
  def noAttributeDefs(): CdpRun                             = copy(attributeDefs = None)

  /** The computed attributes of the run */
  def computedAttributes: Seq[CdpAttributeDef] = attributeDefs.getOrElse(
    CdpComputedAttributes.base(windowSec)
  )

  /**
    * The values a strategy's flows take by parameter name in epoch `e`: the epoch and its cutoffs,
    * and the policy parameters. Init runs with epoch 0, whose cutoffs are the origin
    */
  def values(e: CdpEpoch): Map[String, Any] = Map(
    "epoch"                        -> e.epoch,
    "prev_cutoff"                  -> e.prevCutoff,
    "cutoff"                       -> e.cutoff,
    "window_sec"                   -> windowSec,
    "wait_sec"                     -> waitSec,
    "cap_sec"                      -> capSec,
    "cap_count"                    -> capCount,
    "merge_policy"                 -> s"'${mergePolicy}'",
    "activity_cap"                 -> activityCap,
    "merge_iterations"             -> mergeIterations,
    "merge_iterations_incremental" -> mergeIterationsIncremental,
    "fixpoint_passes"              -> fixpointPasses,
    "segment_ref_depth"            -> segmentComplexity.refDepth
  )

end CdpRun

object CdpRun:
  /** Attribute merge policies the profile flows implement */
  val mergePolicies: Seq[String] = Seq("event_time", "arrival", "source_priority")
  val defaultMergePolicy: String = "event_time"

  /**
    * Ranks the activities table keeps per profile by default, as a production audience build does
    */
  val defaultActivityCap: Int = 1000

  /** Identifier types in the order a source row picks its leader */
  val defaultKeyPriority: Seq[String] = Seq("customer_id", "email", "phone", "anonymous_id")

  /** The baseline's unification pass cap */
  val defaultMergeIterations: Int = 3

  /** Unification passes of `B`'s incremental runs, as production caps them */
  val defaultMergeIterationsIncremental: Int = 2

  /** The reference's bound on unification passes; reaching it fails the convergence audit */
  val defaultFixpointPasses: Int = 64

/**
  * One flow a strategy runs, and the run values it takes as arguments, by parameter name: `epoch`,
  * `prev_cutoff`, `cutoff`, and the policy parameters of [[CdpRun.values]]. A flow with `repeat`
  * runs in a loop up to the run value it names, binding the loop's count to `loopParam`. By default
  * it is a unification pass (passes `1, 2, …`), stopped after a pass that added no edge, or, with
  * `incrementalRepeat`, after as many passes as that run value names when the epoch's extraction
  * was incremental (`unify_marks`). `until` replaces that stop condition with a query over the
  * loop's count `p`, `start` is the first count, and `audit` is a statement after the loop
  */
case class CdpFlowCall(
    name: String,
    params: Seq[String] = Nil,
    repeat: Option[String] = None,
    args: Map[String, Any] = Map.empty,
    incrementalRepeat: Option[String] = None,
    loopParam: String = "pass",
    until: Option[String] = None,
    start: Int = 1,
    audit: Option[String] = None
):
  /** The call with its arguments bound from `args`, then `values` */
  def bind(values: Map[String, Any]): String =
    if params.isEmpty then
      name
    else
      params
        .map { p =>
          val v = args.getOrElse(
            p,
            values.getOrElse(
              p,
              throw StatusCode.INVALID_ARGUMENT.newException(s"${name} takes unknown value ${p}")
            )
          )
          s"${p} = ${v}"
        }
        .mkString(s"${name}(", ", ", ")")

  override def toString: String = repeat.fold(name)(cap => s"${name}*${cap}")

end CdpFlowCall

/**
  * A named way to compute the cdp-bench applications: the Flows that fill each step, in order.
  * Every strategy computes the same tables and is checked against the reference
  * ([[CdpStrategy.L0]]) after every epoch.
  *
  * @param initFlows
  *   flows run once after `cdp_init`, to build the strategy's maintained state
  * @param events
  *   the flows that accept an epoch's arrivals into the shared event table
  * @param identity
  *   the flows that maintain the identity map
  * @param profiles
  *   the flows that maintain the unified profiles and profile events
  * @param attributes
  *   the flows that maintain each profile's computed attributes
  * @param window
  *   the flows that maintain the cart window
  * @param audiences
  *   the flows that evaluate the audience rules and update the cart customers, audience members,
  *   and membership changes
  * @param lazyStats
  *   statistics are computed when read instead of appended in every journey step
  * @param journeyTick
  *   the journey step runs the definition-driven tick (`cdp_journey_tick`) in place of the
  *   hand-written journeys
  * @param journeyScoped
  *   the tick evaluates only the customers `cdp_journey_tick_scope` names (the incremental tick)
  * @param converges
  *   unification runs to its fixpoint, so prep audits that no identity edge's ends disagree; the
  *   baseline caps its passes and reports its unconverged edges instead
  * @param statsLoop
  *   insert statistics count each segment's query in turn with the same-period dedupe
  *   ([[CdpInsertStatistics]]) in place of one pass over the members (`cdp_insert_statistics`)
  * @param backfill
  *   the flows that evaluate the audiences a rule change rebuilds over every profile, run in an
  *   epoch that rebuilds any; strategies that evaluate every profile need none
  * @param models
  *   the engine maintains the applications as incremental models ([[CdpAutoModels]]): prep builds
  *   them between the erasure and the other flows
  */
case class CdpStrategy(
    name: String,
    level: String,
    description: String,
    initFlows: Seq[CdpFlowCall],
    events: Seq[CdpFlowCall],
    identity: Seq[CdpFlowCall],
    profiles: Seq[CdpFlowCall],
    attributes: Seq[CdpFlowCall],
    window: Seq[CdpFlowCall],
    audiences: Seq[CdpFlowCall],
    lazyStats: Boolean,
    journeyTick: Boolean = false,
    journeyScoped: Boolean = false,
    converges: Boolean = true,
    statsLoop: Boolean = false,
    backfill: Seq[CdpFlowCall] = Nil,
    models: Boolean = false
):
  /**
    * The flows of every epoch's prep, in order: the shared erasure, then the applications. With
    * `rebuild`, the [[backfill]] flows run before the last audiences flow
    */
  def prepFlows(rebuild: Boolean = false): Seq[CdpFlowCall] =
    val audienceFlows =
      if rebuild && backfill.nonEmpty then
        audiences.init ++ backfill :+ audiences.last
      else
        audiences
    CdpStrategy.erasure +: (events ++ identity ++ profiles ++ attributes ++ window ++ audienceFlows)

end CdpStrategy

object CdpStrategy:
  private def call(name: String, params: String*): CdpFlowCall = CdpFlowCall(name, params)

  private val eventParams = Seq("epoch", "prev_cutoff", "cutoff")
  private val assemble    = call("cdp_profiles_assemble", "merge_policy")

  /**
    * Not a flow: one generated query per audience ([[CdpSegmentQueries]]) saves the members to
    * `audience_evaluated`, as a production segmentation job runs each segment's query
    */
  val segments: CdpFlowCall = CdpFlowCall("segment_queries")

  /** Records the epoch's erasures; every strategy runs it first */
  val erasure: CdpFlowCall = call("cdp_erasure", "prev_cutoff", "cutoff")
  private val evaluate     = CdpFlowCall(
    "cdp_audiences_evaluate",
    Seq("cutoff", "backfill"),
    args = Map("backfill" -> false)
  )

  /**
    * Audience levels 0 to `segment_ref_depth`, each evaluating the audiences whose references the
    * levels before it evaluated, until a level leaves none pending or adds none; the audit fails
    * the step when the last level left audiences pending
    */
  private val levels = CdpFlowCall(
    "cdp_audiences_level",
    Seq("level"),
    Some("segment_ref_depth"),
    loopParam = "level",
    until = Some(
      "from cdp.main.audience_levels as u\n    where u.level = p and (u.pending = 0 or u.added = 0)"
    ),
    start = 0,
    audit = Some(
      "from cdp.main.audience_levels\n  order by level desc\n  limit 1\n  where pending > 0\n  test _.size should be 0"
    )
  )

  /**
    * `L1`'s backfill of the audiences a rule change rebuilds: keep the scoped evaluation aside,
    * evaluate the rebuilt audiences over every profile level by level, from the members of this
    * epoch of the audiences they reference, then merge both for `cdp_audiences_incremental`
    */
  private val backfill = Seq(
    call("cdp_audiences_backfill_stash"),
    evaluate.copy(args = Map("backfill" -> true)),
    call("cdp_audiences_backfill_seed", "epoch"),
    levels,
    call("cdp_audiences_backfill_finish", "epoch")
  )

  /**
    * Unification passes up to the run value `cap`, or `incrementalCap` after an incremental
    * extraction
    */
  private def passes(cap: String, incrementalCap: Option[String] = None): CdpFlowCall = CdpFlowCall(
    "cdp_unify_pass",
    Seq("epoch", "pass"),
    Some(cap),
    incrementalRepeat = incrementalCap
  )

  /**
    * The unification job's outputs after the identity map, the same full Flows in every strategy:
    * the lookup, first sightings, persistent ids, enriched events, and the master table
    */
  private val unifyOutputs = Seq(
    call("cdp_unify_id_lookup"),
    call("cdp_unify_first_seen"),
    call("cdp_unify_persistent_ids"),
    call("cdp_unify_enrich_events"),
    call("cdp_unify_master")
  )

  /**
    * Extraction of the unification graph from every source row, or, when `incremental`, of the
    * events after the last run's high-water mark into the previous graph
    */
  private def extract(incremental: Boolean): CdpFlowCall = CdpFlowCall(
    "cdp_unify_extract",
    Seq("epoch", "incremental"),
    args = Map("incremental" -> incremental)
  )

  /**
    * Unification of the whole graph: extract, passes up to `cap`, and the identity map. With
    * `incrementalCap`, the extraction is incremental and its passes stop at that run value
    */
  private def unify(cap: String, incrementalCap: Option[String] = None): Seq[CdpFlowCall] =
    Seq(extract(incrementalCap.isDefined), passes(cap, incrementalCap), call("cdp_unify_lookup")) ++
      unifyOutputs

  /**
    * Unification of the whole graph with the connected-components operator: extract, one
    * `connected_components` step, the identity map, and the job's other outputs
    */
  private val unifyComponents: Seq[CdpFlowCall] =
    Seq(extract(false), call("cdp_unify_components", "epoch"), call("cdp_unify_lookup")) ++
      unifyOutputs

  /**
    * Profiles and every behavior table rebuilt for every component, then every profile's activities
    */
  private val profilesFull = Seq(
    call("cdp_profile_scope_full"),
    assemble,
    call("cdp_profiles_full"),
    call("cdp_activities_full", "activity_cap")
  )

  private val finalize = call("cdp_attributes_finalize")

  /**
    * The reference data recomputed from all sealed rows: the product catalog's and campaigns'
    * current versions and every order line's status
    */
  private val referenceFull = Seq(
    call("cdp_product_catalog_full"),
    call("cdp_campaign_catalog_full"),
    call("cdp_order_lines_full")
  )

  /** Computed attributes recomputed for every profile */
  private val attributesFull = Seq(
    call("cdp_attribute_partials_full", "cutoff"),
    finalize,
    call("cdp_attributes_full")
  )

  /** Full recompute of every stateless application from all inputs at the cutoff: the reference */
  val L0: CdpStrategy = CdpStrategy(
    name = "L0",
    level = "L0",
    description = "full recompute",
    initFlows = Nil,
    events = Seq(call("cdp_events_full", eventParams*)),
    identity = unify("fixpoint_passes"),
    profiles = profilesFull,
    attributes = attributesFull,
    window = Seq(call("cdp_window_scan", "cutoff", "window_sec")),
    audiences =
      referenceFull ++
        Seq(call("cdp_audience_scope_full"), evaluate, levels, call("cdp_audiences_full", "epoch")),
    lazyStats = false
  )

  /**
    * Hand-written incremental Flows: deduplicate by key lookup, relabel only the identity
    * components an epoch touches, recompute only the profiles it touches, maintain all-time
    * computed attributes from partials and recompute windowed ones for the affected profiles, and
    * scan the shared events of the window
    */
  val L1: CdpStrategy = CdpStrategy(
    name = "L1",
    level = "L1",
    description = "incremental events, identity, profiles, and attributes, window by scan",
    initFlows =
      unify("fixpoint_passes") ++ profilesFull ++ attributesFull ++
        (call("cdp_attribute_state_init") +: referenceFull),
    events = Seq(call("cdp_events_incremental", eventParams*)),
    identity =
      Seq(
        call("cdp_identity_incremental_seed"),
        passes("fixpoint_passes"),
        call("cdp_identity_incremental_finish")
      ) ++ unifyOutputs,
    profiles = Seq(
      call("cdp_profile_scope_incremental", "prev_cutoff", "cutoff"),
      assemble,
      call("cdp_profiles_incremental"),
      call("cdp_activities_incremental", "activity_cap")
    ),
    attributes = Seq(
      call("cdp_attribute_partials_incremental", "prev_cutoff", "cutoff"),
      finalize,
      call("cdp_attributes_incremental")
    ),
    window = Seq(call("cdp_window_scan", "cutoff", "window_sec")),
    audiences = Seq(
      call("cdp_product_catalog_incremental", eventParams*),
      call("cdp_campaign_catalog_incremental", eventParams*),
      call("cdp_order_lines_incremental", eventParams*),
      call("cdp_audience_scope_incremental", eventParams*),
      evaluate,
      levels,
      call("cdp_audiences_incremental", "epoch")
    ),
    lazyStats = false,
    backfill = backfill
  )

  /** L1 with a maintained cart window: carts upsert, expired keys are retracted */
  val L1Retract: CdpStrategy = L1.copy(
    name = "L1-retract",
    description = "L1 with the cart window maintained by retraction",
    initFlows = L1.initFlows :+ call("cdp_window_init"),
    window = Seq(call("cdp_window_retract", "cutoff", "window_sec"))
  )

  /** L1 with statistics computed on read instead of in every epoch */
  val L1Lazy: CdpStrategy = L1.copy(
    name = "L1-lazy",
    description = "L1 with statistics computed on read",
    lazyStats = true
  )

  /**
    * The baseline: each job in the production shape, limits included, that the `L*` candidates are
    * costed against. Unification runs in full at the first epoch, and afterwards extracts only the
    * events after its high-water mark into the previous graph, re-deriving an erased customer's
    * previous component; it stops after `merge_iterations` passes (`merge_iterations_incremental`
    * after an incremental extraction) even when the graph hasn't converged. The audience build
    * rebuilds the profiles, every behavior table, and the activities in every run, and the journey
    * step is the tick over journey definitions; the other jobs run `L0`'s flows until their tracks
    * give them a production shape. Segmentation runs one generated query per audience
    * ([[segments]]). Compared with `L0` after every epoch, its differences are reported findings,
    * not failures
    */
  val B: CdpStrategy = L0.copy(
    name = "B",
    level = "B",
    description =
      "production shape: high-water-mark unification capped at merge_iterations passes, " +
        "full audience build, a query per segment, and journey tick over definitions",
    identity = unify("merge_iterations", Some("merge_iterations_incremental")),
    converges = false,
    audiences = referenceFull ++ Seq(segments, call("cdp_audiences_full", "epoch")),
    journeyTick = true,
    statsLoop = true
  )

  /**
    * `L1` with the incremental journey tick: `B`'s tick over journey definitions, evaluated only
    * for the customers whose profiles changed, that the previous tick moved, or whose waits come
    * due. Its journey tables must equal `B`'s after every epoch; it is costed against `B`
    */
  val L1Tick: CdpStrategy = L1.copy(
    name = "L1-tick",
    description = "L1 with the journey tick evaluated for changed customers only",
    journeyTick = true,
    journeyScoped = true
  )

  val baseline: CdpStrategy = B

  /**
    * `L0` with unification in one step: the engine's `connected_components` operator (union-find
    * with `union_find_components` on) over the extracted graph, in place of passes to the fixpoint.
    * Its outputs must equal `L0`'s after every epoch
    */
  val L2UF: CdpStrategy = L0.copy(
    name = "L2-uf",
    level = "L2",
    description = "full recompute with unification by the connected-components operator",
    identity = unifyComponents
  )

  /**
    * The engine's incremental refresh of `L0`'s queries written as models ([[CdpAutoModels]]), with
    * no hand-written delta. `L0`'s flows keep what isn't a query over the current sources: the
    * erasure ledger, the audience levels, and the membership changes. Its outputs must equal `L0`'s
    * after every epoch
    */
  val L2Auto: CdpStrategy = L0.copy(
    name = "L2-auto",
    level = "L2",
    description = "L0's queries as incremental models the engine maintains",
    events = Seq(call("cdp_auto_publish", eventParams*)),
    identity = Nil,
    profiles = Nil,
    attributes = Nil,
    window = Nil,
    audiences = Seq(levels, call("cdp_audiences_full", "epoch")),
    models = true
  )

  val reference: CdpStrategy = L0
  val all: Seq[CdpStrategy]  = Seq(L0, L1, L1Retract, L1Lazy, L2UF)

  /** The strategies a run can name: [[all]] and those that run only when named */
  val selectable: Seq[CdpStrategy] = all ++ Seq(L2Auto, baseline)

end CdpStrategy

/**
  * The cost of one segment's queries in strategy `B` after one epoch: the segment query's text
  * length, plan nodes (subqueries included), and compile time, the same for its insert-statistics
  * count query, and with `--segment-probe`, the count query's execute time when run alone
  */
case class CdpSegmentCost(
    strategy: String,
    epoch: Int,
    segment: String,
    queryChars: Int,
    planNodes: Int,
    compileMs: Double,
    countChars: Int,
    countPlanNodes: Int,
    countCompileMs: Double,
    probeMs: Option[Double]
)

/**
  * One measured step of a cdp-bench run. `status` is `executed` or `rejected` (it published
  * nothing); `dbVersion` is the database's head version after the step on branch `main`; `cpuSec`
  * and `peakHeapBytes` are the process CPU and peak heap of the step. `afterRestart` marks the
  * steps of the epoch that a restarted process of a sweep began with: their times include JIT
  * compilation
  */
case class CdpStepMetric(
    strategy: String,
    epoch: Int,
    step: String,
    status: String,
    compileMs: Double,
    executeMs: Double,
    dbPath: String,
    dbVersion: Long,
    cpuSec: Double = 0,
    peakHeapBytes: Long = 0,
    afterRestart: Boolean = false
):
  /** Seconds the step took: compilation and execution */
  def durationSec: Double = (compileMs + executeMs) / 1000

/**
  * One flow run inside a measured step: the flow's wall time and each stage's state, time, and
  * output rows, as the flow-run record has them. A missing time or row count wasn't recorded
  */
case class CdpFlowMetric(
    strategy: String,
    epoch: Int,
    step: String,
    flow: String,
    runMs: Long,
    stages: Seq[CdpStageMetric]
)

/**
  * One model's refresh in an epoch's build ([[CdpAutoModels]]): the application it belongs to, the
  * table it is saved to, the action the engine took (`no data`, `incremental (n changes)`, or
  * `full (reason)`), and its time
  */
case class CdpModelMetric(
    strategy: String,
    epoch: Int,
    application: String,
    model: String,
    table: String,
    action: RefreshAction,
    ms: Double
)

case class CdpStageMetric(name: String, state: String, ms: Option[Long], rows: Option[Long])

/**
  * One epoch's rule changes in one strategy: the net adds, edits, and retires, the audiences added
  * and retired inside the epoch (never built), the live stream audiences after it, the audiences
  * rebuilt over every profile, the `rules` step's time, `L1`'s backfill flows' time (0 in other
  * strategies), and the epoch's prep and statistics times, in milliseconds
  */
case class CdpRuleChurnRow(
    strategy: String,
    epoch: Int,
    adds: Int,
    edits: Int,
    retires: Int,
    unbuilt: Int,
    live: Int,
    rebuilt: Int,
    rulesMs: Long,
    backfillMs: Long,
    prepMs: Long,
    statisticsMs: Long
)

/**
  * The size of an arm after an epoch: arrivals sealed in the epoch, events accepted (the delta),
  * events in state, bytes and files on disk of the database, bytes of the run-scoped warehouse, and
  * the head version
  */
case class CdpStateMetric(
    strategy: String,
    epoch: Int,
    arrivals: Long,
    accepted: Long,
    events: Long,
    dbBytes: Long,
    warehouseBytes: Long,
    dbVersion: Long,
    dbFiles: Long,
    unify: CdpUnifyEpoch = CdpUnifyEpoch(),
    reference: CdpReferenceEpoch = CdpReferenceEpoch()
)

/**
  * The reference changes of one epoch and the audience scope they caused: products, campaigns, and
  * orders with a catalog, metadata, order-line, or status row sealed in the epoch (the same in
  * every strategy); the profiles the audience step evaluated, those with an event accepted in the
  * epoch, and, for `L1`, the profiles a reference change put in scope and those only it did
  */
case class CdpReferenceEpoch(
    products: Long = 0,
    campaigns: Long = 0,
    orders: Long = 0,
    scopeProfiles: Long = 0,
    eventProfiles: Long = 0,
    referenceProfiles: Long = 0,
    referenceAdded: Long = 0
)

/**
  * The unification job of one prepared epoch: identifiers and identity edges (each once),
  * components with the largest and the 99th-percentile size, unification passes, whether the
  * extraction was incremental and the source rows it read (CRM records and event pairs), the
  * identifiers kept from the previous epoch whose canonical or persistent id changed, and the wall
  * time of the unification flows against the whole prep step
  */
case class CdpUnifyEpoch(
    vertices: Long = 0,
    edges: Long = 0,
    components: Long = 0,
    maxComponent: Long = 0,
    p99Component: Long = 0,
    passes: Long = 0,
    incremental: Boolean = false,
    sourceRows: Long = 0,
    canonicalChanged: Long = 0,
    persistentChanged: Long = 0,
    unifyMs: Long = 0,
    prepMs: Double = 0
)

/**
  * Identity scores of one epoch over the keys of the identity map that the truth knows: unordered
  * key pairs in one component and one person, in one component, and of one person; and the
  * predicted partition against the truth's: persons and components, persons split across
  * components, components merging persons, and persons whose keys are exactly one component
  */
case class CdpIdentityScore(
    strategy: String,
    epoch: Int,
    truePositivePairs: Long,
    predictedPairs: Long,
    truthPairs: Long,
    persons: Long = 0,
    components: Long = 0,
    splitPersons: Long = 0,
    mergingComponents: Long = 0,
    exactPersons: Long = 0
):
  /** The predicted partition equals the truth's over the mapped keys */
  def exactPartition: Boolean = splitPersons == 0 && mergingComponents == 0

  def precision: Double =
    if predictedPairs == 0 then
      1.0
    else
      truePositivePairs.toDouble / predictedPairs

  def recall: Double =
    if truthPairs == 0 then
      1.0
    else
      truePositivePairs.toDouble / truthPairs

  def f1: Double =
    if precision + recall == 0 then
      0.0
    else
      2 * precision * recall / (precision + recall)

end CdpIdentityScore

/**
  * Drives the cdp-bench Flows of the job folders of `spec/cdp-bench` over one L-Store database for
  * one strategy (an arm of the run). It only offers batches, runs each epoch's flows in transaction
  * blocks, and records versions and timings; the workload itself is the Flows.
  */
class CdpBenchArm(
    val strategy: CdpStrategy,
    val dbPath: String,
    val run: CdpRun,
    workName: String = "work"
) extends AutoCloseable:
  import CdpBenchArm.*

  /** The arm's name: its strategy's */
  def arm: String = strategy.name

  private val dbDir        = Paths.get(dbPath).toAbsolutePath
  private val warehouseDir = Paths.get(s"${dbPath}-warehouse").toAbsolutePath

  // A work folder of the arm's own, so its flow-run records stay out of ~/.cache/wvlet and can be
  // read back per step. WorkEnv puts its target folder next to a folder's .wv files
  private val workDir: Path =
    val d = Paths.get(s"${dbPath}-${workName}").toAbsolutePath
    Files.createDirectories(d)
    Files.writeString(d.resolve("arm.wv"), "-- cdp-bench arm work folder\n")
    d

  private val workEnv = WorkEnv(path = workDir.toString, logLevel = LogLevel.WARN)
  private val profile = Profile(
    name = s"cdp-bench-${arm}",
    connectors = Seq(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        properties = Map("warehouse" -> warehouseDir.toString)
      )
    )
  )

  // The store QueryExecutor writes flow runs to
  private val runStore = FlowRunStore.forWorkEnv(workEnv)

  private val engine   = profile.defaultEngine
  private val provider = ConnectorProvider(workEnv)
  // Readers compare whole tables, so the last query returns every row, not a preview
  private val executor = QueryExecutor(
    provider,
    profile,
    workEnv,
    QueryExecutorConfig().withFinalQueryAllRows(true)
  )

  private lazy val connector = executor.getConnector(engine)
  private lazy val catalog   = ConnectorCatalogs.catalogOf(
    connector,
    engine,
    WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
    "main"
  )

  // A compiler per statement: a compiler's global context keeps every unit it compiled, so one
  // compiler for a whole run grows until the heap runs out
  private def newCompiler: Compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(catalog)
    c

  /** The epoch this process began with, when it continues a sweep that another process stored */
  var restartEpoch: Option[Int] = None

  /** Metrics of the steps run so far, in order */
  val metrics: ListBuffer[CdpStepMetric] = ListBuffer.empty

  /** Flow runs of the steps run so far, in order */
  val flowMetrics: ListBuffer[CdpFlowMetric] = ListBuffer.empty

  /** The model refreshes of the prep steps run so far, in order */
  val modelMetrics: ListBuffer[CdpModelMetric] = ListBuffer.empty

  /** Sizes recorded by [[recordState]], in order */
  val stateMetrics: ListBuffer[CdpStateMetric] = ListBuffer.empty

  /** Freshness of each stage of each epoch run so far, in order */
  val freshness: ListBuffer[CdpFreshness] = ListBuffer.empty

  /** What each step did to each output table, in order */
  val maintenance: ListBuffer[CdpMaintenance] = ListBuffer.empty

  // The replay clock: when the last journey committed, and when the current epoch started and
  // its prep committed
  private var lastCommitSec: Double = Double.MinValue
  private var epochStartSec: Double = 0
  private var prepCommitSec: Double = 0
  // (arrival, event) times of the events the last prep accepted
  private var acceptedTimes: Seq[(Long, Long)] = Nil
  // Arrivals and attribute updates the last offer landed
  private var lastSealed: Long = 0
  // The data files of each output table after the last step, and the versions seen
  private val tableStates   = collection.mutable.Map.empty[String, CdpTableState]
  private val tableVersions = collection.mutable.Map.empty[String, Set[Long]]

  /** The latest version of the database on branch main */
  def head: Long = LogWarehouse.open(dbDir.toString).head

  /**
    * Compile and run statements with the Flows and models of the job folders in scope. Returns the
    * flattened results and the compile and execute times in milliseconds; throws the first error
    */
  def execute(statements: String): (Seq[QueryResult], Double, Double) =
    val unit  = CompilationUnit.fromWvletString(statements)
    val flows = CdpBenchArm.flowSources.map(CompilationUnit.fromWvletString).toList
    val t0    = System.nanoTime()
    val res   = newCompiler.compileMultipleUnits(flows, unit)
    if res.hasFailures then
      throw res.failureException
    val t1     = System.nanoTime()
    val result = executor.executeSingle(unit, res.context.withDebugRun(true))
    val t2     = System.nanoTime()
    val flat   = flatten(result)
    flat.flatMap(_.getError).headOption.foreach(throw _)
    (flat, (t1 - t0) / 1e6, (t2 - t1) / 1e6)

  /** Rows of the last query of `statements`, as sequences of values in column order */
  def rows(statements: String): Seq[Seq[Any]] = tableRows(execute(statements)._1)

  private def tableRows(results: Seq[QueryResult]): Seq[Seq[Any]] = results
    .collect { case t: TableRows =>
      t
    }
    .lastOption
    .map { t =>
      if t.isTruncated then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"query result truncated at ${t.totalRows} rows")
      t.rows.map(_.values.toSeq)
    }
    .getOrElse(Seq.empty)

  private[cdpbench] def step(epoch: Int, name: String)(statements: String): Seq[QueryResult] =
    measuredStep(epoch, name)(execute(statements))

  // Run `body`, which returns its results with its compile and execute times, as one measured step
  private def measuredStep(epoch: Int, name: String)(
      body: => (Seq[QueryResult], Double, Double)
  ): Seq[QueryResult] =
    try
      val ((results, c, e), cpu, heap) = CdpResources.measure(body)
      metrics +=
        CdpStepMetric(
          arm,
          epoch,
          name,
          "executed",
          c,
          e,
          dbPath,
          head,
          cpu,
          heap,
          restartEpoch.contains(epoch)
        )
      results
    catch
      case e: WvletLangException =>
        metrics += CdpStepMetric(arm, epoch, name, "rejected", 0, 0, dbPath, head)
        throw e
    finally
      collectFlowRuns(epoch, name)

  // Move the flow runs a step recorded into flowMetrics, and drop them and their run-scoped stage
  // tables as a scheduler's retention sweep would; kept tables slow every later run
  private def collectFlowRuns(epoch: Int, name: String): Unit =
    val runs = runStore.list().sortBy(_.startedAtMillis)
    // B's segment queries are plain statements between two flows, so the gap is their time
    if name == "prep" && strategy.audiences.contains(CdpStrategy.segments) then
      runs
        .zip(runs.drop(1))
        .find(_._2.flowName == "cdp_audiences_full")
        .foreach { (before, after) =>
          val ms = before.finishedAtMillis.fold(0L)(after.startedAtMillis - _)
          flowMetrics +=
            CdpFlowMetric(
              arm,
              epoch,
              name,
              CdpStrategy.segments.name,
              ms,
              Seq(CdpStageMetric("queries", "success", Some(ms), None))
            )
        }
    runs.foreach { r =>
      flowMetrics +=
        CdpFlowMetric(
          arm,
          epoch,
          name,
          r.flowName,
          r.finishedAtMillis.map(_ - r.startedAtMillis).getOrElse(-1L),
          r.stages
            .map(s =>
              CdpStageMetric(
                s.name,
                s.state,
                for
                  a <- s.startedAtMillis
                  b <- s.finishedAtMillis
                yield b - a,
                s.rows
              )
            )
        )
      FlowExecutor.dropRunTables(connector, r.runId, r.stages.map(_.name))
      runStore.delete(r.runId)
    }

  end collectFlowRuns

  /**
    * Record the arm's size after epoch `e`: arrivals sealed in the epoch, events the epoch
    * accepted, events in state, bytes on disk, and the head version. Not part of any measured step
    */
  def recordState(e: CdpEpoch): CdpStateMetric =
    def count(q: String): Long = rows(s"${q}\nagg _.count as n").head.head.toString.toLong
    val m                      = CdpStateMetric(
      arm,
      e.epoch,
      arrivals = count(
        s"from cdp.main.landing\nwhere arrival_sec > ${e.prevCutoff} and arrival_sec <= ${e.cutoff}"
      ),
      accepted = count("from cdp.main.batch_accepted"),
      events = count("from cdp.main.events"),
      dbBytes = folderBytes(dbDir),
      warehouseBytes = folderBytes(warehouseDir),
      dbVersion = head,
      dbFiles = folderFiles(dbDir),
      unify = unifyEpoch(e),
      reference = referenceEpoch(e)
    )
    stateMetrics += m
    m

  /** The reference changes sealed in epoch `e` and the audience scope they caused */
  def referenceEpoch(e: CdpEpoch): CdpReferenceEpoch =
    def count(q: String): Long = rows(s"${q}\nagg _.count as n").head.head.toString.toLong
    def sealedKeys(table: String, key: String): String =
      s"""from cdp.main.${table}
        |where arrival_sec > ${e.prevCutoff} and arrival_sec <= ${e.cutoff}
        |select ${key}""".stripMargin
    CdpReferenceEpoch(
      products = count(
        s"${sealedKeys("product_landing", "product_id")}\nselect distinct product_id"
      ),
      campaigns = count(
        s"${sealedKeys("campaign_landing", "campaign_id")}\nselect distinct campaign_id"
      ),
      orders = count(s"""${sealedKeys("order_line_landing", "order_id")}
        |concat {
        |  ${sealedKeys("order_update_landing", "order_id")}
        |}
        |select distinct order_id""".stripMargin),
      // B evaluates every profile and keeps no scope table
      scopeProfiles =
        if strategy.prepFlows().exists(_.name.startsWith("cdp_audience_scope")) then
          count("from cdp.main.audience_scope")
        else
          0
      ,
      eventProfiles = count("""from cdp.main.batch_accepted
        |where customer_id is not null or anonymous_id is not null
        |select if customer_id is null then 'd:' + anonymous_id else 'c:' + customer_id as key_node
        |join cdp.main.identity_map as m on key_node = m.node
        |select distinct m.component_id""".stripMargin),
      referenceProfiles = count("from cdp.main.reference_scope"),
      referenceAdded = count("from cdp.main.reference_scope\nwhere added")
    )

  end referenceEpoch

  // Each identifier's canonical and persistent id after the previous recorded epoch: a Parquet
  // file in idsDir, because a large run has tens of millions of identifiers
  private val idsDir: Path            = Paths.get(s"${dbPath}-ids").toAbsolutePath
  private var idsFile: Option[String] = None

  // Save the ids after epoch `e`; returns how many identifiers kept since the previous epoch
  // changed their canonical id, and how many their persistent id
  private def saveIds(e: CdpEpoch): (Long, Long) =
    val name                       = s"${e.epoch}.parquet"
    def scan(file: String): String = s"from '${idsDir.resolve(file)}'"
    Files.createDirectories(idsDir)
    execute(s"""from cdp.main.id_lookup as l
        |join cdp.main.persistent_id_lookup as p on l.id = p.id and l.id_type = p.id_type
        |select l.id_type, l.id, l.canonical_id, p.persistent_id
        |save to '${idsDir.resolve(name)}'""".stripMargin)
    val changed =
      idsFile match
        case Some(last) =>
          def count(column: String): Long =
            rows(s"""${scan(name)} as n
              |join ${scan(last).stripPrefix("from ")} as o on n.id = o.id and n.id_type = o.id_type
              |where n.${column} != o.${column}
              |agg _.count as n""".stripMargin).head.head.toString.toLong
          (count("canonical_id"), count("persistent_id"))
        case None =>
          (0L, 0L)
    idsFile.filter(_ != name).foreach(f => Files.deleteIfExists(idsDir.resolve(f)))
    idsFile = Some(name)
    changed

  end saveIds

  /** The unification job's shape and cost in epoch `e` (after its prep) */
  def unifyEpoch(e: CdpEpoch): CdpUnifyEpoch =
    def count(q: String): Long = rows(s"${q}\nagg _.count as n").head.head.toString.toLong
    val (canonicalChanged, persistentChanged) = saveIds(e)
    // Component sizes as a histogram (size, components), smallest first
    val sizes = rows("""from cdp.main.identity_map
        |group by component_id
        |agg _.count as n
        |group by n
        |agg _.count as c
        |order by n""".stripMargin).map(r => (r(0).toString.toLong, r(1).toString.toLong))
    val mark =
      rows(s"""from cdp.main.unify_marks
        |where epoch = ${e.epoch}
        |select since_sec >= 0, source_rows""".stripMargin).headOption
    val components = sizes.map(_._2).sum
    val p99        = sizes
      .scanLeft((0L, 0L))((acc, s) => (s._1, acc._2 + s._2))
      .find(_._2 >= math.ceil(components * 0.99))
      .map(_._1)
      .getOrElse(0L)
    CdpUnifyEpoch(
      vertices = sizes.map((n, c) => n * c).sum,
      edges = count("from cdp_identity_edges") / 2,
      components = components,
      maxComponent = sizes.lastOption.map(_._1).getOrElse(0L),
      p99Component = p99,
      // The models unify with one operator and record no passes
      passes =
        if strategy.models then
          1
        else
          count(s"from cdp.main.unify_passes\nwhere epoch = ${e.epoch}")
      ,
      incremental =
        if strategy.models then
          modelMetrics.exists(m =>
            m.epoch == e.epoch && m.table == "cdp_auto_identity_ids" &&
              !m.action.isInstanceOf[RefreshAction.Full]
          )
        else
          mark.exists(_(0).toString.toBoolean)
      ,
      sourceRows = mark.map(_(1).toString.toLong).getOrElse(0L),
      canonicalChanged = canonicalChanged,
      persistentChanged = persistentChanged,
      unifyMs =
        flowMetrics
          .filter(f =>
            f.epoch == e.epoch && f.step == "prep" &&
              CdpBenchSweep.application(f.flow) == "identity"
          )
          .map(_.runMs)
          .sum,
      prepMs =
        metrics
          .filter(m => m.epoch == e.epoch && m.step == "prep")
          .map(m => m.compileMs + m.executeMs)
          .sum
    )

  end unifyEpoch

  private def rowHash(columns: Seq[String]): String =
    s"hash(${columns.map(c => s"${c}::string").mkString(", ")})"

  private def tableOf(table: String, epoch: Option[Int]): String =
    s"from cdp.main.${table}${epoch.fold("")(e => s"\nwhere epoch = ${e}")}"

  /**
    * A fingerprint of a table, or of its rows of `epoch`: its row count and the sum of a hash of
    * each row's values as text, which doesn't depend on row order or column types
    */
  def fingerprint(table: String, columns: Seq[String], epoch: Option[Int] = None): (Long, String) =
    val r = rows(s"${tableOf(table, epoch)}\nagg _.count as n, sum(${rowHash(columns)}) as h").head
    (r(0).toString.toLong, String.valueOf(r(1)))

  /** The hash of each row that [[fingerprint]] sums, in no particular order */
  def rowHashes(table: String, columns: Seq[String], epoch: Option[Int] = None): Seq[String] = rows(
    s"${tableOf(table, epoch)}\nselect ${rowHash(columns)} as h"
  ).map(r => String.valueOf(r(0)))

  /**
    * Create the database, bind the dataset's files and the clock to the raw tables, and normalize
    * them with `cdp_init`, at one version
    */
  def init(): Unit =
    checkFixture(run)
    if !CdpRun.mergePolicies.contains(run.mergePolicy) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"cdp-bench merge policy ${run.mergePolicy} isn't one of ${CdpRun
              .mergePolicies
              .mkString(", ")}"
        )
    CdpSegmentQueries.validateMode(run.segmentWindow)
    run.segmentComplexity.validate()
    run.ruleChurn.validate()
    CdpProbeStream.validateTarget(run.probeTarget)
    val clockFile = Paths.get(s"${dbPath}-clock.csv").toAbsolutePath
    Files.writeString(
      clockFile,
      run
        .clock
        .map(e => s"${e.epoch},${e.prevCutoff},${e.cutoff}")
        .mkString("epoch,prev_cutoff_sec,cutoff_sec\n", "\n", "\n")
    )
    def load(name: String, table: String): String =
      s"from '${dataFile(run.dataDir, name).toAbsolutePath}' save to cdp.main.${table}"
    execute(s"create database '${dbDir}' as cdp")
    run.retentionVersions.foreach(n => execute(s"call cdp.set_retention(days: 0, versions: ${n})"))
    // Given or base rules are part of the init version; curated ones need the normalized
    // snapshot, so they are saved at one more version, before the first epoch
    val curate = run.audienceRules.isEmpty && run.audiences > CdpAudienceRules.baseCount
    audienceRules = run
      .audienceRules
      .getOrElse(
        CdpAudienceRules.curated(run.audiences.min(CdpAudienceRules.baseCount), run.windowSec, Nil)
      )
    CdpComputedAttributes.validate(run.computedAttributes)
    CdpJourneyDefs.validate(run.journeys)
    CdpAudienceRules.validate(
      audienceRules,
      CdpComputedAttributes.names(run.computedAttributes).toSet,
      run.segmentComplexity.refDepth
    )
    step(0, "init")(s"""transaction {
        |  ${load("customers", "raw_customers")}
        |  ${load("attribute_updates", "raw_attribute_updates")}
        |  ${load("deletion_requests", "raw_deletion_requests")}
        |  ${load("snapshot_events", "raw_snapshot_events")}
        |  ${load("stream_events", "raw_stream_events")}
        |  ${load("order_lines", "raw_order_lines")}
        |  ${load("order_updates", "raw_order_updates")}
        |  ${load("products", "raw_products")}
        |  ${load("campaigns", "raw_campaigns")}
        |  from '${dataFile(s"${run.dataDir}/truth", "identities").toAbsolutePath}'
        |    save to cdp.main.raw_truth_identities
        |  from '${clockFile}' save to cdp.main.clock
        |  ${run.keyPriorityStatement.replace("\n", "\n  ")}
        |  ${run.modelParamsStatement.replace("\n", "\n  ")}
        |  ${CdpAudienceRules.saveStatement(audienceRules).replace("\n", "\n  ")}
        |  ${CdpComputedAttributes.saveStatement(run.computedAttributes).replace("\n", "\n  ")}
        |  ${CdpJourneyDefs.saveStatement(run.journeys).replace("\n", "\n  ")}
        |  from [[0, '', '']] as t(epoch, audience, change)
        |  where false
        |  save to cdp.main.audience_rule_changes
        |  from [[0, '']] as t(epoch, audience)
        |  where false
        |  save to cdp.main.audience_rebuilt
        |  ${calls(CdpFlowCall("cdp_init") +: strategy.initFlows, initEpoch)}
        |}""".stripMargin)
    lazy val candidates = audienceCandidates()
    if curate then
      audienceRules = CdpAudienceRules.curated(
        run.audiences,
        run.windowSec,
        candidates,
        run.segmentComplexity
      )
      execute(CdpAudienceRules.saveStatement(audienceRules))
    ruleStream = run
      .ruleStream
      .getOrElse(
        CdpRuleStream.generate(
          run.ruleChurn,
          run.segmentComplexity,
          if run.ruleChurn.isNone then
            Nil
          else
            candidates
          ,
          audienceRules,
          initEpoch.cutoff,
          run.clock.lastOption.fold(initEpoch.cutoff)(_.cutoff),
          MurmurHash3.stringHash(run.fixtureId),
          CdpComputedAttributes.names(run.computedAttributes).toSet
        )
      )
    // Changes before the first build are part of the initial rules: no job, no change recorded
    val firstCutoff = run.clock.headOption.fold(initEpoch.cutoff)(_.cutoff)
    val early       = ruleStream.filter(_.timeSec <= firstCutoff)
    if early.nonEmpty then
      audienceRules = CdpRuleStream.applyChanges(audienceRules, early).rules
      validateRules(audienceRules)
      execute(CdpAudienceRules.saveStatement(audienceRules))
    initialRules = audienceRules
    probeStream =
      if run.probes then
        CdpProbeStream.generate(
          ruleStream,
          initialRules,
          candidates.filter(_.kind == "attribute").map(_.attribute).distinct.sorted,
          firstCutoff,
          run.clock.lastOption.fold(firstCutoff)(_.cutoff),
          MurmurHash3.stringHash(run.fixtureId),
          run.probeOverlaps,
          run.probeBackgroundPerDay
        )
      else
        Nil
    recordMaintenance(
      0,
      "init",
      prepTables ++ journeyTables ++ statisticsTables,
      (_, _) => "reinitialize"
    )

  end init

  /** The rules of the run's audiences, set by [[init]] and changed by [[applyRuleChanges]] */
  var audienceRules: Seq[CdpAudienceRule] = Nil

  /** The run's rule-change stream, set by [[init]] */
  var ruleStream: Seq[CdpRuleChange] = Nil

  /** The rule changes each epoch applied, net, by epoch */
  val ruleEpochs: collection.mutable.LinkedHashMap[Int, CdpRuleEpoch] =
    collection.mutable.LinkedHashMap.empty

  /**
    * The epochs' rule changes and their costs, one row per epoch after the first (see
    * [[CdpRuleChurnRow]])
    */
  def ruleChurnRows: Seq[CdpRuleChurnRow] =
    def ms(e: Int, name: String): Long =
      metrics
        .filter(m => m.epoch == e && m.step == name)
        .map(m => (m.compileMs + m.executeMs).toLong)
        .sum
    run
      .clock
      .drop(1)
      .filter(e => metrics.exists(m => m.epoch == e.epoch && m.step == "prep"))
      .map { e =>
        val r        = ruleEpochs.get(e.epoch)
        val flows    = flowMetrics.filter(f => f.epoch == e.epoch && f.step == "prep").map(_.flow)
        val from     = flows.indexOf("cdp_audiences_backfill_stash")
        val to       = flows.indexOf("cdp_audiences_backfill_finish")
        val backfill =
          if from >= 0 && to >= from then
            flowMetrics
              .filter(f => f.epoch == e.epoch && f.step == "prep")
              .slice(from, to + 1)
              .map(_.runMs.max(0L))
              .sum
          else
            0L
        def count(c: String): Int = r.fold(0)(_.changes.count(_._2 == c))
        val live = ruleEpochs.filter(_._1 <= e.epoch).lastOption.fold(initialRules)(_._2.rules)
        CdpRuleChurnRow(
          strategy.name,
          e.epoch,
          count("add"),
          count("edit"),
          count("retire"),
          r.fold(0)(_.unbuilt.size),
          CdpAudienceRules.names(live).count(_.startsWith(CdpRuleStream.prefix)),
          r.fold(0)(_.rebuilt.size),
          ms(e.epoch, "rules"),
          backfill,
          ms(e.epoch, "prep"),
          ms(e.epoch, "statistics")
        )
      }

  end ruleChurnRows

  /** The rules after [[init]], before the first epoch's changes */
  var initialRules: Seq[CdpAudienceRule] = Nil

  /** The run's probe stream, set by [[init]] when the run has probes */
  var probeStream: Seq[CdpProbe] = Nil

  /** The probes run so far, in order */
  val probeRows: ListBuffer[CdpProbeRow] = ListBuffer.empty

  /**
    * Run the probes agents issue after epoch `e` commits, up to the next cutoff, on
    * `run.probeTarget`: on `main`, at the version the epoch committed; on `branch`, each session on
    * a branch of its own, with its draft's members saved there as a scratch table its probes read;
    * `concurrent`, on a second session over a snapshot branch of the committed version, started
    * when the arm's next prep starts and awaited when it ends, so only this arm's prep carries the
    * load. Probes don't advance the replay clock. Returns the epoch's rows; for `concurrent`, the
    * rows of probes that finished (they finish with the next prep or [[finishProbes]])
    */
  def probe(e: CdpEpoch): Seq[CdpProbeRow] =
    val due =
      run
        .clock
        .find(_.epoch == e.epoch + 1)
        .fold(Seq.empty[CdpProbe])(n =>
          probeStream.filter(p => p.timeSec > e.cutoff && p.timeSec <= n.cutoff)
        )
    if run.probeTarget == "concurrent" then
      val done = finishProbes()
      if due.nonEmpty then
        val snapshot = s"probe_snapshot_${e.epoch}"
        execute(s"use cdp\ncreate branch ${snapshot}\nuse database wvlet")
        queuedProbes = Some((snapshot, e, due))
      done
    else
      val rows = runProbes(e, due, None)
      probeRows ++= rows
      rows

  end probe

  // Start the queued concurrent probes on the second session
  private def startProbes(): Unit = queuedProbes.foreach { (snapshot, e, due) =>
    queuedProbes = None
    val session = probeSession
    pendingProbes = Some(
      (snapshot, probeThread.submit(() => session.runProbes(e, due, Some(snapshot))))
    )
  }

  /**
    * Wait for the concurrent probes in flight (starting queued ones no prep started), drop their
    * snapshot branch, and return their rows; rethrows a probe's failure
    */
  def finishProbes(): Seq[CdpProbeRow] =
    startProbes()
    pendingProbes match
      case None =>
        Nil
      case Some((snapshot, pending)) =>
        pendingProbes = None
        val rows =
          try
            pending.get()
          catch
            case e: java.util.concurrent.ExecutionException =>
              throw e.getCause
          finally
            execute(s"use cdp\ndrop branch ${snapshot}\nuse database wvlet")
        probeRows ++= rows
        rows

  // A second session over the arm's database, with a work folder of its own, for concurrent probes
  private var probeSessionOpened             = false
  private lazy val probeSession: CdpBenchArm =
    val session = CdpBenchArm(strategy, dbPath, run, workName = "probe-work")
    try
      session.execute(s"import database '${dbDir}' as cdp")
    catch
      case e: Throwable =>
        session.close()
        throw e
    probeSessionOpened = true
    session

  private lazy val probeThread = java
    .util
    .concurrent
    .Executors
    .newSingleThreadExecutor { r =>
      val t = Thread(r, s"cdp-bench-probes-${arm}")
      t.setDaemon(true)
      t
    }

  private var pendingProbes: Option[(String, java.util.concurrent.Future[Seq[CdpProbeRow]])] = None

  private var queuedProbes: Option[(String, CdpEpoch, Seq[CdpProbe])] = None

  // The probe sessions of `due`, on the session's branch `snapshot` when given
  private def runProbes(
      e: CdpEpoch,
      due: Seq[CdpProbe],
      snapshot: Option[String]
  ): Seq[CdpProbeRow] =
    val out = Seq.newBuilder[CdpProbeRow]
    def timed(session: String, i: Int, p: CdpProbe)(statements: String): Unit =
      val (results, c, x) = execute(statements)
      val rs              = tableRows(results)
      out +=
        CdpProbeRow(
          arm,
          e.epoch,
          session,
          i,
          p.kind,
          run.probeTarget,
          p.audience,
          p.detail,
          rs.size,
          c,
          x,
          CdpProbeStream.digest(rs)
        )
    val onBranch = run.probeTarget == "branch"
    snapshot.foreach(b => execute(s"use cdp\nuse branch ${b}"))
    try due
        .groupBy(_.session)
        .toSeq
        .sortBy((s, ps) => (ps.head.timeSec, s))
        .foreach { (session, ps) =>
          val branch  = s"probe_${e.epoch}_${session}"
          var created = false
          try
            if onBranch then
              created = true
              timed(session, 0, CdpProbe(0, session, "branch", "", "create"))(
                s"use cdp\ncreate branch ${branch}\nuse branch ${branch}"
              )
            val scratch = onBranch && ps.exists(CdpProbeStream.readsDraft)
            if scratch then
              timed(session, 0, ps.head.copy(kind = "scratch", detail = ""))(
                CdpProbeStream.scratchStatement(ps.head, e.cutoff, run.segmentWindow)
              )
            ps.zipWithIndex
              .foreach((p, i) =>
                timed(session, i + 1, p)(
                  CdpProbeStream.query(p, e.cutoff, run.segmentWindow, "cdp.main.", scratch)
                )
              )
          finally
            if created then
              timed(session, ps.size + 1, CdpProbe(0, session, "branch", "", "drop"))(
                s"use cdp\nuse branch main\ndrop branch ${branch}\nuse database wvlet"
              )
        }
    finally
      if snapshot.nonEmpty then
        execute("use branch main\nuse database wvlet")
    end try
    out.result()

  end runProbes

  /** The audiences each build's statistics counted, by epoch */
  private val builtAudiences = collection.mutable.Map.empty[Int, Seq[String]]

  private def validateRules(rules: Seq[CdpAudienceRule]): Unit = CdpAudienceRules.validate(
    rules,
    CdpComputedAttributes.names(run.computedAttributes).toSet,
    run.segmentComplexity.refDepth
  )

  /**
    * Before epoch `e`'s prep, apply the stream's changes in (prevCutoff, cutoff] in a `rules` step:
    * save the rules, append the net changes to `audience_rule_changes`, save the audiences `L1`
    * rebuilds to `audience_rebuilt`, and run the rule-change statistics job of each edited audience
    * for the last build's run. Its time counts toward the epoch on the replay clock. Returns the
    * epoch's net changes; an epoch without changes runs no step
    */
  def applyRuleChanges(e: CdpEpoch): CdpRuleEpoch =
    // Changes up to the first cutoff are part of the initial rules (see [[init]])
    val first = run.clock.head.cutoff
    val rows  = ruleStream.filter(c =>
      c.timeSec > e.prevCutoff && c.timeSec <= e.cutoff && c.timeSec > first
    )
    if rows.isEmpty then
      return CdpRuleEpoch(audienceRules, Nil, Nil, Nil)
    // A replayed or retried epoch doesn't apply its changes again; prep refuses the replay
    ruleEpochs.get(e.epoch) match
      case Some(done) =>
        return done
      case None =>
    val applied = CdpRuleStream.applyChanges(audienceRules, rows)
    validateRules(applied.rules)
    if applied.changes.isEmpty then
      ruleEpochs(e.epoch) = applied
      return applied
    val cutoff = run
      .clock
      .find(_.epoch == lastJourneyEpoch)
      .map(_.cutoff)
      .getOrElse(initEpoch.cutoff)
    val jobs = applied
      .edited
      .filter(_ => lastJourneyEpoch > 0)
      .map { a =>
        val at = rows.filter(_.audience == a).map(_.timeSec).max
        CdpInsertStatistics.ruleChangeStatement(
          a,
          applied.rules,
          lastJourneyEpoch,
          cutoff,
          at,
          run.segmentWindow,
          append = strategy.statsLoop
        )
      }
    val changes = applied
      .changes
      .map((a, c) => s"[${e.epoch}, '${a}', '${c}']")
      .mkString(
        s"from [",
        ", ",
        "] as t(epoch, audience, change)\nappend to cdp.main.audience_rule_changes"
      )
    val rebuilt =
      Option.when(applied.rebuilt.nonEmpty)(
        applied
          .rebuilt
          .map(a => s"[${e.epoch}, '${a}']")
          .mkString(s"from [", ", ", "] as t(epoch, audience)\nsave to cdp.main.audience_rebuilt")
      )
    step(e.epoch, "rules")(
      (Seq(CdpAudienceRules.saveStatement(applied.rules), changes) ++ rebuilt ++ jobs).mkString(
        "transaction {\n",
        "\n",
        "\n}"
      )
    )
    audienceRules = applied.rules
    lastCommitSec = math.max(e.cutoff.toDouble, lastCommitSec) + metrics.last.durationSec
    ruleEpochs(e.epoch) = applied
    applied

  end applyRuleChanges

  /** Candidate conditions for generated audiences, counted over the snapshot at the origin */
  def audienceCandidates(): Seq[CdpAudienceCandidate] =
    val models =
      if run.segmentComplexity.isSimple then
        Seq("cdp_audience_candidates")
      else
        Seq("cdp_audience_candidates", "cdp_catalog_candidates")
    models
      .flatMap(m => rows(s"from ${m}(${initEpoch.cutoff})"))
      .map { r =>
        def s(i: Int): String = Option(r(i)).map(_.toString).getOrElse("")
        def l(i: Int): Long   = Option(r(i)).map(_.toString.toLong).getOrElse(0L)
        CdpAudienceCandidate(s(0), s(1), s(2), s(3), s(4), l(5), l(6), l(7))
      }

  /** The source simulator lands the epoch's arrivals; not part of the measured workload */
  def offer(e: CdpEpoch): Unit =
    step(e.epoch, "offer")(
      flowSucceeds(s"cdp_offer(prev_cutoff = ${e.prevCutoff}, cutoff = ${e.cutoff})")
    )
    def landed(table: String): Long = count(
      s"from cdp.main.${table}\nwhere arrival_sec > ${e.prevCutoff} and arrival_sec <= ${e
          .cutoff}\nagg _.count"
    )
    lastSealed =
      Seq(
        "landing",
        "attribute_landing",
        "deletion_landing",
        "order_line_landing",
        "order_update_landing",
        "product_landing",
        "campaign_landing"
      ).map(landed).sum

  // A capped baseline publishes its unconverged edges; the others must converge
  private def convergenceAudit: String =
    if strategy.converges then
      "from cdp.main.identity_conflicts\n  test _.size should be 0"
    else
      ""

  /**
    * Seal and prepare one epoch in one transaction: accept the arrivals, maintain identity, the
    * profiles, and the cart window, and update the cart customers, audiences, and membership
    * changes. A replayed epoch is refused by the batch-progress check, so its writes are discarded
    */
  def prep(e: CdpEpoch, extraAudit: String = ""): Long =
    // The previous epoch's concurrent probes run while this prep does
    startProbes()
    try prepStep(e, extraAudit)
    finally finishProbes()

  private def prepStep(e: CdpEpoch, extraAudit: String): Long =
    val rebuild  = applyRuleChanges(e).rebuilt.nonEmpty
    val notReady =
      s"""from cdp.main.batch_progress
        |  where epoch = ${e.epoch} and phase = 'prepared'
        |  test _.size should be 0""".stripMargin
    if strategy.models then
      // The build commits its models in a transaction of its own, so this prep commits three times
      measuredStep(e.epoch, "prep") {
        val (_, c1, e1) = execute(s"""transaction {
            |  ${notReady}
            |
            |  ${calls(Seq(CdpStrategy.erasure), e)}
            |}""".stripMargin)
        val (c2, e2)          = buildModels(e)
        val (results, c3, e3) = execute(
          prepStatements(e, notReady, strategy.prepFlows(rebuild).tail, extraAudit)
        )
        (results, c1 + c2 + c3, e1 + e2 + e3)
      }
    else
      step(e.epoch, "prep")(prepStatements(e, notReady, strategy.prepFlows(rebuild), extraAudit))
    // Replay clock: the epoch is ready at its cutoff and waits for the previous journey
    epochStartSec = math.max(e.cutoff.toDouble, lastCommitSec)
    prepCommitSec = epochStartSec + metrics.last.durationSec
    acceptedTimes = accepted()
    freshness +=
      CdpFreshness.of(arm, e, "prep", epochStartSec, prepCommitSec, run.targetLagSec, acceptedTimes)
    recordMaintenance(e.epoch, "prep", prepTables, refreshAction)
    head

  end prepStep

  /**
    * Refresh the incremental models at the cutoff of epoch `e` and record each one's action and
    * time. Returns the compile and execute times in milliseconds
    */
  private def buildModels(e: CdpEpoch): (Double, Double) =
    val session =
      connector match
        case w: WvletEngineConnector =>
          w.session
        case other =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"cdp-bench models need the wvlet engine, not ${other.connectorType}")
    val t0        = System.nanoTime()
    val plan      = CdpAutoModels.plan(Paths.get(s"${dbPath}-models").toAbsolutePath)
    given Context = plan.context
    val t1        = System.nanoTime()
    session.beginBuild(
      plan.incrementalBuild(fullRefresh = false).withContextMicros(e.cutoff * 1000000L)
    )
    var built = false
    val times =
      try
        val ms = plan
          .selected
          .map { m =>
            val s = System.nanoTime()
            try
              session.save(ModelBuildPlanner.saveStatement(m, plan.graph))
            catch
              case ex: WvletLangException =>
                throw ex.statusCode.newException(s"model ${m.name}: ${ex.getMessage}", ex)
            m -> (System.nanoTime() - s) / 1e6
          }
        built = true
        ms
      finally
        session.finishBuild(publish = built)
    val actions = session.buildActions
    times.foreach { (m, ms) =>
      modelMetrics +=
        CdpModelMetric(
          arm,
          e.epoch,
          CdpAutoModels.applicationOf(m.name),
          m.name,
          m.targetName.stripPrefix("cdp.main."),
          actions(m.targetName),
          ms
        )
      flowMetrics +=
        CdpFlowMetric(
          arm,
          e.epoch,
          "prep",
          m.name,
          ms.round,
          Seq(CdpStageMetric("model", "success", Some(ms.round), None))
        )
    }
    ((t1 - t0) / 1e6, (System.nanoTime() - t1) / 1e6)

  end buildModels

  // The flows and audits that publish an epoch's prep, in one transaction
  private def prepStatements(
      e: CdpEpoch,
      notReady: String,
      flows: Seq[CdpFlowCall],
      extraAudit: String
  ): String =
    s"""transaction {
        |  ${notReady}
        |
        |  ${calls(flows, e)}
        |  ${flowSucceeds(progress(e, "prepared"))}
        |
        |  from cdp.main.events
        |  group by event_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  ${convergenceAudit}
        |
        |  from cdp.main.events as e
        |  join cdp.main.erasures as x on e.customer_id = x.customer_id
        |  where e.arrival_sec <= x.erased_sec
        |  test _.size should be 0
        |
        |  from cdp.main.identity_map
        |  group by node
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp.main.profiles
        |  group by profile_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp_profile_events
        |  group by event_source, event_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp.main.profile_attributes_computed
        |  group by profile_id, attribute
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp.main.audience_members
        |  group by audience, profile_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |
        |  from cdp.main.audience_changes
        |  where epoch = ${e.epoch}
        |  group by audience, profile_id
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |  ${extraAudit}
        |}""".stripMargin

  private def initEpoch: CdpEpoch =
    val origin = run.origin.toEpochSecond(ZoneOffset.UTC)
    CdpEpoch(0, origin, origin)

  /** Each flow call bound to the run values of epoch `e`, with its success audit */
  private def calls(flows: Seq[CdpFlowCall], e: CdpEpoch): String =
    val values = run.values(e)
    flows
      .map { f =>
        f.repeat match
          case None if f == CdpStrategy.segments =>
            CdpSegmentQueries.evaluateStatements(audienceRules, e.cutoff, run.segmentWindow)
          case None =>
            flowSucceeds(f.bind(values))
          case Some(cap) =>
            val pass = flowSucceeds(f.bind(values + (f.loopParam -> "p"))).replace("\n", "\n    ")
            val stop = f
              .until
              .getOrElse {
                val cond =
                  f.incrementalRepeat
                    .fold("u.updated_count = 0")(c =>
                      s"""(u.updated_count = 0 or p >= ${values(c)} and u.epoch in (
                       |      from cdp.main.unify_marks where since_sec >= 0 select epoch
                       |    ))""".stripMargin
                    )
                s"""from cdp.main.unify_passes as u
                   |    where u.epoch = ${e.epoch} and u.pass = p and ${cond}""".stripMargin
              }
            s"""for p in range(${f.start}, ${values(cap)} + 1) until (
               |    ${stop}
               |  ) {
               |    ${pass}
               |  }${f.audit.fold("")(a => s"\n  ${a}")}""".stripMargin
      }
      .mkString("\n  ")

  end calls

  /**
    * Run the journeys of one prepared epoch, and its statistics unless the strategy computes them
    * lazily, in one transaction. The block reads the database at the version it starts on, which
    * the caller checks is the epoch's prep version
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
        |  ${journeyCalls(e)}
        |  ${
          if strategy.lazyStats then
            ""
          else
            flowSucceeds(s"cdp_stats(epoch = ${e.epoch}, cutoff = ${e.cutoff})")
        }
        |  ${flowSucceeds(progress(e, "journey"))}
        |
        |  ${journeyAudits}
        |  ${extraAudit}
        |}""".stripMargin
    )
    lastCommitSec = prepCommitSec + metrics.last.durationSec
    val due = rows(s"from cdp_intent_due(${e.epoch}, ${run.waitSec})\nselect due_sec").map(
      _.head.toString.toLong
    )
    freshness +=
      CdpFreshness.of(
        arm,
        e,
        "journey",
        epochStartSec,
        lastCommitSec,
        run.targetLagSec,
        acceptedTimes,
        due
      )
    recordMaintenance(e.epoch, "journey", journeyTables, refreshAction)
    lastJourneyEpoch = e.epoch
    val version = head
    statistics(e)
    version

  end journey

  /**
    * The insert statistics of the build of epoch `e`, in a transaction of their own after the
    * journey block, as production runs them as a separate job: `B` counts each segment's query in
    * turn, the `L*` strategies count every segment in one pass. An audit refuses a build that
    * writes a segment twice. The step's time joins the epoch's on the replay clock. Then, outside
    * the measured steps, `B`'s segment and count queries are compiled to record their cost in
    * [[segmentCosts]], and with `run.segmentProbe` each count query runs alone on the committed
    * version
    */
  def statistics(e: CdpEpoch): Unit =
    builtAudiences(e.epoch) = CdpAudienceRules.names(audienceRules)
    val insert =
      if strategy.statsLoop then
        val counted = rows(CdpInsertStatistics.countedQuery(e.cutoff)).map(_.head.toString).toSet
        CdpInsertStatistics
          .loopStatements(audienceRules, e, run.segmentWindow, counted)
          .replace("\n", "\n  ")
      else
        flowSucceeds(s"cdp_insert_statistics(epoch = ${e.epoch}, cutoff = ${e.cutoff})")
    step(e.epoch, "statistics")(s"""transaction {
        |  ${insert}
        |
        |  from cdp.main.segment_statistics
        |  where epoch = ${e.epoch}
        |  group by segment
        |  agg _.count as n
        |  where n > 1
        |  test _.size should be 0
        |}""".stripMargin)
    lastCommitSec += metrics.last.durationSec
    recordMaintenance(e.epoch, "statistics", statisticsTables, refreshAction)
    if strategy.statsLoop then
      recordSegmentCosts(e)

  end statistics

  /** The compile cost of `B`'s queries per epoch and segment, recorded by [[statistics]] */
  val segmentCosts: ListBuffer[CdpSegmentCost] = ListBuffer.empty

  private def recordSegmentCosts(e: CdpEpoch): Unit = CdpAudienceRules
    .names(audienceRules)
    .foreach { a =>
      val segment = CdpSegmentQueries.query(
        a,
        audienceRules,
        e.cutoff,
        run.segmentWindow,
        "cdp.main."
      )
      val count = CdpInsertStatistics.countQuery(
        a,
        audienceRules,
        e.epoch,
        e.cutoff,
        e.cutoff,
        "build",
        run.segmentWindow
      )
      val (segmentNodes, segmentMs) = compileOnly(segment)
      val (countNodes, countMs)     = compileOnly(count)
      val probeMs                   = Option.when(run.segmentProbe)(execute(count)._3)
      segmentCosts +=
        CdpSegmentCost(
          arm,
          e.epoch,
          a,
          segment.length,
          segmentNodes,
          segmentMs,
          count.length,
          countNodes,
          countMs,
          probeMs
        )
    }

  /**
    * Compile `statement` alone, without the Flows in scope, as a segmentation job compiles one
    * segment's query; returns its plan's node count (subqueries included) and the compile time in
    * milliseconds
    */
  def compileOnly(statement: String): (Int, Double) =
    val unit = CompilationUnit.fromWvletString(statement)
    val t0   = System.nanoTime()
    val res  = newCompiler.compileMultipleUnits(Nil, unit)
    val t1   = System.nanoTime()
    if res.hasFailures then
      throw res.failureException
    var nodes = 0
    unit
      .resolvedPlan
      .traverse { case _ =>
        nodes += 1
      }
    (nodes, (t1 - t0) / 1e6)

  // The epoch of the last journey block, the run a rule change's statistic belongs to
  private var lastJourneyEpoch: Int = 0

  /**
    * A rule change between builds, at `at`: save `rules` as the run's rules, and for every audience
    * whose rules changed, run the rule-change statistics job: `B` appends the count of the
    * segment's new query, the `L*` strategies replace the segment's row of the last build
    */
  def changeRules(rules: Seq[CdpAudienceRule], at: Long): Unit =
    if lastJourneyEpoch == 0 then
      throw StatusCode.UNEXPECTED_STATE.newException("a rule change needs a build before it")
    validateRules(rules)
    val changed = CdpAudienceRules
      .names(rules)
      .filter(a => rules.filter(_.audience == a) != audienceRules.filter(_.audience == a))
    val cutoff = run
      .clock
      .find(_.epoch == lastJourneyEpoch)
      .map(_.cutoff)
      .getOrElse(initEpoch.cutoff)
    val jobs = changed.map(a =>
      CdpInsertStatistics.ruleChangeStatement(
        a,
        rules,
        lastJourneyEpoch,
        cutoff,
        at,
        run.segmentWindow,
        append = strategy.statsLoop
      )
    )
    step(lastJourneyEpoch, "rule_change")(
      s"transaction {\n${(CdpAudienceRules.saveStatement(rules) +: jobs).mkString("\n")}\n}"
    )
    audienceRules = rules

  end changeRules

  /**
    * The statistics audit after the builds so far: each run's segments, those live in its build,
    * whose number of statistics isn't one, as (epoch, segment, rows)
    */
  def auditStatistics(): Seq[(Int, String, Long)] =
    if lastJourneyEpoch == 0 then
      Nil
    else
      rows(CdpInsertStatistics.auditQuery(builtAudiences.toSeq.sortBy(_._1))).map(r =>
        (r(0).toString.toInt, r(1).toString, r(2).toString.toLong)
      )

  // The journey flows of epoch `e`: the definition-driven tick, or the hand-written journeys
  private def journeyCalls(e: CdpEpoch): String =
    if strategy.journeyScoped then
      Seq(
        flowSucceeds(
          s"cdp_journey_tick_scope(prev_cutoff = ${e.prevCutoff}, cutoff = ${e.cutoff})"
        ),
        flowSucceeds(s"cdp_journey_tick(epoch = ${e.epoch}, cutoff = ${e.cutoff}, scoped = true)")
      ).mkString("\n").replace("\n", "\n  ")
    else if strategy.journeyTick then
      flowSucceeds(s"cdp_journey_tick(epoch = ${e.epoch}, cutoff = ${e.cutoff}, scoped = false)")
    else
      Seq(
        flowSucceeds(
          s"cdp_journey(epoch = ${e.epoch}, cutoff = ${e.cutoff}, wait_sec = ${run.waitSec})"
        ),
        flowSucceeds(
          s"cdp_recovery(epoch = ${e.epoch}, cutoff = ${e.cutoff}, wait_sec = ${run
              .waitSec}, cap_sec = ${run.capSec}, cap_count = ${run.capCount})"
        )
      ).mkString("\n").replace("\n", "\n  ")

  // Audits of the journey block before it publishes: the tick's integrity checks, or the
  // hand-written journeys' audits
  private def journeyAudits: String =
    val audits =
      if strategy.journeyTick then
        tickIntegrityChecks
      else
        """from cdp.main.intents
        |group by customer_id, action
        |agg _.count as n
        |where n > 1
        |test _.size should be 0
        |
        |from cdp.main.recovery_intents
        |group by customer_id, action
        |agg _.count as n
        |where n > 1
        |test _.size should be 0
        |
        |from cdp.main.journey_state
        |group by customer_id
        |agg _.count as n
        |where n > 1
        |test _.size should be 0
        |
        |from cdp.main.recovery_state
        |group by customer_id
        |agg _.count as n
        |where n > 1
        |test _.size should be 0
        |
        |from cdp.main.journey_state as s
        |join cdp.main.identity_map as m on m.node = 'c:' + s.customer_id
        |where s.state = 'waiting'
        |group by m.component_id
        |agg _.count as n
        |where n > 1
        |test _.size should be 0
        |
        |from cdp.main.recovery_state as s
        |join cdp.main.identity_map as m on m.node = 'c:' + s.customer_id
        |where s.state = 'waiting' or s.state = 'nudged'
        |group by m.component_id
        |agg _.count as n
        |where n > 1
        |test _.size should be 0""".stripMargin
    audits.replace("\n", "\n  ")

  end journeyAudits

  // (arrival, event) times of the events the last prep accepted
  private def accepted(): Seq[(Long, Long)] = rows(
    "from cdp.main.batch_accepted\nselect arrival_sec, event_sec"
  ).map(r => (r(0).toString.toLong, r(1).toString.toLong))

  private def count(query: String): Long = rows(query)
    .headOption
    .map(_.head.toString.toLong)
    .getOrElse(0L)

  /**
    * The refresh action of an application in an epoch: full recompute flows are `full`; maintained
    * ones are `incremental`, or `no_data` in an epoch that sealed nothing. The journeys are step
    * functions whose timers fire on empty epochs too. A model's table has the action the engine
    * took
    */
  private def refreshAction(application: String, table: String): String =
    modelMetrics
      .findLast(m => m.epoch == metrics.last.epoch && m.table == table)
      .map(_.action) match
      case Some(RefreshAction.NoData) =>
        "no_data"
      case Some(_: RefreshAction.Incremental) =>
        "incremental"
      case Some(_: RefreshAction.Full) =>
        "full"
      case None =>
        flowRefreshAction(application)

  private def flowRefreshAction(application: String): String =
    val flows =
      application match
        case "events" =>
          strategy.events
        case "identity" =>
          strategy.identity
        case "profiles" =>
          strategy.profiles
        case "attributes" =>
          strategy.attributes
        case "window" =>
          strategy.window
        case "audiences" =>
          strategy.audiences
        case "journey" | "recovery" | "journey_tick" =>
          return "incremental"
        case _ =>
          return "full"
    if !flows.exists(f => f.name.endsWith("_incremental") || f.name.endsWith("_retract")) then
      "full"
    else if lastSealed == 0 then
      "no_data"
    else
      "incremental"

  end flowRefreshAction

  /**
    * Record what the last step did to the output tables of `applications`, from the tables' data
    * files before and after it. A table the strategy doesn't keep is skipped
    */
  private def recordMaintenance(
      epoch: Int,
      stepName: String,
      applications: Seq[(String, Seq[String])],
      action: (String, String) => String
  ): Unit =
    val m     = metrics.last
    val after = currentTableStates()
    for
      (app, tables) <- applications
      t             <- tables
      state         <- after.get(t)
    do
      val (ins, del, kept) = state.changesSince(tableStates.get(t))
      tableVersions(t) = tableVersions.getOrElse(t, Set.empty) + state.version
      maintenance +=
        CdpMaintenance(
          arm,
          epoch,
          stepName,
          app,
          t,
          action(app, t),
          ins,
          del,
          kept,
          state.rows,
          state.bytes,
          tableVersions(t).size,
          m.cpuSec,
          m.peakHeapBytes
        )
      tableStates(t) = state

  end recordMaintenance

  // The data files of every table of the database on branch main, from its system tables
  private def currentTableStates(): Map[String, CdpTableState] = rows("""from cdp.system.tables as t
      |left join cdp.system.partitions as p on t.table_id = p.table_id
      |select t.name, t.version, p.file_id, p.rows, p.bytes""".stripMargin)
    .groupBy(_(0).toString)
    .map { (name, rs) =>
      name ->
        CdpTableState(
          rs.head(1).toString.toLong,
          rs.filter(_(2) != null)
            .map(r => r(2).toString -> (r(3).toString.toLong, r(4).toString.toLong))
            .toMap
        )
    }

  /**
    * Statistics of the last epoch run, as (metric, value) rows: appended by the journey step, or
    * computed now for a lazy strategy (a measured `stats` step)
    */
  def stats(e: CdpEpoch): Seq[(String, Long)] =
    val values =
      if strategy.lazyStats then
        tableRows(
          step(e.epoch, "stats")(
            s"from cdp_epoch_stats(${e.epoch}, ${e.cutoff})\nselect metric, value"
          )
        )
      else
        rows(s"from cdp.main.stats\nwhere epoch = ${e.epoch}\nselect metric, value")
    values.map(r => r(0).toString -> r(1).toString.toLong).sortBy(_._1)

  /** Pairwise and partition identity scores of the current identity map against the hidden truth */
  def identityScore(epoch: Int): CdpIdentityScore =
    // Pair counts are of ordered pairs; partition counts are plain counts
    val rs = rows("""from cdp_identity_score
        |select 'pairs' as kind, metric, pairs as value
        |concat {
        |  from cdp_identity_partition
        |  select 'partition' as kind, metric, value
        |}""".stripMargin)
    def metrics(kind: String): Map[String, Long] =
      rs.filter(_(0).toString == kind)
        .map(r => r(1).toString -> r(2).toString.toDouble.toLong)
        .toMap
    val m = metrics("pairs").map((k, v) => k -> v / 2)
    val p = metrics("partition")
    CdpIdentityScore(
      arm,
      epoch,
      m.getOrElse("true_positive_pairs", 0L),
      m.getOrElse("predicted_pairs", 0L),
      m.getOrElse("truth_pairs", 0L),
      p.getOrElse("persons", 0L),
      p.getOrElse("components", 0L),
      p.getOrElse("split_persons", 0L),
      p.getOrElse("merging_components", 0L),
      p.getOrElse("exact_persons", 0L)
    )

  /** What this arm keeps in memory between two epochs, for [[restore]] in a later process */
  def state: CdpArmState =
    require(pendingProbes.isEmpty, s"${arm} still runs probes")
    CdpArmState(
      metrics.toVector,
      flowMetrics.toVector,
      modelMetrics.toVector,
      stateMetrics.toVector,
      freshness.toVector,
      maintenance.toVector,
      segmentCosts.toVector,
      probeRows.toVector,
      initialRules,
      audienceRules,
      ruleStream,
      ruleEpochs.toVector,
      probeStream,
      queuedProbes,
      builtAudiences.toMap,
      lastCommitSec,
      lastJourneyEpoch,
      idsFile,
      tableStates.toMap,
      tableVersions.toMap
    )

  /** Continue, in place of [[init]], from `s` over the database that [[state]] was taken with */
  def restore(s: CdpArmState): Unit =
    execute(s"import database '${dbDir}' as cdp")
    metrics ++= s.metrics
    flowMetrics ++= s.flowMetrics
    modelMetrics ++= s.modelMetrics
    stateMetrics ++= s.stateMetrics
    freshness ++= s.freshness
    maintenance ++= s.maintenance
    segmentCosts ++= s.segmentCosts
    probeRows ++= s.probeRows
    initialRules = s.initialRules
    audienceRules = s.audienceRules
    ruleStream = s.ruleStream
    ruleEpochs ++= s.ruleEpochs
    probeStream = s.probeStream
    queuedProbes = s.queuedProbes
    builtAudiences ++= s.builtAudiences
    lastCommitSec = s.lastCommitSec
    lastJourneyEpoch = s.lastJourneyEpoch
    idsFile = s.idsFile
    tableStates ++= s.tableStates
    tableVersions ++= s.tableVersions

  end restore

  override def close(): Unit =
    try
      // Queued probes never started: drop their snapshot with the arm
      queuedProbes = None
      if pendingProbes.nonEmpty then
        scala.util.Try(finishProbes())
      if probeSessionOpened then
        probeThread.shutdownNow()
        probeSession.close()
    finally
      executor.close()
      provider.close()
      runStore.close()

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
        CdpDataset
          .allTables
          .find(t =>
            Seq(s"${t}.csv", s"${t}.parquet", t).forall(n => !Files.exists(dir.resolve(n)))
          )
          .foreach { t =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"cdp-bench dataset ${dir} has no ${t} table; it predates this version, so regenerate it"
              )
          }
      case Some(id) =>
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

  /** The output tables of each prep application */
  val prepTables: Seq[(String, Seq[String])] = Seq(
    "events"   -> Seq("events"),
    "identity" ->
      Seq(
        "identity_map",
        "id_lookup",
        "unify_first_seen",
        "persistent_id_lookup",
        "events_enriched",
        "unify_master"
      ),
    "profiles" ->
      Seq(
        "profiles",
        "behavior_web",
        "behavior_app",
        "behavior_email",
        "behavior_orders",
        "activities"
      ),
    "attributes" -> Seq("profile_attributes_computed"),
    "window"     -> Seq("cart_window"),
    "audiences"  ->
      Seq(
        "product_catalog",
        "campaign_catalog",
        "order_line_state",
        "cart_customers",
        "audience_members",
        "audience_changes"
      )
  )

  /** The output tables of each journey-step application */
  val journeyTables: Seq[(String, Seq[String])] = Seq(
    "journey"      -> Seq("journey_state", "intents"),
    "recovery"     -> Seq("recovery_state", "recovery_intents"),
    "journey_tick" -> Seq("journey_tick_state", "journey_tick_history", "journey_tick_actions"),
    "stats"        -> Seq("stats")
  )

  /** The insert statistics' tables, written by the `statistics` step */
  val statisticsTables: Seq[(String, Seq[String])] = Seq(
    "statistics" -> Seq("audience_statistics", "segment_statistics")
  )

  /** The job folders of `spec/cdp-bench`, one `.wv` file per Flow or model */
  val flowFolders: Seq[String] = Seq("pipeline", "unify", "audience", "segment", "journey", "stats")

  /**
    * The text of every Flow and model file of the job folders, read once so a step's compile time
    * excludes file reads. Each statement compiles with all of them in scope
    */
  lazy val flowSources: Seq[String] = flowFolders.flatMap { folder =>
    val dir = Paths.get(specDir, folder)
    if !Files.isDirectory(dir) then
      throw IllegalStateException(s"cdp-bench job folder not found: ${dir.toAbsolutePath}")
    val s = Files.list(dir)
    try s
        .iterator()
        .asScala
        .filter(_.toString.endsWith(".wv"))
        .toSeq
        .sortBy(_.toString)
        .map(Files.readString(_))
    finally s.close()
  }

  /**
    * The journey tick's integrity checks, run before the journey block publishes: an active
    * customer has one open stage and one open step, an open stage or step belongs to an active
    * journey, no row entered before its journey, one active customer per profile and journey, and
    * an action at most once per epoch, customer, and step
    */
  val tickIntegrityChecks: String =
    """from cdp.main.journey_tick_state as j
      |left join cdp.main.journey_tick_state as o
      |  on o.journey = j.journey and o.customer_id = j.customer_id and o.left_sec = -1
      |    and o.node != 'journey'
      |left join cdp.main.journey_steps as st
      |  on o.journey = st.journey and o.node = 'step:' + st.step
      |where j.node = 'journey' and j.left_sec = -1
      |select j.journey, j.customer_id, if o.node is null then 0 else 1 as open_row,
      |  if st.step is null then 0 else 1 as open_step
      |group by journey, customer_id
      |agg open_row.sum as n, open_step.sum as steps
      |where n != 2 or steps != 1
      |test _.size should be 0
      |
      |from cdp.main.journey_tick_state as o
      |left join cdp.main.journey_tick_state as j
      |  on o.journey = j.journey and o.customer_id = j.customer_id and j.node = 'journey'
      |    and j.left_sec = -1
      |where o.node != 'journey' and o.left_sec = -1 and j.customer_id is null
      |test _.size should be 0
      |
      |from cdp.main.journey_tick_state as o
      |join cdp.main.journey_tick_state as j
      |  on o.journey = j.journey and o.customer_id = j.customer_id and j.node = 'journey'
      |where o.entered_sec != -1 and o.entered_sec < j.entered_sec
      |test _.size should be 0
      |
      |from cdp.main.journey_tick_state as j
      |join cdp.main.identity_map as m on m.node = 'c:' + j.customer_id
      |where j.node = 'journey' and j.left_sec = -1
      |group by j.journey, m.component_id
      |agg _.count as n
      |where n > 1
      |test _.size should be 0
      |
      |from cdp.main.journey_tick_actions
      |group by epoch, journey, customer_id, step
      |agg _.count as n
      |where n > 1
      |test _.size should be 0""".stripMargin

  private def progress(e: CdpEpoch, phase: String): String =
    s"cdp_progress(epoch = ${e.epoch}, cutoff = ${e.cutoff}, phase = '${phase}')"

  // `run flow` returns one row per stage; the step fails unless every stage succeeded
  private[cdpbench] def flowSucceeds(call: String): String =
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

  /** The number of files under a folder; 0 when it doesn't exist */
  def folderFiles(dir: Path): Long =
    if !Files.exists(dir) then
      0L
    else
      val s = Files.walk(dir)
      try s.filter(Files.isRegularFile(_)).count()
      finally s.close()

  /** Bytes of the files under a folder; 0 when it doesn't exist */
  def folderBytes(dir: Path): Long =
    if !Files.exists(dir) then
      0L
    else
      val s = Files.walk(dir)
      try s.filter(Files.isRegularFile(_)).mapToLong(Files.size(_)).sum()
      finally s.close()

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
    * Whether to run the cdp-bench tests that take minutes each (every strategy over a fixture or a
    * generated dataset): only when `WVLET_CDP_BENCH_FULL` is set, as the Spark gates do, so CI runs
    * the quick checks
    */
  def fullTests: Boolean = sys.env.contains("WVLET_CDP_BENCH_FULL")

  /** Skip the calling test unless [[fullTests]] */
  def requireFullTests(ignore: String => Unit): Unit =
    if !fullTests then
      ignore("set WVLET_CDP_BENCH_FULL=1 to run this minutes-long cdp-bench test")

  /**
    * The tiny fixture with the parameters its expected files are derived for: six epochs of 30
    * minutes from 09:00, a 60-minute cart window, a 60-minute journey wait, and a cap of one intent
    * per customer in 60 minutes
    */
  val tinyRun: CdpRun = CdpRun(
    fixtureId = "cdp-bench-tiny",
    dataDir = s"${specDir}/tiny",
    origin = LocalDateTime.parse("2026-03-02T09:00:00"),
    intervalSec = 30 * 60,
    epochs = 6,
    windowSec = 60 * 60,
    waitSec = 60 * 60,
    capSec = 60 * 60,
    capCount = 1,
    targetLagSec = 60 * 60,
    simCadences = Seq(2, 3),
    activityCap = 2
  )

  /**
    * A run over a generated dataset: its manifest gives the fixture ID and the origin, and the
    * clock covers the horizon with epochs of `intervalSec`. The frequency cap allows one intent per
    * customer in `capSec` (default: the journey wait)
    */
  def generatedRun(
      dataDir: Path,
      intervalSec: Long,
      windowSec: Long,
      waitSec: Long,
      capSec: Option[Long] = None,
      targetLagSec: Option[Long] = None
  ): CdpRun =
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
      waitSec = waitSec,
      capSec = capSec.getOrElse(waitSec),
      capCount = 1,
      targetLagSec = targetLagSec.getOrElse(2 * intervalSec)
    )

  end generatedRun

  /** A fresh database folder under target/ for one arm of one run */
  def newDbPath(runId: String, arm: String): String =
    val p: Path = Paths.get("target", "cdp-bench", runId, arm)
    Files.createDirectories(p.getParent)
    p.toString

  /**
    * Write the step metrics of a run as TSV next to its databases, the run's dataset, parameters,
    * and strategies in `run.tsv`, the identity scores per strategy and epoch in `scores.tsv`, each
    * flow stage's time and rows in `flows.tsv`, the arms' sizes per epoch in `state.tsv`, freshness
    * per strategy, epoch, and stage in `freshness.tsv` and pooled over the run in
    * `freshness_summary.tsv`, per-table maintenance in `maintenance.tsv`, and the shape of each of
    * `audienceRules`' audiences in `segment_shapes.tsv`, `B`'s compile cost per epoch and segment
    * in `segment_cost.tsv`, and with a rule-change stream, the stream in `rule_stream.tsv` and each
    * epoch's changes and their costs in `rule_churn.tsv`, each stream audience's lifetime and
    * approximate cost in `rule_lifetimes.tsv`, and with probes, the probe stream in
    * `probe_stream.tsv` and each probe's rows and times in `probes.tsv`
    */
  def writeMetrics(
      runId: String,
      run: CdpRun,
      strategies: Seq[CdpStrategy],
      rows: Seq[CdpStepMetric],
      scores: Seq[CdpIdentityScore] = Nil,
      flows: Seq[CdpFlowMetric] = Nil,
      states: Seq[CdpStateMetric] = Nil,
      freshness: Seq[CdpFreshness] = Nil,
      maintenance: Seq[CdpMaintenance] = Nil,
      audienceRules: Seq[CdpAudienceRule] = Nil,
      segmentCosts: Seq[CdpSegmentCost] = Nil,
      ruleChurn: Seq[CdpRuleChurnRow] = Nil,
      ruleStream: Seq[CdpRuleChange] = Nil,
      probes: Seq[CdpProbeRow] = Nil,
      probeStream: Seq[CdpProbe] = Nil,
      models: Seq[CdpModelMetric] = Nil
  ): Path =
    val p = Paths.get("target", "cdp-bench", runId, "metrics.tsv")
    Files.createDirectories(p.getParent)
    def write(name: String, header: String, lines: Seq[String]): Unit = Files.writeString(
      p.resolveSibling(name),
      (header +: lines).mkString("", "\n", "\n")
    )
    Files.writeString(
      p.resolveSibling("run.tsv"),
      Seq(
        "fixture_id"     -> run.fixtureId,
        "data_dir"       -> run.dataDir,
        "origin"         -> run.origin.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")),
        "interval_sec"   -> run.intervalSec,
        "epochs"         -> run.epochs,
        "horizon_sec"    -> run.intervalSec * run.epochs,
        "window_sec"     -> run.windowSec,
        "wait_sec"       -> run.waitSec,
        "cap_sec"        -> run.capSec,
        "cap_count"      -> run.capCount,
        "attributes"     -> run.computedAttributes.size,
        "target_lag_sec" -> run.targetLagSec,
        "audiences"      ->
          run.audienceRules.map(CdpAudienceRules.names(_).size).getOrElse(run.audiences),
        "merge_policy"          -> run.mergePolicy,
        "activity_cap"          -> run.activityCap,
        "segment_window"        -> run.segmentWindow,
        "segment_complexity"    -> run.segmentComplexity.name,
        "segment_conditions"    -> run.segmentComplexity.conditions,
        "segment_groups"        -> run.segmentComplexity.groups,
        "segment_any_source"    -> run.segmentComplexity.anySource,
        "segment_ref_depth"     -> run.segmentComplexity.refDepth,
        "segment_probe"         -> run.segmentProbe,
        "rule_churn"            -> run.ruleStream.fold(run.ruleChurn.name)(_ => "replay"),
        "rule_adds_per_day"     -> run.ruleChurn.addsPerDay,
        "rule_short_share"      -> run.ruleChurn.shortShare,
        "rule_short_median_sec" -> run.ruleChurn.shortMedianSec,
        "rule_long_median_sec"  -> run.ruleChurn.longMedianSec,
        "rule_edits_per_day"    -> run.ruleChurn.editsPerDay,
        "rule_max_live"         -> run.ruleChurn.maxLive,
        "probes"                -> run.probes,
        "probe_target"          -> run.probeTarget,
        "probe_overlaps"        -> run.probeOverlaps,
        "probe_bg_per_day"      -> run.probeBackgroundPerDay,
        "retention_versions"    -> run.retentionVersions.fold("default")(_.toString),
        "reference"             -> CdpStrategy.reference.name,
        "strategies"            -> strategies.map(_.name).mkString(","),
        "journeys"              -> run.journeys.map(_.journey).mkString(","),
        "sim_cadences"          -> run.simCadences.mkString(",")
      ).map((k, v) => s"${k}\t${v}").mkString("", "\n", "\n") +
        strategies
          .map(s =>
            s"strategy.${s.name}\t${s.level}: ${s.description} (${Seq(
                "events",
                "identity",
                "profiles",
                "attributes",
                "window"
              ).map(a => s"${a} ${CdpBenchSweep.flowOf(s, a)}").mkString(", ")}, stats ${
                if s.lazyStats then
                  "lazy"
                else
                  "eager"
              })"
          )
          .mkString("", "\n", "\n")
    )
    Files.writeString(
      p.resolveSibling("scores.tsv"),
      (
        Seq(
          "strategy\tepoch\ttrue_positive_pairs\tpredicted_pairs\ttruth_pairs\tprecision\trecall\tf1",
          "persons\tcomponents\tsplit_persons\tmerging_components\texact_persons\texact_partition"
        ).mkString("\t") +:
          scores.map(s =>
            f"${s.strategy}\t${s.epoch}\t${s.truePositivePairs}\t${s.predictedPairs}\t${s
                .truthPairs}\t${s.precision}%.4f\t${s.recall}%.4f\t${s.f1}%.4f\t${s.persons}\t${s
                .components}\t${s.splitPersons}\t${s.mergingComponents}\t${s.exactPersons}\t${s
                .exactPartition}"
          )
      ).mkString("", "\n", "\n")
    )
    if audienceRules.nonEmpty then
      write(
        "segment_shapes.tsv",
        "audience\tgroups\tconditions\treferences\tany_source\tquery_chars",
        CdpSegmentQueries
          .shapes(audienceRules, run.clock.lastOption.fold(0L)(_.cutoff), run.segmentWindow)
          .map(x =>
            s"${x.audience}\t${x.groups}\t${x.conditions}\t${x.references}\t${x.anySource}\t${x
                .queryChars}"
          )
      )
    if ruleStream.nonEmpty then
      CdpRuleStream.write(p.resolveSibling("rule_stream.tsv"), ruleStream)
    if ruleStream.nonEmpty then
      CdpChurnReport.writeLifetimes(
        p.resolveSibling("rule_lifetimes.tsv"),
        CdpChurnReport.lifetimes(run, ruleStream, audienceRules, rows, flows)
      )
    if probeStream.nonEmpty then
      CdpProbeStream.write(p.resolveSibling("probe_stream.tsv"), probeStream)
    if probes.nonEmpty then
      write(
        "probes.tsv",
        "strategy\tepoch\tsession\tprobe\tkind\ttarget\taudience\tdetail\trows\tcompile_ms\texecute_ms",
        probes.map(r =>
          f"${r.strategy}\t${r.epoch}\t${r.session}\t${r.probe}\t${r.kind}\t${r.target}\t${r
              .audience}\t${r.detail}\t${r.rows}\t${r.compileMs}%.1f\t${r.executeMs}%.1f"
        )
      )
    if ruleChurn.nonEmpty then
      write(
        "rule_churn.tsv",
        Seq(
          "strategy\tepoch\tadds\tedits\tretires\tunbuilt\tlive\trebuilt",
          "rules_ms\tbackfill_ms\tprep_ms\tstatistics_ms"
        ).mkString("\t"),
        ruleChurn.map(r =>
          Seq(
            r.strategy,
            r.epoch,
            r.adds,
            r.edits,
            r.retires,
            r.unbuilt,
            r.live,
            r.rebuilt,
            r.rulesMs,
            r.backfillMs,
            r.prepMs,
            r.statisticsMs
          ).mkString("\t")
        )
      )
    if segmentCosts.nonEmpty then
      write(
        "segment_cost.tsv",
        Seq(
          "strategy\tepoch\tsegment\tquery_chars\tplan_nodes\tcompile_ms",
          "count_chars\tcount_plan_nodes\tcount_compile_ms\tprobe_ms"
        ).mkString("\t"),
        segmentCosts.map(c =>
          f"${c.strategy}\t${c.epoch}\t${c.segment}\t${c.queryChars}\t${c.planNodes}\t${c
              .compileMs}%.1f\t${c.countChars}\t${c.countPlanNodes}\t${c.countCompileMs}%.1f\t${c
              .probeMs
              .map(ms => f"${ms}%.1f")
              .getOrElse("")}"
        )
      )
    def opt(v: Option[Long]): String = v.map(_.toString).getOrElse("")
    if models.nonEmpty then
      write(
        "models.tsv",
        "strategy\tepoch\tapplication\tmodel\ttable\taction\tms",
        models.map(m =>
          s"${m.strategy}\t${m.epoch}\t${m.application}\t${m.model}\t${m.table}\t${m
              .action
              .describe}\t${m.ms.round}"
        )
      )
    Files.writeString(
      p.resolveSibling("jobs.tsv"),
      CdpJobReport.costsTsv(CdpJobReport.costs(rows, flows))
    )
    Files.writeString(
      p.resolveSibling("flows.tsv"),
      (
        "strategy\tepoch\tstep\tflow\tflow_ms\tstage\tstate\tstage_ms\trows" +:
          flows.flatMap(f =>
            f.stages
              .map(s =>
                s"${f.strategy}\t${f.epoch}\t${f.step}\t${f.flow}\t${f.runMs}\t${s.name}\t${s
                    .state}\t${opt(s.ms)}\t${opt(s.rows)}"
              )
          )
      ).mkString("", "\n", "\n")
    )
    Files.writeString(
      p.resolveSibling("state.tsv"),
      (
        (
          "strategy\tepoch\tarrivals\taccepted\tevents\tdb_bytes\twarehouse_bytes\tdb_version\t" +
            "db_files\tunify_vertices\tunify_edges\tunify_components\tunify_max_component\t" +
            "unify_p99_component\tunify_passes\tunify_incremental\tunify_source_rows\t" +
            "canonical_changed\tpersistent_changed\t" + "unify_ms\tprep_ms\tref_products\t" +
            "ref_campaigns\tref_orders\tscope_profiles\tevent_profiles\treference_profiles\t" +
            "reference_added"
        ) +:
          states.map { m =>
            val u = m.unify
            val r = m.reference
            s"${m.strategy}\t${m.epoch}\t${m.arrivals}\t${m.accepted}\t${m.events}\t${m
                .dbBytes}\t${m.warehouseBytes}\t${m.dbVersion}\t${m.dbFiles}\t${u.vertices}\t${u
                .edges}\t${u.components}\t${u.maxComponent}\t${u.p99Component}\t${u.passes}\t${u
                .incremental}\t${u.sourceRows}\t${u.canonicalChanged}\t${u.persistentChanged}\t${u
                .unifyMs}\t${u.prepMs}\t${r.products}\t${r.campaigns}\t${r.orders}\t${r
                .scopeProfiles}\t${r.eventProfiles}\t${r.referenceProfiles}\t${r.referenceAdded}"
          }
      ).mkString("", "\n", "\n")
    )
    write(
      "metrics.tsv",
      "strategy\tepoch\tstep\tstatus\tcompile_ms\texecute_ms\tcpu_sec\tpeak_heap_mb\tdb_path\tbranch\tdb_version\tafter_restart",
      rows.map(m =>
        f"${m.strategy}\t${m.epoch}\t${m.step}\t${m.status}\t${m.compileMs}%.1f\t${m
            .executeMs}%.1f\t${m.cpuSec}%.3f\t${mb(m.peakHeapBytes)}\t${m.dbPath}\tmain\t${m
            .dbVersion}\t${m.afterRestart}"
      )
    )
    val levels                              = CdpPercentile.levels
    def pct(name: String)                   = levels.map((l, _) => s"${name}_${l}").mkString("\t")
    def pcts(v: IndexedSeq[Double]): String = levels
      .map((_, q) => CdpPercentile.of(v, q).map(x => f"${x}%.1f").getOrElse(""))
      .mkString("\t")
    val fresh = freshness
    write(
      "freshness.tsv",
      s"strategy\tepoch\tstage\tevents\tqueue_sec\tcommit_sec\tmax_lag_sec\ttarget_hit\t${pct(
          "pipeline_lag_sec"
        )}\t${pct("end_to_end_lag_sec")}\tintents\t${pct("reaction_sec")}",
      fresh.map(f =>
        f"${f.strategy}\t${f.epoch}\t${f.stage}\t${f.pipelineLag.size}\t${f.queueSec}%.1f\t${f
            .commitSec - f.cutoff}%.1f\t${f.maxLagSec}%.1f\t${f.targetHit}\t${pcts(
            f.pipelineLag
          )}\t${pcts(f.endToEndLag)}\t${f.reaction.size}\t${pcts(f.reaction)}"
      )
    )
    write(
      "freshness_summary.tsv",
      s"strategy\tstage\tepochs\ttarget_lag_sec\ttarget_hit_rate\tmax_queue_sec\t${pct(
          "pipeline_lag_sec"
        )}\t${pct("end_to_end_lag_sec")}\t${pct("reaction_sec")}",
      fresh
        .groupBy(f => (f.strategy, f.stage))
        .toSeq
        .sortBy((k, _) => (strategies.map(_.name).indexOf(k._1), k._2))
        .map { case ((strategy, stage), fs) =>
          def pooled(g: CdpFreshness => IndexedSeq[Double]) = fs.flatMap(g).sorted.toIndexedSeq
          val hit = fs.count(_.targetHit).toDouble / fs.size
          f"${strategy}\t${stage}\t${fs.size}\t${run.targetLagSec}\t${hit}%.3f\t${fs
              .map(_.queueSec)
              .max}%.1f\t${pcts(pooled(_.pipelineLag))}\t${pcts(pooled(_.endToEndLag))}\t${pcts(
              pooled(_.reaction)
            )}"
        }
    )
    write(
      "maintenance.tsv",
      "strategy\tepoch\tstep\tapplication\ttable\trefresh_action\trows_inserted\trows_deleted\trows_carried\trows_total\tstate_bytes\tversions\tstep_cpu_sec\tstep_peak_heap_mb",
      maintenance.map(m =>
        f"${m.strategy}\t${m.epoch}\t${m.step}\t${m.application}\t${m.table}\t${m
            .refreshAction}\t${m.rowsInserted}\t${m.rowsDeleted}\t${m.rowsCarried}\t${m
            .rowsTotal}\t${m.stateBytes}\t${m.versions}\t${m.cpuSec}%.3f\t${mb(m.peakHeapBytes)}"
      )
    )
    p

  end writeMetrics

  /** Write every measurement the arms of a run collected; see the other `writeMetrics` */
  def writeMetrics(
      runId: String,
      run: CdpRun,
      arms: Seq[CdpBenchArm],
      scores: Seq[CdpIdentityScore]
  ): Path = writeMetrics(
    runId,
    run,
    arms.map(_.strategy),
    arms.flatMap(_.metrics),
    scores,
    arms.flatMap(_.flowMetrics),
    arms.flatMap(_.stateMetrics),
    arms.flatMap(_.freshness),
    arms.flatMap(_.maintenance),
    arms.headOption.map(_.initialRules).getOrElse(Nil),
    arms.flatMap(_.segmentCosts),
    arms.flatMap(_.ruleChurnRows).filter(_ => arms.exists(_.ruleStream.nonEmpty)),
    arms.headOption.map(_.ruleStream).getOrElse(Nil),
    arms.flatMap(_.probeRows),
    arms.headOption.map(_.probeStream).getOrElse(Nil),
    arms.flatMap(_.modelMetrics)
  )

  private def mb(bytes: Long): String = f"${bytes / 1048576.0}%.1f"

end CdpBenchArm

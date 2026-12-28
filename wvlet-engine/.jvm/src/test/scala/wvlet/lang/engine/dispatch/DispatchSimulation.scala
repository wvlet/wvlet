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
package wvlet.lang.engine.dispatch

import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.ResourceUsage

import scala.collection.mutable
import scala.util.Random

/**
  * What the engines of a simulated workload do.
  *
  * @param noise
  *   The standard deviation of the logarithm of a run's time
  * @param statisticsError
  *   The same of the factor by which a template's input is misjudged
  * @param ruleError
  *   The same of the factor by which the rule without history misjudges an engine
  * @param growth
  *   How many times larger the inputs are at the end than at the start
  * @param longRuns
  *   The part of the runs that take ten times as long
  * @param change
  *   Whether half of the templates change their time on each engine halfway
  * @param memoryLimit
  *   The largest input in bytes that the local engine has the memory for
  */
case class SimulatedWorkload(
    name: String,
    templates: Int = 60,
    queries: Int = 4000,
    noise: Double = 0.1,
    statisticsError: Double = 0,
    ruleError: Double = 0,
    growth: Double = 1,
    longRuns: Double = 0,
    change: Boolean = false,
    memoryLimit: Double = Double.MaxValue,
    engines: Seq[SimulatedEngine] = SimulatedEngine.localAndCluster,
    skew: Double = 1
)

/**
  * An engine that takes `startMillis`, and then `millisPerGB` times the size of the input times
  * what is special about a template there
  */
case class SimulatedEngine(engine: QueryEngine, startMillis: Double, millisPerGB: Double)

object SimulatedEngine:
  val localAndCluster: Seq[SimulatedEngine] = Seq(
    SimulatedEngine(QueryEngine.Local, 20, 400),
    SimulatedEngine(QueryEngine.Cluster, 750, 250)
  )

  val four: Seq[SimulatedEngine] =
    localAndCluster ++
      Seq(
        SimulatedEngine(QueryEngine.sql("trino", "t"), 400, 300),
        SimulatedEngine(QueryEngine.sql("hive", "h"), 15000, 200)
      )

/**
  * The expected times of the queries from the fourth run of their template on
  *
  * @param best
  *   Of the fastest engine of each query
  * @param single
  *   Of each engine if it ran all queries
  * @param regressions
  *   The queries in steady state that are expected to take over 1.2 times the default engine's time
  *   plus one second
  * @param repeatedFailures
  *   The queries that ran out of memory where their last run did
  */
case class SimulationResult(
    chosen: Double,
    best: Double,
    single: Map[QueryEngine, Double],
    regressions: Int,
    repeatedFailures: Int,
    failures: Int,
    firstRuns: Double,
    firstRunsDefault: Double
):
  def overBest: Double   = chosen / best
  def overSingle: Double = chosen / single.values.min

/** Runs a policy against simulated engines, whose true times it doesn't see */
object DispatchSimulation:
  private val GB = 1e9

  // 4000 queries take two months, so that failures and runs become too old
  private val minutesApart = 20

  private case class Template(id: Int, bytes: Double, factors: Map[QueryEngine, Double]):
    val features: PlanFeatures = PlanFeatures(
      scans = 1 + id  % 5,
      joins = id      % 5,
      aggregates = id % 2
    )

  def run(w: SimulatedWorkload, seed: Long, policy: DispatchPolicy): SimulationResult =
    val random                              = Random(seed)
    def spread(sigma: Double): Double       = math.exp(random.nextGaussian() * sigma)
    def factors(): Map[QueryEngine, Double] = w.engines.map(e => e.engine -> spread(0.7)).toMap
    val templates                           = (0 until w.templates).map(i =>
      // From tens of megabytes to a hundred gigabytes
      Template(i, math.pow(10, -2 + 4 * random.nextDouble()) * GB, factors())
    )
    val later = templates.map(t =>
      if random.nextBoolean() then
        factors()
      else
        t.factors
    )
    val ruleErrors  = w.engines.map(e => e.engine -> spread(w.ruleError)).toMap
    val misjudge    = templates.map(_ => spread(w.statisticsError))
    val weights     = templates.map(t => 1 / math.pow(t.id + 1, w.skew)).scanLeft(0.0)(_ + _).tail
    val history     = mutable.Map.empty[Int, List[PastRun]].withDefaultValue(Nil)
    val counts      = mutable.Map.empty[Int, Int].withDefaultValue(0)
    val sinceChange = mutable.Map.empty[Int, Int].withDefaultValue(0)
    val single      = mutable.Map.empty[QueryEngine, Double].withDefaultValue(0.0)
    val default     = w.engines.head
    var (chosen, best, first, firstDefault) = (0.0, 0.0, 0.0, 0.0)
    var (regressions, repeated, failures)   = (0, 0, 0)

    (0 until w.queries).foreach { i =>
      val at      = random.nextDouble() * weights.last
      val t       = templates(weights.indexWhere(_ >= at))
      val changed = w.change && i > w.queries / 2
      val bytes   = t.bytes * math.pow(w.growth, i.toDouble / w.queries) * spread(0.1)
      def expected(e: SimulatedEngine): Double =
        val own =
          if changed then
            later(t.id)(e.engine)
          else
            t.factors(e.engine)
        e.startMillis + bytes / GB * e.millisPerGB * own
      def fails(e: SimulatedEngine) = e.engine == QueryEngine.Local && bytes > w.memoryLimit
      val features                  = t
        .features
        .withInputBytes((bytes * misjudge(t.id) * spread(w.statisticsError / 4)).toLong.max(1))
      val runs   = history(t.id)
      val choice = policy.choose(
        DispatchRequest(
          default.engine,
          w.engines
            .map(e =>
              EngineCandidate(
                e.engine,
                Some(
                  (e.startMillis + features.inputBytes.get / GB * e.millisPerGB) *
                    ruleErrors(e.engine)
                ),
                e.startMillis
              )
            ),
          features,
          runs,
          history.iterator.filter(_._1 != t.id).flatMap(_._2.take(3)).toSeq,
          now = i * minutesApart * 60000L
        )
      )
      val engine = w.engines.find(_.engine == choice.engine).get
      val failed = fails(engine)
      val long   =
        if random.nextDouble() < w.longRuns then
          10
        else
          1
      val took = expected(engine) * spread(w.noise) * long
      counts(t.id) += 1
      val run = PastRun(
        engine.engine,
        if failed then
          QueryOutcome.OUT_OF_MEMORY
        else
          QueryOutcome.FINISHED
        ,
        counts(t.id),
        i * minutesApart * 60000L,
        Some(took.toLong),
        features,
        ResourceUsage(peakMemoryBytes = Some((bytes / 2).toLong))
      )
      // As much as the policy needs
      history(t.id) = (run :: runs)
        .groupBy(_.engine)
        .values
        .flatMap(_.take(10))
        .toList
        .sortBy(-_.number)
      if failed then
        failures += 1
        if runs.headOption.exists(r => r.engine == engine.engine && r.isEngineFailure) then
          repeated += 1
      if changed then
        sinceChange(t.id) += 1
      if counts(t.id) > 3 then
        // A failed query has to run again elsewhere
        def cost(e: SimulatedEngine): Double =
          if fails(e) then
            expected(e) + w.engines.filterNot(fails).map(expected).min
          else
            expected(e)
        chosen += cost(engine)
        best += w.engines.map(cost).min
        w.engines.foreach(e => single(e.engine) += cost(e))
        // Neither trials nor the first runs after a change
        val isSteady = counts(t.id) > w.engines.size + 1 && (!changed || sinceChange(t.id) > 5)
        // After running out of memory, the default engine is avoided even if it would finish
        val isAvoiding = runs.exists(r => r.engine == default.engine && r.isEngineFailure)
        if isSteady && !isAvoiding && cost(engine) > cost(default) * 1.2 + 1000 then
          regressions += 1
      else
        first += expected(engine)
        firstDefault += expected(default)
    }
    SimulationResult(
      chosen,
      best,
      single.toMap,
      regressions,
      repeated,
      failures,
      first,
      firstDefault
    )

  end run

end DispatchSimulation

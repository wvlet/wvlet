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

import scala.concurrent.duration.*

extension (r: PastRun)
  /** Its time, if it tells how long the query takes on this engine */
  private[dispatch] def finishedMillis: Option[Double] =
    if r.outcome == QueryOutcome.FINISHED then
      r.wallMillis.map(_.toDouble.max(1))
    else
      None

  /**
    * Whether the engine gave up on the query. A query that failed for its data or was canceled says
    * nothing about its engine
    */
  private[dispatch] def isEngineFailure: Boolean =
    r.outcome == QueryOutcome.OUT_OF_MEMORY || r.outcome == QueryOutcome.TIMED_OUT

/**
  * An engine that can run the query with the same result.
  *
  * @param estimatedMillis
  *   The time that a rule without history expects, such as that of mode selection
  * @param startMillis
  *   The part of its time that doesn't grow with the input
  * @param memoryLimitBytes
  *   The most memory a query may use there
  * @param waitMillis
  *   What it waits for now before it starts, such as the first worker of a cluster. Neither past
  *   runs nor `estimatedMillis` include it
  */
case class EngineCandidate(
    engine: QueryEngine,
    estimatedMillis: Option[Double] = None,
    startMillis: Double = 0,
    memoryLimitBytes: Option[Long] = None,
    waitMillis: Double = 0
):
  /** How many times longer a run took than expected, apart from the start, which stays the same */
  private[dispatch] def workFactor(millis: Double, expected: Double): Double =
    val factor =
      if expected > startMillis then
        math.max(0, millis - startMillis) / (expected - startMillis)
      else
        millis / expected
    factor.max(1.0 / DispatchPolicy.maxCorrection).min(DispatchPolicy.maxCorrection)

  /** An expected time for a query whose work takes `factor` times longer than expected */
  private[dispatch] def corrected(expected: Double, factor: Double): Double =
    val start = math.min(startMillis, expected)
    start + (expected - start) * factor

end EngineCandidate

/**
  * What [[DispatchPolicy]] chooses from.
  *
  * @param default
  *   The engine that runs the query without history. It must be one of `candidates`
  * @param runs
  *   The runs of the query's template, in any order: at least the latest `DispatchOptions.window`
  *   on each engine
  * @param similar
  *   Runs of other templates that the user may learn from
  * @param now
  *   Epoch milliseconds
  * @param tried
  *   Engines that ran the query, also in runs that tell nothing about one engine and aren't among
  *   `runs`. A trial isn't repeated there
  */
case class DispatchRequest(
    default: QueryEngine,
    candidates: Seq[EngineCandidate],
    features: PlanFeatures,
    runs: Seq[PastRun],
    similar: Seq[PastRun],
    now: Long,
    tried: Set[QueryEngine] = Set.empty
)

/** Where a prediction comes from */
enum PredictionBasis:
  /** Past runs of the template on the engine */
  case OwnRuns

  /** Runs of queries with similar plans on the engine */
  case SimilarQueries

  /** The rule without history */
  case Estimate

/**
  * What a query is expected to take on an engine: the middle of its runs, and what all but a tenth
  * of them stay below. CPU time and memory are predicted on their own, since they repeat more
  * closely than the time
  *
  * @param runs
  *   How many runs it is from
  * @param latestMillis
  *   The latest of them, if they are the template's own
  */
case class EnginePrediction(
    engine: QueryEngine,
    basis: PredictionBasis,
    millis: Double,
    highMillis: Double,
    cpuNanos: Option[Double] = None,
    peakMemoryBytes: Option[Double] = None,
    runs: Int = 0,
    latestMillis: Option[Double] = None
)

/** Why [[DispatchPolicy]] chose an engine */
enum DispatchReason(val text: String):
  case OnlyEngine      extends DispatchReason("no other engine can run the query")
  case NoHistory       extends DispatchReason("no past runs to learn from")
  case NoClearGain     extends DispatchReason("no other engine is clearly faster")
  case Faster          extends DispatchReason("faster in past runs")
  case PredictedFaster extends DispatchReason("similar queries are faster there")
  case AvoidsFailure
      extends DispatchReason("the query ran out of memory or time on the default engine")

  case AllFailed
      extends DispatchReason("every engine ran out of memory or time, this one least recently")

  case Trial   extends DispatchReason("a trial run, to compare the engines")
  case Refresh extends DispatchReason("a trial run, since the last comparison is old")

/** The engine of a query, why, and what was known of the engines */
case class DispatchChoice(
    engine: QueryEngine,
    reason: DispatchReason,
    predictions: Seq[EnginePrediction] = Nil
):
  /** One line for `explain` and the query's details */
  def explain: String =
    val times = predictions.map { p =>
      val from =
        p.basis match
          case PredictionBasis.OwnRuns =>
            if p.runs == 1 then
              "1 run"
            else
              s"${p.runs} runs"
          case PredictionBasis.SimilarQueries =>
            "similar queries"
          case PredictionBasis.Estimate =>
            "estimate"
      f"${p.engine} ${p.millis}%.0f ms (${from})"
    }
    val known =
      if times.isEmpty then
        ""
      else
        times.mkString("; ", ", ", "")
    s"${engine}: ${reason.text}${known}"

/**
  * How [[DispatchPolicy]] weighs past runs.
  *
  * @param trials
  *   Whether a query may run on another engine than the best known, to learn how long it takes
  *   there. Such a run is the only run of the query, never a second one
  * @param trialRuns
  *   The first runs of a template, of which those after the first may be trials
  * @param trialBand
  *   A trial isn't made when the engine is expected to take more than this many times the default
  * @param minGainMillis
  *   The least time that another engine must save
  * @param margin
  *   The least part of the default engine's time that another one must save
  * @param coldMargin
  *   The same for an engine that has never run the template
  * @param refreshRuns
  *   After this many runs on another engine, the default one is compared again if it was about as
  *   fast, and after more if it was slower
  * @param window
  *   How many of the latest runs on an engine count
  * @param maxAge
  *   Older runs don't count
  * @param failureAge
  *   How long an engine is avoided at least after its first failure. Each further one doubles it
  */
case class DispatchOptions(
    trials: Boolean = false,
    trialRuns: Int = 3,
    trialBand: Double = 3.0,
    minGainMillis: Double = 50,
    margin: Double = 0.1,
    coldMargin: Double = 0.5,
    refreshRuns: Int = 20,
    window: Int = 10,
    maxAge: FiniteDuration = 60.days,
    failureAge: FiniteDuration = 30.days
):
  def withTrials(b: Boolean): DispatchOptions            = copy(trials = b)
  def withTrialRuns(n: Int): DispatchOptions             = copy(trialRuns = n)
  def withTrialBand(band: Double): DispatchOptions       = copy(trialBand = band)
  def withMinGainMillis(ms: Double): DispatchOptions     = copy(minGainMillis = ms)
  def withMargin(m: Double): DispatchOptions             = copy(margin = m)
  def withColdMargin(m: Double): DispatchOptions         = copy(coldMargin = m)
  def withRefreshRuns(n: Int): DispatchOptions           = copy(refreshRuns = n)
  def withWindow(n: Int): DispatchOptions                = copy(window = n)
  def withMaxAge(d: FiniteDuration): DispatchOptions     = copy(maxAge = d)
  def withFailureAge(d: FiniteDuration): DispatchOptions = copy(failureAge = d)

/**
  * Chooses the engine of a query from past runs (`design/distributed.md`, Learned choices). It
  * reads no clock, file, or random number, so that simulated histories can test it
  */
class DispatchPolicy(options: DispatchOptions = DispatchOptions()):
  import DispatchPolicy.*

  /**
    * One of the candidates, for any history and whatever its order. Without
    * [[DispatchOptions.trials]] a query leaves the default engine only for a predicted gain or
    * after a failure, and returns to it at times to compare the two again
    */
  def choose(q: DispatchRequest): DispatchChoice =
    val runs = q
      .runs
      .filter(r => q.now - r.endedAt <= options.maxAge.toMillis)
      .sortBy(r => (-r.number, -r.endedAt, r.wallMillis, r.engine.toString))
    val failed    = q.candidates.filter(c => isAvoided(c.engine, runs, q))
    val allowed   = q.candidates.filterNot(failed.contains)
    val predicted = allowed.flatMap(c => predict(c, runs, q).map(waiting(_, c))).sortBy(_.millis)
    // Only a run can tell their time, which may be many times the default's. So they are tried
    // only when no estimate tells which engine is worth it, and once, also if the query failed
    val unpredicted =
      if q.candidates.exists(_.estimatedMillis.isDefined) then
        Nil
      else
        allowed.map(_.engine).filterNot(e => predicted.exists(_.engine == e) || wasTried(e, q))
    def choice(engine: QueryEngine, reason: DispatchReason) = DispatchChoice(
      engine,
      reason,
      predicted
    )

    if q.candidates.size <= 1 then
      choice(q.default, DispatchReason.OnlyEngine)
    else if allowed.isEmpty then
      val oldest = failed.minBy(c =>
        runs.find(r => r.engine == c.engine && r.isEngineFailure).fold(0L)(_.endedAt)
      )
      choice(oldest.engine, DispatchReason.AllFailed)
    else if failed.exists(_.engine == q.default) then
      predicted.find(_.basis == PredictionBasis.OwnRuns) match
        case Some(p) =>
          // The best of the others takes the place of the default engine
          val c = compare(
            p,
            predicted.filterNot(_.engine == p.engine),
            unpredicted,
            runs,
            q,
            choice
          )
          if c.reason == DispatchReason.NoClearGain then
            c.copy(reason = DispatchReason.AvoidsFailure)
          else
            c
        case None =>
          choice(
            predicted.headOption.fold(allowed.head.engine)(_.engine),
            DispatchReason.AvoidsFailure
          )
    else
      predicted.find(_.engine == q.default) match
        case Some(d) if d.basis == PredictionBasis.OwnRuns =>
          compare(d, predicted.filterNot(_.engine == q.default), unpredicted, runs, q, choice)
        case d =>
          // The default engine hasn't run the template, but others may have
          coldChoice(d.map(uncorrected(_, q)), predicted.filterNot(_.engine == q.default), q) match
            case Some(p) =>
              choice(p.engine, DispatchReason.PredictedFaster)
            case None =>
              choice(q.default, DispatchReason.NoHistory)
    end if

  end choose

  private def compare(
      default: EnginePrediction,
      others: Seq[EnginePrediction],
      unpredicted: Seq[QueryEngine],
      runs: Seq[PastRun],
      q: DispatchRequest,
      choice: (QueryEngine, DispatchReason) => DispatchChoice
  ): DispatchChoice =
    val (known, cold) = others.partition(_.basis == PredictionBasis.OwnRuns)
    val faster        = known
      .filter(p => fitsMemory(p, q) && isFaster(p, default, runs))
      .minByOption(_.millis)
    val best         = faster.getOrElse(default)
    val isTrialWorth = options.trials && best.millis >= options.minGainMillis * 2
    val trial        =
      if !isTrialWorth then
        None
      else
        val isEarly = runs.head.number < options.trialRuns
        Option
          .when(isEarly)(
            surprising(default +: known, q).orElse(
              untried(best, cold.filterNot(p => q.tried.contains(p.engine)), q)
            )
          )
          .flatten
          .map(_.engine)
          // Later, only if the query takes longer than another engine may need to start
          .orElse(unpredicted.headOption.filter(_ => isEarly || best.millis >= lateTrialMillis))
    trial match
      case Some(engine) =>
        choice(engine, DispatchReason.Trial)
      case None =>
        val old = (default +: known)
          .filter(p => p.engine != best.engine && fitsMemory(p, q))
          // Another engine than the default one only if it was about as fast as that
          .filter(p =>
            p.engine == default.engine || isTrialWorth && p.millis <= default.millis * 1.1
          )
          .filter(p => isOld(p, best, runs) || hasBecomeFaster(p, best))
          .minByOption(_.millis)
        old match
          case Some(p) =>
            choice(p.engine, DispatchReason.Refresh)
          case None if faster.isDefined =>
            choice(best.engine, DispatchReason.Faster)
          case None =>
            choice(default.engine, DispatchReason.NoClearGain)

  end compare

  private def wasTried(engine: QueryEngine, q: DispatchRequest): Boolean =
    q.tried.contains(engine) || q.runs.exists(_.engine == engine)

  /** An untried engine that may be faster than the best known one, by its prediction or the rule */
  private def untried(
      best: EnginePrediction,
      cold: Seq[EnginePrediction],
      q: DispatchRequest
  ): Option[EnginePrediction] =
    def candidate(engine: QueryEngine) = q
      .candidates
      .find(c => c.engine == engine && c.estimatedMillis.exists(_ > 0))
    def byRule(p: EnginePrediction): Option[Double] =
      for
        a <- candidate(p.engine)
        b <- candidate(best.engine)
      yield a.waitMillis +
        a.corrected(
          a.estimatedMillis.get,
          b.workFactor(best.millis - b.waitMillis, b.estimatedMillis.get)
        )
    cold
      .filter(fitsMemory(_, q))
      .map(p => p -> byRule(p).fold(p.millis)(math.min(_, p.millis)))
      .filter(_._2 <= best.millis * options.trialBand)
      .minByOption(_._2)
      .map(_._1)

  /**
    * An engine whose only run is far from what the other engines' runs make expect. It may have
    * been an unusual run, such as one beside other heavy work, so the query runs there once more
    */
  private def surprising(
      known: Seq[EnginePrediction],
      q: DispatchRequest
  ): Option[EnginePrediction] =
    // How much slower each run was than the rule expects
    val factors =
      for
        p        <- known
        c        <- q.candidates.find(_.engine == p.engine)
        expected <- c.estimatedMillis
      yield p -> (p.millis - c.waitMillis) / expected.max(1)
    if factors.size < 2 then
      None
    else
      val (slowest, high) = factors.maxBy(_._2)
      val low             = factors.map(_._2).min
      Option.when(slowest.runs == 1 && high / low >= surprise)(slowest)

  /** Whether `p` last ran the query so long ago that it is time to compare it again */
  private def isOld(p: EnginePrediction, best: EnginePrediction, runs: Seq[PastRun]): Boolean =
    val since = runs.head.number - runs.find(_.engine == p.engine).fold(0L)(_.number)
    if p.millis < best.millis then
      // Mostly faster, but left for its slow runs
      since >= options.refreshRuns / 2
    else
      // The slower the engine, and the better it is known, the later
      since >= options.refreshRuns * (p.millis / best.millis) * math.max(1, p.runs / 2.0)

  /** Whether the latest run of `p`, against the earlier ones, was faster than the best engine */
  private def hasBecomeFaster(p: EnginePrediction, best: EnginePrediction): Boolean = p
    .latestMillis
    .exists(ms => ms * regimeFactor < p.millis && ms < best.millis)

  /**
    * The time of the default engine without what other engines' runs of the template tell. One that
    * was wrongly expected to be faster would otherwise make the default engine look slow too
    */
  private def uncorrected(p: EnginePrediction, q: DispatchRequest): EnginePrediction = q
    .candidates
    .find(_.engine == p.engine)
    .flatMap(c => fromSimilar(c, q).map(waiting(_, c)))
    .filter(_.millis < p.millis)
    .getOrElse(p)

  private def fitsMemory(p: EnginePrediction, q: DispatchRequest): Boolean =
    val limit = q.candidates.find(_.engine == p.engine).flatMap(_.memoryLimitBytes)
    !p.peakMemoryBytes.exists(m => limit.exists(m > _))

  /**
    * Whether `p` saves enough to leave the default engine, also in its slower runs. Once it is
    * where the query runs, a smaller gain is enough to stay, so that noise doesn't move it back
    */
  private def isFaster(
      p: EnginePrediction,
      default: EnginePrediction,
      runs: Seq[PastRun]
  ): Boolean =
    val expected = (p.millis * 2 + p.highMillis) / 3
    if runs.headOption.exists(_.engine == p.engine) && p.runs >= 2 then
      expected < default.millis
    else
      default.millis - expected >= math.max(options.minGainMillis, default.millis * options.margin)

  /** An engine that similar queries or earlier runs show to be much faster */
  private def coldChoice(
      default: Option[EnginePrediction],
      others: Seq[EnginePrediction],
      q: DispatchRequest
  ): Option[EnginePrediction] = default.flatMap { d =>
    others
      .filter(p => p.basis != PredictionBasis.Estimate && d.basis != PredictionBasis.Estimate)
      .filter(fitsMemory(_, q))
      .filter { p =>
        d.millis - p.highMillis >= math.max(options.minGainMillis, d.millis * options.coldMargin)
      }
      .minByOption(_.millis)
  }

  /**
    * Whether the engine gave up on the query and hasn't finished it since on an input of that size.
    * It is always avoided right after that, and then for some time and some runs, unless the input
    * is much smaller now
    */
  private def isAvoided(engine: QueryEngine, runs: Seq[PastRun], q: DispatchRequest): Boolean =
    val own                   = runs.filter(_.engine == engine)
    def isCleared(f: PastRun) = own.exists(r =>
      r.number > f.number && r.outcome == QueryOutcome.FINISHED &&
        growth(f.features, r.features).forall(_ > 0.5)
    )
    val failures = own.filter(r => r.isEngineFailure && !isCleared(r))
    failures
      .headOption
      .exists { last =>
        // The last run that tells anything about its engine
        val isLatest = runs
          .find(r => r.isEngineFailure || r.outcome == QueryOutcome.FINISHED)
          .contains(last)
        val age      = options.failureAge.toMillis.toDouble * math.pow(2, failures.size - 1)
        val isRecent =
          q.now - last.endedAt <= age || runs.head.number - last.number < runsAfterFailure
        val smaller = growth(last.features, q.features).exists(_ <= 0.5)
        isLatest || isRecent && !smaller
      }

  private def predict(
      c: EngineCandidate,
      runs: Seq[PastRun],
      q: DispatchRequest
  ): Option[EnginePrediction] = fromOwnRuns(c, runs, q).orElse {
    // How much slower or faster the template is than others on the engine that ran it
    val known =
      q.candidates
        .filter(_.engine != c.engine)
        .flatMap(k => fromOwnRuns(k, runs, q).map(k -> _))
        .sortBy(-_._2.runs)
        .headOption
    def corrected(p: EnginePrediction, of: EngineCandidate => Option[EnginePrediction]) =
      val factor = known
        .flatMap((k, own) => of(k).map(p => k.workFactor(own.millis, p.millis)))
        .getOrElse(1.0)
      p.copy(millis = c.corrected(p.millis, factor), highMillis = c.corrected(p.highMillis, factor))
    fromSimilar(c, q)
      .map(corrected(_, fromSimilar(_, q)))
      .orElse(fromEstimate(c).map(corrected(_, fromEstimate)))
  }

  private def waiting(p: EnginePrediction, c: EngineCandidate): EnginePrediction = p.copy(
    millis = p.millis + c.waitMillis,
    highMillis = p.highMillis + c.waitMillis,
    latestMillis = p.latestMillis.map(_ + c.waitMillis)
  )

  private def fromOwnRuns(
      c: EngineCandidate,
      runs: Seq[PastRun],
      q: DispatchRequest
  ): Option[EnginePrediction] =
    val own = runs
      .filter(r => r.engine == c.engine && r.finishedMillis.isDefined)
      .take(options.window)
    val times = own.map(r => scaled(r.finishedMillis.get, c.startMillis, r.features, q.features))
    val since = sameRegime(times)
    if since.isEmpty then
      None
    else
      def of(f: ResourceUsage => Option[Long]): Option[Double] =
        val xs = own.flatMap(r =>
          f(r.resources).map(n => scaled(n.toDouble, 0, r.features, q.features))
        )
        Option.when(xs.nonEmpty)(quantile(xs, 0.5))
      // Of two runs the faster one: an unusual run takes longer, not shorter
      val sorted = since.sorted
      val middle = sorted((sorted.size - 1) / 2)
      // One unusual run of a few, or two of ten, aren't how much they vary, but more are
      val unusual =
        if sorted.size >= 8 then
          2
        else if sorted.size >= 3 then
          1
        else
          0
      val slow = sorted(sorted.size - 1 - unusual)
      val high = math.max(slow, middle * (1 + unknownSpread / since.size))
      Some(
        EnginePrediction(
          c.engine,
          PredictionBasis.OwnRuns,
          middle,
          high,
          of(_.cpuNanos),
          of(_.peakMemoryBytes),
          since.size,
          since.headOption
        )
      )
    end if

  end fromOwnRuns

  private def fromSimilar(c: EngineCandidate, q: DispatchRequest): Option[EnginePrediction] =
    val near = q
      .similar
      .filter(r => r.engine == c.engine && r.finishedMillis.isDefined)
      .flatMap(r => distance(r.features, q.features).filter(_ <= maxDistance).map(_ -> r))
      .sortBy((d, r) => (d, -r.endedAt, r.wallMillis))
      .take(neighbors)
      .map(_._2)
    Option.when(near.size >= minNeighbors) {
      val times = near.map(r => scaled(r.finishedMillis.get, c.startMillis, r.features, q.features))
      val memory = near.flatMap(r =>
        r.resources.peakMemoryBytes.map(n => scaled(n.toDouble, 0, r.features, q.features))
      )
      EnginePrediction(
        c.engine,
        PredictionBasis.SimilarQueries,
        quantile(times, 0.5),
        quantile(times, 0.9),
        peakMemoryBytes = Option.when(memory.nonEmpty)(quantile(memory, 0.9)),
        runs = near.size
      )
    }

  private def fromEstimate(c: EngineCandidate): Option[EnginePrediction] = c
    .estimatedMillis
    .map(ms => EnginePrediction(c.engine, PredictionBasis.Estimate, ms.max(1), ms.max(1)))

end DispatchPolicy

object DispatchPolicy:
  // An engine that failed isn't tried again before the query ran this often elsewhere
  private val runsAfterFailure = 5

  // Of the runs of similar queries
  private val neighbors    = 9
  private val minNeighbors = 5
  private val maxDistance  = 3.0

  // How far one template may be from what others of its kind take
  private[dispatch] val maxCorrection = 10.0

  // One engine's run that took this many times longer than another's, relative to the rule's estimates
  private val surprise = 3.0

  // Another engine may need this long to start, which a shorter query can't win back
  private val lateTrialMillis = 1000.0

  // The spread of one run, relative to it. That of n runs is assumed to be an n-th of it
  private val unknownSpread = 0.25

  // Runs that differ by more than this from those before them are a new state of the engine or data
  private val regimeFactor = 1.6

  /** How many times larger the input of `to` is than that of `from` */
  private def growth(from: PlanFeatures, to: PlanFeatures): Option[Double] =
    for
      a <- from.inputBytes
      b <- to.inputBytes
      if a > 0 && b > 0
    yield b.toDouble / a

  /** `value` of a run on the input `from`, for the input `to`. The part `fixed` doesn't grow */
  private def scaled(value: Double, fixed: Double, from: PlanFeatures, to: PlanFeatures): Double =
    growth(from, to).fold(value) { g =>
      val start = math.min(fixed, value)
      start + (value - start) * g
    }

  /**
    * The latest of `values`, newest first, as far as they are of one kind: once three in a row are
    * all above or all below what the ones before them were, the older ones no longer count. One or
    * two unusual runs don't end them
    */
  private def sameRegime(values: Seq[Double]): Seq[Double] =
    if values.size < 5 then
      values
    else
      val (latest, before) = values.splitAt(3)
      val middle           = quantile(before, 0.5)
      if latest.forall(_ > middle * regimeFactor) || latest.forall(_ < middle / regimeFactor) then
        latest
      else
        values

  private def quantile(values: Seq[Double], p: Double): Double =
    val sorted = values.sorted.toIndexedSeq
    val at     = p * (sorted.size - 1)
    val low    = at.toInt
    val high   = math.min(low + 1, sorted.size - 1)
    sorted(low) + (sorted(high) - sorted(low)) * (at - low)

  /** How different two plans are. None if the size of their input isn't known */
  private def distance(a: PlanFeatures, b: PlanFeatures): Option[Double] = growth(a, b).map { g =>
    math.abs(math.log(g) / math.log(2)) / 2 + math.abs(a.joins - b.joins) +
      math.abs(a.aggregates - b.aggregates) * 0.5 + math.abs(a.windows - b.windows) +
      math.abs(a.sorts - b.sorts) * 0.25 + math.abs(a.scans - b.scans) * 0.25
  }

end DispatchPolicy

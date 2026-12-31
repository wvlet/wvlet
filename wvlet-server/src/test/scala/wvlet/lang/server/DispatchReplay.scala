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
package wvlet.lang.server

import wvlet.lang.api.v1.query.PastRun
import wvlet.lang.api.v1.query.PlanFeatures
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.engine.dispatch.DispatchOptions
import wvlet.lang.engine.dispatch.DispatchPolicy
import wvlet.lang.engine.dispatch.DispatchRequest
import wvlet.lang.engine.dispatch.EngineCandidate
import wvlet.lang.engine.distributed.InputSize
import wvlet.lang.engine.distributed.ModeOptions
import wvlet.lang.engine.distributed.ModeSelector
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Random

/**
  * One measured run of [[DispatchBench]].
  *
  * @param template
  *   The query and its scale, such as `tpch-10/q3`. Its runs differ in `params` only
  * @param rows
  *   A hash of the result, which tells the engines apart that return other rows; None on a failure
  * @param limited
  *   Whether it was stopped at the benchmark's time limit, so that it would have taken longer
  */
case class MeasuredRun(
    template: String,
    params: String,
    engine: String,
    round: Int,
    usage: QueryUsage,
    rows: Option[String] = None,
    limited: Boolean = false,
    error: Option[String] = None
):
  def millis: Double    = usage.wallMillis.getOrElse(0L).toDouble
  def finished: Boolean = usage.outcome == QueryOutcome.FINISHED

object MeasuredRun:
  private val weaver = Weaver.of[MeasuredRun]

  def toJson(r: MeasuredRun): String = weaver.toJson(r)

  def read(files: Seq[Path]): Seq[MeasuredRun] = files
    .flatMap(f => Files.readAllLines(f).asScala)
    .filter(_.nonEmpty)
    .map(weaver.fromJson(_))

/**
  * The times of one policy over an arrival order, from the fourth run of each template on.
  *
  * @param regressions
  *   Queries that took over 1.2 times the default engine's mean time plus one second
  * @param repeatedFailures
  *   Queries that ran out of memory or time where their template's last run did
  * @param earlyMillis
  *   The time of the first three runs of each template, which the other numbers leave out
  */
case class ReplayResult(
    policy: String,
    millis: Double,
    bestMillis: Double,
    queries: Int,
    regressions: Int = 0,
    failures: Int = 0,
    repeatedFailures: Int = 0,
    engines: Map[String, Int] = Map.empty,
    earlyMillis: Double = 0,
    earlyBestMillis: Double = 0
):
  def overBest: Double = millis / bestMillis

/** A run that took over 1.2 times the default engine's time plus one second, and why it was made */
case class SlowChoice(
    policy: String,
    template: String,
    params: String,
    run: Int,
    engine: String,
    millis: Double,
    defaultMillis: Double,
    reason: String
)

/**
  * Runs policies over measured runs, without the engines. Each arrival takes one of the measured
  * times of its query on the engine that the policy chose; a failure costs its time and a run
  * elsewhere.
  *
  * An engine that can't run a query, or returns other rows than the default engine, is no candidate
  * for its template.
  */
class DispatchReplay(
    measured: Seq[MeasuredRun],
    default: String,
    threads: Int = 20,
    clusterThreads: Int = 40,
    options: DispatchOptions = DispatchOptions()
):
  private type Query = (String, String)

  private def isEngineFailure(r: MeasuredRun): Boolean =
    r.limited || r.usage.outcome == QueryOutcome.OUT_OF_MEMORY ||
      r.usage.outcome == QueryOutcome.TIMED_OUT

  private val runs: Map[Query, Map[String, Seq[MeasuredRun]]] = measured
    .groupBy(r => (r.template, r.params))
    .map((q, rs) => q -> rs.groupBy(_.engine))

  // The rows of the default engine, or of the first one by name if that one has none
  private def agreed(q: Query): Option[String] =
    val es = runs(q)
    (default +: es.keys.toSeq.sorted).flatMap(es.get).flatMap(_.flatMap(_.rows)).headOption

  private val paramsOf: Map[String, Seq[String]] = runs
    .keys
    .toSeq
    .groupMap(_._1)(_._2)
    .map((t, ps) => t -> ps.sorted)

  /** Why an engine is no candidate for a template */
  val excluded: Map[(String, String), String] =
    (
      for
        (t, ps) <- paramsOf.toSeq
        e       <- measured.map(_.engine).distinct
        why     <-
          ps.flatMap { p =>
              val rs = runs((t, p)).getOrElse(e, Nil)
              if rs.isEmpty then
                Some("not measured")
              else if rs.exists(r => !r.finished && !isEngineFailure(r)) then
                Some("fails")
              else if rs.flatMap(_.rows).exists(h => !agreed((t, p)).contains(h)) then
                Some("other rows")
              else
                None
            }
            .headOption
      yield (t, e) -> why
    ).toMap

  /** The engines that may run each template, without those that no engine can run */
  val candidates: Map[String, Seq[String]] =
    val engines = measured.map(_.engine).distinct.sorted
    paramsOf
      .keys
      .map(t => t -> engines.filterNot(e => excluded.contains((t, e))))
      .filter(_._2.nonEmpty)
      .toMap

  /** The choices so far that were slower than the limit, from the fourth run of a template on */
  var slow               = Vector.empty[SlowChoice]
  private var lastReason = ""

  private def mean(rs: Seq[MeasuredRun]): Double = rs.map(_.millis).sum / rs.size

  // Of a run that ends: a failed one is repeated on the fastest engine that doesn't fail
  private def cost(q: Query, engine: String): Double =
    val rs = runs(q)(engine)
    if rs.exists(isEngineFailure) then
      mean(rs) +
        finishing(q).filterNot(_ == engine).map(e => mean(runs(q)(e))).minOption.getOrElse(0.0)
    else
      mean(rs)

  private def finishing(q: Query): Seq[String] = candidates(q._1).filterNot(e =>
    runs(q)(e).exists(isEngineFailure)
  )

  private def engineOf(name: String): QueryEngine =
    name match
      case "local" =>
        QueryEngine.Local
      case "cluster" =>
        QueryEngine.Cluster
      case sql =>
        QueryEngine.sql(sql, sql)

  private val sizeRule = ModeSelector(ModeOptions(), threads, clusterThreads, false)

  // A run on a forced engine has no estimated input, but the server has one when it chooses
  private val features: Map[Query, PlanFeatures] = runs.map { (q, byEngine) =>
    val fs = byEngine.toSeq.sortBy(_._1).flatMap(_._2).flatMap(_.usage.features)
    q -> fs.find(_.inputBytes.isDefined).orElse(fs.headOption).getOrElse(PlanFeatures())
  }

  /** The arrivals of a seed: templates of skewed frequency, each with one of its parameters */
  private def arrivals(templates: Seq[String], n: Int, seed: Long): Seq[Query] =
    val random  = Random(seed)
    val order   = random.shuffle(templates)
    val weights = order.indices.map(i => 1.0 / (i + 1)).scanLeft(0.0)(_ + _).tail
    Seq.fill(n) {
      val at = random.nextDouble() * weights.last
      val t  = order(weights.indexWhere(_ >= at))
      (t, paramsOf(t)(random.nextInt(paramsOf(t).size)))
    }

  /**
    * Each engine alone, the size rule between local and cluster, and the learned policy without and
    * with trials, for the templates where `default` is a candidate.
    *
    * @param engines
    *   Those that may be chosen
    */
  def replay(
      engines: Set[String],
      templates: String => Boolean,
      n: Int,
      seed: Long
  ): Seq[ReplayResult] =
    val usable =
      candidates
        .collect {
          case (t, es) if templates(t) && es.contains(default) && es.exists(engines) =>
            t
        }
        .toSeq
        .sorted
    if usable.isEmpty then
      Nil
    else
      val stream             = arrivals(usable, n, seed)
      def allowed(t: String) = candidates(t).filter(engines)
      val singles            = engines
        .toSeq
        .sorted
        .map(e =>
          // The fastest other engine runs what this one can't, which makes this harder to beat
          run(s"only ${e}", default, stream, seed, allowed)((q, _, _) =>
            if allowed(q._1).contains(e) then
              e
            else
              allowed(q._1).minBy(cost(q, _))
          )
        )
      val rule =
        if Set("local", "cluster").subsetOf(engines) && default == "local" then
          Seq(
            run("size rule", default, stream, seed, allowed)((q, _, _) =>
              val bytes = features(q).inputBytes.getOrElse(0L)
              if sizeRule.decide(InputSize(bytes, 1, 0)).mode.toString == "Distributed" &&
                allowed(q._1).contains("cluster")
              then
                "cluster"
              else
                "local"
            )
          )
        else
          Nil
      val learned = Seq(false, true).map { trials =>
        val policy = DispatchPolicy(options.withTrials(trials))
        run(
          if trials then
            "learned, trials"
          else
            "learned"
          ,
          default,
          stream,
          seed,
          allowed
        )((q, history, now) =>
          val f       = features(q)
          val byName  = allowed(q._1).map(e => engineOf(e) -> e).toMap
          val request = DispatchRequest(
            engineOf(default),
            byName
              .keys
              .toSeq
              .sortBy(_.toString)
              .map(e =>
                EngineCandidate(
                  e,
                  estimate(e, f),
                  startMillis =
                    if e == QueryEngine.Cluster then
                      ModeOptions().clusterStartMillis
                    else
                      0
                )
              ),
            f,
            history(q._1),
            history.iterator.filter(_._1 != q._1).flatMap(_._2.take(3)).toSeq,
            now
          )
          val c = policy.choose(request)
          lastReason = c.explain
          byName(c.engine)
        )
      }
      singles ++ rule ++ learned
    end if

  end replay

  private def estimate(e: QueryEngine, f: PlanFeatures): Option[Double] =
    e match
      case QueryEngine.Local =>
        f.inputBytes.map(sizeRule.localMillis)
      case QueryEngine.Cluster =>
        f.inputBytes.map(sizeRule.clusterMillis)
      case _ =>
        None

  private def run(
      name: String,
      default: String,
      stream: Seq[Query],
      seed: Long,
      allowed: String => Seq[String]
  )(choose: (Query, collection.Map[String, List[PastRun]], Long) => String): ReplayResult =
    val random  = Random(seed)
    val history = mutable.Map.empty[String, List[PastRun]].withDefaultValue(Nil)
    val counts  = mutable.Map.empty[String, Int].withDefaultValue(0)
    val used    = mutable.Map.empty[String, Int].withDefaultValue(0)
    var result  = ReplayResult(name, 0, 0, 0)
    stream
      .zipWithIndex
      .foreach { (q, i) =>
        // 4000 arrivals take two months, so that failures and runs become too old
        val now       = i * 20 * 60_000L
        val engine    = choose(q, history, now)
        val rs        = runs(q)(engine)
        val r         = rs(random.nextInt(rs.size))
        val isFailure = isEngineFailure(r)
        val isRepeat  =
          isFailure &&
            history(q._1)
              .headOption
              .exists(h => h.engine == engineOf(engine) && h.outcome != QueryOutcome.FINISHED)
        counts(q._1) += 1
        history(q._1) = (
          PastRun(
            engineOf(engine),
            if r.limited then
              QueryOutcome.TIMED_OUT
            else
              r.usage.outcome
            ,
            counts(q._1),
            now,
            r.usage.wallMillis,
            features(q),
            r.usage.resources
          ) :: history(q._1)
        ).groupBy(_.engine).values.flatMap(_.take(10)).toList.sortBy(-_.number)
        val took =
          if isFailure then
            cost(q, engine)
          else
            r.millis
        val best = allowed(q._1).map(cost(q, _)).min
        if counts(q._1) > 3 && cost(q, engine) > cost(q, default) * 1.2 + 1000 then
          slow :+=
            SlowChoice(
              name,
              q._1,
              q._2,
              counts(q._1),
              engine,
              cost(q, engine),
              cost(q, default),
              lastReason
            )
        if counts(q._1) <= 3 then
          result = result.copy(
            earlyMillis = result.earlyMillis + took,
            earlyBestMillis = result.earlyBestMillis + best
          )
        else
          used(engine) += 1
          result = result.copy(
            millis = result.millis + took,
            bestMillis = result.bestMillis + best,
            queries = result.queries + 1,
            // By the mean times, so that the noise of one run doesn't count
            regressions =
              result.regressions + (
                if cost(q, engine) > cost(q, default) * 1.2 + 1000 then
                  1
                else
                  0
              ),
            failures =
              result.failures + (
                if isFailure then
                  1
                else
                  0
              ),
            repeatedFailures =
              result.repeatedFailures + (
                if isRepeat then
                  1
                else
                  0
              )
          )
        end if
      }
    result.copy(engines = used.toMap)

  end run

end DispatchReplay

object DispatchReplay:
  /**
    * Fixed before the first timing: about a third of the queries are for tuning, whatever their
    * scale, and the rest are held out
    */
  def isHeldOut(template: String): Boolean =
    val query = template.replaceFirst("-[0-9]+/", "/")
    java.util.zip.CRC32().tap(_.update(query.getBytes("UTF-8"))).getValue % 3 != 0

  extension [A](a: A)
    private def tap(f: A => Unit): A =
      f(a)
      a

  /**
    * Whether two results, as sorted lines of cells, differ at most in how the engine rounds: some
    * return an average of decimals with the scale of its input
    */
  def isSameButRounded(a: Seq[String], b: Seq[String]): Boolean =
    val (as, bs) = (a.map(_.split("\\|", -1)), b.map(_.split("\\|", -1)))
    // The digits after the point of each column, as single values may end with zeros
    def decimals(rows: Seq[Array[String]]): Array[Int] =
      Array.tabulate(rows.headOption.fold(0)(_.length)) { c =>
        rows
          .flatMap(_.lift(c))
          .filter(x => x.contains('.') && x.toDoubleOption.isDefined)
          .map(x => x.length - 1 - x.lastIndexOf('.'))
          .maxOption
          .getOrElse(0)
      }
    lazy val scale = decimals(as).zip(decimals(bs)).map(math.min(_, _).max(2))
    def isSameCell(x: String, y: String, column: Int) =
      x == y || (
        (x.toDoubleOption, y.toDoubleOption) match
          case (Some(v), Some(w)) =>
            val diff = math.abs(v - w)
            diff <= 1e-5 * math.max(math.abs(v), math.abs(w)) ||
            diff <= 0.501 * math.pow(10, -scale(column))
          case _ =>
            false
      )
    as.size == bs.size &&
    as.zip(bs)
      .forall { (xs, ys) =>
        xs.length == ys.length && xs.indices.forall(c => isSameCell(xs(c), ys(c), c))
      }

  end isSameButRounded

  /** Gives results of a query that are the same but for rounding the same hash */
  def mergeRounded(runs: Seq[MeasuredRun], lines: String => Seq[String]): Seq[MeasuredRun] =
    val merged = runs
      .groupBy(r => (r.template, r.params))
      .map { (q, rs) =>
        val kept =
          rs.flatMap(_.rows)
            .distinct
            .sorted
            .foldLeft(List.empty[List[String]]) { (groups, h) =>
              val (same, others) = groups.partition(g => isSameButRounded(lines(g.last), lines(h)))
              (h :: same.flatten) :: others
            }
        q -> kept.flatMap(g => g.map(_ -> g.last)).toMap
      }
    runs.map(r => r.copy(rows = r.rows.map(merged((r.template, r.params)))))

  /** `<queries> <seeds> <default,...> <engine,...> <file>...`, with `rows/` next to each file */
  def main(args: Array[String]): Unit =
    val n        = args(0).toInt
    val seeds    = args(1).toInt
    val defaults = args(2).split(",").toSeq
    val engines  = args(3).split(",").toSet
    // Round 0 warms up
    val files    = args.drop(4).map(Path.of(_)).toSeq
    val raw      = MeasuredRun.read(files).filter(r => r.round > 0 && engines(r.engine))
    val measured = mergeRounded(
      raw,
      h =>
        files
          .map(_.resolveSibling("rows").resolve(s"${h}.txt"))
          .find(Files.exists(_))
          .map(Files.readAllLines(_).asScala.toSeq)
          .getOrElse(throw IllegalArgumentException(s"No rows of ${h}"))
    )
    println("ROUNDED\ttemplate\tengine")
    raw
      .zip(measured)
      .collect {
        case (r, m) if r.rows != m.rows =>
          (r.template, r.engine)
      }
      .distinct
      .sorted
      .foreach((t, e) => println(s"ROUNDED\t${t}\t${e}"))
    // Choose a value by the tuning part only
    val options =
      sys
        .props
        .get("replay.minGainMillis")
        .fold(DispatchOptions())(ms => DispatchOptions().withMinGainMillis(ms.toDouble))
    val replays = defaults.map(d => d -> DispatchReplay(measured, d, options = options)).toMap
    println("EXCLUDED\tdefault\ttemplate\tengine\treason")
    for
      d             <- defaults
      ((t, e), why) <- replays(d).excluded.toSeq.sorted
    do
      println(s"EXCLUDED\t${d}\t${t}\t${e}\t${why}")
    println(
      "REPLAY\tpart\tdefault\tpolicy\tover_best\tmin\tmax\tover_best_single\tregressions\t" +
        "failures\trepeated_failures\tqueries\tengines\ttemplates\tfirst_three_over_best"
    )
    for
      (part, templates) <- Seq[(String, String => Boolean)](
        "tuning"   -> (t => !isHeldOut(t)),
        "held-out" -> isHeldOut
      )
      default <- defaults
    do
      val bySeed = (1 to seeds)
        .map(s => replays(default).replay(engines, templates, n, s))
        .filter(_.nonEmpty)
      bySeed
        .transpose
        .foreach { rs =>
          def median(xs: Seq[Double]) = xs.sorted.apply(xs.size / 2)
          val overSingle              = rs
            .zip(bySeed)
            .map((r, all) => r.millis / all.filter(_.policy.startsWith("only ")).map(_.millis).min)
          val engineRuns = rs.flatMap(_.engines).groupMapReduce(_._1)(_._2)(_ + _).toSeq.sorted
          println(
            Seq(
              "REPLAY",
              part,
              default,
              rs.head.policy,
              f"${median(rs.map(_.overBest))}%.3f",
              f"${rs.map(_.overBest).min}%.3f",
              f"${rs.map(_.overBest).max}%.3f",
              f"${median(overSingle)}%.3f",
              rs.map(_.regressions).sum,
              rs.map(_.failures).sum,
              rs.map(_.repeatedFailures).sum,
              rs.map(_.queries).sum,
              engineRuns.map((e, c) => s"${e}:${c}").mkString(" "),
              replays(default).candidates.count((t, es) => templates(t) && es.contains(default)),
              f"${median(rs.map(r => r.earlyMillis / r.earlyBestMillis.max(1)))}%.3f"
            ).mkString("\t")
          )
        }
    end for
    println(
      "SLOW\tdefault\tpolicy\ttemplate\tparameters\trun\tengine\tmillis\tdefault_millis\treason"
    )
    for
      d <- defaults
      c <- replays(d).slow
      if c.policy.startsWith("learned")
    do
      println(
        s"SLOW\t${d}\t${c.policy}\t${c.template}\t${c.params}\t${c.run}\t${c.engine}\t" +
          f"${c.millis}%.0f\t${c.defaultMillis}%.0f\t${c.reason}"
      )

  end main

end DispatchReplay

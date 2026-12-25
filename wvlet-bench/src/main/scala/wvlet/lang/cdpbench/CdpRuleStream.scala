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

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.hashing.MurmurHash3

/**
  * How fast a run's segment rules churn, as AI agents defining segments make them: new audiences
  * per day (`addsPerDay`), the share of short-lived ones (`shortShare`) and the median lifetimes of
  * short- and long-lived ones, edits per live audience per day, and the most live generated
  * audiences (`maxLive`). `name` is the preset the values came from. See
  * plans/2026-12-13-cdp-bench-agent-segment-workloads.md
  */
case class CdpRuleChurn(
    name: String,
    addsPerDay: Double,
    shortShare: Double,
    shortMedianSec: Long,
    longMedianSec: Long,
    editsPerDay: Double,
    maxLive: Int
):
  def withName(n: String): CdpRuleChurn         = copy(name = n)
  def withAddsPerDay(n: Double): CdpRuleChurn   = copy(addsPerDay = n)
  def withShortShare(s: Double): CdpRuleChurn   = copy(shortShare = s)
  def withShortMedianSec(s: Long): CdpRuleChurn = copy(shortMedianSec = s)
  def withLongMedianSec(s: Long): CdpRuleChurn  = copy(longMedianSec = s)
  def withEditsPerDay(n: Double): CdpRuleChurn  = copy(editsPerDay = n)
  def withMaxLive(n: Int): CdpRuleChurn         = copy(maxLive = n)

  /** No audience is ever added, so the stream is empty */
  def isNone: Boolean = addsPerDay == 0

  /** Refuse values the stream can't use */
  def validate(): Unit =
    def fail(msg: String): Nothing = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if addsPerDay < 0 || editsPerDay < 0 then
      fail(s"rule churn ${name} has a negative rate")
    if shortShare < 0 || shortShare > 1 then
      fail(s"rule churn short share ${shortShare} isn't in 0..1")
    if shortMedianSec <= 0 || longMedianSec <= 0 then
      fail(s"rule churn ${name} has a lifetime median that isn't positive")
    if maxLive < 0 then
      fail(s"rule churn ${name} has a negative live audience cap")

end CdpRuleChurn

object CdpRuleChurn:
  private val hour = 3600L
  private val day  = 86400L

  // A cap, so overriding only the add rate of `none` gives a stream
  val none: CdpRuleChurn   = CdpRuleChurn("none", 0, 0, 12 * hour, 30 * day, 0, 300)
  val steady: CdpRuleChurn = CdpRuleChurn("steady", 2, 0.2, 12 * hour, 30 * day, 0.1, 100)
  val agent: CdpRuleChurn  = CdpRuleChurn("agent", 24, 0.6, 4 * hour, 7 * day, 1, 300)

  val presets: Seq[CdpRuleChurn] = Seq(none, steady, agent)

  /** The preset `name` with the given values overriding it */
  def of(
      name: String,
      addsPerDay: Option[Double] = None,
      editsPerDay: Option[Double] = None,
      shortShare: Option[Double] = None,
      maxLive: Option[Int] = None
  ): CdpRuleChurn =
    val p = presets
      .find(_.name == name)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"rule churn ${name} isn't one of ${presets.map(_.name).mkString(", ")}")
      )
    val c = CdpRuleChurn(
      name,
      addsPerDay.getOrElse(p.addsPerDay),
      shortShare.getOrElse(p.shortShare),
      p.shortMedianSec,
      p.longMedianSec,
      editsPerDay.getOrElse(p.editsPerDay),
      maxLive.getOrElse(p.maxLive)
    )
    c.validate()
    c

end CdpRuleChurn

/**
  * One change of a rule-change stream at `timeSec`: `add` or `edit` gives the audience's new rule
  * rows, `retire` none
  */
case class CdpRuleChange(
    timeSec: Long,
    audience: String,
    change: String,
    rules: Seq[CdpAudienceRule]
)

/**
  * The rule changes of one epoch, net of each other: `changes` lists (audience, `add`, `edit`, or
  * `retire`) in rule order, `unbuilt` the audiences added and retired inside the epoch, and
  * `rebuilt` the audiences `L1` evaluates over every profile (the added and edited ones and those
  * referencing one, directly or through a chain)
  */
case class CdpRuleEpoch(
    rules: Seq[CdpAudienceRule],
    changes: Seq[(String, String)],
    unbuilt: Seq[String],
    rebuilt: Seq[String]
):
  def edited: Seq[String] = changes.collect { case (a, "edit") =>
    a
  }

/**
  * A seeded, replayable stream of segment rule changes: audiences added at random times, edited,
  * and retired at the end of their lifetimes, applied by every strategy before each epoch's prep.
  * Times are on the run's clock, so every batch interval replays the same changes.
  */
object CdpRuleStream:
  /** The prefix of the stream's audiences: `a0001`, `a0002`, … */
  val prefix: String = "a"

  private def rnd(key: String): scala.util.Random = scala.util.Random(MurmurHash3.stringHash(key))

  // An exponential draw with `perDay` events per day, in seconds
  private def expo(r: scala.util.Random, perDay: Double): Double =
    -math.log(1 - r.nextDouble()) / (perDay / 86400.0)

  // A log-normal draw with `medianSec` and a log-scale deviation of 1, in seconds
  private def logNormal(r: scala.util.Random, medianSec: Long): Long = math.max(
    60L,
    (medianSec * math.exp(r.nextGaussian())).toLong
  )

  /**
    * The stream of a run from `startSec` to `endSec`, seeded by `seed`: adds at `churn.addsPerDay`,
    * each curated like a generated audience under `complexity` from `candidates` toward a share
    * log-uniform in 0.1%–30%; a fifth of adds start with a reference to a live stream audience. A
    * lifetime is short (log-normal around `shortMedianSec`) with `shortShare` probability, else
    * long; an audience a live audience references retires only after its last referrer. Edits come
    * at `editsPerDay` per live audience. An add over `maxLive` live audiences is dropped. Every
    * change validates against `initial` plus the live audiences. Draws of one audience come from
    * its own stream, so a longer horizon only appends changes
    */
  def generate(
      churn: CdpRuleChurn,
      complexity: CdpSegmentComplexity,
      candidates: Seq[CdpAudienceCandidate],
      initial: Seq[CdpAudienceRule],
      startSec: Long,
      endSec: Long,
      seed: Int,
      computedAttributes: Set[String]
  ): Seq[CdpRuleChange] =
    if churn.isNone then
      return Nil
    val curator = CdpAudienceRules.StreamCurator(candidates, complexity)
    case class Live(
        rules: Seq[CdpAudienceRule],
        share: Double,
        depth: Int,
        var retireSec: Option[Long],
        refs: Seq[String]
    )
    val live = collection.mutable.LinkedHashMap.empty[String, Live]
    // (time, sequence, kind, audience)
    val earliest: Ordering[(Long, Long, String, String)] = Ordering.by(x => (-x._1, -x._2))
    val queue = collection.mutable.PriorityQueue.empty[(Long, Long, String, String)](using earliest)
    var seq   = 0L
    def push(t: Long, kind: String, audience: String): Unit =
      seq += 1
      queue.enqueue((t, seq, kind, audience))
    val timeline = rnd(s"rule-stream:${seed}")
    var t        = startSec.toDouble
    while
      t += expo(timeline, churn.addsPerDay)
      t < endSec
    do
      push(t.toLong, "add", "")
    val out           = Seq.newBuilder[CdpRuleChange]
    var n             = 0
    def check(): Unit = CdpAudienceRules.validate(
      initial ++ live.values.flatMap(_.rules),
      computedAttributes,
      complexity.refDepth
    )
    // Keep `a` until `until` (None: never retired), and the audiences it references with it
    def extend(a: String, until: Option[Long]): Unit = live
      .get(a)
      .foreach { x =>
        val later: Option[Option[Long]] =
          (x.retireSec, until) match
            case (Some(r), Some(u)) =>
              Option.when(u > r)(Some(u))
            case (Some(_), None) =>
              Some(None)
            case _ =>
              None
        later.foreach { u =>
          x.retireSec = u
          u.foreach(push(_, "retire", a))
          x.refs.foreach(extend(_, u))
        }
      }
    while queue.nonEmpty do
      val (at, _, kind, audience) = queue.dequeue()
      kind match
        case "add" if live.size < churn.maxLive =>
          n += 1
          val name   = f"${prefix}${n}%04d"
          val r      = rnd(s"rule-stream:${seed}:${name}")
          val target =
            CdpAudienceRules.minShare *
              math.pow(CdpAudienceRules.maxShare / CdpAudienceRules.minShare, r.nextDouble())
          val referable = live
            .toSeq
            .map((a, x) => (a, x.share, x.depth))
            .filter(_._3 < complexity.refDepth)
          val (rules, share, depth) = curator.add(name, target, r, r.nextDouble() < 0.2, referable)
          val life                  =
            if r.nextDouble() < churn.shortShare then
              logNormal(r, churn.shortMedianSec)
            else
              logNormal(r, churn.longMedianSec)
          val retire = Option(at + life).filter(_ < endSec)
          val refs   = rules.filter(_.kind == "audience").map(_.ref).distinct
          live(name) = Live(rules, share, depth, retire, refs)
          retire.foreach(push(_, "retire", name))
          refs.foreach(extend(_, retire))
          if churn.editsPerDay > 0 then
            var e = at.toDouble
            while
              e += expo(r, churn.editsPerDay)
              e < retire.getOrElse(endSec).min(endSec)
            do
              push(e.toLong, "edit", name)
          check()
          out += CdpRuleChange(at, name, "add", rules)
        case "add"    =>
        case "retire" =>
          live
            .get(audience)
            .filter(_.retireSec.contains(at))
            .foreach { _ =>
              live.remove(audience)
              check()
              out += CdpRuleChange(at, audience, "retire", Nil)
            }
        case _ =>
          live
            .get(audience)
            .foreach { x =>
              val rules = curator.edit(x.rules, rnd(s"rule-stream:${seed}:${audience}:${at}"))
              if rules != x.rules then
                live(audience) = x.copy(rules = rules)
                check()
                out += CdpRuleChange(at, audience, "edit", rules)
            }
      end match
    end while
    out.result()

  end generate

  /**
    * Apply `changes` in time order to `rules`: an add appends the audience's rows, an edit replaces
    * them where they are, a retire removes them. The net change of each audience compares its rows
    * before and after, so an add and a retire inside one epoch leave nothing (unbuilt), several
    * edits leave one, and an add followed by edits leaves one add
    */
  def applyChanges(rules: Seq[CdpAudienceRule], changes: Seq[CdpRuleChange]): CdpRuleEpoch =
    val after =
      changes
        .sortBy(_.timeSec)
        .foldLeft(rules) { (rs, c) =>
          c.change match
            case "add" =>
              if rs.exists(_.audience == c.audience) then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"rule stream adds audience ${c.audience} twice")
              rs ++ c.rules
            case "edit" =>
              val at = rs.indexWhere(_.audience == c.audience)
              if at < 0 then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"rule stream edits unknown audience ${c.audience}")
              rs.filterNot(_.audience == c.audience).patch(at, c.rules, 0)
            case "retire" =>
              rs.filterNot(_.audience == c.audience)
            case other =>
              throw StatusCode.INVALID_ARGUMENT.newException(s"unknown rule change ${other}")
        }
    def of(rs: Seq[CdpAudienceRule], a: String): Seq[CdpAudienceRule] = rs.filter(_.audience == a)
    val touched = changes.map(_.audience).distinct
    val net     = touched.flatMap { a =>
      (of(rules, a), of(after, a)) match
        case (b, n) if b.isEmpty && n.nonEmpty =>
          Some(a -> "add")
        case (b, n) if b.nonEmpty && n.isEmpty =>
          Some(a -> "retire")
        case (b, n) if b != n =>
          Some(a -> "edit")
        case _ =>
          None
    }
    val unbuilt = touched.filter(a => of(rules, a).isEmpty && of(after, a).isEmpty)
    val order   = CdpAudienceRules.names(after) ++ CdpAudienceRules.names(rules)
    CdpRuleEpoch(
      after,
      net.sortBy((a, _) => order.indexOf(a)),
      unbuilt,
      rebuilt(
        after,
        net.collect {
          case (a, c) if c != "retire" =>
            a
        }
      )
    )

  end applyChanges

  /**
    * `changed` and every audience of `rules` referencing one of them, directly or through a chain,
    * in rule order
    */
  def rebuilt(rules: Seq[CdpAudienceRule], changed: Seq[String]): Seq[String] =
    val referrers = rules.filter(_.kind == "audience").groupMap(_.ref)(_.audience)
    val out       = collection.mutable.LinkedHashSet.from(changed)
    var frontier  = changed
    while frontier.nonEmpty do
      frontier = frontier.flatMap(a => referrers.getOrElse(a, Nil)).distinct.filterNot(out.contains)
      out ++= frontier
    CdpAudienceRules.names(rules).filter(out.contains)

  private val columns = Seq(
    "time_sec",
    "audience",
    "change",
    "grp",
    "cond",
    "kind",
    "negate",
    "attribute",
    "value",
    "event_source",
    "event_type",
    "window_sec",
    "min_count",
    "ref",
    "key_type",
    "after_attribute"
  )

  /** Write `changes` as TSV, one line per rule row (one line with empty rule fields per retire) */
  def write(path: Path, changes: Seq[CdpRuleChange]): Unit =
    val lines = changes.flatMap { c =>
      val head = Seq(c.timeSec.toString, c.audience, c.change)
      if c.rules.isEmpty then
        Seq((head ++ Seq.fill(columns.size - 3)("")).mkString("\t"))
      else
        c.rules
          .map(r =>
            (
              head ++
                Seq(
                  r.grp.toString,
                  r.cond.toString,
                  r.kind,
                  r.negate.toString,
                  r.attribute,
                  r.value,
                  r.eventSource,
                  r.eventType,
                  r.windowSec.toString,
                  r.minCount.toString,
                  r.ref,
                  r.keyType,
                  r.afterAttribute
                )
            ).mkString("\t")
          )
    }
    Files.createDirectories(path.toAbsolutePath.getParent)
    Files.writeString(path, (columns.mkString("\t") +: lines).mkString("", "\n", "\n"))

  end write

  /** Read a stream [[write]] wrote, or one written by hand in the same columns */
  def read(path: Path): Seq[CdpRuleChange] =
    val lines = Files.readAllLines(path).asScala.toSeq.filter(_.trim.nonEmpty)
    if lines.isEmpty || lines.head.split("\t", -1).toSeq != columns then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"rule stream ${path} doesn't start with the header ${columns.mkString(" ")}")
    val rows = lines.tail.map(_.split("\t", -1).toSeq.padTo(columns.size, ""))
    // Consecutive rows of one (time, audience, change) are one change
    val groups =
      rows.foldLeft(Vector.empty[Vector[Seq[String]]]) { (acc, r) =>
        acc.lastOption match
          case Some(g) if g.head.take(3) == r.take(3) =>
            acc.init :+ (g :+ r)
          case _ =>
            acc :+ Vector(r)
      }
    groups.map { g =>
      val Seq(time, audience, change) = g.head.take(3)
      val rules                       =
        if change == "retire" then
          Nil
        else
          g.map(r =>
            CdpAudienceRule(
              audience,
              r(3).toInt,
              r(4).toInt,
              r(5),
              r(6).toBoolean,
              r(7),
              r(8),
              r(9),
              r(10),
              r(11).toLong,
              r(12).toLong,
              r(13),
              r(14),
              r(15)
            )
          )
      CdpRuleChange(time.toLong, audience, change, rules)
    }

  end read

end CdpRuleStream

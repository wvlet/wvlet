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
import scala.util.hashing.MurmurHash3

/**
  * One exploratory query of an agent defining segments, at `timeSec` in `session`. `kind` is `size`
  * (the profiles matching the draft's condition `detail`, `grp.cond`, alone), `overlap` (the
  * profiles in both the draft and the live audience `detail`), `whatif` (the draft's members for
  * `detail` `add`; the profiles an edit adds and removes for `edit`), or `profile` (a distribution:
  * profiles per value of attribute `detail` `attribute:<name>`, or profiles per count of their
  * events of a source in the last week for `events:<source>`). `rules` are the rules as the agent
  * sees them, with the draft of `audience` in place; a background probe has none
  */
case class CdpProbe(
    timeSec: Long,
    session: String,
    kind: String,
    audience: String,
    detail: String,
    rules: Seq[CdpAudienceRule] = Nil,
    live: Seq[CdpAudienceRule] = Nil
)

/**
  * A probe as run on one arm after epoch `epoch`: its rows, compile and execute times, and a digest
  * of its sorted rows, equal across arms. `probe` is its index in the session; `scratch` and
  * `branch` rows time a branch session's scratch table and its branch's create and drop
  */
case class CdpProbeRow(
    strategy: String,
    epoch: Int,
    session: String,
    probe: Int,
    kind: String,
    target: String,
    audience: String,
    detail: String,
    rows: Int,
    compileMs: Double,
    executeMs: Double,
    digest: String
)

/**
  * The probe stream: the exploratory queries agents run before the rule-change stream's adds and
  * edits, and background distribution queries. Every probe reads only the base tables (profiles,
  * behaviors, and the reference tables), so its result is the same in every strategy. See
  * plans/2026-12-13-cdp-bench-agent-segment-workloads.md
  */
object CdpProbeStream:
  /**
    * Where probes run: `main` (the committed version), `branch` (a branch per session), or
    * `concurrent` (a second session over a snapshot of the committed version, during the next prep)
    */
  val targets: Seq[String] = Seq("main", "branch", "concurrent")

  /** Refuse an unknown target */
  def validateTarget(target: String): Unit =
    if !targets.contains(target) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"probe target ${target} isn't one of ${targets.mkString(", ")}")

  private val sources: Seq[String] = Seq("web", "app", "email", "orders")
  private val week: Long           = 7 * 86400L
  private val draftName: String    = "probe_draft"

  private def rnd(key: String): scala.util.Random = scala.util.Random(MurmurHash3.stringHash(key))

  /**
    * The probes of `stream` after `startSec`, whose changes start from `initial`: a session before
    * each add (a `size` probe per condition, `overlap` probes with up to `overlaps` live audiences,
    * and a `whatif`) and each edit (a `whatif`), and background `profile` probes at
    * `backgroundPerDay` over (startSec, endSec] on `attributes`. Sessions are `s0001`, … and
    * background probes `b0001`, …
    */
  def generate(
      stream: Seq[CdpRuleChange],
      initial: Seq[CdpAudienceRule],
      attributes: Seq[String],
      startSec: Long,
      endSec: Long,
      seed: Int,
      overlaps: Int,
      backgroundPerDay: Double
  ): Seq[CdpProbe] =
    var rules    = initial
    var sessions = 0
    val drafts   = Seq.newBuilder[CdpProbe]
    stream
      .filter(_.timeSec > startSec)
      .foreach { c =>
        if c.change != "retire" then
          sessions += 1
          val session = f"s${sessions}%04d"
          val draft   = rules.filterNot(_.audience == c.audience) ++ c.rules
          val probe   = CdpProbe(c.timeSec, session, "", c.audience, "", draft, rules)
          if c.change == "add" then
            c.rules
              .map(r => (r.grp, r.cond))
              .distinct
              .foreach((g, k) => drafts += probe.copy(kind = "size", detail = s"${g}.${k}"))
            val live = CdpAudienceRules.names(rules)
            rnd(s"probe-stream:${seed}:${session}")
              .shuffle(live)
              .take(overlaps)
              .sorted
              .foreach(a => drafts += probe.copy(kind = "overlap", detail = a))
          drafts += probe.copy(kind = "whatif", detail = c.change)
        rules = CdpRuleStream.applyChanges(rules, Seq(c)).rules
      }
    val background = Seq.newBuilder[CdpProbe]
    if backgroundPerDay > 0 && attributes.nonEmpty then
      val r = rnd(s"probe-background:${seed}")
      var t = startSec.toDouble
      var n = 0
      while
        t += -math.log(1 - r.nextDouble()) / (backgroundPerDay / 86400.0)
        t <= endSec
      do
        n += 1
        val detail =
          if r.nextBoolean() then
            s"attribute:${attributes(r.nextInt(attributes.size))}"
          else
            s"events:${sources(r.nextInt(sources.size))}"
        background += CdpProbe(t.toLong, f"b${n}%04d", "profile", "", detail)
    (drafts.result() ++ background.result()).sortBy(p => (p.timeSec, p.session))

  end generate

  /**
    * The query of probe `p` over the data at `cutoff`, its tables named with `prefix`. With
    * `scratch`, the draft's members are read from the table `<prefix>probe_draft` (see
    * [[scratchStatement]])
    */
  def query(
      p: CdpProbe,
      cutoff: Long,
      windowMode: String,
      prefix: String,
      scratch: Boolean = false
  ): String =
    def members(rules: Seq[CdpAudienceRule], a: String): String = CdpSegmentQueries.query(
      a,
      rules,
      cutoff,
      windowMode,
      prefix
    )
    def draft: String =
      if scratch then
        s"from ${prefix}${draftName}\nselect profile_id"
      else
        members(p.rules, p.audience)
    def sub(q: String): String = q.linesIterator.map(l => s"  ${l}").mkString("{\n", "\n", "\n}")
    def in(q: String): String  = q.linesIterator.map(l => s"  ${l}").mkString("(\n", "\n", "\n)")
    p.kind match
      case "size" =>
        val Array(g, k) = p.detail.split('.').map(_.toInt)
        val alone       = p
          .rules
          .filter(r => r.audience == p.audience && r.grp == g && r.cond == k)
          .map(_.copy(grp = 1, cond = 1))
        s"from ${sub(
            members(p.rules.filterNot(_.audience == p.audience) ++ alone, p.audience)
          )} as s\nagg _.count as n"
      case "overlap" =>
        s"from ${sub(draft)} as d\njoin ${sub(
            members(p.rules, p.detail)
          )} as l on d.profile_id = l.profile_id\nagg _.count as n"
      case "whatif" if p.detail == "add" =>
        s"from ${sub(draft)} as d\nagg _.count as n"
      case "whatif" =>
        val live = members(p.live, p.audience)
        s"""from ${sub(draft)} as d
           |where d.profile_id not in ${in(live)}
           |select 'added' as change
           |concat {
           |  from ${sub(live)} as l
           |  where l.profile_id not in ${in(draft)}
           |  select 'removed' as change
           |}
           |group by change
           |agg _.count as n""".stripMargin
      case "profile" if p.detail.startsWith("attribute:") =>
        val a = p.detail.stripPrefix("attribute:")
        s"from ${prefix}profiles as p\ngroup by p.${a}\nagg _.count as n"
      case "profile" =>
        val s = p.detail.stripPrefix("events:")
        s"""from ${prefix}behavior_${s} as e
           |where e.event_sec > ${cutoff - week} and e.event_sec <= ${cutoff}
           |group by e.profile_id
           |agg _.count as events
           |group by events
           |agg _.count as profiles""".stripMargin
      case other =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"unknown probe kind ${other}")
    end match

  end query

  /** Whether probe `p` reads the draft's members, so a branch session reads its scratch table */
  def readsDraft(p: CdpProbe): Boolean = p.kind == "overlap" || p.kind == "whatif"

  /** The statement saving the draft of session `p`'s audience to the session's scratch table */
  def scratchStatement(p: CdpProbe, cutoff: Long, windowMode: String): String =
    s"${CdpSegmentQueries.query(
        p.audience,
        p.rules,
        cutoff,
        windowMode,
        "cdp.main."
      )}\nsave to cdp.main.${draftName}"

  /** A digest of a result's rows, whatever their order, with values as [[CdpOracle.text]] */
  def digest(rows: Seq[Seq[Any]]): String =
    val lines = rows.map(_.map(CdpOracle.text).mkString("\t")).sorted
    f"${MurmurHash3.orderedHash(lines)}%08x"

  private val columns: Seq[String] = Seq("time_sec", "session", "kind", "audience", "detail")

  /** Write the probes to `path` as TSV, one row per probe (the drafts are in the rule stream) */
  def write(path: Path, probes: Seq[CdpProbe]): Unit =
    val lines = probes.map(p =>
      Seq(p.timeSec.toString, p.session, p.kind, p.audience, p.detail).mkString("\t")
    )
    Files.writeString(path, (columns.mkString("\t") +: lines).mkString("", "\n", "\n"))

end CdpProbeStream

/** Checks of probe results: equal across arms, and a sample per epoch equal to DuckDB's */
object CdpProbeCheck:
  private def queries(a: CdpBenchArm, epoch: Int): Map[(String, Int), CdpProbeRow] =
    a.probeRows
      .filter(r => r.epoch == epoch && r.kind != "branch" && r.kind != "scratch")
      .map(r => (r.session, r.probe) -> r)
      .toMap

  /** Fail unless every arm's probes after epoch `epoch` return the same rows as `ref`'s */
  def assertAgree(ref: CdpBenchArm, others: Seq[CdpBenchArm], epoch: Int): Unit =
    val want = queries(ref, epoch)
    others.foreach { a =>
      val got = queries(a, epoch)
      if got.keySet != want.keySet then
        throw AssertionError(
          s"${a.arm} ran probes ${got.keySet.toSeq.sorted} after epoch ${epoch} but ${ref
              .arm} ${want.keySet.toSeq.sorted}"
        )
      want.foreach { (k, w) =>
        val g = got(k)
        if g.digest != w.digest || g.rows != w.rows then
          throw AssertionError(
            s"probe ${k._1}#${k._2} (${w.kind} ${w.audience} ${w.detail}) after epoch ${epoch}: ${a
                .arm} ${g.rows} rows (${g.digest}) but ${ref.arm} ${w.rows} (${w.digest})"
          )
      }
    }

  /**
    * Run the first probe of each kind `a` ran after epoch `e` on DuckDB over the oracle's tables
    * and fail unless it gives the same rows. Returns the probes checked
    */
  def agree(a: CdpBenchArm, oracle: CdpOracle, e: CdpEpoch): Seq[CdpProbeRow] =
    val sample = queries(a, e.epoch)
      .values
      .toSeq
      .sortBy(r => (r.session, r.probe))
      .groupBy(_.kind)
      .values
      .map(_.head)
      .toSeq
      .sortBy(r => (r.session, r.probe))
    sample.foreach { r =>
      val p    = a.probeStream.filter(_.session == r.session)(r.probe - 1)
      val rows = oracle.query(CdpProbeStream.query(p, e.cutoff, a.run.segmentWindow, ""))
      val d    = CdpProbeStream.digest(rows)
      if d != r.digest || rows.size != r.rows then
        throw AssertionError(
          s"probe ${r.session}#${r.probe} (${r.kind} ${r.audience} ${r.detail}) after epoch ${e
              .epoch}: ${a.arm} ${r.rows} rows (${r.digest}) but DuckDB ${rows.sortBy(
              _.mkString("\t")
            )}"
        )
    }
    sample

end CdpProbeCheck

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

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.time.LocalDateTime
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

/** One epoch of the reference as the summary shows it: its cutoff and its `stats` rows */
case class CdpRunEpoch(epoch: Int, cutoff: Long, stats: Map[String, Long])

/**
  * `cdp-bench run`: the strategies over one dataset, checked against `L0` after every epoch. Unlike
  * a sweep, it keeps the databases and writes `summary.md`: what the CDP did each epoch, the
  * audiences, the cost of each step, and how to open the databases
  */
object CdpBenchRun:

  /** Run `strategies` (the reference first) over `run`; returns the path of `summary.md` */
  def run(run: CdpRun, strategies: Seq[CdpStrategy], log: String => Unit): Path =
    val runId =
      s"run-${run.fixtureId.replaceAll("[^A-Za-z0-9.-]", "_")}-${LocalDateTime
          .now()
          .format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}"
    val arms     = strategies.map(s => CdpBenchArm(s, CdpBenchArm.newDbPath(runId, s.name), run))
    val ref      = arms.head
    val checked  = arms.tail.filterNot(_.strategy == CdpStrategy.baseline)
    val epochs   = Seq.newBuilder[CdpRunEpoch]
    val findings = Seq.newBuilder[CdpJobFinding]
    val t0       = System.nanoTime()
    try
      log(s"${runId}: ${strategies.map(_.name).mkString(", ")}, ${run.epochs} epochs")
      arms.foreach(_.init())
      run
        .clock
        .foreach { e =>
          arms.foreach { a =>
            a.offer(e)
            a.prep(e)
            a.journey(e)
          }
          CdpChecks.assertAgreeByFingerprint(ref, checked, e)
          arms
            .filter(_.strategy == CdpStrategy.baseline)
            .foreach(b => findings ++= CdpJobReport.findings(ref, b, e))
          arms.foreach(_.recordState(e))
          epochs += CdpRunEpoch(e.epoch, e.cutoff, ref.stats(e).toMap)
          log(s"epoch ${e.epoch} of ${run.epochs} (cutoff ${time(e.cutoff)}) done")
        }
      val wallSec = (System.nanoTime() - t0) / 1e9
      CdpBenchArm.writeMetrics(runId, run, arms, Nil)
      val dir   = Paths.get("target", "cdp-bench", runId)
      val path  = dir.resolve("summary.md")
      val found = findings.result()
      if found.nonEmpty then
        Files.writeString(dir.resolve("job_findings.tsv"), CdpJobReport.findingsTsv(found))
      val jobs = CdpJobReport.markdown(
        arms.map(_.strategy.name),
        CdpJobReport.costs(arms.flatMap(_.metrics), arms.flatMap(_.flowMetrics)),
        found
      )
      Files.writeString(
        path,
        summary(
          run,
          arms.map(_.strategy.name),
          arms.flatMap(_.metrics),
          epochs.result(),
          dir,
          jobs
        )(wallSec, checked.map(_.strategy.name))
      )
      path
    finally
      arms.foreach(_.close())
    end try

  end run

  private def time(sec: Long): String = LocalDateTime
    .ofEpochSecond(sec, 0, ZoneOffset.UTC)
    .format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm"))

  /** The reference's `stats` columns the summary shows per epoch, with their headings */
  private val epochColumns = Seq(
    "events_total"   -> "events",
    "profiles_total" -> "profiles",
    "cart_customers" -> "in cart",
    "waiting"        -> "waiting",
    "converted"      -> "converted",
    "reminded"       -> "reminded",
    "intents_total"  -> "intents"
  )

  /** The text of `summary.md`; `jobs` is the per-job report's section */
  def summary(
      run: CdpRun,
      strategies: Seq[String],
      metrics: Seq[CdpStepMetric],
      epochs: Seq[CdpRunEpoch],
      dir: Path,
      jobs: String = ""
  )(wallSec: Double, checked: Seq[String]): String =
    val ref = strategies.head
    val md  = StringBuilder()
    md ++= s"# cdp-bench run: ${run.fixtureId}\n\n"
    md ++=
      s"${run.epochs} epochs of ${CdpBenchSweep.label(run.intervalSec)} from ${time(
          run.origin.toEpochSecond(ZoneOffset.UTC)
        )} UTC, strategies ${strategies.mkString(", ")}, ${f"${wallSec}%.0f"} s.\n\n"
    if checked.nonEmpty then
      md ++=
        s"Check: after every epoch, ${checked.mkString(", ")} had the same outputs as ${ref}.\n"
    if strategies.contains(CdpStrategy.baseline.name) then
      md ++= s"${CdpStrategy.baseline.name} isn't checked: it computes the outputs the way a " +
        "production CDP does, and its differences are findings (see Strategies in " +
        "spec/cdp-bench/REFERENCE.md).\n"

    md ++= s"\n## What the CDP did (${ref})\n\n"
    md ++= "Counts at each epoch's cutoff, from the `stats` table.\n\n"
    md ++= s"| epoch | cutoff (UTC) | ${epochColumns.map(_._2).mkString(" | ")} |\n"
    md ++= s"|---|---|${epochColumns.map(_ => "---:").mkString("|")}|\n"
    epochs.foreach { e =>
      md ++=
        s"| ${e.epoch} | ${time(e.cutoff)} | ${epochColumns
            .map(c => e.stats.getOrElse(c._1, 0L))
            .mkString(" | ")} |\n"
    }

    val audiences =
      epochs
        .lastOption
        .toSeq
        .flatMap(_.stats.keys)
        .filter(k => k.startsWith("audience_") && !k.matches("audience_(entered|exited)_.*"))
        .map(_.stripPrefix("audience_"))
        .sorted
    if audiences.nonEmpty then
      md ++= s"\n## Audiences (${ref})\n\n"
      md ++= "Members at the last cutoff; entered and exited over the whole run.\n\n"
      md ++= "| audience | members | entered | exited |\n|---|---:|---:|---:|\n"
      audiences.foreach { a =>
        def total(kind: String): Long =
          epochs.map(_.stats.getOrElse(s"audience_${kind}_${a}", 0L)).sum
        md ++=
          s"| ${a} | ${epochs.last.stats.getOrElse(s"audience_${a}", 0L)} | ${total(
              "entered"
            )} | ${total("exited")} |\n"
      }

    md ++= "\n## Cost per epoch (ms)\n\n"
    md ++= "Compile and execute time of each strategy's prep (data to audiences) and journey " +
      "(journeys, statistics, and insert statistics) steps; init loads the dataset and builds the initial " +
      "state. The rest of the run's time is the offer step and the checks.\n\n"
    // The journey column adds the insert-statistics step and a lazy strategy's stats reads
    val parts = Map("init" -> Seq("init"), "prep" -> Seq("prep")).withDefaultValue(
      Seq("journey", "statistics", "stats")
    )
    def ms(s: String, epoch: Int, step: String): Double =
      metrics
        .filter(m => m.strategy == s && m.epoch == epoch && parts(step).contains(m.step))
        .map(m => m.compileMs + m.executeMs)
        .sum
    val steps = Seq("prep", "journey")
    md ++=
      s"| epoch | ${strategies.flatMap(s => steps.map(st => s"${s} ${st}")).mkString(" | ")} |\n"
    md ++= s"|---|${strategies.flatMap(_ => steps.map(_ => "---:")).mkString("|")}|\n"
    def row(label: String, f: (String, String) => Double): Unit =
      md ++=
        s"| ${label} | ${strategies
            .flatMap(s => steps.map(st => f"${f(s, st)}%.0f"))
            .mkString(" | ")} |\n"
    row(
      "init",
      (s, st) =>
        if st == "prep" then
          ms(s, 0, "init")
        else
          0
    )
    epochs.foreach(e => row(e.epoch.toString, (s, st) => ms(s, e.epoch, st)))
    row("epochs", (s, st) => epochs.map(e => ms(s, e.epoch, st)).sum)

    md ++= jobs

    md ++= "\n## Explore\n\n"
    md ++= s"Each strategy's L-Store database is in `${dir}/<strategy>`, next to the metrics TSV " +
      "files (see Metrics in spec/cdp-bench/REFERENCE.md). Open one in the Wvlet REPL of this " +
      "repository (`./sbt cli/pack`, then `wvlet-cli/target/pack/bin/wv` from the repository " +
      "root); `at version` reads a table as of a version `show versions` lists:\n\n"
    md ++= "```sql\n"
    md ++= s"import database '${dir}/${ref}' as cdp\n"
    md ++= "show tables in cdp\n"
    md ++= "from cdp.audience_changes order by epoch, audience\n"
    md ++= "from cdp.journey_state\n"
    md ++= "show versions in cdp.audience_members\n"
    md ++= "```\n"
    md.result()

  end summary

end CdpBenchRun

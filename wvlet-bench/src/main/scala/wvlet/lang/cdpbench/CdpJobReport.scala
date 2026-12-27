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

/**
  * The time of one job of one strategy in one epoch; `afterRestart` as in
  * [[CdpStepMetric.afterRestart]]
  */
case class CdpJobCost(
    strategy: String,
    epoch: Int,
    job: String,
    ms: Double,
    afterRestart: Boolean = false
)

/**
  * How one output of a job differs between the reference and `B` after an epoch: the rows only the
  * reference has and the rows only `B` has, or for a journey, its two counts of a metric.
  * `onlyReference` and `onlyB` are None when the outputs differ but are too large to compare by row
  */
case class CdpJobFinding(
    epoch: Int,
    job: String,
    output: String,
    reference: Long,
    b: Long,
    onlyReference: Option[Long],
    onlyB: Option[Long]
):
  def differs: Boolean = !onlyReference.contains(0L) || !onlyB.contains(0L)

/**
  * The per-job report: what each production job costs in each strategy, and where `B`'s outputs
  * differ from the reference's
  */
object CdpJobReport:
  val ingestion: String     = "ingestion"
  val unification: String   = "unification"
  val audienceBuild: String = "audience build"
  val segmentation: String  = "segmentation"
  val statistics: String    = "statistics"
  val journey: String       = "journey"

  /** Compilation, audits, progress records, and commits: the steps' time outside the jobs */
  val overhead: String = "overhead"

  /** The jobs in pipeline order */
  val jobs: Seq[String] = Seq(
    ingestion,
    unification,
    audienceBuild,
    segmentation,
    statistics,
    journey
  )

  /** The job of a flow or model that a prep or journey step ran, if it does a job's work */
  def jobOf(flow: String): Option[String] =
    CdpBenchSweep.application(flow) match
      case "progress" =>
        None
      case "events" | "erasure" =>
        Some(ingestion)
      case "identity" =>
        Some(unification)
      case "profiles" | "activities_full" | "activities_incremental" | "attributes" =>
        Some(audienceBuild)
      case "stats" =>
        Some(statistics)
      case "journey" | "recovery" | "journey_tick" | "journey_tick_scope" =>
        Some(journey)
      // The cart window, the catalogs and order lines the rules read, and the audiences
      case _ =>
        Some(segmentation)

  /**
    * The time of each job and of the [[overhead]] per strategy and epoch. A job's time is its
    * flows' wall time, and for statistics also the statistics step and the lazy reads, compilation
    * included. The offer and rule-change steps are left out
    */
  def costs(steps: Seq[CdpStepMetric], flows: Seq[CdpFlowMetric]): Seq[CdpJobCost] =
    val transactions = Set("prep", "journey")
    steps
      .filter(m => m.epoch > 0)
      .map(m => (m.strategy, m.epoch))
      .distinct
      .flatMap { (s, e) =>
        def stepMs(names: Set[String]): Double =
          steps
            .filter(m => m.strategy == s && m.epoch == e && names.contains(m.step))
            .map(m => m.compileMs + m.executeMs)
            .sum
        val byJob =
          flows
            .filter(f => f.strategy == s && f.epoch == e && transactions.contains(f.step))
            .flatMap(f => jobOf(f.flow).map(_ -> f.runMs.max(0L).toDouble))
            .groupMapReduce(_._1)(_._2)(_ + _)
        val inFlows   = byJob.values.sum
        val restarted = steps.exists(m => m.strategy == s && m.epoch == e && m.afterRestart)
        val costs     =
          jobs.map { j =>
            val own = byJob.getOrElse(j, 0.0)
            CdpJobCost(
              s,
              e,
              j,
              if j == statistics then
                own + stepMs(Set("statistics", "stats"))
              else
                own
            )
          } :+ CdpJobCost(s, e, overhead, math.max(0.0, stepMs(transactions) - inFlows))
        costs.map(_.copy(afterRestart = restarted))
      }

  end costs

  /** The most rows of a differing table to compare row by row */
  private val maxComparedRows: Long = 1000000L

  // Appended to by every epoch, so an epoch's finding compares only its own rows
  private val appended: Set[String] = Set("audience_changes")

  /** The tables of each job that `B` and the reference both publish */
  private val outputs: Seq[(String, Seq[String])] =
    val prep = CdpBenchArm.prepTables.toMap
    val all  = Seq(
      ingestion     -> prep("events"),
      unification   -> prep("identity"),
      audienceBuild -> (prep("profiles") ++ prep("attributes")),
      segmentation  -> (prep("window") ++ prep("audiences"))
    )
    val compared = CdpChecks.outputColumns.map(_._1).toSet
    all.map((job, tables) => job -> tables.filter(compared.contains))

  /**
    * Compare every output of `B` with the reference's after epoch `e`: the tables by fingerprint,
    * counting the rows of those that differ by row hash, the statistics by segment, and the
    * journeys by their counts ([[CdpJourneyTick.findings]])
    */
  def findings(ref: CdpBenchArm, b: CdpBenchArm, e: CdpEpoch): Seq[CdpJobFinding] =
    val columns = CdpChecks.outputColumns.toMap
    def rowsDiffer(job: String, output: String, r: Seq[Any], t: Seq[Any]): CdpJobFinding =
      CdpJobFinding(
        e.epoch,
        job,
        output,
        r.size,
        t.size,
        Some(r.diff(t).size),
        Some(t.diff(r).size)
      )
    val tables =
      for
        (job, names) <- outputs
        t            <- names
      yield
        val epoch = Option.when(appended.contains(t))(e.epoch)
        val want  = ref.fingerprint(t, columns(t), epoch)
        val got   = b.fingerprint(t, columns(t), epoch)
        if got == want then
          CdpJobFinding(e.epoch, job, t, want._1, got._1, Some(0), Some(0))
        else if want._1.max(got._1) > maxComparedRows then
          CdpJobFinding(e.epoch, job, t, want._1, got._1, None, None)
        else
          rowsDiffer(job, t, ref.rowHashes(t, columns(t), epoch), b.rowHashes(t, columns(t), epoch))
    val sizes    = Seq(ref, b).map(a => CdpChecks.insertStatistics(a, e.epoch)._2)
    val journeys = CdpJourneyTick
      .findings(ref, b, e)
      .map(f =>
        CdpJobFinding(
          e.epoch,
          journey,
          s"${f.journey} ${f.metric}",
          f.reference,
          f.b,
          Some(math.max(0L, f.reference - f.b)),
          Some(math.max(0L, f.b - f.reference))
        )
      )
    (tables :+ rowsDiffer(statistics, "segment_statistics", sizes(0), sizes(1))) ++ journeys

  end findings

  /** `jobs.tsv`: one line per strategy, epoch, and job */
  def costsTsv(costs: Seq[CdpJobCost]): String = costs
    .map(c => f"${c.strategy}\t${c.epoch}\t${c.job}\t${c.ms}%.1f\t${c.afterRestart}")
    .mkString("strategy\tepoch\tjob\tms\tafter_restart\n", "\n", "\n")

  /** `job_findings.tsv`: one line per epoch and compared output of `B` */
  def findingsTsv(findings: Seq[CdpJobFinding]): String = findings
    .map(f =>
      Seq(
        f.epoch,
        f.job,
        f.output,
        f.reference,
        f.b,
        f.onlyReference.getOrElse(""),
        f.onlyB.getOrElse(""),
        f.differs
      ).mkString("\t")
    )
    .mkString("epoch\tjob\toutput\treference\tb\tonly_reference\tonly_b\tdiffers\n", "\n", "\n")

  /**
    * The report's section of a run's summary: the median time per epoch of each job per strategy,
    * after the first epoch when there are more, and `B`'s divergence when `findings` isn't empty
    */
  def markdown(
      strategies: Seq[String],
      costs: Seq[CdpJobCost],
      findings: Seq[CdpJobFinding]
  ): String =
    val md        = StringBuilder()
    val epochs    = costs.map(_.epoch).distinct
    val restarted = costs.filter(_.afterRestart).map(_.epoch).distinct
    val timed     = CdpBenchSweep.steadyEpochs(
      if epochs.exists(_ > 1) then
        epochs.filter(_ > 1)
      else
        epochs
      ,
      restarted
    )
    val steady = costs.filter(c => timed.contains(c.epoch))
    md ++= "\n## Cost per job (ms)\n\n"
    md ++=
      "Median per epoch, after the first epoch when there are more. A job is the wall time of " +
        s"its flows (`flows.tsv`); ${overhead} is the rest of the prep and journey steps: " +
        "compilation, audits, and commits.\n\n"
    md ++= s"| job | ${strategies.mkString(" | ")} |\n"
    md ++= s"|---|${strategies.map(_ => "---:").mkString("|")}|\n"
    (jobs :+ overhead).foreach { j =>
      val cells = strategies.map { s =>
        CdpBenchSweep
          .median(steady.filter(c => c.strategy == s && c.job == j).map(_.ms))
          .fold("")(ms => f"${ms}%.0f")
      }
      md ++= s"| ${j} | ${cells.mkString(" | ")} |\n"
    }
    // A sum with an uncounted difference is only a lower bound
    def total(counts: Seq[Option[Long]]): String =
      s"${counts.flatten.sum}${
          if counts.contains(None) then
            "+"
          else
            ""
        }"
    if findings.nonEmpty then
      md ++= s"\n## How ${CdpStrategy.baseline.name} differs from ${CdpStrategy.reference.name}\n\n"
      md ++=
        "Outputs that differ after some epoch, with the rows (for a journey, the count) only " +
          "one side has, summed over the epochs (`+`: more in tables too large to count). Every comparison is in `job_findings.tsv`.\n\n"
      md ++= "| job | outputs that differ | epochs | only L0 | only B |\n|---|---|---:|---:|---:|\n"
      jobs.foreach { j =>
        val diffs = findings.filter(f => f.job == j && f.differs)
        val names =
          if findings.forall(_.job != j) then
            "not compared"
          else if diffs.isEmpty then
            "none"
          else
            diffs.map(_.output).distinct.mkString(", ")
        md ++=
          s"| ${j} | ${names} | ${diffs.map(_.epoch).distinct.size} | ${total(
              diffs.map(_.onlyReference)
            )} | ${total(diffs.map(_.onlyB))} |\n"
      }
    md.result()

  end markdown

end CdpJobReport

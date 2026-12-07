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

/**
  * Insert statistics as a production CDP's batch job runs them, strategy `B`'s statistics: after
  * each audience build, count the customers, then each segment's query in turn, appending one row
  * per segment to `segment_statistics`. A segment that already has a statistic created in the
  * build's period (`[cutoff, cutoff + periodSec)`) is skipped, the same-period dedupe. A rule
  * change counts the changed segment at once and appends without a dedupe, so a rule change and a
  * build in the same period can count a segment twice for one build and not at all for the next.
  * The `L*` strategies count every segment in one pass (`cdp_insert_statistics`) and replace the
  * changed segment's row on a rule change. See spec/cdp-bench/README.md
  */
object CdpInsertStatistics:
  /** The dedupe period after a build */
  val periodSec: Long = 24 * 3600L

  /** A query selecting the segments with a statistic created in the build period of `cutoff` */
  def countedQuery(cutoff: Long): String =
    s"""from cdp.main.segment_statistics
       |where created_sec >= ${cutoff} and created_sec < ${cutoff + periodSec}
       |select distinct segment""".stripMargin

  /**
    * `B`'s statements for the build of epoch `e`: the customer count, then one count query per
    * segment not in `counted`, in rule order, appended together
    */
  def loopStatements(
      rules: Seq[CdpAudienceRule],
      e: CdpEpoch,
      windowMode: String,
      counted: Set[String]
  ): String =
    val customers =
      s"""from cdp.main.profiles
         |agg _.count as size
         |select ${e.epoch} as epoch, size, ${e.cutoff} as created_sec
         |append to cdp.main.audience_statistics""".stripMargin
    val counts = CdpAudienceRules
      .names(rules)
      .filterNot(counted.contains)
      .map(a => countQuery(a, rules, e.epoch, e.cutoff, e.cutoff, "build", windowMode))
    // Production keeps the rows outside the warehouse, so they are appended once: a file per
    // segment would add compactions production doesn't have
    val segments = counts
      .headOption
      .map { first =>
        val rest = counts
          .tail
          .map(c => s"concat {\n${c.linesIterator.map(l => s"  ${l}").mkString("\n")}\n}")
        (first +: rest :+ "append to cdp.main.segment_statistics").mkString("\n")
      }
    (customers +: segments.toSeq).mkString("\n")

  /**
    * One segment's statistic row for run `epoch`: the count of its query at `cutoff`, created at
    * `createdSec` by `job` (`build` or `rule_change`)
    */
  def countQuery(
      audience: String,
      rules: Seq[CdpAudienceRule],
      epoch: Int,
      cutoff: Long,
      createdSec: Long,
      job: String,
      windowMode: String
  ): String =
    val q = CdpSegmentQueries.query(audience, rules, cutoff, windowMode, "cdp.main.")
    s"""from {
       |${q.linesIterator.map(l => s"  ${l}").mkString("\n")}
       |} as s
       |agg _.count as size
       |select ${epoch} as epoch, '${audience}' as segment, size, '${job}' as job, ${createdSec} as created_sec"""
      .stripMargin

  /**
    * The statement of a rule-change job for `audience` after the build of `epoch`: `B` appends the
    * count; the `L*` strategies replace the run's row of the segment
    */
  def ruleChangeStatement(
      audience: String,
      rules: Seq[CdpAudienceRule],
      epoch: Int,
      cutoff: Long,
      at: Long,
      windowMode: String,
      append: Boolean
  ): String =
    val count = countQuery(audience, rules, epoch, cutoff, at, "rule_change", windowMode)
    if append then
      s"${count}\nappend to cdp.main.segment_statistics"
    else
      s"""from cdp.main.segment_statistics
         |where not (epoch = ${epoch} and segment = '${audience}')
         |concat {
         |${count.linesIterator.map(l => s"  ${l}").mkString("\n")}
         |}
         |save to cdp.main.segment_statistics""".stripMargin

  /**
    * The audit: every run up to `lastEpoch` and audience of `audiences` whose number of segment
    * statistics isn't one, as (epoch, segment, rows)
    */
  def auditQuery(lastEpoch: Int, audiences: Seq[String]): String =
    val runs  = (1 to lastEpoch).map(e => s"[${e}]").mkString("[", ", ", "]")
    val names = audiences.map(a => s"['${a}']").mkString("[", ", ", "]")
    s"""from ${runs} as r(epoch)
       |cross join ${names} as a(segment)
       |left join {
       |  from cdp.main.segment_statistics
       |  select epoch as stat_epoch, segment as stat_segment, size
       |} as s
       |  on stat_epoch = epoch and stat_segment = segment
       |select epoch, segment, size
       |group by epoch, segment
       |agg size.count as n
       |where n != 1
       |select epoch, segment, n
       |order by epoch, segment""".stripMargin

end CdpInsertStatistics

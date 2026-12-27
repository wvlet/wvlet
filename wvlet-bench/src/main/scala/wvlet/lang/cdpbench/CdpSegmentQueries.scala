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

/**
  * Segmentation as a production CDP runs it: each audience's rules compiled to one Wvlet query over
  * the profiles (the job's customers table), the behavior tables, and the computed attributes,
  * selecting the member profile ids. Strategy `B` runs one such query per audience; the queries
  * also compile to DuckDB SQL, where they run over the oracle's tables.
  *
  * `windowMode` sets the time window of an events condition: `cutoff` counts events in `(cutoff -
  * window, cutoff]` (the policy), and `truncated` truncates the cutoff to the window's unit (a day,
  * hour, or minute, the largest that divides the window) and counts events in `[end - window,
  * end)`. See spec/cdp-bench/REFERENCE.md
  */
object CdpSegmentQueries:
  /** The time-window semantics of events conditions */
  val windowModes: Seq[String] = Seq("cutoff", "truncated")

  /** Refuse an unknown window mode */
  def validateMode(windowMode: String): Unit =
    if !windowModes.contains(windowMode) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"segment window mode ${windowMode} isn't one of ${windowModes.mkString(", ")}"
        )

  /** The behavior table of each event source */
  private val behaviors: Seq[String] = Seq("web", "app", "email", "orders")

  /**
    * The query selecting the members of `audience` at `cutoff`, one `profile_id` column. Tables are
    * named with `prefix` (`cdp.main.` on L-Store, empty over the oracle's DuckDB tables)
    */
  def query(
      audience: String,
      rules: Seq[CdpAudienceRule],
      cutoff: Long,
      windowMode: String,
      prefix: String
  ): String =
    validateMode(windowMode)
    Gen(rules, cutoff, windowMode, prefix).audience(audience, "a", 0)

  /** One query per audience, in rule order, as (audience, query) */
  def queries(
      rules: Seq[CdpAudienceRule],
      cutoff: Long,
      windowMode: String,
      prefix: String
  ): Seq[(String, String)] = CdpAudienceRules
    .names(rules)
    .map(a => a -> query(a, rules, cutoff, windowMode, prefix))

  /**
    * Statements that save every audience's members to `cdp.main.audience_evaluated`, one query per
    * audience: the first saves, the rest append
    */
  def evaluateStatements(rules: Seq[CdpAudienceRule], cutoff: Long, windowMode: String): String =
    queries(rules, cutoff, windowMode, "cdp.main.")
      .zipWithIndex
      .map { case ((a, q), i) =>
        val write =
          if i == 0 then
            "save to"
          else
            "append to"
        s"from {\n${indent(
            q
          )}\n} as s\nselect '${a}' as audience, s.profile_id\n${write} cdp.main.audience_evaluated"
      }
      .mkString("\n")

  /**
    * The shape of every audience of `rules`, in rule order: its groups, conditions, references,
    * events conditions with no source, and the length of its query at `cutoff`
    */
  def shapes(rules: Seq[CdpAudienceRule], cutoff: Long, windowMode: String): Seq[CdpSegmentShape] =
    queries(rules, cutoff, windowMode, "cdp.main.").map { (a, q) =>
      val conds = rules.filter(_.audience == a).groupBy(r => (r.grp, r.cond)).values.map(_.head)
      CdpSegmentShape(
        a,
        groups = conds.map(_.grp).toSet.size,
        conditions = conds.size,
        references = conds.count(_.kind == "audience"),
        anySource = conds.count(r => r.kind == "events" && r.eventSource.isEmpty),
        queryChars = q.length
      )
    }

  private def indent(s: String): String = s.linesIterator.map(l => s"  ${l}").mkString("\n")

  private case class Gen(
      rules: Seq[CdpAudienceRule],
      cutoff: Long,
      windowMode: String,
      prefix: String
  ):
    private def table(name: String): String = s"${prefix}${name}"

    def audience(name: String, alias: String, depth: Int): String =
      val groups = rules
        .filter(_.audience == name)
        .groupBy(_.grp)
        .toSeq
        .sortBy(_._1)
        .map { (_, rs) =>
          rs.groupBy(_.cond)
            .toSeq
            .sortBy(_._1)
            .map((_, c) => condition(c, alias, depth))
            .mkString("(", "\n  and ", ")")
        }
      s"-- Segment ${name}\nfrom ${table("profiles")} as ${alias}\nwhere ${groups.mkString(
          "\n  or "
        )}\nselect ${alias}.profile_id"

    // A condition is any of its rows; negation wraps it
    private def condition(rs: Seq[CdpAudienceRule], alias: String, depth: Int): String =
      val r    = rs.head
      val expr =
        r.kind match
          case "attribute" =>
            val col =
              if r.attribute.endsWith("_opt_in") then
                s"${alias}.${r.attribute}.to_string"
              else
                s"${alias}.${r.attribute}"
            val values = rs.map(x => s"'${x.value}'").distinct.mkString(", ")
            s"(${alias}.${r.attribute} is not null and ${col} in (${values}))"
          case "events" =>
            s"${alias}.profile_id in (${indent(events(r)).trim})"
          case "computed" =>
            val test =
              if r.value.nonEmpty then
                s"text_value = '${r.value}'"
              else
                s"num_value >= ${r.minCount}"
            s"${alias}.profile_id in (from ${table(
                "profile_attributes_computed"
              )} where attribute = '${r.attribute}' and ${test} select profile_id)"
          case "product" | "campaign" =>
            s"${alias}.profile_id in (${indent(events(r)).trim})"
          case "order_lines" =>
            s"${alias}.profile_id in (${indent(orderLines(r)).trim})"
          case "audience" =>
            s"${alias}.profile_id in (${indent(audience(r.ref, s"r${depth + 1}", depth + 1)).trim})"
          case other =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"unknown condition kind ${other}")
      if r.negate then
        s"not (${expr})"
      else
        expr

    end condition

    // The current version of the product or campaign `col`, when the condition tests one of its
    // attributes: a join and a filter
    private def catalog(r: CdpAudienceRule, col: String): (String, Option[String]) =
      val (t, key) =
        if r.kind == "campaign" then
          ("campaign_catalog", "campaign_id")
        else
          ("product_catalog", "product_id")
      if r.attribute.isEmpty then
        ("", None)
      else
        (s"\njoin ${table(t)} as c on c.${key} = ${col}", Some(s"c.${r.attribute} = '${r.value}'"))

    // The profiles with at least min_count matching events; a product condition counts only events
    // whose product's current attribute is the value
    private def events(r: CdpAudienceRule): String =
      val source =
        if r.eventSource.nonEmpty then
          s"${table(s"behavior_${r.eventSource}")} as e"
        else
          // Any source counts each event once, though an event may be in several behaviors
          val cols  = "profile_id, node, event_id, event_type, product_id, campaign_id, event_sec"
          val first = s"from ${table(s"behavior_${behaviors.head}")} select ${cols}"
          val rest  = behaviors
            .tail
            .map(b => s"concat { from ${table(s"behavior_${b}")} select ${cols} }")
          (first +: rest :+ s"select distinct ${cols}").mkString("{\n  ", "\n  ", "\n} as e")
      val (joinCatalog, product) =
        if r.kind == "product" then
          catalog(r, "e.product_id")
        else if r.kind == "campaign" then
          catalog(r, "e.campaign_id")
        else
          ("", None)
      val joinProfile =
        if r.afterAttribute.nonEmpty then
          s"\njoin ${table("profiles")} as p on e.profile_id = p.profile_id"
        else
          ""
      val filters =
        Seq(
          product,
          Option.when(r.eventType.nonEmpty)(s"e.event_type = '${r.eventType}'"),
          window(r.windowSec),
          Option.when(r.keyType == "customer_id")("e.node.starts_with('c:')"),
          Option.when(r.keyType == "anonymous_id")("e.node.starts_with('d:')"),
          Option.when(r.afterAttribute.nonEmpty)(
            s"(p.${r.afterAttribute}_sec is null or e.event_sec > p.${r.afterAttribute}_sec)"
          )
        ).flatten
      val where =
        if filters.isEmpty then
          ""
        else
          s"\nwhere ${filters.mkString("\n  and ")}"
      val select =
        if r.minCount <= 1 then
          "\nselect distinct e.profile_id"
        else
          // One row per event, so counting rows counts events
          s"\nselect e.profile_id\ngroup by profile_id\nagg _.count as n\nwhere n >= ${r
              .minCount}\nselect profile_id"
      s"from ${source}${joinCatalog}${joinProfile}${where}${select}"

    end events

    // The profiles with at least min_count kept lines of their orders, timed by the purchase, of a
    // product whose current attribute is the value when the condition names one
    private def orderLines(r: CdpAudienceRule): String =
      val (joinCatalog, product) = catalog(r, "l.product_id")
      val filters = ("l.status = 'kept'" +: (window(r.windowSec).toSeq ++ product)).mkString(
        "\n  and "
      )
      val select =
        if r.minCount <= 1 then
          "\nselect distinct e.profile_id"
        else
          // One row per line: an order is one event of its profile
          s"\nselect e.profile_id\ngroup by profile_id\nagg _.count as n\nwhere n >= ${r
              .minCount}\nselect profile_id"
      s"""from ${table("behavior_orders")} as e
         |join ${table("order_line_state")} as l on l.order_id = e.event_id${joinCatalog}
         |where ${filters}${select}""".stripMargin

    private def window(windowSec: Long): Option[String] =
      if windowSec == 0 then
        None
      else if windowMode == "cutoff" then
        Some(s"e.event_sec > ${cutoff - windowSec} and e.event_sec <= ${cutoff}")
      else
        val unit = Seq(86400L, 3600L, 60L, 1L).find(windowSec % _ == 0).get
        val end  = Math.floorDiv(cutoff, unit) * unit
        Some(s"e.event_sec >= ${end - windowSec} and e.event_sec < ${end}")

  end Gen

end CdpSegmentQueries

/** The members of one audience after one epoch under one segment window mode */
case class CdpSegmentWindowRow(epoch: Int, audience: String, windowMode: String, members: Long)

object CdpSegmentCheck:
  import java.nio.file.Files
  import java.nio.file.Path
  import java.nio.file.Paths

  /**
    * Run every audience's query after epoch `e`, under each window mode, on `b`'s L-Store database
    * and, compiled to DuckDB SQL, over the oracle's tables, and fail unless both give the same
    * members. Under the `cutoff` mode the members of a base audience must also be the oracle's.
    * Returns the member counts per mode, whose differences are findings of the segmentation job
    */
  def agree(b: CdpBenchArm, oracle: CdpOracle, e: CdpEpoch): Seq[CdpSegmentWindowRow] =
    val base  = CdpOracle.audiences
    val rules = b.audienceRules
    val want  =
      oracle
        .query("from audience_members\nselect audience, profile_id")
        .groupBy(_.head)
        .view
        .mapValues(_.map(_(1)).toSet)
        .toMap
    for
      mode   <- CdpSegmentQueries.windowModes
      (a, q) <- CdpSegmentQueries.queries(rules, e.cutoff, mode, "cdp.main.")
    yield
      val engine = b.rows(q).map(r => CdpOracle.text(r.head)).toSet
      val duckdb =
        oracle.query(CdpSegmentQueries.query(a, rules, e.cutoff, mode, "")).map(_.head).toSet
      if engine != duckdb then
        throw AssertionError(
          s"segment ${a} (${mode}) at epoch ${e.epoch}: L-Store ${engine
              .toSeq
              .sorted} but DuckDB ${duckdb.toSeq.sorted}"
        )
      if mode == "cutoff" && base.contains(a) && duckdb != want.getOrElse(a, Set.empty) then
        throw AssertionError(
          s"segment ${a} at epoch ${e.epoch} gives ${duckdb.toSeq.sorted} but the oracle ${want
              .getOrElse(a, Set.empty)
              .toSeq
              .sorted}"
        )
      CdpSegmentWindowRow(e.epoch, a, mode, engine.size)

  end agree

  /**
    * Write the member counts per window mode to `segment_windows.tsv` in the run's folder, and each
    * audience's query at `cutoff` to `segments/<audience>.wv`, so a reader can compile one alone
    */
  def write(runId: String, rows: Seq[CdpSegmentWindowRow], b: CdpBenchArm, cutoff: Long): Path =
    val p = Paths.get("target", "cdp-bench", runId, "segment_windows.tsv")
    Files.createDirectories(p.resolveSibling("segments"))
    CdpSegmentQueries
      .queries(b.audienceRules, cutoff, b.run.segmentWindow, "cdp.main.")
      .foreach((a, q) => Files.writeString(p.resolveSibling(s"segments/${a}.wv"), s"${q}\n"))
    Files.writeString(
      p,
      rows
        .map(r => s"${r.epoch}\t${r.audience}\t${r.windowMode}\t${r.members}")
        .mkString("epoch\taudience\twindow_mode\tmembers\n", "\n", "\n")
    )
    p

end CdpSegmentCheck

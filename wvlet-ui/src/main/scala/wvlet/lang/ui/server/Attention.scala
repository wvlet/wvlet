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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.frontend.ClusterInfo
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QuerySummary

import java.time.Instant

/** How urgent an attention card is */
enum Severity(val cssName: String, val rank: Int):
  case Critical extends Severity("bad", 0)
  case Warning  extends Severity("warn", 1)
  case Info     extends Severity("info", 2)

/** What a button on an attention card does */
enum AttentionAction(val label: String):
  case OpenQuery(id: String)            extends AttentionAction("Open query")
  case CancelQuery(id: String)          extends AttentionAction("Cancel")
  case ExploreQuery(id: String)         extends AttentionAction("Open in Explore")
  case OpenFlow(flow: FlowKey)          extends AttentionAction("Open in Flows")
  case ResumeRun(runId: String)         extends AttentionAction("Resume")
  case OpenClient(client: String)       extends AttentionAction("Open client")
  case OpenQueries(status: QueryStatus) extends AttentionAction("Show queries")

/**
  * Something that needs a person: what happened, why it matters (with numbers), and what to do
  *
  * @param id
  *   Stable across polls while the cause lasts, so a dismissed card stays dismissed
  */
case class Attention(
    id: String,
    severity: Severity,
    tag: String,
    title: String,
    detail: String,
    actions: Seq[AttentionAction],
    at: Option[Instant] = None
)

/**
  * Rules that turn the server's state into attention cards. Each rule reads only what the current
  * API reports: kept queries, cluster health, and recorded flow runs
  */
object Attention:
  /** A query queued longer than this needs a look */
  val LongQueueMillis: Long = 30000L

  /** The memory pool share above which new queries wait */
  val MemoryWarnRatio: Double = 0.9

  /** Failed queries looked at, by creation time */
  val RecentMillis: Long = 3600000L

  /** A dismissed card may come back once its cause was gone for this long */
  val GoneMillis: Long = 60000L

  /**
    * The dismissed cards that stay hidden, each with when it was last raised
    *
    * @param raised
    *   the ids of the cards for the state at `nowMillis`
    */
  def stillDismissed(
      dismissed: Map[String, Long],
      raised: Set[String],
      nowMillis: Long
  ): Map[String, Long] = dismissed.collect {
    case (id, _) if raised.contains(id) =>
      id -> nowMillis
    case (id, last) if nowMillis - last < GoneMillis =>
      id -> last
  }

  def of(
      queries: Seq[QuerySummary],
      cluster: Option[ClusterInfo],
      flows: Map[FlowKey, FlowHistory],
      now: Instant
  ): Seq[Attention] =
    val cards = Seq.newBuilder[Attention]
    val nowMs = now.toEpochMilli

    // Flow runs: the latest run failed, or runs far longer than usual
    flows
      .values
      .foreach { h =>
        h.latest
          .foreach { r =>
            val stages      = r.stages
            val failedStage = stages.find(_.state == "failed")
            r.state match
              case "failed" =>
                cards +=
                  Attention(
                    s"flow-failed-${r.runId}",
                    Severity.Critical,
                    "flow",
                    s"Flow ${h.flow} failed" + failedStage.map(s => s" at ${s.name}").getOrElse(""),
                    failedStage
                      .flatMap(_.error)
                      .map(firstLine)
                      .getOrElse("The latest run did not finish") +
                      s" (started ${Fmt.duration(nowMs - r.startedAtMillis)} ago)",
                    Seq(AttentionAction.OpenFlow(h.flow), AttentionAction.ResumeRun(r.runId)),
                    Some(Instant.ofEpochMilli(r.startedAtMillis))
                  )
              case state @ ("running" | "success") =>
                val ms      = Workload.runMillis(r, nowMs).toDouble
                val running = state == "running"
                h.baseline
                  .filter(_.isFarOver(ms))
                  .foreach { b =>
                    val verb =
                      if running then
                        "is running"
                      else
                        "took"
                    cards +=
                      Attention(
                        s"flow-slow-${r.runId}",
                        Severity.Warning,
                        "SLO",
                        s"Flow ${h.flow} ${verb} far longer than usual",
                        s"${
                            if running then
                              "Running"
                            else
                              "Ran"
                          } ${Fmt.duration(ms.toLong)} against a usual ${Fmt.duration(
                            b.median.toLong
                          )} ± ${Fmt.duration(b.mad.toLong)} (${f"${b.distance(
                              ms
                            )}%.1f"} MAD over, ${b.count} earlier runs).",
                        Seq(AttentionAction.OpenFlow(h.flow)),
                        Some(Instant.ofEpochMilli(r.startedAtMillis))
                      )
                  }
              case _ =>
            end match
          }
      }

    val groups = Workload.signatures(queries)

    // A running query far slower than earlier runs of its signature
    groups.foreach { g =>
      g.queries
        .filter(_.status == QueryStatus.RUNNING)
        .foreach { q =>
          val ms = Workload.elapsedMillis(q, now).toDouble
          g.baseline
            .filter(_.isFarOver(ms))
            .foreach { b =>
              cards +=
                Attention(
                  s"query-slow-${q.queryId}",
                  Severity.Warning,
                  "SLO",
                  s"A query is running far longer than its usual ${Fmt.duration(b.median.toLong)}",
                  s"${Fmt.duration(ms.toLong)} so far, ${f"${b.distance(ms)}%.1f"} MAD over ${b
                      .count} earlier runs of the same signature: ${short(g.signature)}",
                  Seq(AttentionAction.OpenQuery(q.queryId), AttentionAction.CancelQuery(q.queryId)),
                  q.startedAt
                )
            }
        }
    }

    // Recent failures, one card per signature
    groups.foreach { g =>
      val failed = g
        .queries
        .filter(q =>
          q.status == QueryStatus.FAILED && nowMs - q.createdAt.toEpochMilli <= RecentMillis
        )
      failed
        .headOption
        .foreach { q =>
          val runs =
            if failed.size == 1 then
              "1 run"
            else
              s"${failed.size} runs"
          cards +=
            Attention(
              s"query-failed-${q.queryId}",
              Severity.Critical,
              "failed",
              s"${runs} failed: ${short(g.signature)}",
              s"${q
                  .errorMessage
                  .map(firstLine)
                  .getOrElse("No error message was kept")} (client ${Workload.clientOf(q)})",
              Seq(
                AttentionAction.OpenQuery(q.queryId),
                AttentionAction.ExploreQuery(q.queryId),
                AttentionAction.OpenClient(Workload.clientOf(q))
              ),
              Some(q.createdAt)
            )
        }
    }

    // Queries waiting long for a slot
    val waiting = queries.filter(q =>
      q.status == QueryStatus.QUEUED && q.queuedMillis >= LongQueueMillis
    )
    if waiting.nonEmpty then
      val oldest = waiting.maxBy(_.queuedMillis)
      cards +=
        Attention(
          s"queued-${oldest.queryId}",
          Severity.Warning,
          "queue",
          s"${waiting.size} ${plural(waiting.size, "query", "queries")} waiting for a slot",
          s"The oldest has waited ${Fmt.duration(oldest.queuedMillis)}." +
            cluster
              .map(c => s" ${c.queries.running} of ${c.queries.maxRunning} slots are busy.")
              .getOrElse(""),
          Seq(AttentionAction.OpenQueries(QueryStatus.QUEUED)),
          Some(oldest.createdAt)
        )

    cluster.foreach { c =>
      val pool = c.memoryPool
      pool
        .capacityBytes
        .filter(cap => cap > 0 && pool.reservedBytes.toDouble / cap >= MemoryWarnRatio)
        .foreach { cap =>
          cards +=
            Attention(
              "memory-pool",
              Severity.Warning,
              "memory",
              s"Engine memory is at ${Fmt.percent(pool.reservedBytes, cap)}% of the pool",
              s"${Fmt.bytes(pool.reservedBytes)} of ${Fmt.bytes(cap)} held by ${pool
                  .openQueries} ${plural(pool.openQueries, "query", "queries")}. " +
                "New queries wait until memory is released.",
              Seq(AttentionAction.OpenQueries(QueryStatus.RUNNING))
            )
        }
      if pool.killedQueries > 0 then
        cards +=
          Attention(
            s"killed-${pool.killedQueries}",
            Severity.Info,
            "memory",
            s"The low-memory killer stopped ${pool.killedQueries} ${plural(
                pool.killedQueries.toInt,
                "query",
                "queries"
              )} since the server started",
            "It stops the query holding the most memory when the pool stays full. " +
              "Raise --memory-pool-size or --max-query-memory if this keeps happening.",
            Seq(AttentionAction.OpenQueries(QueryStatus.FAILED))
          )
    }

    cards
      .result()
      .sortBy(a => (a.severity.rank, -a.at.map(_.toEpochMilli).getOrElse(Long.MaxValue)))

  end of

  private def firstLine(s: String): String =
    val line = s.linesIterator.find(_.trim.nonEmpty).getOrElse("").trim
    if line.length > 200 then
      line.take(199) + "…"
    else
      line

  /** A signature short enough for a sentence */
  def short(signature: String): String =
    if signature.length > 60 then
      signature.take(59) + "…"
    else
      signature

  def plural(n: Int, one: String, many: String): String =
    if n == 1 then
      one
    else
      many

end Attention

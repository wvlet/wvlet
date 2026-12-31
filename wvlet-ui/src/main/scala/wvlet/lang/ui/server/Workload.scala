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

import wvlet.lang.api.v1.flow.FlowApi.FlowRunSummary
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QuerySummary

import java.time.Instant

/**
  * The queries of one plan signature
  *
  * @param baseline
  *   The usual run time (ms) of its finished runs
  */
case class SignatureGroup(
    signature: String,
    queries: Seq[QuerySummary],
    baseline: Option[Baseline]
):
  /** Newest first */
  def latest: QuerySummary = queries.head
  def failed: Int          = queries.count(_.status == QueryStatus.FAILED)
  def running: Int         = queries.count(_.status == QueryStatus.RUNNING)

/** The queries of one client: a session id, which stands in for an agent until clients name one */
case class ClientGroup(client: String, queries: Seq[QuerySummary], signatures: Seq[SignatureGroup]):
  def failed: Int     = queries.count(_.status == QueryStatus.FAILED)
  def runMillis: Long = queries.map(q => q.runMillis.getOrElse(0L)).sum

/** A flow of a deployed project, or of the server's work folder. Projects may share flow names */
case class FlowKey(name: String, project: Option[String] = None):
  override def toString: String = project.fold(name)(p => s"${p}/${name}")

object FlowKey:
  given Ordering[FlowKey] = Ordering.by(k => (k.name, k.project))

  def of(r: FlowRunSummary): FlowKey = FlowKey(r.flowName, r.project)

/**
  * The recorded runs of one flow, newest first, with the usual run time of earlier successful runs
  */
case class FlowHistory(flow: FlowKey, runs: Seq[FlowRunSummary], baseline: Option[Baseline]):
  def latest: Option[FlowRunSummary] = runs.headOption

/** Grouping and timing of the server's queries and flow runs for the job views */
object Workload:
  /** The label of queries sent without a session id */
  val NoSession: String = "no session"

  def clientOf(q: QuerySummary): String = q.sessionId.filter(_.nonEmpty).getOrElse(NoSession)

  /** Run time so far (running) or in total (finished), in ms */
  def elapsedMillis(q: QuerySummary, now: Instant): Long = q
    .runMillis
    .getOrElse(q.startedAt.map(s => now.toEpochMilli - s.toEpochMilli).getOrElse(0L))

  /** Queries grouped by signature, the group with the newest query first */
  def signatures(queries: Seq[QuerySummary]): Seq[SignatureGroup] = queries
    .groupBy(q => Signature.of(q.queryHead))
    .toSeq
    .map { (sig, qs) =>
      val sorted = qs.sortBy(q => -q.createdAt.toEpochMilli)
      val done   = sorted.filter(_.status == QueryStatus.FINISHED).flatMap(_.runMillis)
      SignatureGroup(sig, sorted, Baseline.of(done.map(_.toDouble)))
    }
    .sortBy(g => -g.latest.createdAt.toEpochMilli)

  /** Queries grouped by client, the busiest client first */
  def clients(queries: Seq[QuerySummary]): Seq[ClientGroup] = queries
    .groupBy(clientOf)
    .toSeq
    .map((c, qs) => ClientGroup(c, qs.sortBy(q => -q.createdAt.toEpochMilli), signatures(qs)))
    .sortBy(c => (-c.queries.size, c.client))

  /** Counts of `times` per minute over the last `minutes` minutes, oldest first */
  def perMinute(times: Seq[Instant], now: Instant, minutes: Int): Seq[Double] =
    val end    = now.toEpochMilli
    val counts = Array.fill(minutes)(0.0)
    times.foreach { t =>
      val ago = ((end - t.toEpochMilli) / 60000L).toInt
      if ago >= 0 && ago < minutes then
        counts(minutes - 1 - ago) += 1
    }
    counts.toSeq

  /** Whether a run still waits in a queue or runs, so that its state will change */
  def isLive(r: FlowRunSummary): Boolean = r.state == "running" || r.state == "queued"

  /** Whether the latest run ended well, runs, or waits, and took no longer than usual so far */
  def isOnTime(h: FlowHistory, nowMillis: Long): Boolean = h
    .latest
    .exists { r =>
      r.state match
        case "queued" =>
          true
        case "running" | "success" =>
          h.baseline.forall(b => !b.isFarOver(runMillis(r, nowMillis).toDouble))
        case _ =>
          false
    }

  /** Run time of a flow run in ms, up to `nowMillis` while it runs */
  def runMillis(r: FlowRunSummary, nowMillis: Long): Long =
    r.finishedAtMillis.getOrElse(nowMillis) - r.startedAtMillis

  /**
    * Runs grouped by flow, each with the usual run time of its successful runs before the latest
    * one, so the latest run is compared against its predecessors only
    */
  def flowHistories(runs: Seq[FlowRunSummary], nowMillis: Long): Map[FlowKey, FlowHistory] = runs
    .groupBy(FlowKey.of)
    .map { (flow, rs) =>
      val sorted = rs.sortBy(r => -r.startedAtMillis)
      val ok     = sorted
        .drop(1)
        .filter(_.state == "success")
        .map(r => runMillis(r, nowMillis).toDouble)
      flow -> FlowHistory(flow, sorted, Baseline.of(ok))
    }

end Workload

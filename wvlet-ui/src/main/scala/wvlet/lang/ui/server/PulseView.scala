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

import org.scalajs.dom
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QuerySummary
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.ui.Badge
import wvlet.uni.ui.BadgeTone
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant

import java.time.Instant

/** What the buttons of the job views do, shared so every view links to the others the same way */
class UiActions(live: LiveData, console: ConsoleState, notebook: Notebook):

  def run(a: AttentionAction): Unit =
    a match
      case AttentionAction.OpenQuery(id) =>
        Page.go(Page.Console(Some(id)))
      case AttentionAction.CancelQuery(id) =>
        live.cancel(id)
      case AttentionAction.ExploreQuery(id) =>
        notebook.addFromQuery(id)
        Page.go(Page.Explore)
      case AttentionAction.OpenFlow(name) =>
        live.flowFocus := Some(name)
        Page.go(Page.Flows)
      case AttentionAction.ResumeRun(runId) =>
        live.resume(runId)
      case AttentionAction.OpenClient(c) =>
        live.client := Some(c)
        Page.go(Page.Agents(Some(c)))
      case AttentionAction.OpenQueries(status) =>
        console.onlyStatus(status)
        Page.go(Page.Console(None))

end UiActions

/**
  * The landing view: the last hour in one sentence, a few load trends, the cards that need a person
  * (most urgent first, each with its actions), and the workload grouped by client
  */
class PulseView(live: LiveData, actions: UiActions) extends RxElement:

  private def lastHour(qs: Seq[QuerySummary], now: Instant): Seq[QuerySummary] = qs.filter(q =>
    now.toEpochMilli - q.createdAt.toEpochMilli <= 3600000L
  )

  private def narrative: RxElement = live
    .queries
    .join(live.cards)
    .map { (qs, cards) =>
      val now         = live.now.get
      val recent      = lastHour(qs, now)
      val clients     = recent.map(Workload.clientOf).distinct.size
      val sigs        = recent.map(q => Signature.of(q.queryHead)).distinct.size
      val running     = qs.count(_.status == QueryStatus.RUNNING)
      val queued      = qs.count(_.status == QueryStatus.QUEUED)
      val flows       = live.histories.values.toSeq
      val failedFlows = flows.count(_.latest.exists(_.state == "failed"))
      val open        = cards.count(c => !live.dismissed.get.contains(c.id))
      p(
        cls -> "wv-narrative",
        span(
          s"${Fmt.count(recent.size)} ${Attention.plural(
              recent.size,
              "query",
              "queries"
            )} from ${clients} ${Attention.plural(
              clients,
              "client",
              "clients"
            )} in the last hour, in ${sigs} ${Attention.plural(
              sigs,
              "signature",
              "signatures"
            )}. ${running} running, ${queued} queued. "
        ),
        if flows.isEmpty then
          span()
        else
          span(
            s"${flows.size} ${Attention.plural(flows.size, "flow", "flows")} recorded" + (
              if failedFlows > 0 then
                s", ${failedFlows} failed on the latest run. "
              else
                ", none failing. "
            )
          )
        ,
        if open == 0 then
          span(cls -> "wv-narrative__ok", "Nothing needs you.")
        else
          span(
            cls -> "wv-narrative__hot",
            s"${open} ${Attention.plural(open, "thing needs", "things need")} you."
          )
      )
    }

  private def kpi(
      label: String,
      value: String,
      unit: String,
      series: Seq[Double],
      tone: String
  ): RxElement = div(
    cls -> s"wv-kpi wv-kpi--${tone}",
    div(cls -> "wv-kpi__label", label),
    div(cls -> "wv-kpi__value", value, span(cls -> "wv-kpi__unit", unit)),
    Widgets.sparkline(series, label = s"${label} trend")
  )

  private def kpis: RxElement = live
    .runs
    .join(live.queries)
    .map { (_, qs) =>
      val now        = live.now.get
      val nowMs      = now.toEpochMilli
      val perMin     = Workload.perMinute(qs.map(_.createdAt), now, 30)
      val failed     = qs.filter(_.status == QueryStatus.FAILED)
      val failedMin  = Workload.perMinute(failed.map(_.createdAt), now, 30)
      val recentFail = lastHour(failed, now).size
      val recent     = lastHour(qs, now)
      val sigs       = recent.map(q => Signature.of(q.queryHead)).distinct.size
      // Distinct signatures first seen in each minute: new kinds of work, not repeats
      val firstSeen =
        recent
          .groupBy(q => Signature.of(q.queryHead))
          .values
          .map(_.minBy(_.createdAt.toEpochMilli).createdAt)
          .toSeq
      val histories = live.histories.values.toSeq
      val onTime    = histories.count { h =>
        h.latest
          .exists(r =>
            r.state == "success" &&
              h.baseline
                .forall(b =>
                  b.deviation(Workload.runMillis(r, nowMs).toDouble) != Deviation.Anomalous
                )
          )
      }
      val runStarts = Workload.perMinute(
        live.runs.get.map(r => java.time.Instant.ofEpochMilli(r.startedAtMillis)),
        now,
        30
      )
      div(
        cls -> "wv-kpis",
        kpi(
          "Queries / min",
          perMin.lastOption.map(_.toInt.toString).getOrElse("0"),
          "this minute",
          perMin,
          "accent"
        ),
        kpi(
          "Signatures",
          sigs.toString,
          "last hour",
          Workload.perMinute(firstSeen, now, 30),
          "accent"
        ),
        kpi(
          "Flows on time",
          if histories.isEmpty then
            "–"
          else
            s"${onTime}/${histories.size}"
          ,
          "latest runs",
          runStarts,
          if onTime < histories.size then
            "bad"
          else
            "accent"
        ),
        kpi(
          "Failed queries",
          recentFail.toString,
          "last hour",
          failedMin,
          if recentFail > 0 then
            "bad"
          else
            "muted"
        )
      )
    }

  private def card(c: Attention): RxElement = div(
    cls -> s"wv-card wv-card--${c.severity.cssName}",
    div(
      cls -> "wv-card__head",
      Badge(c.tag).withTone(
        c.severity match
          case Severity.Critical =>
            BadgeTone.Danger
          case Severity.Warning =>
            BadgeTone.Accent
          case Severity.Info =>
            BadgeTone.Neutral
      ),
      span(cls -> "wv-card__title", c.title),
      c.at.map(t => span(cls -> "wv-card__when", Fmt.ago(t, live.now.get))).getOrElse(span())
    ),
    div(cls -> "wv-card__detail", c.detail),
    div(
      cls -> "wv-card__actions",
      c.actions
        .zipWithIndex
        .map { (a, i) =>
          Button(a.label)
            .withSize(ButtonSize.Small)
            .withVariant(
              if i == 0 then
                ButtonVariant.Primary
              else
                ButtonVariant.Default
            )
            .onClick(() => actions.run(a))
        },
      Button("Dismiss")
        .withSize(ButtonSize.Small)
        .withVariant(ButtonVariant.Ghost)
        .onClick(() => live.dismiss(c.id))
    )
  )

  private def inbox: RxElement = live
    .openCards
    .join(live.loaded)
    .map { (cs, loaded) =>
      if !loaded then
        div(cls -> "wv-empty", "Reading the server's state…")
      else if cs.isEmpty then
        div(
          cls -> "wv-empty wv-empty--calm",
          div(cls -> "wv-empty__title", "Nothing needs you right now."),
          div(
            cls -> "wv-muted",
            "Checked: failed queries and flow runs, queries and flows far slower than their usual run time, the queue, and engine memory."
          )
        )
      else
        div(cls -> "wv-inbox", cs.map(card))
    }

  private def clients: RxElement = live
    .queries
    .map { qs =>
      val now = live.now.get
      val cs  = Workload.clients(lastHour(qs, now)).take(8)
      if cs.isEmpty then
        div(cls -> "wv-empty wv-empty--small", "No queries in the last hour.")
      else
        div(
          cls -> "wv-intents",
          cs.map { c =>
            a(
              cls     -> "wv-intent",
              href    -> Page.Agents(Some(c.client)).hash,
              onclick -> { (e: dom.MouseEvent) =>
                e.preventDefault()
                actions.run(AttentionAction.OpenClient(c.client))
              },
              span(
                cls -> "wv-intent__text",
                span(
                  cls -> "wv-intent__goal",
                  c.signatures.headOption.map(_.signature).getOrElse("")
                ),
                span(
                  cls -> "wv-intent__client",
                  s"${c.client} · ${c.signatures.size} ${Attention.plural(
                      c.signatures.size,
                      "signature",
                      "signatures"
                    )}" + (
                    if c.failed > 0 then
                      s" · ${c.failed} failed"
                    else
                      ""
                  )
                )
              ),
              Widgets.sparkline(
                Workload.perMinute(c.queries.map(_.createdAt), now, 30),
                label = s"${c.client} queries per minute"
              ),
              span(cls -> "wv-intent__count", Fmt.count(c.queries.size))
            )
          }
        )
      end if
    }

  override def render: RxElement = div(
    cls -> "wv-view wv-pulse",
    div(cls -> "wv-eyebrow", "Pulse · last hour"),
    narrative,
    kpis,
    div(
      cls -> "wv-pulse__grid",
      section(
        div(
          cls -> "wv-section-head",
          h2("Needs a person"),
          span(cls -> "wv-muted", "most urgent first")
        ),
        inbox
      ),
      section(
        div(
          cls -> "wv-section-head",
          h2("Workload by client"),
          span(cls -> "wv-muted", "queries in the last hour")
        ),
        clients,
        p(
          cls -> "wv-note",
          "Queries are grouped by client session, then by plan signature, so thousands of agent queries read as a few lines. Open a client to see its signatures."
        )
      )
    )
  )

end PulseView

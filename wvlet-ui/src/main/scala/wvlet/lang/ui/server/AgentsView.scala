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
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.ui.Badge
import wvlet.uni.ui.BadgeTone
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant

/**
  * Who is querying the server, and what: one row per client (a session id stands in for an agent
  * until clients name themselves), and for the selected client a timeline of its last hour and its
  * plan signatures, each with its usual run time. A person reads the plan of work, not every query
  */
class AgentsView(live: LiveData, actions: UiActions) extends RxElement:
  import AgentsView.*

  private def select(c: String): Unit =
    live.client := Some(c)
    Page.go(Page.Agents(Some(c)))

  private def clientList(cs: Seq[ClientGroup], sel: Option[String]): RxElement =
    val total = cs.map(_.runMillis).sum.max(1L)
    div(
      cls       -> "wv-clients",
      role      -> "listbox",
      ariaLabel -> "Clients",
      cs.map { c =>
        val on    = sel.contains(c.client)
        val share = Fmt.percent(c.runMillis, total)
        button(
          tpe              -> "button",
          role             -> "option",
          aria("selected") -> on.toString,
          cls              -> (
            if on then
              "wv-client wv-client--selected"
            else
              "wv-client"
          ),
          onclick -> { (_: dom.MouseEvent) =>
            select(c.client)
          },
          span(
            cls       -> "wv-client__avatar",
            styleAttr -> s"background: ${colorOf(c.client)}",
            initial(c.client)
          ),
          span(
            cls -> "wv-client__text",
            span(
              cls -> "wv-client__name",
              c.client,
              if c.failed > 0 then
                span(cls -> "wv-client__badge", Badge(c.failed.toString).withTone(BadgeTone.Danger))
              else
                span()
            ),
            span(
              cls -> "wv-client__meta",
              s"${Fmt.count(c.queries.size)} ${Attention.plural(
                  c.queries.size,
                  "query",
                  "queries"
                )} · ${c.signatures.size} ${Attention.plural(
                  c.signatures.size,
                  "signature",
                  "signatures"
                )} · ${share}% of run time"
            ),
            Widgets.meter(share, s"${share}% of run time")
          )
        )
      }
    )

  end clientList

  private def timeline(c: ClientGroup): RxElement =
    val now                  = live.now.get.toEpochMilli
    val sigs                 = c.signatures.take(TimelineRows)
    val h                    = sigs.size * TlRow + 22
    def xOf(t: Long): Double = TlW * (1.0 - (now - t).toDouble / WindowMillis)
    svg(
      cls                                                -> "wv-timeline",
      viewBox                                            -> s"0 0 ${TlW} ${h}",
      wvlet.uni.dom.HtmlTags.attr("preserveAspectRatio") -> "none",
      role                                               -> "img",
      ariaLabel -> s"Queries of ${c.client} over the last hour, one row per signature",
      line(cls -> "wv-timeline__axis", x1 -> 0, x2 -> TlW, y1 -> (h - 18), y2 -> (h - 18)),
      (0 to 4).map { i =>
        val label =
          if i == 4 then
            "now"
          else
            s"-${60 - i * 15}m"
        svgText(
          cls        -> "wv-timeline__label",
          x          -> (i * TlW / 4),
          y          -> (h - 4),
          textAnchor -> (
            if i == 0 then
              "start"
            else if i == 4 then
              "end"
            else
              "middle"
          ),
          label
        )
      },
      sigs
        .zipWithIndex
        .flatMap { (s, row) =>
          s.queries
            .filter(q => now - q.createdAt.toEpochMilli <= WindowMillis)
            .map { q =>
              val tone =
                if q.status == QueryStatus.FAILED then
                  "bad"
                else if q.status == QueryStatus.RUNNING || q.status == QueryStatus.QUEUED then
                  "run"
                else
                  s"sig${row % Palette}"
              rect(
                cls    -> s"wv-timeline__tick wv-tick--${tone}",
                x      -> f"${xOf(q.createdAt.toEpochMilli).max(0.0).min(TlW - 3.0)}%.1f",
                y      -> (row * TlRow + 3),
                width  -> 3,
                height -> (TlRow - 6),
                rx     -> 1
              )
            }
        }
    )

  end timeline

  private def signatureTable(c: ClientGroup): RxElement =
    val now = live.now.get
    table(
      cls -> "wv-sigs",
      thead(
        tr(
          th("Signature"),
          th(cls -> "wv-num", "Runs"),
          th("Latest vs usual"),
          th(cls -> "wv-num", "Median"),
          th(cls -> "wv-num", "Rows"),
          th("")
        )
      ),
      tbody(
        c.signatures
          .zipWithIndex
          .map { (s, row) =>
            val q = s.latest
            tr(
              td(
                cls -> "wv-sigs__sig",
                span(
                  cls ->
                    s"wv-swatch wv-tick--${
                        if row < TimelineRows then
                          s"sig${row % Palette}"
                        else
                          "muted"
                      }"
                ),
                code(s.signature)
              ),
              td(
                cls -> "wv-num",
                Fmt.count(s.queries.size),
                if s.failed > 0 then
                  span(cls -> "wv-sigs__failed", s" · ${s.failed} failed")
                else
                  span()
              ),
              td(
                if q.status == QueryStatus.FAILED then
                  span(cls -> "wv-sigs__failed", s"latest ${q.status.toString.toLowerCase}")
                else
                  SloBar(
                    Workload.elapsedMillis(q, now),
                    s.baseline,
                    q.status == QueryStatus.RUNNING
                  )
              ),
              td(
                cls -> "wv-num",
                s.baseline.map(b => Fmt.duration(b.median.toLong)).getOrElse("–")
              ),
              td(
                cls -> "wv-num",
                q.resultRows.map(r => Fmt.rowCount(r.toLong, q.hasMoreRows)).getOrElse("–")
              ),
              td(
                cls -> "wv-sigs__actions",
                Button("Latest")
                  .withSize(ButtonSize.Small)
                  .withVariant(ButtonVariant.Ghost)
                  .onClick(() => actions.run(AttentionAction.OpenQuery(q.queryId))),
                Button("Explore")
                  .withSize(ButtonSize.Small)
                  .withVariant(ButtonVariant.Ghost)
                  .onClick(() => actions.run(AttentionAction.ExploreQuery(q.queryId)))
              )
            )
          }
      )
    )

  end signatureTable

  private def detail(c: ClientGroup): RxElement =
    val first   = c.queries.last.createdAt
    val last    = c.queries.head.createdAt
    val profile = c.queries.flatMap(_.profile).distinct
    div(
      cls -> "wv-agent",
      div(
        cls -> "wv-agent__head",
        span(
          cls       -> "wv-client__avatar wv-client__avatar--lg",
          styleAttr -> s"background: ${colorOf(c.client)}",
          initial(c.client)
        ),
        div(
          h2(cls -> "wv-agent__name", c.client),
          div(
            cls -> "wv-muted",
            Seq(
              Some(s"first seen ${Fmt.ago(first, live.now.get)}"),
              Some(s"last ${Fmt.ago(last, live.now.get)}"),
              Option.when(profile.nonEmpty)(s"profile ${profile.mkString(", ")}"),
              Some(s"${Fmt.duration(c.runMillis)} of run time")
            ).flatten.mkString(" · ")
          )
        )
      ),
      div(
        cls -> "wv-section-head",
        h2("Last hour"),
        span(cls -> "wv-muted", "one row per signature")
      ),
      timeline(c),
      div(
        cls -> "wv-section-head",
        h2("Plan signatures"),
        span(cls -> "wv-muted", "literals masked, so repeated lookups collapse into one row")
      ),
      div(cls -> "wv-table-wrap", signatureTable(c))
    )

  end detail

  override def render: RxElement = div(
    cls -> "wv-view wv-agents",
    div(
      cls -> "wv-view__head",
      div(
        div(cls -> "wv-eyebrow", "Agents · clients grouped by plan signature"),
        h1("Who is querying, and what"),
        p(
          cls -> "wv-lede",
          "Each client session is listed with its share of run time. Its queries collapse into plan signatures with a usual run time, so a person reads the plan of work instead of every query."
        )
      )
    ),
    live
      .queries
      .join(live.client)
      .map { (qs, sel) =>
        val cs = Workload.clients(qs)
        if cs.isEmpty then
          div(
            cls -> "wv-empty",
            div(cls -> "wv-empty__title", "No queries are kept yet."),
            div(
              cls -> "wv-muted",
              "Clients appear here as soon as they submit queries: agents over MCP, SDKs, the CLI, or Explore."
            )
          )
        else
          val current = sel.flatMap(s => cs.find(_.client == s)).getOrElse(cs.head)
          div(cls -> "wv-agents__grid", clientList(cs, Some(current.client)), detail(current))
      }
  )

end AgentsView

object AgentsView:
  val TimelineRows: Int    = 8
  val TlW: Int             = 760
  val TlRow: Int           = 18
  val WindowMillis: Double = 3600000.0
  val Palette: Int         = 6

  def initial(client: String): String = client
    .find(_.isLetter)
    .map(_.toUpper.toString)
    .getOrElse("?")

  /** A steady color per client name */
  def colorOf(client: String): String =
    val hue = (client.hashCode % 360 + 360) % 360
    s"hsl(${hue} 45% 45%)"

end AgentsView

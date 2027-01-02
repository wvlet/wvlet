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
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Cancelable
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.Badge
import wvlet.uni.ui.BadgeTone
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonVariant
import wvlet.uni.ui.ColorScheme
import wvlet.uni.ui.Input
import wvlet.uni.ui.Tooltip

import scala.scalajs.js
import scala.util.Try

/**
  * The web UI of `wvlet server start`. A rail on the left names four jobs, each a question a person
  * brings to the server, then the raw lists they drill down to. A live strip on top shows the
  * server's load. The shell polls the server once a second for every view
  */
class ServerUI(conn: ServerConnection) extends Polling:

  private val tokenInput = Rx.variable("")

  private val live                      = LiveData(conn)
  private[server] val state             = ConsoleState(conn)
  private val editor                    = EditorState(state)
  private[server] val notebook          = Notebook(conn)
  private val actions                   = UiActions(live, state, notebook)
  private val access                    = AccessState(conn)
  private val useTokenInstead           = Rx.variable(false)
  private val theme: RxVar[ColorScheme] = Rx.variable(ServerUI.savedTheme)
  private var themeBinding              = Cancelable.empty
  private var sessionWatch              = Cancelable.empty
  // The session whose replies the states above hold
  private var caller = conn.session.get

  private val onStorage: js.Function1[dom.StorageEvent, Unit] = e => notebook.readOtherTab(e)

  override protected def refresh(): Unit = live.refresh(full =
    Page.current.get match
      case Page.Console(_) | Page.Runs | Page.Cluster(_) | Page.Queues(_, _) | Page.Machines(_) =>
        false
      case _ =>
        true
  )

  override def onMount(node: Any): Unit =
    themeBinding = ColorScheme.bind(theme)
    conn.start()
    sessionWatch = conn
      .session
      .subscribe { s =>
        if s != caller then
          caller = s
          live.clear()
          state.clear()
          editor.clearRun()
          notebook.clearRuns()
          access.clearForNewCaller()
        live.findMonitor()
      }
    dom.window.addEventListener("storage", onStorage)
    super.onMount(node)

  override def beforeUnmount: Unit =
    themeBinding.cancel
    sessionWatch.cancel
    dom.window.removeEventListener("storage", onStorage)
    super.beforeUnmount

  private def selected(target: Page, current: Page): Boolean =
    (target, current) match
      case (Page.Cluster(_), Page.Cluster(_)) | (Page.Console(_), Page.Console(_)) |
          (Page.Agents(_), Page.Agents(_)) | (Page.Access(_), Page.Access(_)) |
          (Page.Access(_), Page.Audit) | (Page.Queues(_, _), Page.Queues(_, _)) |
          (Page.Machines(_), Page.Machines(_)) =>
        true
      case _ =>
        target == current

  private def navItem(
      target: Page,
      current: Page,
      title: String,
      question: String,
      icon: String,
      badge: Option[RxElement] = None
  ): RxElement =
    val on = selected(target, current)
    a(
      cls -> (
        if on then
          "wv-rail__item wv-rail__item--selected"
        else
          "wv-rail__item"
      ),
      href            -> target.hash,
      aria("current") -> (
        if on then
          "page"
        else
          "false"
      ),
      onclick -> { (e: dom.MouseEvent) =>
        e.preventDefault()
        // Coming back to a view keeps what it had open
        Page.go(
          target match
            case Page.Console(_) =>
              Page.Console(state.selected.get)
            case Page.Agents(_) =>
              Page.Agents(live.client.get)
            case Page.Queues(_, _) =>
              Page.Queues(live.job.get, live.jobHistory.get)
            case Page.Machines(_) =>
              Page.Machines(live.monitored.get)
            case Page.Access(_) =>
              Page.Access(access.selected.get.map(_.key))
            case other =>
              other
        )
      },
      span(cls -> s"wv-rail__icon wv-icon-${icon}", ariaHidden -> "true"),
      span(
        cls -> "wv-rail__text",
        span(cls -> "wv-rail__title", title),
        span(cls -> "wv-rail__question", question)
      ),
      badge.getOrElse(span())
    )

  end navItem

  private def attentionBadge: RxElement = live
    .openCards
    .map { cs =>
      if cs.isEmpty then
        span()
      else
        val tone =
          if cs.exists(_.severity == Severity.Critical) then
            BadgeTone.Danger
          else
            BadgeTone.Accent
        span(
          cls       -> "wv-rail__badge",
          ariaLabel -> s"${cs.size} need attention",
          Badge(cs.size.toString).withTone(tone)
        )
    }

  private def rail: RxElement = nav(
    cls       -> "wv-rail",
    ariaLabel -> "Views",
    a(
      cls  -> "wv-brand",
      href -> Page.Pulse.hash,
      img(cls -> "wv-brand__logo", src -> "./img/wvlet-icon.svg", alt -> ""),
      span(
        cls -> "wv-brand__text",
        span(cls -> "wv-brand__name", "Wvlet"),
        live
          .cluster
          .map {
            case Some(c) =>
              span(cls -> "wv-brand__sub", s"${c.serverId} · v${c.version}")
            case None =>
              span(cls -> "wv-brand__sub", "server")
          }
      )
    ),
    Page
      .current
      .map { r =>
        div(
          cls -> "wv-rail__group",
          navItem(Page.Pulse, r, "Pulse", "What needs me now?", "pulse", Some(attentionBadge)),
          navItem(Page.Flows, r, "Flows", "Is my data fresh and on time?", "flows"),
          navItem(Page.Agents(), r, "Agents", "Who is querying, and what?", "agents"),
          navItem(Page.Explore, r, "Explore", "Answer a question, keep it", "explore"),
          navItem(Page.Access(), r, "Access", "Who can reach what?", "access"),
          div(cls -> "wv-rail__label", "Drill down"),
          navItem(Page.Console(), r, "Queries", "Every kept query", "queries"),
          navItem(Page.Queues(), r, "Queues", "Why is my job waiting?", "queues"),
          navItem(Page.Runs, r, "Flow runs", "Every recorded run", "runs"),
          live
            .hasCluster
            .map {
              case true =>
                navItem(Page.Cluster(), r, "Cluster", "What is holding work back?", "cluster")
              case false =>
                span()
            },
          live
            .hasMachines
            .map {
              case true =>
                navItem(Page.Machines(), r, "Machines", "What runs, what waits?", "machines")
              case false =>
                span()
            }
        )
      },
    div(cls -> "wv-grow"),
    whoBox,
    div(
      cls -> "wv-rail__foot",
      themeSwitch,
      a(
        cls    -> "wv-rail__docs",
        href   -> "https://wvlet.org/wvlet/docs/usage/ui",
        target -> "_blank",
        "Docs"
      )
    )
  )

  private def themeSwitch: RxElement = div(
    cls       -> "wv-theme",
    role      -> "group",
    ariaLabel -> "Color theme",
    ColorScheme
      .values
      .toSeq
      .map { s =>
        Tooltip(
          s"${s.label} theme",
          button(
            tpe             -> "button",
            cls             -> "wv-theme__button",
            ariaLabel       -> s"${s.label} theme",
            aria("pressed") -> theme.map(t => (t == s).toString),
            onclick         -> { (_: dom.MouseEvent) =>
              theme := s
              ServerUI.saveTheme(s)
            },
            s match
              case ColorScheme.Light =>
                "☀︎"
              case ColorScheme.Dark =>
                "☾︎"
              case ColorScheme.System =>
                "◐︎"
          )
        )
      }
  )

  private def page(p: Page): RxElement =
    p match
      case Page.Pulse =>
        PulseView(live, actions)
      case Page.Flows =>
        FlowsView(live)
      case Page.Agents(sel) =>
        if sel.nonEmpty then
          live.client := sel
        AgentsView(live, actions)
      case Page.Explore =>
        ExploreView(notebook)
      case Page.Runs =>
        FlowRunsPage(conn)
      case Page.Queues(sel, history) =>
        live.job        := sel
        live.jobHistory := history
        QueuesView(conn, live)
      case Page.Machines(sel) =>
        live.monitored := sel
        MachinesView(conn, live)
      case Page.Cluster(sel) =>
        ClusterView(
          conn,
          sel,
          openStages =
            id =>
              state.tab := "stages"
              Page.go(Page.Console(Some(id)))
        )
      case Page.Console(_) =>
        WorkloadConsole(state, editor)
      case Page.Access(sel) =>
        AccessView(conn, access, sel)
      case Page.Audit =>
        AuditView(conn)

  /** Who is signed in, with Sign out, once the server has answered */
  private def whoBox: RxElement = conn
    .identity
    .map {
      case Some(w) =>
        div(
          cls -> "wv-who",
          span(
            cls        -> "wv-who__mark",
            ariaHidden -> "true",
            w.user.headOption.map(_.toUpper.toString).getOrElse("?")
          ),
          span(
            cls -> "wv-who__text",
            span(cls -> "wv-who__user", titleAttr -> w.user, w.user),
            span(cls -> "wv-who__org", w.org.map(o => s"org ${o}").getOrElse("no org")),
            if w.serverAdmin then
              span(cls -> "wv-who__role", "server admin")
            else if w.orgAdmin then
              span(cls -> "wv-who__role", "org admin")
            else
              span()
          ),
          if conn.hasToken then
            button(
              tpe     -> "button",
              cls     -> "wv-who__out",
              onclick -> { (_: dom.MouseEvent) =>
                conn.signOut()
              },
              "Sign out"
            )
          else
            span()
        )
      case None =>
        span()
    }

  private def tokenBox: RxElement = div(
    cls -> "wv-token__form",
    Input(tokenInput).withType("password").withLabel("Token").withPlaceholder("Token"),
    div(
      cls -> "wv-token__actions",
      Button("Connect")
        .withVariant(ButtonVariant.Primary)
        .onClick(() =>
          conn.setToken(tokenInput.get)
          conn.loadIdentity()
        )
    )
  )

  /**
    * Sign-in when the server rejects the token: with the identity provider when the server has
    * browser sign-in, else (or with "Use a token") the server token or an API key
    */
  private def tokenPrompt: RxElement = Rx
    .join(conn.needsToken, conn.loginConfig, useTokenInstead, conn.signInError)
    .map { (need, config, useToken, err) =>
      if !need then
        span()
      else
        val provider = config.filter(_.clientId.nonEmpty)
        div(
          cls       -> "wv-token",
          role      -> "dialog",
          ariaLabel -> "Sign in",
          div(
            cls -> "wv-token__box",
            img(cls -> "wv-token__logo", src -> "./img/wvlet-icon.svg", alt -> ""),
            provider match
              case Some(c) if !useToken =>
                div(
                  cls -> "wv-token__form",
                  h2("Sign in to this server"),
                  p(
                    cls -> "wv-muted",
                    "Your identity provider signs you in; this tab keeps the session until it closes."
                  ),
                  Button(s"Sign in with ${ServerUI.hostOf(c.issuer)}")
                    .withVariant(ButtonVariant.Primary)
                    .onClick(() => conn.signIn()),
                  button(
                    tpe     -> "button",
                    cls     -> "wv-token__switch",
                    onclick -> { (_: dom.MouseEvent) =>
                      useTokenInstead := true
                    },
                    "Use a token"
                  )
                )
              case _ =>
                div(
                  cls -> "wv-token__form",
                  h2("This server requires a token"),
                  p(
                    cls -> "wv-muted",
                    "Enter the server's WVLET_SERVER_TOKEN, or an API key. It is kept in this tab only."
                  ),
                  tokenBox,
                  if provider.nonEmpty then
                    button(
                      tpe     -> "button",
                      cls     -> "wv-token__switch",
                      onclick -> { (_: dom.MouseEvent) =>
                        useTokenInstead := false
                      },
                      "Sign in with the identity provider"
                    )
                  else
                    span()
                )
            ,
            err.map(e => p(cls -> "wv-token__error", e)).getOrElse(span())
          )
        )
    }

  override def render: RxElement = div(
    cls -> "wv-shell",
    rail,
    div(
      cls -> "wv-shell__main",
      LiveStrip(live),
      wvlet
        .uni
        .dom
        .HtmlTags
        .tag("main")(cls -> "wv-main", Rx.join(Page.current, conn.session).map((p, _) => page(p)))
    ),
    tokenPrompt
  )

end ServerUI

object ServerUI:
  private val themeKey = "wvlet.server.theme"

  /** The theme chosen in this browser, or System */
  def savedTheme: ColorScheme = Try(Option(dom.window.localStorage.getItem(themeKey)))
    .toOption
    .flatten
    .flatMap(n => ColorScheme.values.find(_.toString == n))
    .getOrElse(ColorScheme.System)

  def saveTheme(s: ColorScheme): Unit = Try(dom.window.localStorage.setItem(themeKey, s.toString))

  /** The host of an issuer URL, e.g. `login.example.com`, for the sign-in button */
  def hostOf(issuer: String): String = issuer
    .stripPrefix("https://")
    .stripPrefix("http://")
    .takeWhile(c => c != '/' && c != ':')

end ServerUI

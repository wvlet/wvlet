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
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryDetail
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryResult
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.ui.component.monaco.MonacoEditor
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Cancelable
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant
import wvlet.uni.ui.IconButton
import wvlet.uni.ui.Kbd
import wvlet.uni.ui.Textarea

import scala.scalajs.js
import scala.util.Try

/** A notebook cell: a Wvlet query run on the server, or a text note */
enum CellKind:
  case Query,
    Text

/** What a query cell shows under its editor */
enum ResultTab:
  case Rows,
    Sql,
    Plan

/**
  * A cell of the Explore notebook
  *
  * @param origin
  *   Where the cell came from, e.g. "from query 20261128_…" when it was opened from another view
  */
class NotebookCell(val id: Int, val kind: CellKind, initial: String, val origin: String):
  val text: RxVar[String]                                       = Rx.variable(initial)
  val run: RxVar[Option[EditorRun]]                             = Rx.variable(None)
  private[server] var poll: Option[js.timers.SetIntervalHandle] = None
  // The latest run; responses of earlier runs are ignored
  private[server] var runSeq: Long = 0L

/**
  * The Explore notebook, kept for the life of the page and saved in the browser so a reload keeps
  * its cells. Queries run with this tab's session id, so they show up in Agents and Queries like
  * any client's
  */
class Notebook(conn: ServerConnection):
  import Notebook.*

  val cells: RxVar[Seq[NotebookCell]] = Rx.variable(load())
  val sessionId: String               = EditorState.tabSessionId()
  private var nextId: Int             = cells.get.map(_.id + 1).maxOption.getOrElse(0)

  private def newCell(kind: CellKind, text: String, origin: String): NotebookCell =
    val c = NotebookCell(nextId, kind, text, origin)
    nextId += 1
    c

  def add(kind: CellKind, text: String = "", origin: String = ""): Unit =
    val c = newCell(kind, text, origin)
    focusOnMount = Some(c.id)
    cells := cells.get :+ c
    save()

  // A cell added by the user: its view scrolls to it and focuses its editor once mounted
  private[server] var focusOnMount: Option[Int] = None

  /** Add a query cell with `text` and run it */
  def addAndRun(text: String, origin: String = ""): Unit =
    val c = newCell(CellKind.Query, text, origin)
    cells := cells.get :+ c
    run(c, text)

  /** The table previewed above the cells, and the run reading its first rows */
  val preview: RxVar[Option[(String, NotebookCell)]] = Rx.variable(None)

  /** Show the first rows of `table` above the cells, replacing an earlier preview */
  def previewTable(table: String): Unit =
    closePreview()
    val text = s"from ${table}\n| limit ${PreviewRows}"
    val c    = NotebookCell(-1, CellKind.Query, text, s"preview of ${table}")
    preview := Some(table -> c)
    run(c, text)
    // The dock covers the bottom of the window: lift the cell being edited above it
    js.timers.setTimeout(0)(revealAboveDock())

  private def revealAboveDock(): Unit =
    for
      id   <- focusedId
      el   <- Option(dom.document.getElementById(id))
      dock <- Option(dom.document.querySelector(".wv-dock"))
    do
      val overlap = el.getBoundingClientRect().bottom - dock.getBoundingClientRect().top + 16
      if overlap > 0 then
        dom.window.scrollBy(0, math.ceil(overlap).toInt)

  def closePreview(): Unit =
    preview.get.foreach((_, c) => stopPolling(c))
    preview := None

  // Esc closes the preview from anywhere, the editor included (capture phase: Monaco stops the
  // key), unless the editor's completion list is open and Esc is closing it
  dom
    .document
    .addEventListener(
      "keydown",
      (e: dom.KeyboardEvent) =>
        if e.key == "Escape" && preview.get.nonEmpty &&
          dom.document.querySelector(".suggest-widget.visible") == null
        then
          closePreview()
          focused.foreach(_.focus()),
      true
    )

  /** Keep the preview as a query cell, with its result, at the end of the notebook */
  def keepPreview(): Unit = preview
    .get
    .foreach { (table, p) =>
      val c = newCell(CellKind.Query, p.text.get, s"from the catalog: ${table}")
      c.run := p.run.get
      // A preview still running goes on in the kept cell
      p.poll
        .foreach { h =>
          c.poll = Some(h)
          c.runSeq = p.runSeq
          p.poll = None
        }
      focusOnMount = Some(c.id)
      cells := cells.get :+ c
      save()
      closePreview()
    }

  // The editor of the query cell typed in last, where names picked in the catalog go
  private[server] var focused: Option[MonacoEditor] = None
  private[server] var focusedId: Option[String]     = None

  /** Insert `text` at the cursor of the cell typed in last, or start a cell with it */
  def insert(text: String): Unit =
    focused match
      case Some(m) =>
        m.insertText(text)
      case None =>
        add(CellKind.Query, text)

  def remove(c: NotebookCell): Unit =
    stopPolling(c)
    cells := cells.get.filterNot(_.id == c.id)
    save()

  def move(c: NotebookCell, step: Int): Unit =
    val cs = cells.get
    val i  = cs.indexWhere(_.id == c.id)
    val j  = i + step
    if i >= 0 && j >= 0 && j < cs.size then
      cells := cs.updated(i, cs(j)).updated(j, c)
      save()

  /** Add a cell with the text of a kept query, e.g. from a Pulse card or a signature */
  def addFromQuery(queryId: String): Unit = conn
    .rpc
    .FrontendApi
    .getQueryDetail(QueryDetailRequest(queryId))
    .map { d =>
      val from = d.summary.sessionId.map(s => s" by ${s}").getOrElse("")
      add(CellKind.Query, d.query, s"from query ${queryId}${from}")
    }
    .recover { case e: Throwable =>
      add(CellKind.Text, s"Could not open ${queryId}: ${conn.errorMessage(e)}")
    }
    .run()

  /** Read a kept query's SQL and plans, and pass them, or why they couldn't be read, to `f` */
  def detailOf(queryId: String)(f: Either[String, QueryDetail] => Unit): Unit = conn
    .rpc
    .FrontendApi
    .getQueryDetail(QueryDetailRequest(queryId))
    .map(d => f(Right(d)))
    .recover { case e: Throwable =>
      f(Left(conn.errorMessage(e)))
    }
    .run()

  /** Run a query cell; its result shows below it. A newer run of the cell supersedes this one */
  def run(c: NotebookCell, query: String, selection: QuerySelection = QuerySelection.All): Unit =
    if query.trim.nonEmpty then
      save()
      stopPolling(c)
      c.runSeq += 1
      val seq              = c.runSeq
      def current: Boolean = c.runSeq == seq
      c.run := Some(EditorRun("cell"))
      conn
        .rpc
        .FrontendApi
        .submitQuery(
          QueryRequest(
            query = query,
            querySelection = selection,
            isDebugRun = false,
            sessionId = Some(sessionId)
          )
        )
        .map { r =>
          if current then
            c.run := Some(EditorRun("cell", queryId = Some(r.queryId)))
            def check(): Unit = conn
              .rpc
              .FrontendApi
              .getQueryInfo(QueryInfoRequest(r.queryId, "0"))
              .map { info =>
                if current then
                  c.run := Some(EditorRun("cell", Some(r.queryId), Some(info)))
                  if info.status.isFinished then
                    stopPolling(c)
              }
              .recover { case e: Throwable =>
                if current then
                  stopPolling(c)
                  c.run :=
                    Some(EditorRun("cell", Some(r.queryId), error = Some(conn.errorMessage(e))))
              }
              .run()
            check()
            c.poll = Some(js.timers.setInterval(EditorState.PollMillis.toDouble)(check()))
        }
        .recover { case e: Throwable =>
          if current then
            c.run := Some(EditorRun("cell", error = Some(conn.errorMessage(e))))
        }
        .run()

  private def stopPolling(c: NotebookCell): Unit =
    c.poll.foreach(js.timers.clearInterval)
    c.poll = None

  /** Save the cells' text in this browser */
  def save(): Unit =
    val arr = js.Array(
      cells
        .get
        .map(c => js.Dynamic.literal(kind = c.kind.toString, text = c.text.get, origin = c.origin))*
    )
    Try(dom.window.localStorage.setItem(StorageKey, js.JSON.stringify(arr)))

end Notebook

object Notebook:
  val StorageKey: String = "wvlet.server.notebook"

  /** Rows a table preview reads */
  val PreviewRows: Int = 100

  private val starter = Seq((CellKind.Query, "show tables\n"))

  private def load(): Seq[NotebookCell] =
    val saved: Seq[(CellKind, String, String)] = Try {
      Option(dom.window.localStorage.getItem(StorageKey))
        .toSeq
        .flatMap { s =>
          js.JSON
            .parse(s)
            .asInstanceOf[js.Array[js.Dynamic]]
            .toSeq
            .map { d =>
              val kind = Try(CellKind.valueOf(d.kind.asInstanceOf[String])).getOrElse(CellKind.Text)
              (
                kind,
                d.text.asInstanceOf[js.UndefOr[String]].getOrElse(""),
                d.origin.asInstanceOf[js.UndefOr[String]].getOrElse("")
              )
            }
        }
    }.getOrElse(Nil)
    val source =
      if saved.isEmpty then
        starter.map((k, t) => (k, t, ""))
      else
        saved
    source
      .zipWithIndex
      .map { case ((k, t, o), i) =>
        NotebookCell(i, k, t, o)
      }

end Notebook

/** A query cell: a Monaco editor that grows with its text, its run state, and its result */
class QueryCellView(nb: Notebook, c: NotebookCell) extends RxElement:
  private val editorId                                    = s"wv-cell-${c.id}"
  private var monaco: Option[MonacoEditor]                = None
  private var subscriptions: Seq[Cancelable]              = Nil
  private var liveCheck: Option[EditorServices.LiveCheck] = None
  private val tab: RxVar[ResultTab]                       = Rx.variable(ResultTab.Rows)
  // The SQL and plans of the cell's latest finished run, by query id
  private val detail: RxVar[Option[(String, Either[String, QueryDetail])]] = Rx.variable(None)
  private var fetching: Option[String]                                     = None

  // While a cell reruns, it keeps the height it had, so the cells below stay in place
  private def holdHeight(): Unit = Option(dom.document.getElementById(editorId))
    .flatMap(e => Option(e.closest(".wv-cell")))
    .foreach { cell =>
      cell.asInstanceOf[dom.HTMLElement].style.minHeight =
        s"${cell.getBoundingClientRect().height}px"
    }

  private def releaseHeight(): Unit = Option(dom.document.getElementById(editorId))
    .flatMap(e => Option(e.closest(".wv-cell")))
    .foreach(_.asInstanceOf[dom.HTMLElement].style.minHeight = "")

  private def runCell(): Unit = monaco.foreach { m =>
    holdHeight()
    val sel = m.getSelectedText()
    if sel.trim.nonEmpty then
      nb.run(c, sel)
    else
      nb.run(c, m.getText())
  }

  override def onMount(node: Any): Unit =
    val m =
      new MonacoEditor(
        editorId,
        "wvlet",
        c.text.get,
        action =
          cmd =>
            cmd match
              case "run-query" | "run-production-query" | "run-subquery" =>
                runCell()
              case "focus" =>
                nb.focused = monaco
                nb.focusedId = Some(editorId)
              case _ =>
      )
    monaco = Some(m)
    m.render()
    m.enableAutoHeight(60, 480)
    EditorServices.attach(editorId, nb.sessionId)
    val check = EditorServices.LiveCheck(m, nb.sessionId)
    liveCheck = Some(check)
    m.onTextChange(() => check.schedule())
    if m.getText().trim.nonEmpty then
      check.checkNow()
    if nb.focusOnMount.contains(c.id) then
      nb.focusOnMount = None
      js.timers
        .setTimeout(0) {
          Option(dom.document.getElementById(editorId)).foreach(
            _.asInstanceOf[js.Dynamic].scrollIntoView(js.Dynamic.literal(block = "nearest"))
          )
          m.focus()
        }
    subscriptions = Seq(
      c.run
        .map { r =>
          if r.forall(x =>
              x.error.nonEmpty || x.info.exists(i => i.status.isFinished || i.errors.nonEmpty)
            )
          then
            js.timers.setTimeout(0)(releaseHeight())
        }
        .subscribe(),
      Rx.intervalMillis(300)
        .map { _ =>
          val t = m.getText()
          if t != c.text.get then
            c.text := t
            nb.save()
        }
        .subscribe()
    )

  end onMount

  override def beforeUnmount: Unit =
    subscriptions.foreach(_.cancel)
    subscriptions = Nil
    // Keep edits typed since the last sync; the editor is rebuilt from the cell's text
    monaco.foreach { m =>
      if m.getText() != c.text.get then
        c.text := m.getText()
        nb.save()
    }
    liveCheck.foreach(_.stop())
    liveCheck = None
    EditorServices.detach(editorId)
    if nb.focused.exists(f => monaco.exists(_ eq f)) then
      nb.focused = None
      nb.focusedId = None
    monaco.foreach(_.dispose())
    monaco = None

  private def status: RxElement = ExploreView.runStatus(c)

  private def result: RxElement = ExploreView.runResult(c, resultTabs)

  // Read the SQL and plans of `queryId` once; a rerun of the cell reads its new query's
  private def ensureDetail(queryId: Option[String]): Unit = queryId
    .filter(id => !detail.get.exists(_._1 == id) && !fetching.contains(id))
    .foreach { id =>
      fetching = Some(id)
      nb.detailOf(id) { d =>
        fetching = None
        detail := Some(id -> d)
      }
    }

  private def resultTabs(queryId: Option[String], res: Option[QueryResult]): RxElement = tab.map {
    t =>
      def tabButton(x: ResultTab, label: String) = button(
        tpe              -> "button",
        role             -> "tab",
        cls              -> "wv-tabs__tab",
        aria("selected") -> (x == t).toString,
        onclick          -> { (e: dom.MouseEvent) =>
          // Hold the result area's height, so a shorter tab does not pull up the cells below
          Option(e.target.asInstanceOf[dom.Element].closest(".wv-cell__result")).foreach { r =>
            r.asInstanceOf[dom.HTMLElement].style.minHeight =
              s"${r.getBoundingClientRect().height}px"
          }
          tab := x
        },
        label
      )
      val body: RxElement =
        t match
          case ResultTab.Rows =>
            res.map(EditorPanel.resultTable).getOrElse(span(cls -> "wv-muted", "No rows."))
          case ResultTab.Sql =>
            detailText(queryId, _.sql, "No SQL was sent to another engine.", Some("sql"))
          case ResultTab.Plan =>
            detailText(queryId, _.enginePlans, "No statement ran on the wvlet engine.", None)
      div(
        div(
          cls -> "wv-cell__tabs",
          div(
            cls  -> "wv-tabs",
            role -> "tablist",
            tabButton(ResultTab.Rows, "Result"),
            tabButton(ResultTab.Sql, "SQL"),
            tabButton(ResultTab.Plan, "Plan")
          ),
          div(cls -> "wv-grow"),
          res
            .filter(_.schema.nonEmpty)
            .map(r =>
              Button("Copy TSV")
                .withSize(ButtonSize.Small)
                .onClick(() => ExploreView.copy(ExploreView.toTSV(r)))
            )
            .getOrElse(span())
        ),
        body
      )
  }

  private def detailText(
      queryId: Option[String],
      pick: QueryDetail => Seq[String],
      empty: String,
      lang: Option[String]
  ): RxElement =
    ensureDetail(queryId)
    detail.map {
      case Some((id, Right(d))) if queryId.contains(id) =>
        val texts = pick(d)
        if texts.isEmpty then
          div(cls -> "wv-muted wv-cell__detail", empty)
        else
          pre(
            cls -> "wv-pre wv-cell__detail",
            lang
              .map(l => Highlight(texts.mkString("\n\n"), l))
              .getOrElse(span(texts.mkString("\n\n")))
          )
      case Some((id, Left(e))) if queryId.contains(id) =>
        div(cls -> "wv-cell__detail", div(cls -> "wv-error", role -> "alert", e))
      case _ =>
        div(cls -> "wv-muted wv-cell__detail", "Loading…")
    }

  override def render: RxElement = div(
    cls -> "wv-cell wv-cell--query",
    div(
      cls -> "wv-cell__bar",
      span(cls -> "wv-cell__kind", "wvlet"),
      if c.origin.nonEmpty then
        span(cls -> "wv-tag wv-tag--origin", c.origin)
      else
        span()
      ,
      status,
      div(cls -> "wv-grow"),
      ExploreView.cellTools(nb, c),
      Button("Run")
        .withSize(ButtonSize.Small)
        .withVariant(ButtonVariant.Primary)
        .onClick(() => runCell()),
      Kbd("⌘↵")
    ),
    div(cls -> "wv-cell__editor", id -> editorId),
    result
  )

end QueryCellView

/**
  * The first rows of a table picked in the catalog, in a panel docked at the bottom of the window.
  * It overlays the page instead of taking room in it, so the cells being edited never move. It runs
  * in the notebook's session, so it shows in Queries like a cell's run
  */
class TablePreview(nb: Notebook) extends RxElement:
  override def render: RxElement = nb
    .preview
    .map {
      case None =>
        span()
      case Some((table, c)) =>
        div(
          // Room under the last cell, so the dock never hides it
          div(cls -> "wv-dock__spacer", aria("hidden") -> "true"),
          section(
            cls       -> "wv-dock",
            role      -> "region",
            ariaLabel -> s"Preview of ${table}",
            div(
              cls -> "wv-cell__bar",
              span(cls -> "wv-cell__kind", "preview"),
              span(cls -> "wv-preview__table", table),
              ExploreView.runStatus(c),
              div(cls -> "wv-grow"),
              Button("Open as cell").withSize(ButtonSize.Small).onClick(() => nb.keepPreview()),
              IconButton("Close the preview", span("✕")).onClick(() => nb.closePreview())
            ),
            div(
              cls -> "wv-dock__body",
              ExploreView.runResult(
                c,
                (_, res) =>
                  res.map(EditorPanel.resultTable).getOrElse(span(cls -> "wv-muted", "No rows."))
              )
            )
          )
        )
    }

end TablePreview

/** A text cell */
class TextCellView(nb: Notebook, c: NotebookCell) extends RxElement:
  override def render: RxElement = div(
    cls -> "wv-cell wv-cell--text",
    div(
      cls -> "wv-cell__bar",
      span(cls -> "wv-cell__kind", "text"),
      div(cls  -> "wv-grow"),
      ExploreView.cellTools(nb, c)
    ),
    div(
      cls      -> "wv-cell__text",
      onchange -> { (_: dom.Event) =>
        nb.save()
      },
      Textarea(c.text).withLabel("Note").withRows(2)
    )
  )

/**
  * Explore: a notebook of Wvlet queries and notes run on the server. Cells keep where they came
  * from, so a query opened from a Pulse card or an agent's signature keeps that context
  */
class ExploreView(nb: Notebook, conn: ServerConnection) extends RxElement:
  private val views   = scala.collection.mutable.Map.empty[Int, RxElement]
  private val catalog = CatalogBrowser(conn, nb)
  private val preview = TablePreview(nb)

  private def viewOf(c: NotebookCell): RxElement = views.getOrElseUpdate(
    c.id,
    c.kind match
      case CellKind.Query =>
        QueryCellView(nb, c)
      case CellKind.Text =>
        TextCellView(nb, c)
  )

  override def render: RxElement = div(
    cls -> "wv-view wv-explore",
    div(
      cls -> "wv-view__head",
      div(
        div(cls -> "wv-eyebrow", "Explore · notebook"),
        h1("Explore"),
        p(
          cls -> "wv-lede",
          "Write Wvlet and run it on this server, cell by cell. Errors show as you type, and completion knows this session's tables and columns. Open a query from Pulse, Agents, or Queries to start from it; each cell keeps where it came from. The text of the cells is saved in this browser."
        )
      ),
      div(cls -> "wv-view__tools", span(cls -> "wv-tag", s"session ${nb.sessionId}"))
    ),
    div(
      cls -> "wv-explore__body",
      catalog,
      div(
        cls -> "wv-explore__cells",
        nb.cells
          .map { cs =>
            val ids = cs.map(_.id).toSet
            views.filterInPlace((id, _) => ids.contains(id))
            div(cls -> "wv-notebook", cs.map(viewOf))
          },
        div(
          cls -> "wv-notebook__add",
          Button("+ Wvlet").withSize(ButtonSize.Small).onClick(() => nb.add(CellKind.Query)),
          Button("+ Text").withSize(ButtonSize.Small).onClick(() => nb.add(CellKind.Text))
        ),
        preview
      )
    )
  )

end ExploreView

object ExploreView:
  /** The state of a cell's latest run: status, run time, rows, and query id */
  def runStatus(c: NotebookCell): RxElement = c
    .run
    .map {
      case None =>
        span(cls -> "wv-muted", "not run")
      case Some(r) =>
        val st = r
          .info
          .map(_.status.toString.toLowerCase)
          .getOrElse(
            if r.error.nonEmpty then
              "failed"
            else
              "queued"
          )
        val elapsed = r
          .info
          .flatMap(i =>
            i.startedAt
              .map(s =>
                i.completedAt.getOrElse(java.time.Instant.now()).toEpochMilli - s.toEpochMilli
              )
          )
        span(
          cls -> "wv-cell__status",
          span(cls -> s"wv-dot wv-dot--${st}"),
          span(st),
          elapsed.map(ms => span(cls -> "wv-tag", Fmt.duration(ms))).getOrElse(span()),
          r.info
            .flatMap(_.result)
            .map(res =>
              span(cls -> "wv-tag", s"${Fmt.rowCount(res.totalRows, res.hasMoreRows)} rows")
            )
            .getOrElse(span()),
          r.queryId
            .map(id => a(cls -> "wv-tag wv-tag--link", href -> Page.Console(Some(id)).hash, id))
            .getOrElse(span())
        )
    }

  /**
    * A cell's latest run: its error, "Running…", or `finished` with the query id and the rows
    */
  def runResult(
      c: NotebookCell,
      finished: (Option[String], Option[QueryResult]) => RxElement
  ): RxElement = c
    .run
    .map {
      case None =>
        span()
      case Some(r) =>
        r.error match
          case Some(e) =>
            div(
              cls -> "wv-cell__result",
              div(cls -> "wv-error", role -> "alert", pre(cls -> "wv-pre", e))
            )
          case None =>
            r.info match
              case Some(info) if info.errors.nonEmpty =>
                div(
                  cls -> "wv-cell__result",
                  info
                    .errors
                    .map(e =>
                      div(
                        cls  -> "wv-error-box",
                        role -> "alert",
                        div(cls -> "wv-error-box__code", e.statusCode.toString),
                        pre(cls -> "wv-pre", e.message)
                      )
                    )
                )
              case Some(info) if info.status.isFinished =>
                div(cls -> "wv-cell__result", finished(r.queryId, info.result))
              case _ =>
                div(cls -> "wv-cell__result wv-cell__running wv-muted", "Running…")
    }

  /** Rows as tab-separated text with a header line; nulls are empty */
  def toTSV(r: QueryResult): String =
    def field(v: Any): String = Option(v)
      .map(_.toString.replace('\t', ' ').replace('\n', ' '))
      .getOrElse("")
    (r.schema.map(_.name).mkString("\t") +: r.rows.map(_.map(field).mkString("\t"))).mkString("\n")

  def copy(text: String): Unit = Try(dom.window.navigator.clipboard.writeText(text))

  def cellTools(nb: Notebook, c: NotebookCell): RxElement = span(
    cls -> "wv-cell__tools",
    IconButton("Move up", span("↑")).onClick(() => nb.move(c, -1)),
    IconButton("Move down", span("↓")).onClick(() => nb.move(c, 1)),
    IconButton("Delete cell", span("✕")).onClick(() => nb.remove(c))
  )

end ExploreView

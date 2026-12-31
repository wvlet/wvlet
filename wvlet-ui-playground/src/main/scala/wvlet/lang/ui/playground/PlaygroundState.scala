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
package wvlet.lang.ui.playground

import org.scalajs.dom
import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.engine.catalog.HeldFiles
import wvlet.lang.engine.plan.Optimization
import wvlet.uni.dom.SizeRange
import wvlet.uni.dom.Storage
import wvlet.uni.dom.StorageCodec
import wvlet.uni.log.LogSupport
import wvlet.uni.dom.Clipboard
import wvlet.uni.rx.Cancelable
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.ColorScheme

import scala.scalajs.js
import scala.util.Try
import scala.scalajs.concurrent.JSExecutionContext

/** The stage of the engine's plan shown in the Engine panel */
enum EngineStage(val label: String, val description: String) derives StorageCodec:
  case Optimized
      extends EngineStage(
        "Optimized",
        "The engine's runtime plan after its logical passes (filter pushdown, join ordering, column pruning, ...), read top-down in data-flow order."
      )

  case Bound
      extends EngineStage(
        "Bound",
        "The runtime plan as bound from the query, before any optimization. Compare it with Optimized."
      )

  case Operators
      extends EngineStage(
        "Operators",
        "The physical operators that run: hash joins and aggregations, sorts, and scans with the filters pushed into them."
      )

/** The tabs of the sidebar */
enum SidebarTab(val label: String) derives StorageCodec:
  case Examples  extends SidebarTab("Examples")
  case Functions extends SidebarTab("Functions")
  case Tables    extends SidebarTab("Tables")

/**
  * The state of the playground: layout (saved in localStorage), the notebook's cells, and the
  * output of the focused cell for the right panel. Running is synchronous, on the in-browser
  * engine.
  */
class PlaygroundState extends LogSupport:
  import PlaygroundState.*

  // Layout, kept across visits. Until a light or dark pick, the theme follows the OS
  val theme: RxVar[ColorScheme]   = Storage.local(s"${prefix}theme", ColorScheme.System)
  val sidebarOpen: RxVar[Boolean] = Storage.local(s"${prefix}sidebarOpen", true)
  val sidebarWidth: RxVar[Int]    = Storage.local(s"${prefix}sidebarWidth", sidebarRange.default)
  val outputOpen: RxVar[Boolean]  = Storage.local(s"${prefix}outputOpen", true)
  val outputWidth: RxVar[Int]     = Storage.local(s"${prefix}outputWidth", outputRange.default)
  private val pickedPanels: RxVar[Set[OutputTab]] =
    Storage.local(
      s"${prefix}outputPanels",
      OutputPanels.fromSavedTab(
        Try(Option(dom.window.localStorage.getItem(s"${prefix}outputTab"))).toOption.flatten
      )
    )(using OutputPanels.codec)

  private val autoDebug: RxVar[Boolean] = Rx.variable(false)

  // One variable per panel, so opening a panel doesn't render the others again
  private val panelOpen: Map[OutputTab, RxVar[Boolean]] =
    OutputTab.values.map(t => t -> Rx.variable(panels.isOpen(t))).toMap

  // Also follows a change of the saved layout in another browser tab
  pickedPanels.run(_ => syncPanels())

  val sidebarTab: RxVar[SidebarTab]   = Rx.variable(SidebarTab.Examples)
  val dialect: RxVar[SqlDialect]      = Rx.variable(SqlDialect.DuckDB)
  val engineStage: RxVar[EngineStage] = Storage.local(
    s"${prefix}engineStage",
    EngineStage.Optimized
  )

  val showPlanColumns: RxVar[Boolean] = Storage.local(s"${prefix}showPlanColumns", false)
  // Engine optimizations turned off in the Engine panel
  val disabledOptimizations: RxVar[Set[Optimization]] = Rx.variable(Set.empty)

  val scaleFactor: RxVar[Double] = Rx.variable(PlaygroundEngine.defaultScaleFactor)

  // The notebook
  val mode: RxVar[InputMode]          = Rx.variable(InputMode.Wvlet)
  val example: RxVar[Option[Example]] = Rx.variable(None)
  val cells: RxVar[Seq[Cell]]         = Rx.variable(Nil)
  // The cell whose output the right panel shows
  val focused: RxVar[Option[Int]]            = Rx.variable(None)
  val output: RxVar[RunOutput]               = Rx.variable(RunOutput())
  val status: RxVar[String]                  = Rx.variable("Generating TPC-H tables...")
  val filter: RxVar[String]                  = Rx.variable("")
  val selectedExample: RxVar[Option[String]] = Rx.variable(None)
  // The Docs panel: its search text and the selected function's StdLibEntry.key
  val referenceFilter: RxVar[String]          = Rx.variable("")
  val selectedFunction: RxVar[Option[String]] = Rx.variable(None)
  // The category of the open function page, by its StdLibCategory.id
  val openCategory: RxVar[Option[String]] = Rx.variable(None)
  // Counts opens of a function page, also of the one that is open
  val functionOpens: RxVar[Int]    = Rx.variable(0)
  val functionPages: FunctionPages = FunctionPages(this)
  // The search text of the sidebar's function list
  val functionFilter: RxVar[String] = Rx.variable("")

  private var nextCellId = 0

  private var engineOpt: Option[PlaygroundEngine] = None

  /** The engine over tables of the current scale factor, generated on first use */
  def engine: PlaygroundEngine =
    engineOpt match
      case Some(e) if e.scaleFactor == scaleFactor.get =>
        e
      case _ =>
        val start = System.nanoTime()
        val e     = PlaygroundEngine(scaleFactor.get)
        engineOpt = Some(e)
        val millis = (System.nanoTime() - start) / 1e6
        info(f"Generated TPC-H SF${scaleFactor.get} in ${millis}%.0f ms")
        e

  /** Close the sidebar drawer after a pick on a narrow screen, so the editor shows */
  def closeSidebarOnNarrow(): Unit =
    if PlaygroundState.isNarrow then
      sidebarOpen := false

  private def newCell(
      src: CellSource,
      bundled: Boolean = false,
      doc: Option[FunctionDoc] = None
  ): Cell =
    nextCellId += 1
    Cell(nextCellId, src.kind, src.text, bundled && src.kind == CellKind.Markdown, doc)

  /**
    * Replace the notebook with these cells and run them
    *
    * @param bundled
    *   the cells of a bundled page, whose text cells are read-only
    */
  def openNotebook(sources: Seq[CellSource], bundled: Boolean = false): Unit =
    val cs =
      if sources.exists(_.kind == CellKind.Code) then
        sources
      else
        sources :+ CellSource(CellKind.Code, "")
    openCategory := None
    showCells(cs.map(newCell(_, bundled)))
    // Nothing ran, so the right panel would stay on the previous notebook's query
    if !cells.get.exists(_.hasCode) then
      output  := RunOutput()
      focused := cells.get.find(_.isCode).map(_.id)
    scrollToTop()

  /** Replace the notebook with a function page */
  def showDocPage(docs: Seq[FunctionDoc]): Unit =
    example         := None
    selectedExample := None
    mode            := InputMode.Wvlet
    showCells(
      docs.map {
        case d @ FunctionDoc.Example(x) =>
          val c = newCell(CellSource(CellKind.Code, x.query), doc = Some(d))
          // Not an edit: the cell's editor must not run it
          c.lastRunText = x.query
          c
        case d =>
          newCell(CellSource(CellKind.Markdown, ""), doc = Some(d))
      }
    )

  private def showCells(cs: Seq[Cell]): Unit =
    cancelSwitch()
    cells := cs
    runAll(opened = true)

  // A newly opened notebook starts at its top, not at the previous notebook's scroll position.
  // The notebook pane scrolls; on narrow screens the page itself does
  def scrollToTop(): Unit =
    def reset(): Unit = Try {
      Option(dom.document.querySelector(".pg-notebook-pane")).foreach(_.scrollTop = 0)
      if isNarrow then
        dom.window.scrollTo(0, 0)
    }
    reset()
    // Again after the new cells render and their results change the height
    Try(dom.window.requestAnimationFrame(_ => reset()))

  /** Show an example as a notebook and run it */
  def open(e: Example): Unit =
    example          := Some(e)
    selectedExample  := Some(e.path)
    selectedFunction := None
    mode             := e.mode
    setHash(s"example=${e.path}")
    openNotebook(NotebookText.ofExample(e), bundled = true)

  /** Show a query text (with or without cell markers) as a notebook */
  def openText(t: String, m: InputMode): Unit =
    example          := None
    selectedExample  := None
    selectedFunction := None
    mode             := m
    openNotebook(NotebookText.parse(t))

  /** Start a blank notebook in the current language, with its query editor focused */
  def openNew(): Unit =
    example          := None
    selectedExample  := None
    selectedFunction := None
    setHash("new")
    openNotebook(Seq(CellSource(CellKind.Code, "")))
    // After the editor is built
    js.timers.setTimeout(50)(focusedCell.foreach(_.focusEditor()))

  /** The notebook as text: what a share link and a saved file hold */
  def notebookText: String = NotebookText.render(cells.get.map(_.source)).text

  private def panels: OutputPanels = OutputPanels(pickedPanels.get, autoDebug.get)

  private def syncPanels(): Unit = panelOpen.foreach { (t, v) =>
    val open = panels.isOpen(t)
    if v.get != open then
      v := open
  }

  private def updatePanels(f: OutputPanels => OutputPanels): Unit =
    val p = f(panels)
    autoDebug := p.autoDebug
    if p.picked != pickedPanels.get then
      pickedPanels := p.picked
    syncPanels()

  /** Whether a panel of the right panel is open */
  def isPanelOpen(t: OutputTab): Rx[Boolean] = panelOpen(t)

  /** Whether any panel is open */
  def hasOpenPanel: Rx[Boolean] = pickedPanels.join(autoDebug).map((p, d) => p.nonEmpty || d)

  /** Close a panel, also the Debug panel that opened by itself */
  def closePanel(t: OutputTab): Unit = updatePanels(_.close(t))

  /** Open a panel beside the others and scroll the right panel to it */
  def showPanel(t: OutputTab): Unit =
    outputOpen := true
    updatePanels(_.open(t))
    scrollToPanel(t)

  // Scrolls only the right panel, not the page
  private def scrollToPanel(t: OutputTab): Unit =
    js.timers
      .setTimeout(0) {
        Option(dom.document.querySelector(s".pg-out[data-panel='${t}']"))
          .map(_.asInstanceOf[dom.html.Element])
          .foreach { e =>
            e.parentElement.scrollTop = e.offsetTop
          }
      }

  /** Close an open panel, or open a closed one and scroll to it */
  def togglePanel(t: OutputTab): Unit =
    if panels.isOpen(t) then
      closePanel(t)
    else
      showPanel(t)

  /** Run every code cell in order, then show the first one's output */
  def runAll(opened: Boolean = false): Unit =
    clearStale()
    // The unchanged examples of a function page run by themselves, one at a time
    val code = cells.get.filter(c => c.hasCode && !c.isExampleAsIs)
    val outs = code.flatMap(c => execute(c, None, QuerySelection.Single, opened).map(c -> _))
    if outs.isEmpty then
      status := ""
    // Publish one output only: each one renders every open panel
    outs.lastOption.foreach(showStatus(_, _))
    outs.headOption.foreach(showOutput(_, _))
    // Every cell just ran in order
    clearStale()
    if opened then
      val hasDebug = code.exists(_.hadDebugBlocks)
      updatePanels(_.withDebugBlocks(hasDebug))
      if hasDebug then
        outputOpen := true
        // Below the panels the user opened
        scrollToPanel(OutputTab.Debug)

  /** Run the focused cell again, e.g., after the dialect changed */
  def rerun(): Unit = focusedCell.filter(_.output.get.nonEmpty).foreach(repeat)

  /** The definitions of the cells above the focused one, as of their last run that compiled */
  def definitionsAbove: Seq[String] = focusedCell
    .toSeq
    .flatMap(c => cells.get.takeWhile(_.id != c.id).filter(_.isCode).flatMap(_.definitions))

  def focusedCell: Option[Cell] = focused.get.flatMap(id => cells.get.find(_.id == id))

  /** Make a cell the one the right panel follows */
  def focus(c: Cell): Unit =
    if !focused.get.contains(c.id) then
      focused := Some(c.id)
      if c.isWaiting then
        runExample(c)
      else if c.output.get.isEmpty then
        output := RunOutput()
        status := ""
      c.output
        .get
        .foreach { o =>
          output := o
          showStatus(c, o)
        }
      // The cell ran before the dialect or the optimizations changed, or before the cells above
      // gained or lost lines, which its plan lines refer to
      if c.output.get.nonEmpty && (!c.lastSettings.contains(settings) || isShifted(c)) then
        if isBlocked(c) then
          stale += c.id
          runStaleAfter(0)
        else
          repeat(c)

  /** Run an unchanged example. The focus stays */
  def runExample(c: Cell): Unit = execute(c, None, QuerySelection.Single).foreach { out =>
    if focused.get.contains(c.id) then
      output := out
      showStatus(c, out)
  }

  // A run would show the error of a broken cell above, or run an edit before typing stops
  private def isBlocked(c: Cell): Boolean =
    mode.get == InputMode.Wvlet && !c.isExampleAsIs && {
      val (above, rest) = cells.get.span(_.id != c.id)
      above.exists(a => a.hasCode && !a.compiled) || (above ++ rest.take(1)).exists(_.isEdited)
    }

  /**
    * Show a part of the focused cell's output in `target`. While the cell's query has errors and so
    * no such part, its last one stays
    */
  def followOutput[A](target: RxVar[A], empty: A)(partOf: RunOutput => A): Cancelable =
    // None before the first output: a view that shows again keeps what it had
    var shown: Option[Option[Int]] = None
    output.run { out =>
      val part = partOf(out)
      if !out.hasError || part != empty || shown.exists(_ != focused.get) then
        target := part
      shown = Some(focused.get)
    }

  /** Copy a text, and tell in the status bar when the browser refuses it */
  def copy(text: String): Unit =
    Clipboard
      .writeText(text)
      .failed
      .foreach { _ =>
        status := "The browser didn't copy the text"
      }(using JSExecutionContext.queue)

  private def isShifted(c: Cell): Boolean =
    val cs = cells.get
    mode.get == InputMode.Wvlet &&
    NotebookText.render(cs.map(_.source)).startLines(cs.indexOf(c)) != c.lineOffset + 1

  private def settings: RunSettings = RunSettings(dialect.get, disabledOptimizations.get)

  // Run a cell as its last run did. The focus and the status stay
  private def repeat(c: Cell): Unit = execute(c, c.lastPosition, c.lastSelection).foreach { out =>
    if focused.get.contains(c.id) then
      output := out
  }

  /**
    * Run a code cell. It compiles with the cells above it, so their vals and models are in scope,
    * and runs the statement at `position` (a line of the cell), by default the cell's last one.
    * When its definitions changed, the cells below run again, too.
    */
  def runCell(
      c: Cell,
      position: Option[LinePosition] = None,
      selection: QuerySelection = QuerySelection.Single
  ): Unit =
    val hadDebug = c.hadDebugBlocks
    execute(c, position, selection).foreach { out =>
      show(c, out)
      openDebugPanel(c, hadDebug)
    }

  // A run that shows a cell's first debug block opens the Debug panel
  private def openDebugPanel(c: Cell, hadDebug: Boolean): Unit =
    if c.hadDebugBlocks && !hadDebug then
      outputOpen := true
      updatePanels(_.withDebugBlocks(true))
      scrollToPanel(OutputTab.Debug)

  // Show a cell's run in the right panel and the status bar
  private def show(c: Cell, out: RunOutput): Unit =
    showOutput(c, out)
    showStatus(c, out)

  private def showOutput(c: Cell, out: RunOutput): Unit =
    focused := Some(c.id)
    output  := out

  private def showStatus(c: Cell, out: RunOutput): Unit =
    val failed =
      c.checksOf(out).count(_.isFailure) match
        case 0 =>
          ""
        case 1 =>
          " · 1 check failed"
        case n =>
          s" · ${n} checks failed"
    status := (
      if out.isLoading then
        "Downloading..."
      else if out.hasError then
        "Error"
      else
        out.result.map(r => f"${r.totalRows}%,d rows").getOrElse("Done") + failed
    )

  /**
    * Run a code cell and keep its output, without showing it
    *
    * @param opened
    *   true when the notebook was just opened (an example or a shared link), not edited
    */
  private def execute(
      c: Cell,
      position: Option[LinePosition],
      selection: QuerySelection,
      opened: Boolean = false
  ): Option[RunOutput] =
    val cs = cells.get
    val i  = cs.indexWhere(_.id == c.id)
    Option.when(i >= 0 && c.isCode) {
      // SQL cells run on their own; Wvlet cells compile with the cells above them. Line numbers
      // follow the whole notebook's layout, the one revealLine maps lines back with
      val (text, offset) =
        mode.get match
          case InputMode.SQL =>
            (c.text.get, 0)
          case InputMode.Wvlet =>
            NotebookText.upToCell(FunctionPage.compiledWith(cs, i), i)
      c.lineOffset = offset
      c.lastPosition = position
      c.lastSelection = selection
      c.lastSettings = Some(settings)
      val local = position.filter(c.isInText).getOrElse(LinePosition(c.lastLine, 1))
      val ran   = engine.run(
        text,
        mode.get,
        dialect.get,
        LinePosition(local.line + offset, local.column),
        selection,
        PlaygroundEngine.defaultRowLimit,
        disabledOptimizations.get,
        firstLine = offset + 1
      )
      // While an edit doesn't compile, or its files download, keep the last checks: the markers
      // would otherwise blink out on every half-typed line
      val out =
        if !opened && (ran.hasError || ran.isLoading) && ran.checks.isEmpty then
          ran.copy(checks = c.output.get.map(_.checks).getOrElse(Nil))
        else
          ran
      c.lastRunText = c.text.get
      c.output := Some(out)
      if !ran.isLoading then
        c.runCount.update(_ + 1)
      if !ran.isLoading && (opened || !out.hasError) then
        c.hadDebugBlocks = c.checksOf(out).exists(_.isInstanceOf[Check.Debug])
      stale -= c.id
      // A run that waits for its files hasn't failed to compile
      val compiled = ran.compiled || ran.isLoading
      val defs     =
        if compiled && mode.get == InputMode.Wvlet then
          engine.definitions(c.text.get)
        else
          None
      val before      = c.definitions
      val wasCompiled = c.compiled
      c.compiled = compiled
      if ran.isLoading then
        downloadFor(c, ran.missingFiles)
      defs.foreach { d =>
        c.definitions = d
        if !opened then
          markStale(i + 1, before, d, wasCompiled)
      }
      // This run may be the edit that the stale cells waited for
      runStaleAfter(0)
      out
    }

  end execute

  // Run the cell again when the files it reads are downloaded, unless it changed or left by then:
  // an edit runs by itself. A failed download is told by that run, and forgotten after it, so that
  // the next run tries again
  private def downloadFor(c: Cell, urls: Seq[String]): Unit =
    val text = c.text.get
    RemoteFileLoader.load(urls) { () =>
      if cells.get.exists(_.id == c.id) && c.text.get == text && c.output.get.exists(_.isLoading)
      then
        val hadDebug = c.hadDebugBlocks
        repeat(c)
        if focused.get.contains(c.id) then
          c.output.get.foreach(showStatus(c, _))
        openDebugPanel(c, hadDebug)
      releaseFailed(urls)
    }

  // Cells to run again because a cell above them changed
  private var stale: Set[Int]                                = Set.empty
  private var staleTimer: Option[js.timers.SetTimeoutHandle] = None

  private def clearStale(): Unit =
    staleTimer.foreach(js.timers.clearTimeout)
    staleTimer = None
    stale = Set.empty

  private def statusOf(cs: Seq[Cell]): Seq[StaleCells.Status] = cs
    .filter(_.hasCode)
    .map(c => StaleCells.Status(c.id, c.compiled))

  // Queue the cells from index `from` that the change of the cell above them affects
  private def markStale(
      from: Int,
      before: Seq[String],
      after: Seq[String],
      wasCompiled: Boolean
  ): Unit =
    if mode.get == InputMode.Wvlet then
      stale =
        stale ++
          StaleCells.below(
            statusOf(cells.get.drop(from).filterNot(_.isExampleAsIs)),
            before,
            after,
            wasCompiled
          )
      runStaleAfter(0)

  // Run the stale cells from the top, each in its own task, so typing stays responsive
  private def runStaleAfter(millis: Double): Unit =
    staleTimer.foreach(js.timers.clearTimeout)
    staleTimer = None
    if stale.nonEmpty then
      staleTimer = Some(
        js.timers
          .setTimeout(millis) {
            staleTimer = None
            val cs = cells.get
            stale = stale.intersect(statusOf(cs).map(_.id).toSet)
            // An edit that hasn't run yet goes first: the cells below compile with its text
            val editing = cs.exists(_.isEdited)
            StaleCells
              .next(statusOf(cs), stale)
              .filterNot(_ => editing)
              .flatMap(id => cs.find(_.id == id))
              .foreach { c =>
                repeat(c)
                runStaleAfter(0)
              }
          }
      )

  /** The text of a cell is being edited: the stale cells wait until typing stops */
  def onTyping(): Unit = runStaleAfter(PlaygroundState.typingPause)

  /** A cell lost its text: the cells below may have read its definitions */
  def clearCell(c: Cell): Unit =
    c.output := None
    c.hadDebugBlocks = false
    if focused.get.contains(c.id) then
      output := RunOutput()
      status := ""
    dropDefinitions(c, cells.get.indexWhere(_.id == c.id) + 1)

  private def dropDefinitions(c: Cell, from: Int): Unit =
    val (before, wasCompiled) = (c.definitions, c.compiled)
    c.definitions = Nil
    c.compiled = true
    markStale(from, before, Nil, wasCompiled)

  /**
    * Show the `debug` block at a 1-origin line of a cell: the right panel opens the Debug panel of
    * the block's cell, scrolled to the block, which flashes
    */
  def showDebugBlock(c: Cell, line: Int): Unit =
    // This may run the cell again, at another offset in the notebook
    focus(c)
    val notebookLine = line + c.lineOffset
    outputOpen := true
    updatePanels(_.open(OutputTab.Debug))
    // After the panel renders
    js.timers
      .setTimeout(0) {
        Option(dom.document.querySelector(s""".pg-run-checks [data-line="${notebookLine}"]"""))
          .foreach { e =>
            e.asInstanceOf[js.Dynamic].scrollIntoView(js.Dynamic.literal(block = "nearest"))
            e.classList.remove("pg-run-check--flash")
            // Restart the animation on a repeated click
            e.asInstanceOf[js.Dynamic].offsetWidth
            e.classList.add("pg-run-check--flash")
          }
      }

  /** Select a 1-origin line of the notebook text in its cell's editor */
  def revealLine(line: Int): Unit =
    val cs = cells.get
    if mode.get == InputMode.SQL then
      // A SQL cell runs on its own, so its lines are the focused cell's
      focusedCell.foreach(_.reveal(line))
    else
      val starts = NotebookText.render(cs.map(_.source)).startLines
      cs.indices
        .reverse
        .find(i => starts(i) <= line)
        .foreach { i =>
          val c = cs(i)
          c.reveal(line - starts(i) + 1)
        }

  /** Add a cell after `after` (or at the end), and focus its editor */
  def insertCell(kind: CellKind, after: Option[Cell] = None): Cell =
    val c  = newCell(CellSource(kind, ""))
    val cs = cells.get
    val i  = after.map(a => cs.indexWhere(_.id == a.id) + 1).getOrElse(cs.size)
    if kind == CellKind.Markdown then
      c.editing := true
    cells       := cs.patch(i, Seq(c), 0)
    c

  def deleteCell(c: Cell): Unit =
    val i = cells.get.indexWhere(_.id == c.id)
    cells.update(_.filterNot(_.id == c.id))
    val hadFocus = focused.get.contains(c.id)
    if hadFocus then
      focused := None
    dropDefinitions(c, i)
    // The right panel moves on to a neighbor, not staying on the deleted query
    if hadFocus then
      val (above, below) = cells.get.splitAt(i)
      val neighbor       = (above.reverse ++ below).find(_.isCode)
      if !neighbor.exists(_.output.get.nonEmpty) then
        output := RunOutput()
      neighbor.foreach(focus)

  /** Switch the language; each code cell is converted between Wvlet and SQL when it can be */
  def switchMode(m: InputMode): Unit =
    val wasWaiting = isSwitching
    cancelSwitch()
    if m == InputMode.SQL && mode.get == InputMode.Wvlet then
      downloadAndConvert(switchRequest)
    else if m != mode.get then
      convertTo(m)
    else if wasWaiting then
      focusedCell.foreach(c => c.output.get.foreach(showStatus(c, _)))

  // A switch to SQL that waits for files. A later switch or another notebook cancels it
  private var switchRequest: Int   = 0
  private var isSwitching: Boolean = false

  private def cancelSwitch(): Unit =
    switchRequest += 1
    isSwitching = false

  // The SQL of a query depends on the column types of its files
  private def downloadAndConvert(request: Int, tried: Set[String] = Set.empty): Unit =
    // A failed file may have been released for another cell. It isn't tried again
    val cs      = cells.get
    val missing = cs
      .zipWithIndex
      .filter(_._1.hasCode)
      .flatMap((_, i) =>
        engine.missingFiles(NotebookText.upToCell(FunctionPage.compiledWith(cs, i), i)._1)
      )
      .distinct
      .filterNot(tried)
    isSwitching = missing.nonEmpty
    if missing.isEmpty then
      convertTo(InputMode.SQL)
    else
      status := "Downloading..."
      RemoteFileLoader.load(missing) { () =>
        // The cells may have changed and read other files by now
        if request == switchRequest then
          downloadAndConvert(request, tried ++ missing)
        releaseFailed(missing)
      }

  // After the other cells that waited for the same download
  private def releaseFailed(urls: Seq[String]): Unit =
    js.timers.setTimeout(0)(urls.filter(HeldFiles.isFailed).foreach(HeldFiles.release))

  private def convertTo(m: InputMode): Unit =
    if m != mode.get then
      val cs = cells.get
      // Before any text changes, since a cell reads the names of the cells above it
      val asIs = cs.filter(_.isExampleAsIs)
      LanguageSwitch
        .switch(cs, m, engine)
        .foreach { (c, t) =>
          if asIs.contains(c) then
            // Not an edit: it waits for its run in the new language
            c.lastRunText = t
            c.lastSettings = None
          c.text := t
        }
      mode    := m
      example := None
      val current = focusedCell
      runAll()
      // runAll shows the first cell it ran; a focused example keeps the focus
      current
        .filter(_.isExampleAsIs)
        .foreach { c =>
          focused := None
          focus(c)
        }
      functionPages.runWaiting()

  /** A link to the current notebook, to share */
  def shareUrl: String =
    val base                        = dom.window.location.href.takeWhile(_ != '#')
    val text                        = notebookText
    def same(srcs: Seq[CellSource]) = NotebookText.render(srcs).text == text
    example.get match
      case Some(e) if same(NotebookText.ofExample(e)) =>
        s"${base}#example=${js.URIUtils.encodeURIComponent(e.path)}"
      case _ =>
        val m               = mode.get.label.toLowerCase
        def link(t: String) = s"${m}=${js.URIUtils.encodeURIComponent(t)}"
        s"${base}#${functionPages.shareHash(link).getOrElse(link(text))}"

  /**
    * Show the Docs panel of the right panel, its search set to `query`: what a `#docs` (or
    * `#docs=date`) link in a text cell opens
    */
  def showDocs(query: String = ""): Unit =
    referenceFilter := query
    showPanel(OutputTab.Docs)
    // On a phone the panel is below the notebook; bring it into view after it renders
    if isNarrow then
      js.timers
        .setTimeout(0) {
          Option(dom.document.querySelector(".pg-out[data-panel='Docs']")).foreach { e =>
            e.asInstanceOf[js.Dynamic].scrollIntoView(js.Dynamic.literal(block = "start"))
          }
        }

  // The hash of the open notebook, restored after a `#docs` link
  private var notebookHash: String = ""

  /** Open what the URL hash names: an example, a function, or a notebook text */
  def openFromHash(): Unit =
    val hash = dom.window.location.hash.stripPrefix("#")
    NotebookLink.parse(hash) match
      case None =>
        // Keep an open notebook, which may have edits, and the link in the address bar
        if cells.get.isEmpty then
          open(Examples.default)
          setHash(hash)
        status := "The link is damaged: it may have been cut when it was copied"
      case Some(params) =>
        openLink(hash, params.get)

  private def openLink(hash: String, param: String => Option[String]): Unit =
    param("docs") match
      case Some(q) =>
        showDocs(q)
        // A link in a text cell: keep the notebook, and its link
        if cells.get.nonEmpty then
          Try(dom.window.history.replaceState(null, "", s"#${notebookHash}"))
        else
          open(Examples.default)
      case None =>
        notebookHash = hash
        openHash(param)

  private def openHash(param: String => Option[String]): Unit =
    param("example").flatMap(Examples.find) match
      case Some(e) =>
        open(e)
      case None =>
        FunctionPage.fromLink(param("function"), param("functions")) match
          case Some(Right(f)) =>
            functionPages.openFunction(f)
          case Some(Left(s)) =>
            functionPages.openCategory(s)
          case None =>
            (
              param("wvlet").map(_ -> InputMode.Wvlet) orElse param("sql").map(_ -> InputMode.SQL)
            ) match
              case Some((t, m)) =>
                openText(t, m)
              case None if param("new").isDefined =>
                openNew()
              case None =>
                open(Examples.default)

  def setHash(h: String): Unit =
    notebookHash = h
    Try(dom.window.history.replaceState(null, "", s"#${h}"))

end PlaygroundState

object PlaygroundState:
  /** A cell runs this long after typing stops */
  val typingPause: Double = 400

  private val prefix = "wvlet-playground."

  /** The widest screen that gets the stacked phone layout; matches `index.css` */
  val narrowMaxWidth = 760

  /** True on a phone-sized screen, where the panels stack and the sidebar is a drawer */
  def isNarrow: Boolean = dom.window.matchMedia(s"(max-width: ${narrowMaxWidth}px)").matches

  val sidebarRange = SizeRange(min = 200, default = 280, max = 520)
  val outputRange  = SizeRange(min = 280, default = 440, max = 1200)

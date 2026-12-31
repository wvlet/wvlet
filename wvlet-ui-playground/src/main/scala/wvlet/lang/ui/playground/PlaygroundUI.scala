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
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.compiler.lsp.StdLibIndex
import wvlet.lang.ui.component.editor.WvletSyntax
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.log.LogSupport
import wvlet.uni.rx.Cancelable
import wvlet.uni.rx.Rx
import wvlet.uni.text.syntax.CompletionKind
import wvlet.uni.text.syntax.HoverInfo
import wvlet.uni.text.syntax.Language
import wvlet.uni.text.syntax.LanguageSupport
import wvlet.uni.text.syntax.CompletionItem as UniCompletionItem
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant
import wvlet.uni.ui.ColorScheme
import wvlet.uni.ui.Edge
import wvlet.uni.ui.FoldablePane
import wvlet.uni.ui.IconButton
import wvlet.uni.ui.Kbd
import wvlet.uni.ui.Select
import wvlet.uni.ui.Splitter
import wvlet.uni.ui.Tab
import wvlet.uni.ui.TabList
import wvlet.uni.ui.Toaster

import scala.scalajs.js
import scala.scalajs.concurrent.JSExecutionContext
import scala.util.Failure
import scala.util.Success

object PlaygroundUI extends LogSupport:
  def main(args: Array[String]): Unit =
    val state = PlaygroundState()
    ColorScheme.bind(state.theme)
    registerEditorServices(state)
    PlaygroundUI(state).renderTo("main")
    // Generate the tables and run the first query after the page has painted
    js.timers
      .setTimeout(30) {
        state.openFromHash()
      }
    // Links in text cells (#example=..., #function=...) open in place
    dom.window.addEventListener("hashchange", (_: dom.Event) => state.openFromHash())

  /** Hover tooltips and completion in the playground's Wvlet editors */
  private def registerEditorServices(state: PlaygroundState): Unit =
    CodeEditor.wvlet = wvletLanguage(state.engine, state.definitionsAbove)

  /**
    * The Wvlet language of an editor with hover tooltips and completion: column types and stdlib
    * function docs from the language server's providers, compiled against `engine`'s TPC-H tables.
    * The docs site's editors use it too (wvlet-ui-docs-runner).
    *
    * @param definitions
    *   the definitions the edited text can use, e.g. those of the cells above
    */
  def wvletLanguage(engine: => PlaygroundEngine, definitions: => Seq[String] = Nil): Language =
    val support =
      new LanguageSupport:
        override def triggerCharacters: Set[Char] = Set('.')

        override def hover(text: String, offset: Int): Rx[Option[HoverInfo]] = Rx.const(
          engine
            .hover(text, offset)
            .map { h =>
              HoverInfo(h.content).withRange(
                offsetOf(text, h.startLine, h.startColumn),
                offsetOf(text, h.endLine, h.endColumn)
              )
            }
        )

        override def complete(text: String, offset: Int): Rx[Seq[UniCompletionItem]] =
          // A function with arguments is inserted as a call with the cursor in its parentheses,
          // unless it already has them
          val isCalled = offset < text.length && text.charAt(offset) == '('
          Rx.const(
            engine
              .complete(text, offset, definitions)
              .map { i =>
                val item = UniCompletionItem(i.label, CompletionKind.fromLsp(i.kind), i.detail)
                if i.kind == CompletionKind.Function.lsp && i.detail.startsWith("(") && !isCalled
                then
                  item.withInsertText(s"${i.label}($$0)")
                else
                  item
              }
          )

    // Member functions of the standard library, colored as calls after a dot
    val memberFunctions = StdLibIndex.allFunctions.filter(_.ownerType.nonEmpty).map(_.name).toSet
    WvletSyntax.language(memberFunctions, support)

  end wvletLanguage

  /** The 0-origin offset of a 1-origin line and column */
  private def offsetOf(text: String, line: Int, column: Int): Int =
    var off = 0
    var l   = 1
    while l < line && off < text.length do
      val nl = text.indexOf('\n', off)
      off =
        if nl < 0 then
          text.length
        else
          nl + 1
      l += 1
    math.min(text.length, off + column - 1)

end PlaygroundUI

/**
  * The Wvlet playground: an example library on the left, a notebook of text and query cells (each
  * query with its result below it) in the middle, and the focused cell's SQL, plans, and docs on
  * the right. Queries run in the browser on Wvlet's columnar engine over generated TPC-H tables.
  */
class PlaygroundUI(state: PlaygroundState) extends RxElement:
  private val toasts = Toaster()

  private var subscriptions: Seq[Cancelable] = Nil

  override def onMount(node: Any): Unit =
    subscriptions = Seq(
      narrowScreenDrawer(),
      state.dialect.run(_ => state.rerun()),
      state.disabledOptimizations.run(_ => state.rerun())
    )

  end onMount

  /**
    * On a phone-width screen the sidebar is a drawer over the page, so keep it closed there: close
    * it at startup and whenever the window narrows, and restore its wide-screen state when the
    * window widens again.
    */
  private def narrowScreenDrawer(): Cancelable =
    val query    = dom.window.matchMedia(s"(max-width: ${PlaygroundState.narrowMaxWidth}px)")
    var wideOpen = state.sidebarOpen.get
    def apply(narrow: Boolean): Unit =
      if narrow then
        wideOpen = state.sidebarOpen.get
        state.sidebarOpen := false
      else
        state.sidebarOpen := wideOpen
    if query.matches then
      apply(true)
    val listener: js.Function1[dom.Event, Unit] = _ => apply(query.matches)
    query.addEventListener("change", listener)
    Cancelable(() => query.removeEventListener("change", listener))

  override def beforeUnmount: Unit =
    subscriptions.foreach(_.cancel)
    subscriptions = Nil

  private def headerBar: RxElement =
    val modeTabs = TabList(
      state.mode,
      label = "Query language",
      tabs = InputMode.values.toSeq.map(m => Tab(m, m.label))
    ).onChange { d =>
      // Convert the text instead of only switching the highlighting
      d.cancel()
      val next = d.value.asInstanceOf[InputMode]
      js.timers.setTimeout(0)(state.switchMode(next))
    }
    header(
      cls -> "pg-header",
      IconButton("Toggle sidebar", span(cls -> "pg-icon", "☰"))
        .withVariant(ButtonVariant.Ghost)
        .onClick(() => state.sidebarOpen.update(!_)),
      a(
        cls  -> "pg-brand",
        href -> "https://wvlet.org/wvlet/",
        img(src -> "./img/wvlet-icon.svg", alt -> "", cls -> "pg-brand__logo"),
        span("Wvlet"),
        span(cls -> "pg-brand__sub", "Playground")
      ),
      div(
        cls -> "pg-header__mode",
        // A click on the current language, which is no change, cancels a switch that waits for files
        onclick -> { (e: dom.MouseEvent) =>
          val tab = e.target.asInstanceOf[dom.Element].closest("[role=tab]")
          if tab != null && tab.textContent == state.mode.get.label then
            state.switchMode(state.mode.get)
        },
        modeTabs
      ),
      Button("+ New")
        .withSize(ButtonSize.Small)
        .withVariant(ButtonVariant.Ghost)
        .withLabel("Write a new query in a blank notebook")
        .onClick { () =>
          state.openNew()
          state.closeSidebarOnNarrow()
        },
      span(cls -> "pg-grow"),
      label(
        cls -> "pg-field",
        span("TPC-H"),
        Select(
          state.scaleFactor,
          options = PlaygroundEngine.scaleFactors,
          optionLabel = sf => s"SF ${sf}"
        ).withLabel("TPC-H scale factor")
          .onChange { _ =>
            state.status := "Generating TPC-H tables..."
            js.timers.setTimeout(30)(state.runAll())
          }
      ),
      ThemeSwitch(state.theme),
      IconButton("Toggle the right panel", span(cls -> "pg-icon", "◨"))
        .withVariant(ButtonVariant.Ghost)
        .onClick(() => state.outputOpen.update(!_)),
      Button("Share")
        .withSize(ButtonSize.Small)
        .withVariant(ButtonVariant.Ghost)
        .withLabel("Copy a link to this notebook")
        .onClick { () =>
          val url = state.shareUrl
          Clipboard
            .writeText(url)
            .onComplete {
              case Success(_) =>
                toasts.success("Link copied")
              case Failure(_) =>
                // The link is the reader's only copy of the notebook
                toasts.error(s"The browser didn't copy the link: ${url}")
            }(using JSExecutionContext.queue)
        },
      a(
        cls    -> "pg-link",
        href   -> "https://wvlet.org/wvlet/docs/syntax/",
        target -> "_blank",
        "Docs"
      ),
      a(cls -> "pg-link", href -> "https://github.com/wvlet/wvlet", target -> "_blank", "GitHub")
    )

  end headerBar

  override def render: RxElement = div(
    cls -> "pg-app",
    headerBar,
    div(
      cls -> "pg-body",
      // Shown only on narrow screens, behind the sidebar drawer: a tap outside closes the drawer
      div(
        cls            -> "pg-backdrop",
        data("open")   -> state.sidebarOpen.map(_.toString),
        aria("hidden") -> "true",
        onclick        -> { (_: dom.MouseEvent) =>
          state.sidebarOpen := false
        }
      ),
      FoldablePane(
        state.sidebarOpen,
        width = state.sidebarWidth,
        edge = Edge.Right,
        content = Sidebar(state)
      ).withSplitter(
        Splitter(state.sidebarWidth, PlaygroundState.sidebarRange, Edge.Right, "Resize sidebar")
      ),
      div(
        cls -> "pg-main",
        div(
          cls -> "pg-top",
          div(cls -> "pg-notebook-pane", NotebookView(state)),
          FoldablePane(
            state.outputOpen,
            width = state.outputWidth,
            edge = Edge.Left,
            content = OutputPanel(state)
          ).withSplitter(
            Splitter(
              state.outputWidth,
              PlaygroundState.outputRange,
              Edge.Left,
              "Resize output panel"
            )
          )
        )
      )
    ),
    footer(
      cls -> "pg-status",
      span(
        cls           -> "pg-status__dot",
        data("error") -> state.output.map(o => (o.hasError || o.failedChecks > 0).toString)
      ),
      state.status.map(s => span(s)),
      span(cls -> "pg-grow"),
      span(
        cls -> "pg-status__keys",
        Kbd("⌘↵"),
        " run cell ",
        Kbd("⇧↵"),
        " describe ",
        Kbd("⌃↵"),
        " subquery"
      ),
      state
        .scaleFactor
        .map(sf =>
          span(cls -> "pg-status__engine", s"Wvlet engine (Scala.js) · TPC-H SF ${sf} in memory")
        ),
      state.mode.map(m => span(cls -> "pg-status__mode", m.label))
    ),
    toasts
  )

end PlaygroundUI

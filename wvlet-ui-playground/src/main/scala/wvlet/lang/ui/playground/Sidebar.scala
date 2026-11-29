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
import wvlet.lang.compiler.lsp.StdLibEntry
import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.lang.compiler.lsp.StdLibReferenceSection
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Cancelable
import wvlet.uni.rx.Rx
import wvlet.uni.ui.Input
import wvlet.uni.ui.Tab
import wvlet.uni.ui.TabList
import wvlet.uni.ui.TabPanel
import wvlet.uni.ui.Tree

import scala.scalajs.js

/** A row of the example tree: a category or an example in it */
enum ExampleNode:
  case Category(c: ExampleCategory, matches: Seq[Example])
  case Leaf(e: Example)

  def key: String =
    this match
      case Category(c, _) =>
        s"category:${c.id}"
      case Leaf(e) =>
        e.path

/** A row of the function list: a stdlib category or a function in it */
enum FunctionNode:
  case Category(s: StdLibReferenceSection)
  case Leaf(e: StdLibEntry)

  def key: String =
    this match
      case Category(s) =>
        FunctionNode.categoryKey(s.category.id)
      case Leaf(e) =>
        e.key

object FunctionNode:
  /** The key of a category's row */
  def categoryKey(id: String): String = s"category:${id}"

/** A row of the table browser: a table or one of its columns */
enum TableNode:
  case Table(name: String, rows: Long, columns: Seq[ResultColumn])
  case Column(table: String, column: ResultColumn)

  def key: String =
    this match
      case Table(n, _, _) =>
        n
      case Column(t, c) =>
        s"${t}.${c.name}"

/**
  * The left side panel: the example library by category (filtered by a search box), the standard
  * library functions by category, and the TPC-H tables with their columns.
  */
class Sidebar(state: PlaygroundState) extends RxElement:

  private val expanded = Rx.variable(Examples.categories.map(c => s"category:${c.id}").toSet)

  // Titles and descriptions match by substring; query text only by whole word, so `lag` finds
  // the lag example but not every `l_returnflag`
  private def matches(e: Example, q: String): Boolean =
    q.isEmpty || {
      val s = q.toLowerCase
      e.title.toLowerCase.contains(s) || e.description.toLowerCase.contains(s) ||
      e.text.toLowerCase.split("[^a-z0-9_]+").contains(s)
    }

  private val roots: Rx[Seq[ExampleNode]] = state
    .filter
    .map { q =>
      Examples
        .categories
        .flatMap { c =>
          val ms = c.examples.filter(matches(_, q.trim))
          Option.when(ms.nonEmpty)(ExampleNode.Category(c, ms))
        }
    }

  private def exampleTree = Tree[ExampleNode, String](
    roots,
    children = {
      case ExampleNode.Category(_, ms) =>
        ms.map(ExampleNode.Leaf(_))
      case _ =>
        Nil
    },
    key = _.key,
    render = {
      case ExampleNode.Category(c, ms) =>
        span(cls -> "pg-tree-category", c.label, span(cls -> "pg-tree-count", ms.size.toString))
      case ExampleNode.Leaf(e) =>
        span(cls -> "pg-tree-leaf", titleAttr -> e.description, e.title)
    }
  ).withLabel("Examples")
    .withExpanded(expanded)
    .withSelected(state.selectedExample)
    .withRowHeight(Sidebar.rowHeight)
    .withTypeahead {
      case ExampleNode.Category(c, _) =>
        c.label
      case ExampleNode.Leaf(e) =>
        e.title
    }
    .onSelect {
      case ExampleNode.Leaf(e) =>
        state.open(e)
        state.closeSidebarOnNarrow()
      case c: ExampleNode.Category =>
        expanded.update(s =>
          if s.contains(c.key) then
            s - c.key
          else
            s + c.key
        )
    }

  // Categories start folded; a search unfolds the ones it matches
  private val functionExpanded = Rx.variable(Set.empty[String])

  // The highlighted row: the function jumped to, or the open category
  private val functionRow = Rx.variable(Option.empty[String])

  private val functionRoots: Rx[Seq[FunctionNode]] = state
    .functionFilter
    .map(q => StdLibReference.filter(q).map(FunctionNode.Category(_)))

  // What was unfolded before a search, restored when it is cleared
  private var unfoldedBeforeSearch           = Set.empty[String]
  private var lastFunctionQuery              = ""
  private var subscriptions: Seq[Cancelable] = Nil

  override def onMount(node: Any): Unit =
    subscriptions = Seq(
      Rx.join(state.openCategory, state.selectedFunction)
        .run((c, f) => functionRow := f.orElse(c.map(FunctionNode.categoryKey))),
      // Unfold only what opened, also when a search that is on now ends, and scroll to it
      state
        .functionOpens
        .run { _ =>
          state.openCategory.get.map(FunctionNode.categoryKey).foreach(unfoldOnly)
          // After the tab renders
          js.timers.setTimeout(50)(revealFunctionRow())
        },
      // Only a new query changes what is unfolded, not a return to the tab
      state
        .functionFilter
        .run { q =>
          val query = q.trim
          if query != lastFunctionQuery then
            if lastFunctionQuery.isEmpty then
              unfoldedBeforeSearch = functionExpanded.get
            lastFunctionQuery = query
            functionExpanded := (
              if query.isEmpty then
                unfoldedBeforeSearch
              else
                StdLibReference.filter(query).map(FunctionNode.Category(_).key).toSet
            )
        }
    )

  override def beforeUnmount: Unit =
    subscriptions.foreach(_.cancel)
    subscriptions = Nil

  private def functionList: Option[dom.Element] = Option(
    dom.document.querySelector(".pg-fn-tree [role=tree]")
  )

  // The rows of the function list that show now
  private def functionRows: Seq[FunctionNode] = StdLibReference
    .filter(state.functionFilter.get)
    .flatMap { s =>
      val category = FunctionNode.Category(s)
      if functionExpanded.get.contains(category.key) then
        category +: s.entries.map(FunctionNode.Leaf(_))
      else
        Seq(category)
    }

  // The row of the category or function opened last
  private var lastOpened = ""
  // 2 in the second click of a double click, 0 when a key was pressed since
  private var clickCount = 0

  /**
    * Unfold a category and fold the others. The matches of a search stay unfolded, until it ends.
    * The list scrolls to keep the category's row in place, as far as it can.
    */
  private def unfoldOnly(key: String): Unit =
    unfoldedBeforeSearch = Set(key)
    lastOpened = state.selectedFunction.get.getOrElse(key)
    val list         = functionList
    val scrollBefore = list.map(_.scrollTop).getOrElse(0.0)
    def position     = functionRows.indexWhere(_.key == key)
    val before       = position
    functionExpanded := (
      if state.functionFilter.get.trim.isEmpty then
        Set(key)
      else
        functionExpanded.get + key
    )
    val moved = position - before
    if moved != 0 then
      list.foreach(_.scrollTop = scrollBefore + moved * Sidebar.rowHeight)

  // Scroll the function list to the highlighted row, when a link or the page itself opened it
  private def revealFunctionRow(): Unit =
    val i = functionRows.indexWhere(r => functionRow.get.contains(r.key))
    functionList.foreach { e =>
      val top     = i * Sidebar.rowHeight
      val visible = top >= e.scrollTop && top + Sidebar.rowHeight <= e.scrollTop + e.clientHeight
      if i >= 0 && !visible then
        e.scrollTop = math.max(0, top - e.clientHeight / 3)
    }

  private def functionTree = Tree[FunctionNode, String](
    functionRoots,
    children = {
      case FunctionNode.Category(s) =>
        s.entries.map(FunctionNode.Leaf(_))
      case _ =>
        Nil
    },
    key = _.key,
    render = {
      case FunctionNode.Category(s) =>
        span(
          cls       -> "pg-tree-category",
          titleAttr -> s.category.intro,
          s.category.title,
          span(cls -> "pg-tree-count", s.entries.size.toString)
        )
      case FunctionNode.Leaf(e) =>
        span(
          cls       -> "pg-tree-leaf pg-fn-leaf",
          titleAttr -> e.description,
          span(cls -> "pg-fn-name", e.name),
          span(cls -> "pg-fn-args", e.label.drop(e.name.length))
        )
    }
  ).withLabel("Functions")
    .withExpanded(functionExpanded)
    .withSelected(functionRow)
    .withRowHeight(Sidebar.rowHeight)
    .withTypeahead {
      case FunctionNode.Category(s) =>
        s.category.title
      case FunctionNode.Leaf(e) =>
        e.name
    }
    .onSelect {
      case n if n.key != lastOpened && clickCount > 1 =>
        // The second click of a double click, on the row that moved under the pointer
        functionRow := Some(lastOpened)
      case FunctionNode.Leaf(e) =>
        state.functionPages.openFunction(e)
        state.closeSidebarOnNarrow()
      case c: FunctionNode.Category =>
        // Only the arrow folds it; opening it folds the others
        FunctionPage.find(c.s.category.id).foreach(state.functionPages.openCategory)
        state.closeSidebarOnNarrow()
    }

  private val tableExpanded = Rx.variable(Set.empty[String])

  private def tableTree = Tree[TableNode, String](
    state
      .scaleFactor
      .map { _ =>
        val engine = state.engine
        engine.tableSchemas.map((name, cols) => TableNode.Table(name, engine.tableRows(name), cols))
      },
    children = {
      case TableNode.Table(n, _, cols) =>
        cols.map(TableNode.Column(n, _))
      case _ =>
        Nil
    },
    key = _.key,
    render = {
      case TableNode.Table(n, rows, _) =>
        span(cls -> "pg-tree-category", n, span(cls -> "pg-tree-count", f"${rows}%,d"))
      case TableNode.Column(_, c) =>
        span(cls -> "pg-tree-leaf pg-column", c.name, span(cls -> "pg-column-type", c.typeName))
    }
  ).withLabel("Tables")
    .withExpanded(tableExpanded)
    .withRowHeight(24)
    .onSelect {
      case TableNode.Table(n, _, _) =>
        val query = s"from ${n}\nlimit 100"
        state.setHash(s"wvlet=${js.URIUtils.encodeURIComponent(query)}")
        state.openText(query, InputMode.Wvlet)
        state.closeSidebarOnNarrow()
      case _ =>
    }

  override def render: RxElement =
    val tabs = TabList(
      state.sidebarTab,
      label = "Sidebar",
      tabs = SidebarTab.values.toSeq.map(t => Tab(t, t.label))
    )
    div(
      cls -> "pg-sidebar",
      div(cls -> "pg-sidebar__tabs", tabs),
      TabPanel(
        tabs,
        render = {
          case SidebarTab.Examples =>
            div(
              cls -> "pg-sidebar__panel",
              div(
                cls -> "pg-sidebar__search",
                Input(state.filter)
                  .withType("search")
                  .withPlaceholder("Search syntax and functions")
                  .withLabel("Search examples")
              ),
              div(cls -> "pg-sidebar__tree", exampleTree)
            )
          case SidebarTab.Functions =>
            div(
              cls -> "pg-sidebar__panel",
              div(
                cls -> "pg-sidebar__search",
                Input(state.functionFilter)
                  .withType("search")
                  .withPlaceholder("Search functions")
                  .withLabel("Search functions")
              ),
              div(
                cls -> "pg-sidebar__note",
                "The standard library by category. Click a category to see all of its functions on one page, or a function to jump to it. ",
                button(
                  tpe     -> "button",
                  cls     -> "pg-cell__link",
                  onclick -> { () =>
                    state.showDocs()
                    state.closeSidebarOnNarrow()
                  },
                  "Show all in the Docs panel"
                )
              ),
              div(
                cls         -> "pg-sidebar__tree pg-fn-tree",
                onmousedown -> { (e: dom.MouseEvent) =>
                  clickCount = e.detail.toString.toInt
                },
                onkeydown -> { (_: dom.KeyboardEvent) =>
                  clickCount = 0
                },
                // The tree folds a row on a double click too, but here only the arrow folds
                ondblclick -> { (e: dom.MouseEvent) =>
                  val onArrow =
                    e.target.asInstanceOf[dom.Element].closest(".uni-tree__chevron") != null
                  if !onArrow then
                    state.openCategory.get.foreach(c => unfoldOnly(FunctionNode.categoryKey(c)))
                },
                functionTree
              )
            )
          case SidebarTab.Tables =>
            div(
              cls -> "pg-sidebar__panel",
              div(
                cls -> "pg-sidebar__note",
                state
                  .scaleFactor
                  .map(sf =>
                    s"TPC-H tables at scale factor ${sf}, generated in your browser. Click a table to read it."
                  )
              ),
              div(cls -> "pg-sidebar__tree", tableTree)
            )
        }
      )
    )

  end render

end Sidebar

object Sidebar:
  /** The height of a row of the example and function lists, in pixels */
  val rowHeight: Int = 26

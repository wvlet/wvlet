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

import scala.scalajs.js

/** A part of a function category page, shown by one cell: its header, a function, or an example */
enum FunctionDoc:
  case Header(section: StdLibReferenceSection)
  case Entry(entry: StdLibEntry)
  case Example(example: FunctionExample)

/** The example of a function at an index; a function without examples has one starter query */
case class FunctionExample(entry: StdLibEntry, index: Int):
  def isStarter: Boolean = entry.examples.isEmpty

  /**
    * How many result rows to keep the place of until the example has run: the rows of its inline
    * table, or one for an aggregation and an expression
    */
  def expectedRows: Int = entry
    .examples
    .lift(index)
    .filter(x => x.startsWith("from [[") && !x.contains(" agg "))
    .map(x => x.takeWhile(_ != '(').split("\\], \\[").length)
    .getOrElse(1)

  /** The query of the example's cell */
  def query: String =
    if isStarter then
      s"-- No example yet: try ${entry.name} on a column here"
    else
      NotebookText.formatQuery(Reference.queryOf(entry.examples(index)).trim)

/** The notebook page of a stdlib category: its functions by name, then an entry for each */
object FunctionPage:
  def find(categoryId: String): Option[StdLibReferenceSection] = StdLibReference
    .sections
    .find(_.category.id == categoryId)

  /**
    * What a `#function=<key>` or `#functions=<category>` link opens: the function, its category, or
    * the first category when the link names neither, such as a bare `#function`
    */
  def fromLink(
      function: Option[String],
      functions: Option[String]
  ): Option[Either[StdLibReferenceSection, StdLibEntry]] =
    function.flatMap(StdLibReference.find).map(Right(_)) orElse
      functions.flatMap(find).map(Left(_)) orElse
      Option
        .when(function.isDefined || functions.isDefined)(StdLibReference.sections.headOption)
        .flatten
        .map(Left(_))

  /** The examples of a function, or one starter query when it has none */
  def examplesOf(e: StdLibEntry): Seq[FunctionExample] = (0 until e.examples.size.max(1)).map(
    FunctionExample(e, _)
  )

  def docs(s: StdLibReferenceSection): Seq[FunctionDoc] =
    FunctionDoc.Header(s) +:
      s.entries.flatMap(e => FunctionDoc.Entry(e) +: examplesOf(e).map(FunctionDoc.Example(_)))

  /**
    * The cells that a run of cell `i` compiles with. An unchanged example defines nothing, so other
    * cells skip it, and it runs without the cells above it: a page of many examples stays fast, and
    * a broken cell doesn't break the examples below it. Skipped cells keep their lines.
    */
  def compiledWith(cells: Seq[Cell], i: Int): Seq[CellSource] =
    val alone = cells(i).isExampleAsIs
    cells
      .zipWithIndex
      .map { (c, k) =>
        if k < i && c.isCode && (alone || c.isExampleAsIs) then
          CellSource(CellKind.Markdown, "\n" * c.text.get.count(_ == '\n'))
        else
          c.source
      }

  /** What follows the name in a function's heading: `(pattern: string): string` */
  def headingRest(e: StdLibEntry): String =
    val call =
      if e.isTopLevel then
        e.signature
      else
        // Without the receiver type
        e.signature.drop(e.signature.indexOf('.') + 1)
    call.drop(e.name.length)

  /**
    * The markdown of a function's details in one line: the types it is called on, the engines it is
    * specialized for, and links to the bundled examples that call it
    */
  def detailText(e: StdLibEntry): String =
    val used = Reference.examplesUsing(e)
    Seq(
      Option.when(!e.isTopLevel) {
        // `T` in a heading stands for the type the function is called on
        val types = e.receivers.mkString(", ")
        if "\\bT\\b".r.findFirstIn(headingRest(e)).isDefined then
          s"On T: ${types}"
        else
          s"On ${types}"
      },
      Option.when(e.engines.nonEmpty)(s"Only on ${e.engines}"),
      Option.when(used.nonEmpty)(
        "Used in " +
          used
            .map(x => s"[${Examples.categoryLabel(x.category)} › ${x.title}](#example=${x.path})")
            .mkString(", ")
      )
    ).flatten.mkString(" · ")

  /**
    * What a share link of an edited page holds: the cells the reader added or changed, below a link
    * to the page. None when nothing was edited.
    */
  def sharedCells(s: StdLibReferenceSection, cells: Seq[Cell]): Option[Seq[CellSource]] =
    val edited = cells.filter(c => c.doc.isEmpty || c.isChanged)
    Option.when(edited.exists(_.isChanged)) {
      val link = s"From the functions of [${s.category.title}](#functions=${s.category.id})"
      CellSource(CellKind.Markdown, link) +: edited.map(_.source)
    }

end FunctionPage

/**
  * Opens function category pages, moves within them, and runs their examples.
  */
class FunctionPages(state: PlaygroundState):
  private var pending: Seq[Cell] = Nil
  private var running            = false

  // Show the function list, without a search that hides what opens
  private def showInSidebar(isShown: StdLibReferenceSection => Boolean): Unit =
    state.sidebarTab := SidebarTab.Functions
    if !StdLibReference.filter(state.functionFilter.get).exists(isShown) then
      state.functionFilter := ""

  /** Show the page of a category at its top, keeping the page when it is open */
  def openCategory(s: StdLibReferenceSection): Unit =
    showInSidebar(_.category.id == s.category.id)
    val isOpen = state.openCategory.get.contains(s.category.id)
    if !isOpen then
      show(s, s.entries.find(_.examples.nonEmpty))
    state.selectedFunction := None
    state.setHash(s"functions=${s.category.id}")
    state.functionOpens.update(_ + 1)
    state.scrollToTop()

  /** Show a function: the page of its category, scrolled to its entry */
  def openFunction(e: StdLibEntry): Unit =
    showInSidebar(_.entries.contains(e))
    if !state.openCategory.get.contains(e.category.id) then
      FunctionPage.find(e.category.id).foreach(show(_, Some(e)))
    else
      focusExample(e)
    state.selectedFunction := Some(e.key)
    state.setHash(s"function=${e.key}")
    state.functionOpens.update(_ + 1)
    // After a new page renders
    js.timers
      .setTimeout(0) {
        Option(dom.document.querySelector(s"""[data-function="${e.key}"]""")).foreach { n =>
          n.asInstanceOf[js.Dynamic].scrollIntoView(js.Dynamic.literal(block = "start"))
          n.classList.remove("pg-fn-entry--flash")
          // Restart the animation on a repeated click
          n.asInstanceOf[js.Dynamic].offsetWidth
          n.classList.add("pg-fn-entry--flash")
        }
      }

  // The right panel shows the first example of a function
  private def focusExample(e: StdLibEntry): Unit = state
    .cells
    .get
    .find(_.example.exists(_.entry == e))
    .foreach(state.focus)

  // Open a page, and run its examples after it paints, from those of `first`
  private def show(s: StdLibReferenceSection, first: Option[StdLibEntry]): Unit =
    state.selectedFunction := None
    state.openCategory     := Some(s.category.id)
    state.showDocPage(FunctionPage.docs(s))
    val page            = state.cells.get
    val (before, after) = page.span(c => !c.example.exists(x => first.contains(x.entry)))
    pending = after ++ before
    js.timers
      .setTimeout(50) {
        if state.cells.get eq page then
          first.foreach(focusExample)
      }
    runNext(50)

  /** Run the examples that wait for their run, e.g. after a language switch */
  def runWaiting(): Unit =
    pending = state.cells.get
    runNext(0)

  // Run the waiting examples one by one between browser tasks, while their page is open
  private def runNext(delayMillis: Double): Unit =
    if !running then
      pending = pending.filter(_.isWaiting)
      if pending.nonEmpty then
        running = true
        js.timers
          .setTimeout(delayMillis) {
            running = false
            pending
              .headOption
              .foreach { c =>
                pending = pending.tail
                if c.isWaiting && state.cells.get.exists(_.id == c.id) then
                  state.runExample(c)
                runNext(0)
              }
          }

  /** The URL hash of the open function page; None when the open notebook is another one */
  def shareHash(linkOf: String => String): Option[String] = state
    .openCategory
    .get
    .flatMap(FunctionPage.find)
    .map { s =>
      FunctionPage.sharedCells(s, state.cells.get) match
        case Some(srcs) =>
          linkOf(NotebookText.render(srcs).text)
        case None =>
          state.selectedFunction.get match
            case Some(k) =>
              s"function=${js.URIUtils.encodeURIComponent(k)}"
            case None =>
              s"functions=${s.category.id}"
    }

end FunctionPages

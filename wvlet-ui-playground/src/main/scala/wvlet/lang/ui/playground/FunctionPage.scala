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
import wvlet.lang.engine.StdLibExamples
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

import scala.collection.mutable
import scala.scalajs.js

/** A part of a function category page, shown by one cell: its header, a function, or an example */
enum FunctionDoc:
  case Header(section: StdLibReferenceSection)
  case Entry(entry: StdLibEntry)
  case Example(example: FunctionExample)

/** The example of a function at an index; a function without examples has one starter query */
case class FunctionExample(entry: StdLibEntry, index: Int):
  def isStarter: Boolean = entry.examples.isEmpty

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

  /** The markdown of a function's entry: its signature and description */
  def entryText(e: StdLibEntry): String =
    (s"### `${e.signature}`" +: Seq(e.description).filter(_.nonEmpty)).mkString("\n\n")

  /**
    * The markdown of a function's details in one line: its receiver types, the engines it is
    * specialized for, and links to the bundled examples that call it
    */
  def detailText(e: StdLibEntry): String =
    val used = Reference.examplesUsing(e)
    Seq(
      e.typeParam.map(t => s"T: ${t}"),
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
  * Opens function category pages, moves within them, and computes the results of their examples.
  */
class FunctionPages(state: PlaygroundState):
  private lazy val runner = StdLibExamples()

  // Results by example, kept for the visit
  private val results = mutable.Map.empty[String, RxVar[Option[Either[String, String]]]]

  private var pending: Seq[String] = Nil
  private var running              = false

  /** The result of an example, None until it is computed */
  def result(example: String): RxVar[Option[Either[String, String]]] = results.getOrElseUpdate(
    example,
    Rx.variable(None)
  )

  /** Show the page of a category at its top, keeping the page when it is open */
  def openCategory(s: StdLibReferenceSection): Unit =
    val isOpen = state.openCategory.get.contains(s.category.id)
    if !isOpen then
      show(s)
    state.selectedFunction := None
    state.setHash(s"functions=${s.category.id}")
    state.scrollToTop()
    if !isOpen then
      s.entries.find(_.examples.nonEmpty).foreach(e => focusExample(_ == e))

  /** Show a function: the page of its category, scrolled to its entry */
  def openFunction(e: StdLibEntry): Unit =
    if !state.openCategory.get.contains(e.category.id) then
      FunctionPage.find(e.category.id).foreach(show)
    state.selectedFunction := Some(e.key)
    state.setHash(s"function=${e.key}")
    focusExample(_ == e)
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

  // The right panel shows the first example of a function, run after the page paints
  private def focusExample(of: StdLibEntry => Boolean): Unit =
    js.timers
      .setTimeout(50) {
        state.cells.get.find(_.example.exists(x => of(x.entry))).foreach(state.focus)
      }

  private def show(s: StdLibReferenceSection): Unit =
    state.selectedFunction := None
    state.openCategory     := Some(s.category.id)
    state.showDocPage(FunctionPage.docs(s))
    pending = s.entries.flatMap(_.examples).distinct.filter(result(_).get.isEmpty)
    // After the page paints
    runNext(50)

  // Compute the results one by one between browser tasks, while a function page is open
  private def runNext(delayMillis: Double): Unit =
    if !running && pending.nonEmpty then
      running = true
      js.timers
        .setTimeout(delayMillis) {
          running = false
          if state.openCategory.get.isEmpty then
            pending = Nil
          pending
            .headOption
            .foreach { x =>
              pending = pending.tail
              result(x) := Some(runner.run(x))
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

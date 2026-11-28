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

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.engine.plan.Optimization
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

/** The settings of the right panel that a run's output depends on */
case class RunSettings(dialect: SqlDialect, disabled: Set[Optimization])

/**
  * A cell of the notebook: a query with its last result, or a text in markdown.
  *
  * @param id
  *   unique in the page, so a cell keeps its editor when other cells are added or removed
  * @param fixedText
  *   a text cell of a bundled page (an example or a function's docs): it reads as documentation and
  *   doesn't open its editor on double-click. Cells the user adds stay editable
  * @param doc
  *   the part of a function category page that this cell shows
  */
class Cell(
    val id: Int,
    val kind: CellKind,
    initial: String,
    val fixedText: Boolean = false,
    val doc: Option[FunctionDoc] = None
):
  val text: RxVar[String] = Rx.variable(initial)

  /** The example of a function page that this query cell starts with */
  def example: Option[FunctionExample] = doc.collect { case FunctionDoc.Example(x) =>
    x
  }

  /** The text of an unchanged example that a language switch converted */
  var convertedExample: Option[String] = None

  /** Whether the reader changed the text the cell started with */
  def isChanged: Boolean = text.get != initial && !convertedExample.contains(text.get)

  /** An example of a function page that the reader didn't change. It runs when it gets the focus */
  def isExampleAsIs: Boolean = example.isDefined && !isChanged

  /**
    * Whether the cell shows the result of its run. An example shows its result in one line until
    * the reader runs it
    */
  val showsRun: RxVar[Boolean] = Rx.variable(example.isEmpty)

  /** The output of the cell's last run */
  val output: RxVar[Option[RunOutput]] = Rx.variable(None)

  /** How many times the cell ran, shown next to it like a notebook's execution count */
  val runCount: RxVar[Int] = Rx.variable(0)

  /** Whether the result is shown (its header stays), and whether it shows all its rows */
  val resultOpen: RxVar[Boolean]  = Rx.variable(true)
  val showAllRows: RxVar[Boolean] = Rx.variable(false)

  /** A text cell shows its editor instead of the rendered markdown */
  val editing: RxVar[Boolean] = Rx.variable(false)

  /** The line of the notebook text before the cell's first line, at its last run */
  var lineOffset: Int = 0

  /** Whether the cell's last compiled run had debug blocks */
  var hadDebugBlocks: Boolean = false

  /** The definitions (`val`, `model`, ...) of the cell at its last run that compiled */
  var definitions: Seq[String] = Nil

  /** False when the cell's last run didn't compile */
  var compiled: Boolean = true

  /** What the last run selected and the settings it used, to repeat it */
  var lastPosition: Option[LinePosition] = None
  var lastSelection: QuerySelection      = QuerySelection.Single
  var lastSettings: Option[RunSettings]  = None

  /** The text of the last run, so an edit runs the cell again only when the text changed */
  var lastRunText: String = ""

  // Set by the cell's editor while it is shown
  var cursor: () => LinePosition = () => LinePosition.NoPosition
  var reveal: Int => Unit        = _ => ()
  var focusEditor: () => Unit    = () => ()

  def source: CellSource = CellSource(kind, text.get)

  def isCode: Boolean = kind == CellKind.Code

  /** A query cell with some text */
  def hasCode: Boolean = isCode && text.get.trim.nonEmpty

  /** A query cell whose text changed since its last run */
  def isEdited: Boolean = hasCode && text.get != lastRunText

  /** The 1-origin line of the cell's last non-blank line, where a run selects its statement */
  def lastLine: Int =
    val lines = text.get.split("\n", -1)
    lines.lastIndexWhere(_.trim.nonEmpty) + 1 max 1

  /** Whether a position is in the cell's text, not in the blanks after its last statement */
  def isInText(p: LinePosition): Boolean =
    val n = lastLine
    p.line > 0 && (
      p.line < n ||
        (p.line == n && p.column <= text.get.split("\n", -1)(n - 1).stripTrailing.length + 1)
    )

  /** The checks of a run that belong to this cell's lines */
  def checksOf(out: RunOutput): Seq[Check] =
    val n = text.get.split("\n", -1).length
    out.checks.filter(c => c.line > lineOffset && c.line <= lineOffset + n)

end Cell

object Cell:
  /** Rows a result shows before "+N more rows" */
  val previewRows: Int = 10

  /** Rows shown at most when expanded; the table scrolls for the rest */
  val expandedRows: Int = 30

  /** The height of a result table showing `rows` rows */
  def tableHeight(rows: Int): Int =
    math.max(1, rows) * ResultPanel.rowHeight + ResultPanel.headerHeight + 2

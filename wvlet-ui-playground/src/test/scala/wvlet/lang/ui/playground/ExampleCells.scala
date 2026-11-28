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

/**
  * A code cell of a bundled example, with the text and position the playground runs it with
  *
  * @param number
  *   1-origin among the example's code cells
  * @param offset
  *   the line of `text` before the cell's first line
  */
case class ExampleCell(
    example: Example,
    number: Int,
    cellText: String,
    text: String,
    offset: Int,
    position: LinePosition
):
  def run(engine: PlaygroundEngine): RunOutput = engine.run(text, example.mode, position = position)

  /** Whether a 1-origin line of `text` is in this cell */
  def contains(line: Int): Boolean =
    line > offset && line <= offset + cellText.split("\n", -1).length

object ExampleCell:
  /** The code cells of an example, run as PlaygroundState.runCell runs them */
  def of(e: Example): Seq[ExampleCell] =
    val cells = NotebookText.parse(e.text)
    cells
      .zipWithIndex
      .filter(_._1.kind == CellKind.Code)
      .zipWithIndex
      .map { case ((c, i), n) =>
        val (text, offset) =
          e.mode match
            case InputMode.SQL =>
              (c.text, 0)
            case InputMode.Wvlet =>
              NotebookText.upToCell(cells, i)
        val last = c.text.split("\n", -1).lastIndexWhere(_.trim.nonEmpty) + 1 max 1
        ExampleCell(e, n + 1, c.text, text, offset, LinePosition(last + offset, 1))
      }

  /** The cell of an example whose text has the fragment */
  def find(path: String, fragment: String): ExampleCell =
    of(Examples.find(path).get).find(_.cellText.contains(fragment)).get

  lazy val all: Seq[ExampleCell] = Examples.all.flatMap(of)

end ExampleCell

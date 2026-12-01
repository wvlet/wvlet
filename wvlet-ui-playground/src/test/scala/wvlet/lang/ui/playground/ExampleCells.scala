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
import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.catalog.HeldFiles
import wvlet.lang.engine.catalog.HeldTable
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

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
  // The playground's cell, for its own rules of where a run selects and which checks it shows
  private val cell =
    val c = Cell(0, CellKind.Code, cellText)
    c.lineOffset = offset
    c

  def run(engine: PlaygroundEngine): RunOutput =
    SampleFiles.hold()
    engine.run(text, example.mode, position = position)

  /** The checks of a run that the playground shows for this cell */
  def checksOf(out: RunOutput): Seq[Check] = cell.checksOf(out)

/** The files of the bundled examples, which the site serves from `public/data` */
object SampleFiles:
  val baseUrl        = "https://wvlet.org/wvlet/playground/data"
  private val folder = "public/data"

  private lazy val path: String =
    Seq(folder, s"wvlet-ui-playground/${folder}").find(SourceIO.isDirectory).get

  def bytes(file: String): Array[Byte] = SourceIO.readAsBytes(s"${path}/${file}")

  /** Hold them, and the sample table, so that a test downloads nothing */
  def hold(): Unit = Seq("rides.parquet", "stations.json", "prices.csv").foreach { f =>
    val url = s"${baseUrl}/${f}"
    if !HeldFiles.isKnown(url) then
      HeldFiles.hold(url, bytes(f))
    Seq("repairs" -> "v3", "repairs/metadata/v2.metadata.json" -> "v2").foreach { (name, v) =>
      val table = s"${baseUrl}/${name}"
      if !HeldFiles.isKnown(table) then
        HeldFiles.hold(
          HeldTable.of(table, s"${baseUrl}/repairs/metadata/${v}.metadata.json", repairs)
        )
    }
  }

  /** The files of the sample table, by URL */
  lazy val repairs = filesUnder("repairs")

  private def filesUnder(name: String): Map[String, Array[Byte]] =
    val p = IOPath.parse(s"${path}/${name}")
    if FileSystem.isDirectory(p) then
      FileSystem.list(p).flatMap(c => filesUnder(s"${name}/${c.fileName}")).toMap
    else
      Map(s"${baseUrl}/${name}" -> FileSystem.readBytes(p))

end SampleFiles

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
        val last = Cell(0, CellKind.Code, c.text).lastLine
        ExampleCell(e, n + 1, c.text, text, offset, LinePosition(last + offset, 1))
      }

  /** The cell of an example whose text has the fragment */
  def find(path: String, fragment: String): ExampleCell =
    of(Examples.find(path).get).find(_.cellText.contains(fragment)).get

  lazy val all: Seq[ExampleCell] = Examples.all.flatMap(of)

end ExampleCell

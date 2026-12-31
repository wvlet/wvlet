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

import scala.util.Try

/**
  * A cell's Wvlet text before a switch to SQL, and the text it got: the same when it has no SQL
  *
  * @param reads
  *   the cells above whose definitions the Wvlet text may read
  */
case class SwitchedText(wvlet: String, sql: String, reads: Seq[Cell])

/** Converts the query cells of a notebook when the reader switches the language */
object LanguageSwitch:
  /** The query cells with their texts in language `m`. Records in each cell how it got there */
  def switch(cells: Seq[Cell], m: InputMode, engine: PlaygroundEngine): Seq[(Cell, String)] =
    m match
      case InputMode.SQL =>
        toSQL(cells, engine)
      case InputMode.Wvlet =>
        toWvlet(cells, engine)

  private def toSQL(cells: Seq[Cell], engine: PlaygroundEngine): Seq[(Cell, String)] =
    val definesNames = cells.filter(c =>
      c.isCode && !c.isExampleAsIs && engine.definitions(c.text.get).exists(_.nonEmpty)
    )
    val switched = cells
      .zipWithIndex
      .filter(_._1.isCode)
      .map { (c, i) =>
        val text = c.text.get
        val sql  =
          if c.hasCode then
            engine.sqlOf(FunctionPage.compiledWith(cells, i), i)
          else
            None
        val reads =
          if c.isExampleAsIs then
            Nil
          else
            definesNames.filter(d => cells.indexOf(d) < i)
        c -> SwitchedText(text, sql.getOrElse(text), reads)
      }
    switched.map { (c, s) =>
      c.switched = Some(s)
      c -> s.sql
    }

  private def toWvlet(cells: Seq[Cell], engine: PlaygroundEngine): Seq[(Cell, String)] =
    def isUnedited(c: Cell) = cells.contains(c) && c.switched.exists(_.sql == c.text.get)
    val texts               = cells
      .filter(_.isCode)
      .map { c =>
        val text = c.text.get
        // An unedited cell gets its Wvlet text back, while the names it reads are still there
        c.switched.filter(s => isUnedited(c) && s.reads.forall(isUnedited)) match
          case Some(s) =>
            c -> s.wvlet
          case None =>
            c -> Try(engine.toWvlet(text)).getOrElse(text)
      }
    cells.foreach(_.switched = None)
    texts

end LanguageSwitch

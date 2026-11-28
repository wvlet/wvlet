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

/**
  * Which query cells to run again after a cell above them changed. A cell compiles with the cells
  * above it, so it is stale when one of their definitions (`val`, `model`, ...) changed, or when it
  * failed to compile and a broken cell above it is fixed or gone.
  */
object StaleCells:
  /**
    * @param id
    *   the cell
    * @param compiled
    *   false when the cell's last run didn't compile
    */
  case class Status(id: Int, compiled: Boolean)

  /**
    * The cells below a changed cell that became stale.
    *
    * @param before
    *   the cell's definitions at its last compiled run
    * @param after
    *   its definitions now; empty for an emptied or deleted cell
    * @param wasCompiled
    *   whether the cell's previous run compiled
    */
  def below(
      cells: Seq[Status],
      before: Seq[String],
      after: Seq[String],
      wasCompiled: Boolean
  ): Set[Int] =
    val affected =
      if before != after then
        cells
      else if !wasCompiled then
        cells.filterNot(_.compiled)
      else
        Nil
    affected.map(_.id).toSet

  /**
    * The next stale cell to run, from the top. A cell below one that doesn't compile waits: running
    * it would replace its result with the other cell's error
    */
  def next(cells: Seq[Status], stale: Set[Int]): Option[Int] =
    val ready = cells.take(
      cells.indexWhere(c => !c.compiled && !stale(c.id)) match
        case -1 =>
          cells.size
        case i =>
          i
    )
    ready.find(c => stale(c.id)).map(_.id)

end StaleCells

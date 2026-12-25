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
package wvlet.lang.engine.exec

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

/**
  * Expands list values into rows. For each input row, the lists are evaluated and the row repeats
  * once per element of the longest list; shorter lists are padded with NULLs, and NULL or empty
  * lists contribute no elements (a row whose lists are all empty produces nothing).
  *
  * Output: the input columns (when `keepInput`), then one column per list holding its elements.
  * With `outer` (LEFT JOIN unnest(...)), a row without elements is kept once with NULL elements
  */
class UnnestOp(
    val child: Operator,
    lists: IndexedSeq[VExpr],
    keepInput: Boolean,
    val schema: Schema,
    outer: Boolean = false
) extends Operator:
  override def children: Seq[Operator] = Seq(child)

  /** The same operator over another input */
  def withChild(c: Operator): UnnestOp = UnnestOp(c, lists, keepInput, schema, outer)

  override protected def details = s"(${lists.map(_.display).mkString(", ")})"

  private val elementTypes = schema.types.takeRight(lists.size)

  // A typed list holds its elements in their type: a date as its day number
  private val fromTypes = lists
    .map(_.ptype)
    .zip(elementTypes)
    .map {
      case (PType.ListT(e), t) if e == t =>
        t
      case _ =>
        PType.AnyT
    }

  // The input batch being expanded, its lists, and the next row to emit: an element of a row
  private var in: Batch                             = null
  private var vecs: IndexedSeq[Vec]                 = IndexedSeq.empty
  private var row                                   = 0
  private var rowLists: IndexedSeq[IndexedSeq[Any]] = null
  private var element                               = 0

  protected def nextBatch(): Batch =
    var out: Batch = null
    while out == null do
      if in == null then
        in = child.next()
        if in == null then
          return null
        vecs = lists.map(_.eval(in))
        row = 0
      out = expand()
    out

  // Indexed, as expand reads each element by position: a List would make a long list quadratic
  private def elements(v: Any): IndexedSeq[Any] =
    v match
      case null =>
        IndexedSeq.empty
      case s: IndexedSeq[?] =>
        s
      case s: Seq[?] =>
        s.toIndexedSeq
      case m: Map[?, ?] =>
        // DuckDB unnests maps as key/value structs
        m.toIndexedSeq.map((k, x) => scala.collection.immutable.ListMap("key" -> k, "value" -> x))
      case other =>
        throw wvlet
          .lang
          .api
          .StatusCode
          .INVALID_ARGUMENT
          .newException(s"unnest expects a list, but got ${other}")

  /** The next rows of the input batch, or null when it has no more */
  private def expand(): Batch =
    val rowIdx   = Array.newBuilder[Int]
    val builders = elementTypes.map(t => VecBuilder(t, in.size))
    var size     = 0
    while row < in.size && size < UnnestOp.MaxBatchRows do
      if rowLists == null then
        rowLists = vecs.map(v => elements(v.get(row)))
        element = 0
      val ls = rowLists
      val n0 = ls.map(_.size).maxOption.getOrElse(0)
      val n  =
        if n0 == 0 && outer then
          1
        else
          n0
      while element < n && size < UnnestOp.MaxBatchRows do
        rowIdx += row
        var k = 0
        while k < ls.size do
          val l = ls(k)
          if element < l.size && l(element) != null then
            builders(k).add(ValueOps.cast(l(element), fromTypes(k), elementTypes(k)))
          else
            builders(k).addNull()
          k += 1
        element += 1
        size += 1
      if element >= n then
        rowLists = null
        row += 1
    end while
    val input = in
    if row >= in.size then
      in = null
      vecs = IndexedSeq.empty
    if size == 0 then
      null
    else
      val inputCols =
        if keepInput then
          input.gather(rowIdx.result(), size).columns
        else
          Array.empty[Vec]
      Batch(inputCols ++ builders.map(_.result()), size)

  end expand

end UnnestOp

object UnnestOp:
  /** A list longer than this continues in the next batch */
  val MaxBatchRows: Int = 65536

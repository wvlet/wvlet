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

/** A frame bound: None means unbounded; Some(0) is the current row */
case class FrameSpec(rows: Boolean, start: Option[Long], end: Option[Long]) extends Identified:
  def id: ExprId = ExprId.of("frame", PType.Null, this)

  /** A RANGE frame with a bound of `n PRECEDING` or `n FOLLOWING`: rows within n of the key */
  def valueOffsets: Boolean = !rows && (start ++ end).exists(_ != 0)

/**
  * One window function call: the function, its arguments, and the window definition. `frame` is
  * None for the SQL default frame (whole partition without ORDER BY, otherwise from the partition
  * start to the last peer of the current row)
  */
case class WindowCall(
    name: String,
    args: Seq[VExpr],
    partitionBy: Seq[VExpr],
    orderBy: Seq[SortKey],
    frame: Option[FrameSpec],
    ignoreNulls: Boolean,
    ptype: PType
) extends Identified:
  def id: ExprId = ExprId.of(
    "window",
    ptype,
    (name, args.size, partitionBy.size, frame, ignoreNulls),
    args ++ partitionBy ++ orderBy
  )

  def display: String =
    s"win:${name}(${args.map(_.display).mkString(",")}) over(${partitionBy
        .map(_.display)
        .mkString(",")};${orderBy
        .map(k =>
          s"${k.expr.display}${
              if k.ascending then
                ""
              else
                " desc"
            }${
              if k.nullsFirst then
                " nulls first"
              else
                ""
            }"
        )
        .mkString(",")};${frame})${
        if ignoreNulls then
          " ignore nulls"
        else
          ""
      }"

end WindowCall

object WindowCall:
  /** The numbers of arguments of each ranking function */
  private val argCounts: Map[String, ArgCount] = Map(
    "row_number"   -> ArgCount.exactly(0),
    "rank"         -> ArgCount.exactly(0),
    "dense_rank"   -> ArgCount.exactly(0),
    "percent_rank" -> ArgCount.exactly(0),
    "cume_dist"    -> ArgCount.exactly(0),
    "ntile"        -> ArgCount.exactly(1),
    "lag"          -> ArgCount.exactly(1, 2, 3),
    "lead"         -> ArgCount.exactly(1, 2, 3),
    "first_value"  -> ArgCount.exactly(1),
    "last_value"   -> ArgCount.exactly(1),
    "nth_value"    -> ArgCount.exactly(2)
  )

  val rankingFunctions: Set[String] = argCounts.keySet

  /** The functions that read IGNORE NULLS */
  val ignoreNullsFunctions: Set[String] = Set("first_value", "last_value", "nth_value")

  /** Fail unless the ranking or aggregate function takes n arguments */
  def checkArgCount(name: String, n: Int): Unit =
    argCounts.get(name) match
      case Some(c) =>
        c.check(name, n)
      case None =>
        Aggregates.checkArgCount(name, n)

  def resultType(name: String, argTypes: Seq[PType]): PType =
    name match
      case "row_number" | "rank" | "dense_rank" | "ntile" =>
        PType.Int64
      case "percent_rank" | "cume_dist" =>
        PType.Float64
      case "lag" | "lead" | "first_value" | "last_value" | "nth_value" =>
        argTypes.headOption.getOrElse(PType.Null)
      case other =>
        Aggregates.resultType(other, argTypes)

end WindowCall

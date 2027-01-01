/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler.codegen

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.analyzer.AggregationFunctions
import wvlet.lang.model.expr.*

/**
  * The aggregates whose value depends on the order of the rows in a group, such as `string_agg`.
  * Over a sorted input, SQL needs the sort keys inside the call
  */
private[codegen] object OrderedAggregates:
  private val call = """(?i)(\w+)\s*\(""".r

  /** Whether `e` has such an aggregate without an ORDER BY of its own */
  def isIn(e: Expression): Boolean =
    e match
      case f: FunctionApply if isUnordered(f) =>
        true
      case i: InterpolatedString if callsOf(i).nonEmpty =>
        true
      case w: WindowApply =>
        w.base.children.exists(isIn)
      case _ =>
        e.children.exists(isIn)

  /** `e` with the keys `order` in its aggregates that depend on the order */
  def sorted[E <: Expression](e: E, order: List[SortItem], dbType: DBType): E =
    // The function of a window call has the order of its window
    def go(x: Expression): Expression =
      x match
        case f: FunctionApply if isUnordered(f) =>
          f.copy(args = f.args.init :+ f.args.last.copy(orderBy = order))
        case i: InterpolatedString if callsOf(i).nonEmpty =>
          i.copy(parts = sortedParts(i, order, dbType))
        case w: WindowApply =>
          w.copy(base = w.base.mapChildExpressions(go))
        case _ =>
          x.mapChildExpressions(go)
    if order.isEmpty || !isIn(e) then
      e
    else if dbType == DBType.Hive then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          "Hive can't aggregate the rows of a group in the order of the order by before the group by: " +
            "remove the order by, or sort the values"
        )
    else
      go(e).asInstanceOf[E]

  private def isUnordered(f: FunctionApply): Boolean =
    f.window.isEmpty && f.args.nonEmpty &&
      !f.args.exists(a => a.isDistinct || a.orderBy.nonEmpty) && (
        f.base match
          case i: Identifier =>
            AggregationFunctions.followsOrder(i.leafName)
          case _ =>
            false
      )

  /** A position in the text of an inlined function: a part, and an offset in it */
  private case class Position(part: Int, offset: Int)

  /** The texts of the parts, with a space for each character inside quotes, which may span parts */
  private def unquotedTexts(parts: IndexedSeq[Expression]): IndexedSeq[String] =
    var quote: Option[Char] = None
    parts.map {
      case s: StringPart =>
        s.value
          .map { c =>
            if quote.contains(c) then
              quote = None
              ' '
            else if quote.nonEmpty then
              ' '
            else if c == '\'' || c == '"' then
              quote = Some(c)
              ' '
            else
              c
          }
      case _ =>
        ""
    }

  /** Where the arguments of each such call in `sql"array_agg(${x})"` end */
  private def callsOf(i: InterpolatedString): List[Position] =
    val parts                                           = i.parts.toIndexedSeq
    val texts                                           = unquotedTexts(parts)
    def text(k: Int): String                            = texts(k)
    def endOf(part: Int, offset: Int): Option[Position] =
      var depth = 1
      parts
        .indices
        .drop(part)
        .iterator
        .flatMap { k =>
          val from =
            if k == part then
              offset
            else
              0
          text(k)
            .indices
            .drop(from)
            .iterator
            .find { c =>
              text(k)(c) match
                case '(' =>
                  depth += 1
                case ')' =>
                  depth -= 1
                case _ =>
              depth == 0
            }
            .map(Position(k, _))
        }
        .nextOption()
    def between(part: Int, offset: Int, end: Position): String = (part to end.part)
      .map { k =>
        val t = text(k)
        t.slice(
          if k == part then
            offset
          else
            0
          ,
          if k == end.part then
            end.offset
          else
            t.length
        )
      }
      .mkString(" ")
      .toLowerCase
    // What follows the call says its order (WITHIN GROUP), or that it is a window (OVER)
    def followed(end: Position): Boolean =
      val rest = text(end.part).substring(end.offset + 1).trim.toLowerCase
      rest.startsWith("over") || rest.startsWith("within")
    parts
      .indices
      .toList
      .flatMap { k =>
        call
          .findAllMatchIn(text(k))
          .filter(m => AggregationFunctions.followsOrder(m.group(1)))
          .flatMap { m =>
            endOf(k, m.end).filter { end =>
              val args = between(k, m.end, end)
              !args.contains("order by") && !args.trim.startsWith("distinct") && !followed(end)
            }
          }
      }

  end callsOf

  private def sortedParts(
      i: InterpolatedString,
      order: List[SortItem],
      dbType: DBType
  ): List[Expression] =
    val ends = callsOf(i).groupBy(_.part)
    def keys = order
      .zipWithIndex
      .flatMap { (k, i) =>
        if i == 0 then
          List(k)
        else
          List(StringPart(", ", NoSpan), k)
      }
    def split(s: StringPart, offsets: List[Int]): List[Expression] =
      var from  = 0
      val parts = offsets
        .sorted
        .flatMap { end =>
          val (before, after, next) =
            if dbType == DBType.Snowflake then
              (s.value.substring(from, end + 1) + " within group (order by ", ")", end + 1)
            else
              (s.value.substring(from, end) + " order by ", "", end)
          from = next
          (StringPart(before, NoSpan) :: keys) ++
            Option.when(after.nonEmpty)(StringPart(after, NoSpan))
        }
      parts :+ StringPart(s.value.substring(from), s.span)
    i.parts
      .zipWithIndex
      .flatMap {
        case (s: StringPart, k) if ends.contains(k) =>
          split(s, ends(k).map(_.offset))
        case (part, _) =>
          List(part)
      }

  end sortedParts

end OrderedAggregates

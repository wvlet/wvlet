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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * SQL's QUALIFY for targets that don't have the clause: the condition becomes a column of the
  * SELECT, which a filter around it reads and then leaves out
  */
object QualifyRewrite:
  private val Condition = "__wv_qualify"
  private val SortKey   = "__wv_sort"

  /**
    * The condition of `q` over the input of its SELECT: a name reads the input's column, or else
    * the select item with that alias
    */
  def conditionOverInput(q: Qualify): Expression =
    def columns(r: Relation): Set[String] =
      r match
        case g: GroupBy =>
          columns(g.child)
        case f: FilteringRelation =>
          columns(f.child)
        case other =>
          other.relationType.fields.map(_.name.name.toLowerCase).toSet
    val input = columns(q.child.child)
    SqlGenerator.readComputedColumns(
      q.cond,
      q.child
        .selectItems
        .filterNot(i => SqlGenerator.outputName(i).exists(n => input.contains(n.toLowerCase))),
      readsWindows = true
    )

  /** `q`, sorted by `sort` when an ORDER BY follows it, as a filter over a SELECT */
  def apply(q: Qualify, sort: Option[Sort], sortsInside: Boolean)(using ctx: Context): Relation =
    val names                                             = outputNames(q)
    def ref(name: String)                                 = UnquotedIdentifier(name, NoSpan)
    def hidden(name: String, e: Expression): SingleColumn = SingleColumn(ref(name), e, NoSpan)
    // A sort key other than a bare output name reads the input of the SELECT
    val keys = sort
      .toList
      .flatMap(_.orderBy)
      .zipWithIndex
      .map { (k, i) =>
        k.sortKey match
          case _: LongLiteral =>
            (k, None)
          case id: Identifier if names.exists(_.leafName.equalsIgnoreCase(id.leafName)) =>
            (k, None)
          case e =>
            val name = s"${SortKey}${i + 1}"
            (k.copy(sortKey = ref(name)), Some(hidden(name, e)))
      }
    val select = q
      .child
      .copy(selectItems =
        q.child.selectItems ++ keys.flatMap(_._2) :+ hidden(Condition, conditionOverInput(q))
      )
    val filtered = Filter(select, ref(Condition), q.span)
    val outputs  = names.map(n => SingleColumn(n, n, NoSpan))
    sort match
      case None =>
        Project(filtered, outputs, q.span)
      case Some(s) if sortsInside =>
        Project(Sort(filtered, keys.map(_._1), s.span), outputs, q.span)
      case Some(s) =>
        Sort(Project(filtered, outputs, q.span), keys.map(_._1), s.span, readsInput = true)

  end apply

  private def outputNames(q: Qualify)(using ctx: Context): List[NameExpr] =
    def unsupported(msg: String): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"QUALIFY can't be converted for this target: ${msg}",
          ctx.sourceLocationAt(q.span)
        )
    def allColumns: List[NameExpr] =
      val input = q.child.child.relationType
      if input.hasUnknownColumns || input.fields.exists(_.name.name == "*") then
        unsupported("the columns of * are not known. List them")
      input.fields.map(f => NameExpr.fromString(f.name.name)).toList
    val names: List[NameExpr] = q
      .child
      .selectItems
      .flatMap {
        case _: AllColumns | SingleColumn(_, _: Wildcard, _) =>
          allColumns
        case item =>
          SqlGenerator.outputName(item) match
            case Some("*") =>
              unsupported("the columns of * are not known. List them")
            case Some(n) =>
              List(NameExpr.fromString(n))
            case None =>
              unsupported("a select item has no name. Add an alias to it")
      }
    names
      .groupBy(_.leafName.toLowerCase)
      .find(_._2.size > 1)
      .foreach { (n, _) =>
        unsupported(s"two columns are named ${n}. Add an alias to one of them")
      }
    names

  end outputNames

end QualifyRewrite

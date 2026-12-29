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
package wvlet.lang.model.plan

import wvlet.lang.model.DataType.SharedKeyName
import wvlet.lang.model.expr.*

/** Finds the grouping keys that have the same name in the output of an `agg` or a `select` */
private[plan] object SharedKeys:
  /** A column of an input, `a.id`, in lower case */
  private type Column = (String, String)

  /**
    * The names that several keys of `select` have. Only the flow syntax wraps the keys of a select
    * list as [[GroupingKey]], so a SELECT of SQL has none
    */
  def of(select: AggSelect): List[SharedKeyName] =
    val keys = select
      .selectItems
      .collect {
        case SingleColumn(name, key: GroupingKey, _) if !name.isEmpty =>
          name -> key.child
      }
    if keys.sizeIs < 2 then
      Nil
    else
      keys
        .groupBy(_._1.leafName.toLowerCase)
        .values
        .filter(_.sizeIs > 1)
        .map { sameName =>
          val exprs = sameName.map(_._2)
          SharedKeyName(
            sameName.head._1.leafName,
            suggestionOf(exprs),
            hasOneValue(exprs, inputOf(select.child))
          )
        }
        .toList
        .sortBy(_.name)

  /** `a.id as a_id, b.id as b_id` */
  private def suggestionOf(keys: List[Expression]): String = keys
    .zipWithIndex
    .map {
      case (d @ DotRef(q: NameExpr, _, _, _), i) =>
        val name = s"${q.leafName}_${d.leafName}"
        val used = keys
          .take(i)
          .exists {
            case e: DotRef =>
              e.fullName.equalsIgnoreCase(d.fullName)
            case _ =>
              false
          }
        s"${d.fullName} as ${name}${
            if used then
              s"_${i + 1}"
            else
              ""
          }"
      case (n: NameExpr, i) =>
        s"${n.fullName} as ${n.leafName}_${i + 1}"
      case (_, i) =>
        s"... as key${i + 1}"
    }
    .mkString(", ")

  private def columnOf(e: Expression): Option[Column] =
    e match
      case DotRef(q: Identifier, n, _, _) =>
        Some((q.leafName.toLowerCase, n.leafName.toLowerCase))
      case _ =>
        None

  private def inputOf(r: Relation): Option[Relation] =
    r match
      case g: GroupBy =>
        Some(g.child)
      case f: FilteringRelation =>
        inputOf(f.child)
      case _ =>
        None

  /** Whether the keys are one column, or columns that join conditions make equal */
  private def hasOneValue(keys: List[Expression], input: Option[Relation]): Boolean =
    val columns = keys.flatMap(columnOf).distinct
    keys.forall(columnOf(_).isDefined) && {
      lazy val equal = input.toList.flatMap(equalColumns)
      // The columns reachable from the first one
      var one  = Set(columns.head)
      var more = columns.size > 1
      while more do
        val next =
          equal
            .collect {
              case (a, b) if one.contains(a) != one.contains(b) =>
                Set(a, b)
            }
            .flatten
            .toSet
        more = !next.subsetOf(one)
        one ++= next
      columns.forall(one.contains)
    }

  /** The pairs of columns that inner and left joins equate, which flow reads as one column */
  private def equalColumns(r: Relation): List[(Column, Column)] =
    r match
      case j: Join =>
        val own =
          j.joinType match
            case JoinType.InnerJoin | JoinType.ImplicitJoin | JoinType.LeftOuterJoin =>
              j.cond match
                case JoinOn(e, _) =>
                  equalitiesOf(e)
                case JoinOnEq(keys, _) =>
                  equalitiesOf(Expression.concatWithEq(keys))
                case on: JoinOnTheSameColumns =>
                  on.columns.flatMap(c => sameColumns(j, c.leafName))
                case _ =>
                  Nil
            case _ =>
              Nil
        own ++ equalColumns(j.left) ++ equalColumns(j.right)
      case _: AliasedRelation =>
        // Hides the names inside
        Nil
      case u: UnaryRelation =>
        equalColumns(u.child)
      case _ =>
        Nil

  /** Column `name` of the left input with that of the right one */
  private def sameColumns(j: Join, name: String): List[(Column, Column)] =
    def columnsOf(input: Relation): List[Column] = InputColumn
      .ofJoinInput(input)
      .filter(_.hasName(name))
      .flatMap(_.relations)
      .map(r => (r.toLowerCase, name.toLowerCase))
    for
      l <- columnsOf(j.left)
      r <- columnsOf(j.right)
    yield l -> r

  private def equalitiesOf(e: Expression): List[(Column, Column)] =
    e match
      case And(l, r, _) =>
        equalitiesOf(l) ++ equalitiesOf(r)
      case p: ParenthesizedExpression =>
        equalitiesOf(p.child)
      case Eq(l, r, _) =>
        columnOf(l).zip(columnOf(r)).toList
      case _ =>
        Nil

end SharedKeys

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
package wvlet.lang.compiler.pipeline

import wvlet.lang.compiler.fusion.ExprKey
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * The left rows of a left join that a change of its right side can affect: those whose key equals
  * one of the changed right rows' keys. The other rows give the same result with the old and the
  * new right side, so the delta of the join doesn't read them (`leftJoin_restrict` in
  * `formal/WvletFormal/Incremental/Join.lean`)
  */
object LeftJoinRestriction:

  /**
    * The filter of `left` that keeps every row matching a row of `changedRight`, the terms of the
    * right side's change. Each equality between the two sides filters on its own, so the filter may
    * keep more rows than those. None when the join condition has no such equality
    */
  def of(j: Join, changedRight: List[Relation]): Option[Expression] =
    val conds = equalities(j).map { (l, r) =>
      val keys = changedRight
        .map(t => Project(t, List(SingleColumn(keyName(j), r, j.span)), j.span))
        .reduce[Relation]((a, b) => Union(a, b, isDistinct = false, j.span))
      InRelation(l, keys, j.span)
    }
    ExprKey.andAll(conds)

  private def keyName(j: Join): NameExpr = NameExpr.fromString("__wvlet_join_key", j.span)

  // The equalities of the join condition between the left and the right side, left side first
  private def equalities(j: Join): List[(Expression, Expression)] =
    j.cond match
      case JoinOn(e, _) =>
        ExprKey
          .conjuncts(e)
          .collect { case Eq(a, b, _) =>
            (sideOf(a, j), sideOf(b, j)) match
              case (Some(Side.Left), Some(Side.Right)) =>
                Some((a, b))
              case (Some(Side.Right), Some(Side.Left)) =>
                Some((b, a))
              case _ =>
                None
          }
          .flatten
      case _ =>
        Nil

  private enum Side:
    case Left
    case Right

  // The one side that every column of `e` is read from, or None when it reads both or none, or when
  // the side of a column isn't certain
  private def sideOf(e: Expression, j: Join): Option[Side] =
    def only(inLeft: Boolean, inRight: Boolean): Option[Side] =
      (inLeft, inRight) match
        case (true, false) =>
          Some(Side.Left)
        case (false, true) =>
          Some(Side.Right)
        case _ =>
          None
    // The side of each column in `e`, None for one that isn't certain
    def columns(e: Expression): List[Option[Side]] =
      e match
        case _: Wildcard =>
          List(None)
        case DotRef(q: Identifier, _, _, _) if !hasField(j, q.leafName) =>
          List(only(isNamed(j.left, q.leafName), isNamed(j.right, q.leafName)))
        case i: Identifier =>
          List(only(hasField(j.left, i.leafName), hasField(j.right, i.leafName)))
        case _: NullLiteral =>
          // `x = null` is a null check, not a key
          List(None)
        case _: Literal =>
          Nil
        case p: ParenthesizedExpression =>
          columns(p.child)
        case a: ArithmeticBinaryExpr =>
          columns(a.left) ++ columns(a.right)
        case _ =>
          List(None)
    columns(e).distinct match
      case side :: Nil =>
        side
      case _ =>
        None

  end sideOf

  /** Whether `r` has a column `name`, ignoring case */
  private[pipeline] def hasField(r: Relation, name: String): Boolean = r
    .relationType
    .fields
    .exists(_.name.name.equalsIgnoreCase(name))

  /** Whether `name` qualifies columns of `r`, ignoring case */
  private[pipeline] def isNamed(r: Relation, name: String): Boolean = names(r).exists(
    _.equalsIgnoreCase(name)
  )

  // The names that qualify the columns of a relation
  private def names(r: Relation): Set[String] =
    r match
      case a: AliasedRelation =>
        Set(a.alias.leafName)
      case t: TableScan =>
        Set(t.name.name)
      case t: TableRef =>
        Set(t.name.leafName)
      case j: Join =>
        names(j.left) ++ names(j.right)
      case w @ (_: Query | _: BracedRelation | _: Filter) =>
        names(w.asInstanceOf[UnaryRelation].child)
      case _ =>
        Set.empty

end LeftJoinRestriction

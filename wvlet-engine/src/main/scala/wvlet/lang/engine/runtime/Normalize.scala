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
package wvlet.lang.engine.runtime

import wvlet.lang.engine.expr.AndExpr
import wvlet.lang.engine.expr.CmpOp
import wvlet.lang.engine.expr.Compare
import wvlet.lang.engine.expr.OrExpr
import wvlet.lang.engine.expr.Selection
import wvlet.lang.engine.expr.ValueId
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization

/**
  * Rewrites conditions into the shape the later passes key on. It runs first.
  *
  * The binder still factors the conditions it hands to the shared planner code (conditions with
  * subqueries, and conditions over a left join's preserved input) on the compiler's expressions,
  * before binding.
  */
object Normalize extends RuleBatch("normalize", Seq(FactorOr))

/**
  * `(a and b) or (a and c)` => `a and (b or c)`, and `a or (a and b)` => `a`, over the conjuncts of
  * a filter, an outer join's ON condition, and the conditions of an inner join tree, before
  * [[PushDownFilters]] and [[ReorderJoins]] read them (a common equality becomes a join key).
  * Conjuncts are matched by their bound signature, which names columns by id. Both rewrites keep
  * the value under three-valued logic (and distributes over or, and absorption holds, with NULL as
  * unknown)
  */
object FactorOr extends Rule:
  override def optimization: Optimization = Optimization.FactorOr

  override def apply(p: RuntimePlan): Option[RuntimePlan] =
    p match
      case f: RuntimePlan.Filter =>
        factorConjuncts(f.cond).map(c => f.copy(cond = c))
      case j: RuntimePlan.Join if j.residual.nonEmpty =>
        // An outer join's ON condition, before PushDownFilters turns its equalities into keys
        factorConjuncts(j.residual.get).map(c => j.copy(residual = Some(c)))
      case j: RuntimePlan.InnerJoins =>
        // Each condition is one conjunct: it is replaced in place by its factored conjuncts
        val factored = j.conds.map(c => factor(c.cond.expr))
        if factored.forall(_.isEmpty) then
          None
        else
          Some(
            j.copy(conds =
              j.conds.zip(factored).flatMap((c, fc) => fc.fold(List(c))(_.map(c.withCond)))
            )
          )
      case _ =>
        None

  /**
    * The conjuncts of a condition, as the planner splits compiler expressions: every `and` is split
    * except a bound `x between a and b` (`x >= a and x <= b`), which stays one conjunct. The binder
    * reduces a filter's bound conjuncts with `and` from the left, so reducing them again gives the
    * same expression
    */
  private[runtime] def conjuncts(e: VExpr): List[VExpr] =
    e match
      case AndExpr(Compare(CmpOp.Ge, x, _), Compare(CmpOp.Le, y, _)) if x.id == y.id =>
        List(e)
      case AndExpr(l, r) =>
        conjuncts(l) ++ conjuncts(r)
      case other =>
        List(other)

  /** The condition with each of its conjuncts factored, or None when none is */
  private def factorConjuncts(cond: BExpr): Option[BExpr] =
    val conds    = conjuncts(cond.expr)
    val factored = conds.map(factor)
    if factored.forall(_.isEmpty) then
      None
    else
      Some(BExpr(and(conds.zip(factored).flatMap((c, fc) => fc.getOrElse(List(c))))))

  private[runtime] def disjuncts(e: VExpr): List[VExpr] =
    e match
      case OrExpr(l, r) =>
        disjuncts(l) ++ disjuncts(r)
      case other =>
        List(other)

  private def and(es: List[VExpr]): VExpr = es.reduce((a, b) => AndExpr(a, b))

  /**
    * The conjuncts to take out of the branches of an `or`, and what is left of each branch, or None
    * when no conjunct can be taken out. A conjunct with the same `key` in every branch is taken out
    * when it can't fail, or when the first branch has only such conjuncts before it: `kind = 'a'`
    * guards the cast in
    * `(kind = 'a' and cast(v as int) > 5) or (kind = 'b' and cast(v as int) > 5)`
    * (`WvletFormal/FactorOr/Guards.lean`)
    */
  private[engine] def takeOut[C, K](
      branches: List[List[C]]
  )(key: C => K, isSafe: C => Boolean): Option[(List[C], List[List[C]])] =
    val keyed  = branches.map(_.map(c => key(c) -> c))
    val common = keyed.map(_.map(_._1).toSet).reduce(_ intersect _)
    var lead   = true
    val taken  = keyed
      .head
      .filter { (k, c) =>
        val take = common.contains(k) && (lead || isSafe(c))
        lead &&= take
        take
      }
    val keys = taken.map(_._1).toSet
    Option.when(taken.nonEmpty)(
      (
        taken.map(_._2),
        keyed.map(
          _.collect {
            case (k, c) if !keys.contains(k) =>
              c
          }
        )
      )
    )

  /** The factored conjuncts of an `or`, or None when no conjunct can be taken out */
  private def factor(e: VExpr): Option[List[VExpr]] =
    e match
      case o: OrExpr =>
        takeOut(disjuncts(o).map(conjuncts))(ValueId.key, Selection.isSafe).map { (taken, rest) =>
          if rest.exists(_.isEmpty) then
            taken
          else
            taken :+ rest.map(and).reduce((a, b) => OrExpr(a, b))
        }
      case _ =>
        None

end FactorOr

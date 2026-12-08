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
package wvlet.lang.compiler.transform

import wvlet.lang.compiler.*
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Fold the conjuncts of a `where` directly above `reachable` that read only its `origin` column
  * into the operator's seed condition, so that the walks begin only at the start nodes they hold
  * for, instead of the whole closure being computed and then filtered. SQL generation and the
  * engine both read the seed from the [[Reachable]] node.
  */
object FoldReachableSeeds extends Phase("fold-reachable-seeds"):

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    unit.resolvedPlan = fold(unit.resolvedPlan)
    unit

  def fold(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case f @ Filter(r: Reachable, cond, _) if r.seed.isEmpty =>
      val (seed, rest) = conjuncts(cond).partition(readsOnlyStart)
      if seed.isEmpty then
        f
      else
        val folded = r.copy(seed = Some(seed.reduceLeft((a, b) => And(a, b, a.span))))
        if rest.isEmpty then
          folded
        else
          f.copy(child = folded, filterExpr = rest.reduceLeft((a, b) => And(a, b, a.span)))
  }

  private def conjuncts(e: Expression): List[Expression] =
    e match
      case And(l, r, _) =>
        conjuncts(l) ++ conjuncts(r)
      case other =>
        List(other)

  /**
    * Whether `e` reads no column but `origin` and no subquery, so it can be evaluated on the start
    * values alone
    */
  private def readsOnlyStart(e: Expression): Boolean =
    var start                      = false
    def ok(x: Expression): Boolean =
      x match
        case i: Identifier =>
          val isStart = i.leafName == Reachable.originColumn
          start ||= isStart
          isStart
        case _: Literal =>
          true
        case f: FunctionApply =>
          // A bare function name; a method call's receiver (`node.lower()`) is a DotRef
          val base =
            f.base match
              case _: Identifier =>
                true
              case b =>
                ok(b)
          base && f.window.isEmpty && f.filter.isEmpty && f.args.forall(a => ok(a.value))
        case _: SubQueryExpression | _: InRelation | _: NotInRelation | _: TupleInRelation |
            _: TupleNotInRelation | _: Exists | _: DotRef | _: ContextInputRef | _: LambdaExpr |
            _: Window =>
          false
        case other =>
          other.children.forall(ok)
    ok(e) && start

end FoldReachableSeeds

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

import wvlet.lang.engine.expr.ExprId

/**
  * Copies of a plan with column ids of their own. Passes, runtime filters, and [[Lowering]] find a
  * column by its id, so a plan that reads the same subplan twice needs one of these
  */
private[engine] object RenewColumnIds:
  import RuntimePlan.*

  /**
    * A copy of `p` with an id of `newId` for every column that it defines, and the new column of
    * each old one. The shared CTEs it reads stay the same
    */
  def apply(p: RuntimePlan, newId: () => ColumnId): (RuntimePlan, Map[ColumnId, Column]) =
    val renewed                      = collection.mutable.Map.empty[ColumnId, Column]
    def define(n: RuntimePlan): Unit =
      n.children.foreach(define)
      n.output.foreach(c => renewed.getOrElseUpdate(c.id, c.copy(id = newId())))
    define(p)
    val m = renewed.toMap
    (copy(p, m), m)

  private def copy(p: RuntimePlan, m: Map[ColumnId, Column]): RuntimePlan =
    def expr(e: BExpr): BExpr                           = EagerAggregation.remap(e, m)
    def exprs(es: IndexedSeq[BExpr]): IndexedSeq[BExpr] = es.map(expr)
    // A node may give a column of its input another name under the same id
    def column(c: Column): Column                           = c.copy(id = m(c.id).id)
    def columns(cs: IndexedSeq[Column]): IndexedSeq[Column] = cs.map(column)
    def orderKeys(ks: Seq[OrderKey]): IndexedSeq[OrderKey]  =
      ks.map(k => k.copy(expr = expr(k.expr))).toIndexedSeq
    def literals(from: BExpr, to: BExpr, counts: Map[ExprId, Int]): Map[ExprId, Int] =
      PushDownFilters.remapCounts(from.expr, to.expr, counts)
    p.withChildren(p.children.map(copy(_, m))) match
      case s: Scan =>
        s.copy(columns = columns(s.columns))
      case v: Values =>
        v.copy(columns = columns(v.columns))
      case r: CTERef =>
        r.copy(columns = columns(r.columns))
      case f: Filter =>
        val cond = expr(f.cond)
        f.copy(cond = cond, literalCounts = literals(f.cond, cond, f.literalCounts))
      case x: Project =>
        x.copy(exprs = exprs(x.exprs), columns = columns(x.columns))
      case s: Sort =>
        s.copy(keys = orderKeys(s.keys))
      case a: Aggregate =>
        a.copy(
          keys = exprs(a.keys),
          calls = a.calls.map(c => c.copy(args = c.args.map(expr), filter = c.filter.map(expr))),
          columns = columns(a.columns)
        )
      case j: Join =>
        j.copy(
          leftKeys = exprs(j.leftKeys),
          rightKeys = exprs(j.rightKeys),
          residual = j.residual.map(expr)
        )
      case j: AsOfJoin =>
        j.copy(
          leftKeys = exprs(j.leftKeys),
          rightKeys = exprs(j.rightKeys),
          leftValue = expr(j.leftValue),
          rightValue = expr(j.rightValue)
        )
      case j: InnerJoins =>
        j.copy(conds =
          j.conds
            .map { c =>
              val cond = expr(c.cond)
              JoinCondition(cond, literals(c.cond, cond, c.literalCounts))
            }
        )
      case u: Union =>
        u.copy(columns = columns(u.columns))
      case s: SetOp =>
        s.copy(columns = columns(s.columns))
      case c: Components =>
        c.copy(src = expr(c.src), dst = expr(c.dst), columns = columns(c.columns))
      case r: Reach =>
        r.copy(
          src = expr(r.src),
          dst = expr(r.dst),
          seed = r.seed.map(expr),
          columns = columns(r.columns)
        )
      case w: Window =>
        w.copy(
          calls = w
            .calls
            .map(c =>
              c.copy(
                args = c.args.map(expr),
                partitionBy = c.partitionBy.map(expr),
                orderBy = orderKeys(c.orderBy)
              )
            ),
          columns = columns(w.columns)
        )
      case u: Unnest =>
        u.copy(lists = exprs(u.lists), columns = columns(u.columns))
      case t: TableFunction =>
        t.copy(args = exprs(t.args), columns = columns(t.columns))
      case s: SearchText =>
        s.copy(texts = exprs(s.texts), score = column(s.score))
      case n: Nearest =>
        n.copy(vector = expr(n.vector), distance = column(n.distance))
      case other @ (Limit(_, _, _) | Distinct(_) | Sample(_, _)) =>
        other
    end match

  end copy

end RenewColumnIds

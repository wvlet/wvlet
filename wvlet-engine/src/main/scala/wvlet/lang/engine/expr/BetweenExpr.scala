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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.*

/**
  * `child [NOT] BETWEEN lo AND hi` that holds `child` once and evaluates it once per batch. The
  * binder reads BETWEEN as two comparisons that each hold the operand, so an operand that is itself
  * a BETWEEN doubles the expression per level (DuckDB's `between_nested_exponential.test`); it
  * binds such an operand to this form instead. `lo` and `hi` are already of `loType` and `hiType`,
  * the types the operand is compared in
  */
case class BetweenExpr(
    child: VExpr,
    lo: VExpr,
    hi: VExpr,
    loType: PType,
    hiType: PType,
    negate: Boolean
) extends VExpr:
  override def children: Seq[VExpr] = Seq(child, lo, hi)
  def ptype: PType                  = PType.Bool
  def display: String               =
    s"between(${child.display},${lo.display}:${loType},${hi.display}:${hiType},${negate})"

  def id: ExprId = ExprId.of(
    "between",
    ptype,
    (loType.toString, hiType.toString, negate),
    Seq(child, lo, hi)
  )

  def eval(b: Batch): Vec =
    // A column of the batch, so that the rows a guard selects are taken from it too
    val value  = child.eval(b)
    val v      = ColRef(b.numColumns, value.ptype, "between")
    val over   = b ++ Batch(Array(value), b.size)
    val inside = AndExpr(
      Compare(CmpOp.Ge, BetweenExpr.comparedIn(v, loType), lo),
      Compare(CmpOp.Le, BetweenExpr.comparedIn(v, hiType), hi)
    )
    if negate then
      NotExpr(inside).eval(over)
    else
      inside.eval(over)

  /** This expression with `f` applied to each child */
  def mapChildren(f: VExpr => VExpr): VExpr = copy(child = f(child), lo = f(lo), hi = f(hi))

end BetweenExpr

object BetweenExpr:
  /** `e` as a value of `t` for a comparison: a boolean compared with a number counts as 0 or 1 */
  def comparedIn(e: VExpr, t: PType): VExpr =
    val n =
      if e.ptype == PType.Bool && t.isNumeric then
        CastExpr(e, PType.Int32)
      else
        e
    if n.ptype == t then
      n
    else
      CastExpr(n, t)

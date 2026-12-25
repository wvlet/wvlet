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
package wvlet.lang.engine.runtime

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.PType

/**
  * What equal keys say about values. Keys that are equal in a group, a partition, or a join aren't
  * always the same value: `-0.0` and `0.0` are equal, and `atan2(x, -1)` tells them apart. A
  * rewrite that evaluates an expression on one row for all rows with equal keys, or moves it across
  * a grouping, asks here
  */
private[engine] object EqualKeys:
  /**
    * Whether equal values of type t are the same value. Not doubles, nor lists, maps, and structs,
    * which may hold some
    */
  def isExact(t: PType): Boolean =
    t match
      case PType.Float64 | PType.AnyT | _: PType.ListT | _: PType.StructT | _: PType.MapT =>
        false
      case _ =>
        true

  /**
    * Whether `e` has the same value for rows whose columns are equal: a comparison of a double
    * does, an arithmetic expression over it doesn't
    */
  def sameValue(e: VExpr): Boolean =
    e match
      case c: ColRef =>
        isExact(c.ptype)
      case _: Compare | _: NullSafeDistinct | _: InList | _: InExprs =>
        // Doubles are compared by value, but with a value of another type perhaps by their text
        e.children.forall(sameValue) || e.children.forall(c => c.ptype == PType.Float64 && isKey(c))
      case IsNullExpr(c, _, _) =>
        isKey(c)
      case _ =>
        e.children.forall(sameValue)

  /** Whether equal columns give equal (not always the same) values of `e`, as a key needs */
  def isKey(e: VExpr): Boolean = e.isInstanceOf[ColRef] || sameValue(e)

  /**
    * Whether rows merged by equal values of `columns` still give equal values of every expression
    * in `exprs`, which may read other columns too
    */
  def mergeable(columns: Seq[Column], exprs: Seq[BExpr]): Boolean =
    val inexact = columns.filterNot(c => isExact(c.ptype)).map(_.id).toSet
    exprs.forall(e => !e.refs.exists(inexact) || isKey(e.expr))

end EqualKeys

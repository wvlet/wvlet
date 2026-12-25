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

import wvlet.lang.engine.vector.PType

/** Something matched with others of its kind: an expression, or an aggregate or window call */
trait Identified:
  /**
    * Its identity, built from the fields at each call. A cached field made planning small queries
    * about 5% slower while nothing read it, so a site that reads ids often keeps them itself
    */
  def id: ExprId

/**
  * The identity of an expression: a tag for its class, its parameters, its type, and the ids of its
  * children. Two ids are equal only when the expressions are the same call. It answers that within
  * one scope (the binder's calls and keys), where volatile calls match too; whether two expressions
  * have the same value is [[ValueId]]'s question.
  *
  * Equality compares the structure, after the hash, so a hash collision never makes two ids equal.
  * An id isn't text: `toString` tells instances apart, and ids are never stored or compared across
  * processes.
  */
final class ExprId private (
    private val tag: String,
    private val params: IdKey,
    private val ptype: PType,
    private val children: IndexedSeq[ExprId],
    private val ownValue: Boolean
):
  /** Whether equal ids mean equal values. Nothing volatile or compared by reference is in it */
  private[expr] val hasValue: Boolean = ownValue && params.isValue && children.forall(_.hasValue)

  override val hashCode: Int =
    31 * (31 * (31 * tag.hashCode + params.hashCode) + ptype.hashCode) + children.hashCode

  override def equals(o: Any): Boolean =
    o match
      case e: ExprId =>
        (e eq this) ||
        e.hashCode == hashCode && e.ownValue == ownValue &&
        e.tag == tag && e.ptype == ptype && e.params == params && e.children == children
      case _ =>
        false

  override def toString: String = s"ExprId@${System.identityHashCode(this)}"

end ExprId

object ExprId:
  /**
    * The id of an expression of class `tag` with the parameters `params` (a tuple when there are
    * several). `hasValue` is false when evaluating the expression twice may give other values
    */
  private[engine] def of[P: Identity](
      tag: String,
      ptype: PType,
      params: P,
      children: Seq[Identified] = Nil,
      hasValue: Boolean = true
  ): ExprId =
    new ExprId(tag, Identity.of(params), ptype, children.iterator.map(_.id).toIndexedSeq, hasValue)

end ExprId

/**
  * The identity of a value: equal ids mean that the expressions have the same value over the same
  * row. An expression with a volatile part (`random()`), or one compared by reference, has none. It
  * still equals itself, so a site that looks an expression up in its own list tests `eq` first
  */
final class ValueId private (private val id: ExprId):
  override def hashCode: Int           = id.hashCode
  override def equals(o: Any): Boolean =
    o match
      case v: ValueId =>
        v.id == id
      case _ =>
        false

  override def toString: String = s"ValueId@${System.identityHashCode(this)}"

object ValueId:
  def of(e: Identified): Option[ValueId] =
    val id = e.id
    if id.hasValue then
      Some(new ValueId(id))
    else
      None

  /** Whether `a` and `b` have the same value: the same instance, or equal value ids */
  def same(a: Identified, b: Identified): Boolean = (a eq b) || of(a).exists(v => of(b).contains(v))

  /**
    * A key equal for expressions of the same value, for sets, maps, and `distinctBy`. An expression
    * with no value id is its own key, so it keeps its own slot
    */
  def key(e: Identified): ValueId = of(e).getOrElse(
    new ValueId(ExprId.of("instance", PType.Null, IdKey.reference(e)))
  )

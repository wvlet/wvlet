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
  * Evaluate a row-wise function: the fallback path for functions without a vector kernel. `ref`
  * says how `f` is made ([[FnRef]]); it isn't part of the expression's equality, as `f` already
  * tells functions apart
  */
case class RowFn(
    name: String,
    args: Seq[VExpr],
    ptype: PType,
    f: Array[Any] => Any,
    nullSafe: Boolean = false,
    ref: FnRef = FnRef.Unregistered
) extends VExpr:
  override def children: Seq[VExpr] = args

  override def equals(o: Any): Boolean =
    o match
      case r: RowFn =>
        (r eq this) ||
        r.name == name && r.args == args && r.ptype == ptype && r.f == f && r.nullSafe == nullSafe
      case _ =>
        false

  override def hashCode: Int = scala
    .util
    .hashing
    .MurmurHash3
    .caseClassHash(RowFn.Fields(name, args, ptype, f, nullSafe), "RowFn")

  /** Whether a call may return another value for the same arguments */
  def isVolatile: Boolean =
    ScalarFunctions.volatileFunctions.contains(name) || {
      f match
        case k: KeyedFn =>
          k.isVolatile
        case _ =>
          false
    }

  // A volatile call over constants still has a value per row
  override def isConstant: Boolean = super.isConstant && !isVolatile

  // What the function holds besides its arguments, which tells expressions apart
  private def key: String =
    f match
      case k: KeyedFn =>
        s"[${k.key}]"
      case _ =>
        ""

  def id: ExprId =
    f match
      case k: KeyedFn =>
        val params = (name, Option(k.key), nullSafe, k.elementType)
        ExprId.of("fn", ptype, params, args, hasValue = !isVolatile && !k.readsContext)
      case _ =>
        val params = (name, Option.empty[String], nullSafe, PType.AnyT: PType)
        ExprId.of("fn", ptype, params, args, hasValue = !isVolatile)

  def sig: String         = s"${name}${key}(${args.map(_.sig).mkString(",")})"
  def eval(b: Batch): Vec =
    val vs  = args.map(_.eval(b)).toArray
    val out = VecBuilder(ptype, b.size)
    val row = new Array[Any](vs.length)
    var i   = 0
    while i < b.size do
      var hasNull = false
      var j       = 0
      while j < vs.length do
        val v = vs(j).get(i)
        if v == null then
          hasNull = true
        row(j) = v
        j += 1
      if hasNull && !nullSafe then
        out.addNull()
      else
        out.add(f(row))
      i += 1
    out.result()

end RowFn

object RowFn:

  /**
    * Whether `e` calls a volatile function or a user-defined function anywhere: such an expression
    * must not be shared, moved, or replayed
    */
  def callsVolatile(e: VExpr): Boolean =
    e match
      case r: RowFn if r.isVolatile =>
        true
      case _: wvlet.lang.engine.udf.UserFunctionExpr =>
        true
      case other =>
        other.children.exists(callsVolatile)

  // The fields of a RowFn without its ref, hashed as the case class hashed them
  private case class Fields(
      name: String,
      args: Seq[VExpr],
      ptype: PType,
      f: Array[Any] => Any,
      nullSafe: Boolean
  )

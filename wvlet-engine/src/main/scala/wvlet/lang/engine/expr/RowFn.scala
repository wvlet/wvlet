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
  * says how `f` is made ([[FnRef]]), and is the function's identity in [[id]]; it isn't part of
  * `==`, as `f` already tells functions apart.
  *
  * Only this package makes a function of a closure: [[ScalarFunctions]] records the call that made
  * it, and [[RowFns]] the registry entry and its parameters. Elsewhere, [[RowFn.of]] makes the
  * function of a reference, so a closure that holds values its reference doesn't name doesn't
  * compile
  */
case class RowFn private[expr] (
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

  /** This function over other arguments */
  def withArgs(newArgs: Seq[VExpr]): RowFn = copy(args = newArgs)

  /**
    * The value id of this call's function, without its arguments: equal for two calls made apart
    * from the same reference, whose closures differ. None when the function is volatile or known
    * only by its closure
    */
  private[engine] def functionId: Option[ValueId] = ValueId.of(copy(args = Nil))

  /**
    * This call with the function of `other`, which has the same [[functionId]]. A
    * [[SubstringKernel]] holds this call's constants, so it stays: equal kernels are already `==`.
    * An [[AsciiBytesKernel]] takes `other`'s kernel of the same op, whose fallback is equal in
    * behavior
    */
  private[engine] def withFunctionOf(other: RowFn): RowFn =
    f match
      case _: SubstringKernel | Utf8Kernel | _: Utf8Digest | _: AsciiByteReaders.Kernel =>
        this
      case k: AsciiBytesKernel =>
        other.f match
          case o: AsciiBytesKernel if o.op == k.op =>
            copy(f = o)
          case _ =>
            this
      case _ =>
        copy(f = other.f)

  // What the function holds besides its arguments, as text: the key of a KeyedFn, or the constant
  // arguments of the scalar call that its arguments don't hold
  private def key: String =
    f match
      case k: KeyedFn =>
        s"[${k.key}]"
      case _ =>
        ref.constantsText

  def id: ExprId =
    val (elementType, readsContext) =
      f match
        case k: KeyedFn =>
          (k.elementType, k.readsContext)
        case _ =>
          (PType.AnyT: PType, false)
    val params = (name, FnRef.idKey(ref, f), nullSafe, elementType)
    ExprId.of("fn", ptype, params, args, hasValue = !isVolatile && !readsContext)

  def display: String     = s"${name}${key}(${args.map(_.display).mkString(",")})"
  def eval(b: Batch): Vec =
    f match
      case k: SubstringKernel if k.accepts(args) =>
        k.eval(Kernels.asStrVec(args.head.eval(b)), b.size)
      case Utf8Kernel if Utf8Kernel.accepts(args) =>
        Utf8Kernel.eval(args.head, b)
      case d: Utf8Digest if d.accepts(args) =>
        d.eval(args.head, b)
      case k: AsciiByteReaders.Kernel if k.accepts(args) =>
        k.eval(args.head, b)
      case k: VectorDistance =>
        k.eval(args(0).eval(b), args(1).eval(b), b.size)
      case k: IntegerRangeKernel =>
        val v = args.head.eval(b)
        if k.holds(v) then
          v
        else
          evalRows(b, Array(v))
      case k: AsciiBytesKernel =>
        val vs  = args.map(_.eval(b)).toArray
        val out = k.evalBytes(args, vs, b.size)
        if out != null then
          out
        else
          evalRows(b, vs)
      case _ =>
        evalRows(b, args.map(_.eval(b)).toArray)

  private def evalRows(b: Batch, vs: Array[Vec]): Vec =
    val out = VecBuilder(ptype, b.size)
    val row = new Array[Any](vs.length)
    // The value of each constant argument, read (and boxed) once instead of per row
    val fixed  = new Array[Boolean](vs.length)
    val consts = new Array[Any](vs.length)
    if b.size > 0 then
      var j = 0
      while j < vs.length do
        if args(j).isInstanceOf[Const] then
          fixed(j) = true
          consts(j) = vs(j).get(0)
        j += 1
    // The size of the texts and lists of this batch
    val grows = TextSize.growing.contains(name)
    var made  = 0L
    var i     = 0
    while i < b.size do
      var hasNull = false
      var j       = 0
      while j < vs.length do
        val v =
          if fixed(j) then
            consts(j)
          else
            vs(j).get(i)
        if v == null then
          hasNull = true
        row(j) = v
        j += 1
      if hasNull && !nullSafe then
        out.addNull()
      else
        val v = f(row)
        if grows then
          made += TextSize.of(v)
          TextSize.checkBatch(name, made)
        out.add(v)
      i += 1
    out.result()

  end evalRows

end RowFn

object RowFn:

  /**
    * The row function named `name` over `args` whose function `ref` makes: a scalar function call
    * or a [[RowFns]] entry, never an opaque one
    */
  def of(
      name: String,
      args: Seq[VExpr],
      ptype: PType,
      ref: FnRef.Scalar | FnRef.Named,
      nullSafe: Boolean
  ): RowFn = RowFn(name, args, ptype, FnRef.resolve(ref), nullSafe, ref)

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

  /** Whether `e` draws a value per row, as random() does; user-defined functions don't count */
  def drawsPerRow(e: VExpr): Boolean =
    e match
      case r: RowFn if r.isVolatile =>
        true
      case other =>
        other.children.exists(drawsPerRow)

  // The fields of a RowFn without its ref, hashed as the case class hashed them
  private case class Fields(
      name: String,
      args: Seq[VExpr],
      ptype: PType,
      f: Array[Any] => Any,
      nullSafe: Boolean
  )

end RowFn

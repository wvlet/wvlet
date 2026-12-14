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

import wvlet.lang.api.StatusCode

/**
  * How the function of a [[RowFn]] is made, as values instead of a closure, so that another process
  * can make the same function again ([[FnRef.resolve]])
  */
enum FnRef:
  /** A function that can't be made again; `reason` names its kind */
  case Opaque(reason: String)

  /**
    * The function of the `index`-th row function, in pre-order, that
    * `ScalarFunctions.lookup(name, args)` creates
    */
  case Scalar(name: String, args: Seq[VExpr], index: Int)

  /** The function that the registry entry `entry` of [[RowFns]] makes of `params` */
  case Named(entry: String, params: Seq[Any])

  /**
    * The text of the constant arguments that a scalar call's row function reads into its function,
    * `[i=const,...]`, or "". It is found from the call as it was built, as later passes fold the
    * constants that the row function's arguments hold
    */
  private[expr] lazy val constantsText: String =
    this match
      case Scalar(name, args, index) if args.exists(_.isInstanceOf[Const]) =>
        val read = ScalarFunctions.constantsReadAt(name, args, index)
        if read.isEmpty then
          ""
        else
          read.map(i => s"${i}=${args(i).display}").mkString("[", ",", "]")
      case _ =>
        ""

  /**
    * The key of the function that a scalar call or a registry entry makes ([[FnRef.idKey]]), once
    * per reference, as `tuple_in` holds a subquery's rows
    */
  private lazy val madeKey: IdKey =
    this match
      case Named(entry, params) =>
        IdKey.tuple(IdKey.value(entry), IdKey.param(LambdaFns.idParams(entry, params)))
      case Scalar(name, args, index) =>
        val argKeys = args.map { a =>
          if a.isConstant then
            IdKey.param(a)
          else
            IdKey.param(a.ptype)
        }
        IdKey.tuple(IdKey.value(name.toLowerCase), IdKey.value(index), IdKey.tuple(argKeys*))
      case Opaque(_) =>
        throw IllegalStateException("An opaque function has no key of its own")

end FnRef

object FnRef:
  /** The reference of a row function that no registry entry makes yet */
  val Unregistered: FnRef = Opaque("unregistered")

  /**
    * The identity of the function `f` that `ref` made, as a part of its [[RowFn]]'s [[ExprId]],
    * which adds the arguments' ids:
    *   - a registry entry: its name and parameters, expressions among them by their ids. A lambda's
    *     text isn't part of it: its bound body is
    *   - a scalar function call: the function's name, the position of the row function in what the
    *     call made, the ids of its constant arguments, and the types of the others. The builders
    *     read only constants into the function, and the column indexes in a reference go stale as
    *     plans move columns
    *   - a lambda over lists of element types known only per row: its text and its body bound for
    *     the first of a fixed list of types it binds for; if it binds for none, `f` itself
    *   - another opaque function: `f` itself, which equals no other function
    */
  private[expr] def idKey(ref: FnRef, f: AnyRef): IdKey =
    ref match
      case Opaque(_) =>
        f match
          // Its text (in the parameters) and its body bound for the types it was bound for
          case d: LambdaFns.DynamicLambda if d.overAny.isDefined =>
            val k = d.overAny.get
            IdKey.tuple(
              IdKey.value("dynamic_lambda"),
              IdKey.param(k.boundFor),
              IdKey.value(k.entry),
              IdKey.param(k.params)
            )
          case _ =>
            IdKey.reference(f)
      case _ =>
        ref.madeKey

  /** A function equal in behavior to the one `ref` was recorded from */
  def resolve(ref: FnRef): Array[Any] => Any =
    ref match
      case Scalar(name, args, index) =>
        ScalarFunctions.functionAt(name, args, index)
      case Named(entry, params) =>
        RowFns.resolve(entry, params)
      case Opaque(reason) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"A row function of kind '${reason}' can't be made in another process")

end FnRef

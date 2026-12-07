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

  /** Whether [[FnRef.resolve]] can make the function */
  def isResolvable: Boolean =
    this match
      case Opaque(_) =>
        false
      case _ =>
        true

end FnRef

object FnRef:
  /** The reference of a row function that no registry entry makes yet */
  val Unregistered: FnRef = Opaque("unregistered")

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

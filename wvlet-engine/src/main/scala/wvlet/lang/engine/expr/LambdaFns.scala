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
import wvlet.lang.engine.vector.*

/**
  * The [[RowFns]] entries of lambda calls over lists, whose parameters hold the lambda body bound
  * for the lists' element types. Every entry starts with the lambda's key text, whether its body is
  * volatile, and whether it reads context, as [[KeyedFn.ofLambda]] takes them
  */
private[engine] object LambdaFns:

  /**
    * list_filter / list_transform: (name, list type, text, volatile, reads context, body, element
    * type)
    */
  val overList: Seq[Any] => KeyedFn =
    p =>
      val name                       = p(0).asInstanceOf[String]
      val listType                   = p(1).asInstanceOf[PType]
      val body                       = p(5).asInstanceOf[VExpr]
      val elemType                   = p(6).asInstanceOf[PType]
      def eval(elems: Seq[Any]): Vec = body.eval(
        Batch(Array(Vec.fromValues(elemType, elems)), elems.size)
      )
      val (elements, f) =
        name match
          case "list_filter" | "array_filter" | "filter" =>
            val f: Seq[Any] => Any =
              elems =>
                val mask = Kernels.trueMask(eval(elems))
                elems.indices.filter(mask(_)).map(elems).toList
            (elemType, f)
          case _ =>
            val f: Seq[Any] => Any =
              elems =>
                val out = eval(elems)
                (0 until elems.size).map(out.get).toList
            (body.ptype, f)
      lambda(p, elements)(a => f(CollectionArguments.list(name, listType, a(0))))

  /**
    * list_reduce, folding with the accumulator of type `accType` from the initial value (of
    * `seedType`) or the first element: (name, list type, text, volatile, reads context, body, seed
    * type, accumulator type, element type, whether an initial value is the second argument)
    */
  val reduce: Seq[Any] => KeyedFn =
    p =>
      val name                                 = p(0).asInstanceOf[String]
      val listType                             = p(1).asInstanceOf[PType]
      val body                                 = p(5).asInstanceOf[VExpr]
      val seedType                             = p(6).asInstanceOf[PType]
      val accType                              = p(7).asInstanceOf[PType]
      val elemType                             = p(8).asInstanceOf[PType]
      val hasInit                              = p(9).asInstanceOf[Boolean]
      def fold(seed: Any, rest: Seq[Any]): Any =
        rest.foldLeft(seed) { (acc, x) =>
          val row = Batch(
            Array(Vec.fromValues(accType, Seq(acc)), Vec.fromValues(elemType, Seq(x))),
            1
          )
          ValueOps.cast(body.eval(row).get(0), body.ptype, accType)
        }
      lambda(p, PType.AnyT) { a =>
        val elems = CollectionArguments.list(name, listType, a(0))
        if hasInit then
          fold(ValueOps.cast(a(1), seedType, accType), elems)
        else if elems.isEmpty then
          throw StatusCode.INVALID_ARGUMENT.newException(s"${name} of an empty list")
        else
          fold(ValueOps.cast(elems.head, elemType, accType), elems.tail)
      }

  /**
    * zip_with over the elements at the same position, the shorter list padded with NULL: (first
    * list type, second list type, text, volatile, reads context, body, first element type, second
    * element type)
    */
  val zipWith: Seq[Any] => KeyedFn =
    p =>
      val xsType = p(0).asInstanceOf[PType]
      val ysType = p(1).asInstanceOf[PType]
      val body   = p(5).asInstanceOf[VExpr]
      val xType  = p(6).asInstanceOf[PType]
      val yType  = p(7).asInstanceOf[PType]
      lambda(p, body.ptype) { a =>
        val xs  = CollectionArguments.list("zip_with", xsType, a(0))
        val ys  = CollectionArguments.list("zip_with", ysType, a(1))
        val n   = xs.size max ys.size
        val out = body.eval(
          Batch(
            Array(
              Vec.fromValues(xType, xs.padTo(n, null)),
              Vec.fromValues(yType, ys.padTo(n, null))
            ),
            n
          )
        )
        (0 until n).map(out.get).toList
      }

  private def lambda(p: Seq[Any], elements: PType)(f: Array[Any] => Any): KeyedFn =
    val readsContext = p(4).asInstanceOf[Boolean]
    KeyedFn.ofLambda(p(2).asInstanceOf[String], p(3).asInstanceOf[Boolean], elements, readsContext)(
      f
    )

end LambdaFns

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

import wvlet.lang.api.WvletLangException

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

  /**
    * The parameters of the registry entry `entry` that tell its functions apart: a lambda entry's
    * without the lambda's text (at 2 in the common parameters), as its bound body is among them
    */
  def idParams(entry: String, params: Seq[Any]): Seq[Any] =
    entry match
      case "list_lambda" | "list_reduce_lambda" | "zip_with_lambda" =>
        params.patch(2, Nil, 1)
      case _ =>
        params

  /**
    * A lambda call over lists whose element types are known only from their values: `types` reads
    * them from the arguments of a row, and `bind` binds the lambda body for them as an entry of
    * this object and its parameters, once per element types. Its [[ExprId]] reads the lambda's text
    * and the body bound once for the first of `keyTypes` it binds for, so that two bindings of one
    * call match, and a subquery's rows or a scope tell equal texts apart. If it binds for none, the
    * function equals only itself. `==` and `display` read the text
    */
  def perElementType[K](
      name: String,
      args: Seq[VExpr],
      text: String,
      isVolatile: Boolean,
      readsContext: Boolean
  )(types: Array[Any] => K, keyTypes: Seq[K])(bind: K => (String, Seq[Any])): RowFn =
    val compiled = java.util.concurrent.ConcurrentHashMap[K, Array[Any] => Any]()
    val overAny  = keyTypes
      .iterator
      .flatMap { t =>
        // The element types bound for, as types: a key is a type or a tuple of types
        val boundFor: Seq[Any] =
          t match
            case p: PType =>
              Seq(p)
            case p: Product =>
              p.productIterator.toSeq
            case other =>
              Seq(other)
        try
          val (entry, params) = bind(t)
          Some(BoundForKey(boundFor, entry, params))
        catch
          // A body that doesn't bind for these types (`a + b` over Any)
          case _: WvletLangException =>
            None
      }
      .nextOption()
    RowFn(
      name,
      args,
      PType.AnyT,
      DynamicLambda(text, isVolatile, readsContext, overAny) { a =>
        compiled.computeIfAbsent(
          types(a),
          t =>
            val (entry, params) = bind(t)
            RowFns.resolve(entry, params)
        )(a)
      },
      ref = FnRef.Opaque("dynamic_lambda")
    )

  end perElementType

  /** Whether the [[ExprId]] of a call that [[perElementType]] made reads its bound body */
  def isKeyed(r: RowFn): Boolean =
    r.f match
      case d: DynamicLambda =>
        d.overAny.isDefined
      case _ =>
        false

  /**
    * The body of a dynamic lambda bound for the element types `boundFor`, as the registry entry
    * `entry` and its parameters, which hold the lambda's text
    */
  private[expr] case class BoundForKey(boundFor: Seq[Any], entry: String, params: Seq[Any])

  /**
    * The function of a [[perElementType]] call. `overAny` is the body bound for the first key types
    * it binds for
    */
  private[expr] final class DynamicLambda(
      text: String,
      override val isVolatile: Boolean,
      override val readsContext: Boolean,
      val overAny: Option[BoundForKey]
  )(f: Array[Any] => Any)
      extends KeyedFn:
    val key: String                           = ValueText.typed(text)
    override def apply(args: Array[Any]): Any = f(args)

  private def lambda(p: Seq[Any], elements: PType)(f: Array[Any] => Any): KeyedFn =
    val readsContext = p(4).asInstanceOf[Boolean]
    KeyedFn.ofLambda(p(2).asInstanceOf[String], p(3).asInstanceOf[Boolean], elements, readsContext)(
      f
    )

end LambdaFns

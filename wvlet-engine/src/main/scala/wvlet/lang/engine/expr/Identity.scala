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

import wvlet.lang.engine.exec.FrameSpec
import wvlet.lang.engine.vector.Interval
import wvlet.lang.engine.vector.PType

import java.math.BigDecimal as JBigDecimal
import java.math.BigInteger

/**
  * A value inside an [[ExprId]]. Two keys are equal only when the values are proved to be the same;
  * a value of a class not listed in [[IdKey.value]] equals only itself. Keys have no public
  * constructor, and are never written as text
  */
sealed abstract class IdKey:
  /** False when a part of the key is compared by reference */
  private[expr] def isValue: Boolean

object IdKey:
  // The class of a value, so that values of different classes have different keys
  private enum Kind:
    case Null,
      Bool,
      Str,
      Char,
      Int,
      Long,
      Short,
      Byte,
      Double,
      Float,
      BigInt

    case Decimal,
      Interval,
      Seq,
      Map,
      Tuple,
      Some,
      None,
      Frame,
      Type,
      Enum

  // `value` is a String, a boxed integer or boolean, a BigInteger, a PType, or an enum case: never
  // a double, whose == isn't identity
  private final class Leaf(val kind: Kind, val value: Any) extends IdKey:
    private[expr] def isValue: Boolean   = true
    override def hashCode: Int           = 31 * kind.ordinal + value.hashCode
    override def equals(o: Any): Boolean =
      o match
        case k: Leaf =>
          (k eq this) || k.kind == kind && k.value == value
        case _ =>
          false

  private final class Group(val kind: Kind, val parts: Seq[IdKey]) extends IdKey:
    private[expr] val isValue: Boolean   = parts.forall(_.isValue)
    override val hashCode: Int           = 31 * kind.ordinal + parts.hashCode
    override def equals(o: Any): Boolean =
      o match
        case k: Group =>
          (k eq this) || k.hashCode == hashCode && k.kind == kind && k.parts == parts
        case _ =>
          false

  private final class Unordered(val parts: Set[IdKey]) extends IdKey:
    private[expr] val isValue: Boolean   = parts.forall(_.isValue)
    override val hashCode: Int           = parts.hashCode
    override def equals(o: Any): Boolean =
      o match
        case k: Unordered =>
          (k eq this) || k.hashCode == hashCode && k.parts == parts
        case _ =>
          false

  private final class Reference(val x: AnyRef) extends IdKey:
    private[expr] def isValue: Boolean   = false
    override def hashCode: Int           = System.identityHashCode(x)
    override def equals(o: Any): Boolean =
      o match
        case k: Reference =>
          k.x eq x
        case _ =>
          false

  // An expression inside a parameter (the bound body of a lambda)
  private final class Expr(val id: ExprId) extends IdKey:
    private[expr] def isValue: Boolean   = id.hasValue
    override def hashCode: Int           = id.hashCode
    override def equals(o: Any): Boolean =
      o match
        case k: Expr =>
          (k eq this) || k.id == id
        case _ =>
          false

  private val nullKey: IdKey = Leaf(Kind.Null, "")
  private val noneKey: IdKey = Leaf(Kind.None, "")

  /** An object that equals only itself */
  private[engine] def reference(x: AnyRef): IdKey = Reference(x)

  /**
    * The value of a constant, with its class. Lists and maps are compared element by element, maps
    * in their order, which results show. What isn't listed here equals only itself
    */
  private[engine] def value(v: Any): IdKey =
    v match
      case null =>
        nullKey
      case s: String =>
        Leaf(Kind.Str, s)
      case b: Boolean =>
        Leaf(Kind.Bool, b)
      // Scala.js has one class of numbers: Int and Double come before the classes they also match.
      // There, 1 and 1.0 are one value that no evaluation can tell apart, and -0.0 isn't an Int
      case i: Int =>
        Leaf(Kind.Int, i)
      case d: Double =>
        double(d)
      case l: Long =>
        Leaf(Kind.Long, l)
      case f: Float =>
        Leaf(Kind.Float, java.lang.Float.floatToIntBits(f))
      case s: Short =>
        Leaf(Kind.Short, s.toInt)
      case b: Byte =>
        Leaf(Kind.Byte, b.toInt)
      case c: Char =>
        Leaf(Kind.Char, c.toInt)
      case b: JBigDecimal =>
        decimal(b)
      case b: BigInteger =>
        Leaf(Kind.BigInt, b)
      case i: Interval =>
        interval(i)
      case xs: Seq[?] =>
        Group(Kind.Seq, xs.iterator.map(value).toVector)
      case m: scala.collection.Map[?, ?] =>
        Group(Kind.Map, m.iterator.flatMap((k, x) => Iterator(value(k), value(x))).toVector)
      case other: AnyRef =>
        reference(other)

  /** The keys `parts`, in their order */
  private[engine] def tuple(parts: IdKey*): IdKey = Group(Kind.Tuple, parts.toVector)

  /**
    * A parameter of a function ([[FnRef]]): an expression by its id, a type, a list of parameters,
    * or a value as [[value]] compares it
    */
  private[engine] def param(p: Any): IdKey =
    p match
      case e: Identified =>
        Expr(e.id)
      case t: PType =>
        Leaf(Kind.Type, t)
      case xs: Seq[?] =>
        Group(Kind.Seq, xs.iterator.map(param).toVector)
      case other =>
        value(other)

  /** The values of an IN list, in any order */
  private[engine] def values(vs: Set[Any]): IdKey = Unordered(vs.iterator.map(value).toSet)

  // By bits, with one NaN
  private def double(d: Double): IdKey = Leaf(Kind.Double, java.lang.Double.doubleToLongBits(d))

  // 1.0 and 1.00 differ
  private def decimal(b: JBigDecimal): IdKey = Group(
    Kind.Decimal,
    Vector(Leaf(Kind.BigInt, b.unscaledValue), Leaf(Kind.Int, b.scale))
  )

  private def interval(i: Interval): IdKey = Group(
    Kind.Interval,
    Vector(Leaf(Kind.Int, i.months), Leaf(Kind.Int, i.days), Leaf(Kind.Long, i.micros))
  )

  /**
    * The instances of [[Identity]]. There is none for functions, arrays, or Any, and there must be
    * none: a parameter of such a type can't be told from another by its value
    */
  private[expr] trait Instances:
    given Identity[IdKey]       = k => k
    given Identity[String]      = Leaf(Kind.Str, _)
    given Identity[Boolean]     = Leaf(Kind.Bool, _)
    given Identity[Int]         = Leaf(Kind.Int, _)
    given Identity[Long]        = Leaf(Kind.Long, _)
    given Identity[Char]        = c => Leaf(Kind.Char, c.toInt)
    given Identity[Double]      = double(_)
    given Identity[JBigDecimal] = decimal(_)
    given Identity[Interval]    = interval(_)
    given Identity[PType]       = Leaf(Kind.Type, _)
    given Identity[ArithOp]     = Leaf(Kind.Enum, _)
    given Identity[CmpOp]       = Leaf(Kind.Enum, _)

    given Identity[FrameSpec] =
      f => Group(Kind.Frame, Vector(Identity.of(f.rows), Identity.of(f.start), Identity.of(f.end)))

    given [A: Identity]: Identity[Option[A]] =
      case Some(a) =>
        Group(Kind.Some, Vector(Identity.of(a)))
      case None =>
        noneKey

    given [A: Identity]: Identity[Seq[A]] =
      xs => Group(Kind.Seq, xs.iterator.map(Identity.of(_)).toVector)

    given Identity[EmptyTuple] = _ => Group(Kind.Tuple, Vector.empty)

    given [H: Identity, T <: Tuple: Identity]: Identity[H *: T] =
      t => Group(Kind.Tuple, Vector(Identity.of(t.head), Identity.of(t.tail)))

  end Instances

end IdKey

/**
  * How a parameter of an expression becomes part of its [[ExprId]]. A type without an instance
  * can't be a parameter, so a class with such a field doesn't compile until it says how to compare
  * it
  */
trait Identity[P]:
  def key(p: P): IdKey

object Identity extends IdKey.Instances:
  private[expr] def of[P](p: P)(using i: Identity[P]): IdKey = i.key(p)

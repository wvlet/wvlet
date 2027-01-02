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

/** Access to list and map arguments, which reports a user error for a value of another type */
private[engine] object CollectionArguments:

  /** The value of `arg` as a list. NULL stays null */
  def list(name: String, arg: VExpr, v: Any): Seq[Any] = list(name, arg.ptype, v)

  /** The value of an argument of type `argType` as a list. NULL stays null */
  def list(name: String, argType: PType, v: Any): Seq[Any] =
    v match
      case null =>
        null
      case s: Seq[?] =>
        s
      case _ =>
        mismatch(name, "list", argType, v)

  /**
    * Fail for an argument whose type is never a list, also when its values are NULL, as DuckDB does
    */
  def requireList(name: String, arg: VExpr): Unit =
    arg.ptype match
      // A CASE of only NULLs is typed as text; other text fails when it is read
      case PType.AnyT | PType.Null | PType.Str | _: PType.ListT =>
        ()
      case t =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"${name} needs a list, but got a value of type ${t.name}")

  /**
    * A list and the value to look for in it, cast to one type where values of the two would not
    * compare: a date's text with dates, or a date with timestamps
    */
  def comparable(args: Seq[VExpr]): Seq[VExpr] =
    (args(0).ptype, args(1).ptype) match
      case (PType.ListT(element), needle) if element != PType.Str =>
        comparedAs(element, needle).fold(args)(t =>
          Seq(castTo(args(0), PType.ListT(t)), castTo(args(1), t))
        )
      case _ =>
        args

  /** Two lists whose elements are compared, cast as [[comparable]] does, also from text */
  def comparableLists(a: VExpr, b: VExpr): (VExpr, VExpr) =
    (a.ptype, b.ptype) match
      case (PType.ListT(x), PType.ListT(y)) =>
        comparedAs(x, y).fold((a, b))(t => (castTo(a, PType.ListT(t)), castTo(b, PType.ListT(t))))
      case _ =>
        (a, b)

  /** The type to cast values of two types to, if they don't compare as they are */
  private def comparedAs(a: PType, b: PType): Option[PType] =
    if a == PType.Null || b == PType.Null || a.isNested || b.isNested ||
      (a.isNumeric && b.isNumeric)
    then
      None
    else
      Some(PType.common(a, b)).filter(_ != PType.AnyT)

  private def castTo(e: VExpr, t: PType): VExpr =
    if e.ptype == t then
      e
    else
      CastExpr(e, t)

  /**
    * A map and the key to look up in it, cast to one type where they would not compare: a literal
    * text with keys of another type, or a date with timestamps
    */
  def mapKey(map: VExpr, key: VExpr): (VExpr, VExpr) =
    def isDay(t: PType): Boolean = t == PType.Date || t.isTimestamp
    (map.ptype, key) match
      case (PType.MapT(k, _), Const(_: String, PType.Str))
          if k != PType.AnyT && k != PType.Null && !k.isNested =>
        (map, castTo(key, k))
      case (PType.MapT(k, v), _) if k != key.ptype && isDay(k) && isDay(key.ptype) =>
        val t = PType.common(k, key.ptype)
        (castTo(map, PType.MapT(t, v)), castTo(key, t))
      case _ =>
        (map, key)

  /** The element at the 1-based position `i`, from the end when negative, or null */
  def at(xs: Seq[?], i: Long): Any =
    val k =
      if i < 0 then
        xs.size + i
      else
        i - 1
    if k >= 0 && k < xs.size then
      xs(k.toInt)
    else
      null

  /** The character at the 1-based position `i`, from the end when negative, or an empty text */
  def charAt(s: String, i: Long): String =
    val n = s.codePointCount(0, s.length)
    val k =
      if i < 0 then
        n + i
      else
        i - 1
    if k < 0 || k >= n then
      ""
    else
      val from = s.offsetByCodePoints(0, k.toInt)
      s.substring(from, s.offsetByCodePoints(from, 1))

  /** The value of `arg` as a map. NULL stays null */
  def map(name: String, arg: VExpr, v: Any): Map[Any, Any] =
    v match
      case null =>
        null
      case m: Map[?, ?] =>
        m.asInstanceOf[Map[Any, Any]]
      case _ =>
        mismatch(name, "map", arg.ptype, v)

  /**
    * Fail for keys that a map can't hold: NULL, and a key twice, as doubles and intervals compare
    */
  def checkKeys(keys: Iterable[Any]): Unit =
    val seen = scala.collection.mutable.HashSet.empty[AnyRef]
    keys.foreach { k =>
      if k == null then
        throw StatusCode.INVALID_ARGUMENT.newException("Map keys must not be NULL")
      if !seen.add(Doubles.boxedKey(k)) then
        throw StatusCode.INVALID_ARGUMENT.newException("Map keys must be unique")
    }

  /** The value of the key `k` in `m`. Numbers are equal across their types, as `=` compares them */
  def entry(m: Map[Any, Any], k: Any): Option[Any] =
    m.get(k) match
      case None if isNumber(k) && m.nonEmpty && !(isInteger(k) && isInteger(m.head._1)) =>
        m.collectFirst {
          case (x, v) if isNumber(x) && sameNumber(x, k) =>
            v
        }
      case found =>
        found

  private def isInteger(x: Any): Boolean =
    x match
      case _: Int | _: Long =>
        true
      case _ =>
        false

  private def isNumber(x: Any): Boolean =
    x match
      case _: Double | _: java.math.BigDecimal =>
        true
      case _ =>
        isInteger(x)

  private def sameNumber(x: Any, y: Any): Boolean =
    if x.isInstanceOf[Double] || y.isInstanceOf[Double] then
      Doubles.compare(ValueOps.toDouble(x), ValueOps.toDouble(y)) == 0
    else
      ValueOps.compare(x, y) == 0

  private def mismatch(name: String, expected: String, argType: PType, v: Any): Nothing =
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(s"${name} needs a ${expected}, but got a value of type ${typeName(argType, v)}")

  private def typeName(argType: PType, v: Any): String =
    (argType, v) match
      case (PType.AnyT, _: Seq[?]) =>
        "list"
      case (PType.AnyT, _: Map[?, ?]) =>
        "map"
      case (PType.AnyT, _: String) =>
        PType.Str.name
      case (PType.AnyT, _: Boolean) =>
        PType.Bool.name
      case (PType.AnyT, _: Long) =>
        PType.Int64.name
      case (PType.AnyT, _: Double) =>
        PType.Float64.name
      case (PType.AnyT, _) =>
        "scalar"
      case (t, _) =>
        t.name

end CollectionArguments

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
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.plan.TypeCasts
import wvlet.lang.engine.vector.Blob
import wvlet.lang.engine.vector.Interval
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.model.DataType

import scala.collection.immutable.ListMap

/**
  * Casts to MAP and STRUCT types, and to lists of them, as DuckDB casts them: struct fields pair by
  * name, and a TRY_CAST makes NULL the failing element, value, or field, or the whole map when a
  * key fails
  */
private[engine] object NestedCasts:

  /** The target type of a nested cast, as plain values that a plan fragment can hold */
  enum Shape:
    case Scalar(target: PType, range: String)
    case ListOf(element: Shape)
    case MapOf(key: Shape, value: Shape)
    case StructOf(names: List[String], fields: List[Shape])

    def ptype: PType =
      this match
        case Scalar(t, _) =>
          t
        case ListOf(e) =>
          PType.ListT(e.ptype)
        case MapOf(k, v) =>
          PType.MapT(k.ptype, v.ptype)
        case StructOf(ns, fs) =>
          PType.StructT(ns.zip(fs.map(_.ptype)))

    def param: List[Any] =
      this match
        case Scalar(t, r) =>
          List("scalar", t, r)
        case ListOf(e) =>
          List("list", e.param)
        case MapOf(k, v) =>
          List("map", k.param, v.param)
        case StructOf(ns, fs) =>
          List("struct", ns, fs.map(_.param))

  end Shape

  object Shape:
    def fromParam(p: Any): Shape =
      p.asInstanceOf[Seq[Any]].toList match
        case List("scalar", t: PType, r: String) =>
          Scalar(t, r)
        case List("list", e) =>
          ListOf(fromParam(e))
        case List("map", k, v) =>
          MapOf(fromParam(k), fromParam(v))
        case List("struct", ns: Seq[?], fs: Seq[?]) =>
          StructOf(ns.map(_.toString).toList, fs.map(fromParam).toList)
        case other =>
          throw StatusCode.UNEXPECTED_STATE.newException(s"Not a cast shape: ${other}")

  /** Whether `t` has a MAP or STRUCT type in it, which the engine's other casts would keep as is */
  def hasMapOrStruct(t: DataType): Boolean =
    t match
      case n: DataType.NamedType =>
        hasMapOrStruct(n.dataType)
      case a: DataType.ArrayType =>
        hasMapOrStruct(a.elemType)
      case _: DataType.MapType =>
        true
      case u: DataType.UnresolvedTypeParameter =>
        isStructText(u.name) || isMapText(u.name)
      case g: DataType.GenericType =>
        isStructName(g.typeName.name)
      case _ =>
        false

  private def isStructName(name: String): Boolean =
    val n = name.toLowerCase
    n == "struct" || n == "row"

  private def isStructText(s: String): Boolean =
    val l = s.trim.toLowerCase
    (l.startsWith("struct(") || l.startsWith("row(")) && l.endsWith(")")

  private def isMapText(s: String): Boolean =
    val l = s.trim.toLowerCase
    l.startsWith("map(") && l.endsWith(")")

  /** The shape of the target type `t`; a type the engine can't cast to is not supported */
  def shapeOf(t: DataType, otherEngineHint: String => String): Shape =
    def unsupported(what: String): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"The wvlet engine does not support casts to ${what} in a MAP or STRUCT type yet." +
            otherEngineHint(" Run the query on a SQL engine (e.g. -t duckdb)")
        )

    def scalar(dt: DataType): Shape =
      TypeCasts.checkSupported(dt, otherEngineHint)
      val range = TypeCasts.integerRange(dt)
      val pt    = range
        .map(_.ptype)
        .orElse(TypeCasts.elementType(dt, otherEngineHint))
        .getOrElse(PType.fromDataType(dt))
      if dt == DataType.JsonType || pt == PType.AnyT || pt == PType.Null then
        unsupported(dt.typeDescription)
      Shape.Scalar(pt, range.map(_.name).getOrElse(""))

    // DuckDB's field names are case-insensitive, so a name may appear once
    def structOf(fields: List[(String, Shape)]): Shape =
      val seen = scala.collection.mutable.Set.empty[String]
      fields.foreach { (n, _) =>
        if !seen.add(n.toLowerCase) then
          throw StatusCode.INVALID_ARGUMENT.newException(s"Duplicate field '${n}' in a STRUCT type")
      }
      Shape.StructOf(fields.map(_._1), fields.map(_._2))

    // The SQL parser keeps the parameters of MAP and STRUCT types as their text
    def fromText(text: String): Shape =
      val s = text.trim
      if s.endsWith("[]") then
        Shape.ListOf(fromText(s.dropRight(2)))
      else if isStructText(s) then
        val fields = splitTopLevel(s.substring(s.indexOf('(') + 1, s.length - 1)).map { f =>
          val i = f.indexWhere(_.isWhitespace)
          if i <= 0 then
            unsupported(s"the field '${f}'")
          f.substring(0, i) -> fromText(f.substring(i + 1))
        }
        structOf(fields)
      else if isMapText(s) then
        splitTopLevel(s.substring(s.indexOf('(') + 1, s.length - 1)) match
          case List(k, v) =>
            Shape.MapOf(fromText(k), fromText(v))
          case _ =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("Type MAP requires a key and a value type: MAP(K, V)")
      else
        val dt =
          try
            DataType.parse(s)
          catch
            case _: WvletLangException =>
              unsupported(s"'${s}'")
        dt match
          case _: DataType.GenericType | _: DataType.UnresolvedTypeParameter |
              _: DataType.TypeVariable =>
            // A quoted field name with a space reads as part of the type
            unsupported(s"'${s}'")
          case other =>
            of(other)
      end if
    end fromText

    def of(dt: DataType): Shape =
      dt match
        case n: DataType.NamedType =>
          of(n.dataType)
        case a: DataType.ArrayType =>
          Shape.ListOf(of(a.elemType))
        case _: DataType.FixedSizeArrayType =>
          unsupported("fixed-size ARRAY types")
        case m: DataType.MapType =>
          Shape.MapOf(of(m.keyType), of(m.valueType))
        case u: DataType.UnresolvedTypeParameter =>
          fromText(u.name)
        case g: DataType.GenericType if isStructName(g.typeName.name) =>
          val fields = g
            .typeParams
            .map {
              case n: DataType.NamedType =>
                n.name.name -> of(n.dataType)
              case u: DataType.UnresolvedTypeParameter =>
                val s = u.name.trim
                val i = s.indexWhere(_.isWhitespace)
                if i <= 0 then
                  unsupported(s"the field '${s}'")
                s.substring(0, i) -> fromText(s.substring(i + 1))
              case other =>
                unsupported(s"the field '${other}'")
            }
          if fields.isEmpty then
            unsupported("an empty STRUCT")
          structOf(fields.toList)
        case other =>
          scalar(other)

    of(t)

  end shapeOf

  /** Split `s` at its commas outside parentheses */
  private def splitTopLevel(s: String): List[String] =
    val parts = List.newBuilder[String]
    var depth = 0
    var start = 0
    for i <- 0 until s.length do
      s.charAt(i) match
        case '(' =>
          depth += 1
        case ')' =>
          depth -= 1
        case ',' if depth == 0 =>
          parts += s.substring(start, i).trim
          start = i + 1
        case _ =>
          ()
    parts += s.substring(start).trim
    parts.result().filter(_.nonEmpty)

  /**
    * `v` cast to `shape`. With `whole`, as for a VARIANT value, a TRY_CAST is NULL when any part of
    * the value fails
    */
  def cast(v: Any, shape: Shape, tryCast: Boolean, whole: Boolean): Any =
    if whole && tryCast then
      attempt(tryCast = true)(castValue(v, shape, tryCast = false))
    else
      castValue(v, shape, tryCast)

  /** Whether a cast to `to` depends on what time an integer stands for */
  private[expr] def readsTime(to: PType): Boolean =
    to match
      case PType.Str | PType.Date | PType.TimeT | PType.Timestamp | PType.TimestampTz =>
        true
      case _ =>
        false

  /** The element or field `v` cast to `to`, which fails for a DECIMAL that it doesn't fit */
  private[expr] def castScalar(v: Any, from: PType, to: PType): Any =
    (v, to) match
      case (_: Interval, PType.IntervalT) | (_: Blob, PType.BinaryT) =>
        v
      case _ =>
        (ValueOps.cast(v, from, to), to) match
          case (x: java.math.BigDecimal, d: PType.Decimal) if Kernels.decimalOutOfRange(x, d) =>
            throw Kernels.decimalCastError(v, d)
          case (x, _) =>
            x

  private def castValue(v: Any, shape: Shape, tryCast: Boolean): Any =
    if v == null then
      null
    else
      shape match
        case Shape.Scalar(to, range) =>
          v match
            case _: Seq[?] | _: Map[?, ?] =>
              attempt(tryCast)(throw castError(v, to.name))
            case _ =>
              val from = RowFns.valueType(v)
              if (from == PType.Int32 || from == PType.Int64) && readsTime(to) then
                // A DATE, TIME, or TIMESTAMP value is held as an Int or Long: don't guess which
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    s"A cast of a nested value of unknown type to ${to
                        .name} is not supported by the wvlet engine yet"
                  )
              attempt(tryCast) {
                if range.isEmpty then
                  castScalar(v, from, to)
                else
                  TypeCasts.rangeNamed(range).cast(v, from, tryCast = false)
              }
        case Shape.ListOf(e) =>
          v match
            case xs: Seq[?] =>
              xs.map(castValue(_, e, tryCast)).toList
            case _: String =>
              throw textNotSupported("a list")
            case _ =>
              attempt(tryCast)(throw castError(v, "a list"))
        case Shape.MapOf(k, vt) =>
          v match
            case m: Map[?, ?] =>
              // A key that fails makes the whole map NULL; a value that fails, only that value
              attempt(tryCast) {
                val keys = m.keys.toList.map(castValue(_, k, tryCast = false))
                if keys.distinct.size != keys.size then
                  throw StatusCode.INVALID_ARGUMENT.newException("Map keys must be unique")
                ListMap.from(keys.zip(m.values.map(castValue(_, vt, tryCast))))
              }
            case _: String =>
              throw textNotSupported("a map")
            case _ =>
              attempt(tryCast)(throw castError(v, "a map"))
        case Shape.StructOf(names, fields) =>
          v match
            case m: Map[?, ?] =>
              val src = m.asInstanceOf[Map[Any, Any]]
              // Names compare case-insensitively; the result has the target's names
              def field(name: String): Option[Any] = src
                .get(name)
                .orElse(
                  src.collectFirst {
                    case (k: String, x) if k.equalsIgnoreCase(name) =>
                      x
                  }
                )
              val matched = names.map(field)
              if matched.forall(_.isEmpty) then
                throw StatusCode
                  .TYPE_ERROR
                  .newException(
                    s"A STRUCT with fields ${src.keys.mkString(", ")} has no matching member " +
                      s"for a cast to STRUCT(${names.mkString(", ")})"
                  )
              ListMap.from(
                names
                  .zip(matched)
                  .zip(fields)
                  .map { case ((n, x), f) =>
                    n -> x.map(castValue(_, f, tryCast)).orNull
                  }
              )
            case _: String =>
              throw textNotSupported("a struct")
            case _ =>
              attempt(tryCast)(throw castError(v, "a struct"))

  /** NULL for a value that doesn't convert, with `tryCast` */
  private[engine] def attempt(tryCast: Boolean)(f: => Any): Any =
    try
      f
    catch
      case e: WvletLangException if tryCast && e.statusCode == StatusCode.INVALID_ARGUMENT =>
        null
      case _: ArithmeticException | _: NumberFormatException if tryCast =>
        null

  // Reading a nested value from its text (JSON too) isn't supported: fail rather than keep the text
  private def textNotSupported(to: String) = StatusCode
    .NOT_IMPLEMENTED
    .newException(s"A cast of text to ${to} type is not supported by the wvlet engine yet")

  private def castError(v: Any, to: String) = StatusCode
    .INVALID_ARGUMENT
    .newException(s"Could not convert '${v}' to ${to}")

end NestedCasts

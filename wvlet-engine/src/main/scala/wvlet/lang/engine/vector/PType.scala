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
package wvlet.lang.engine.vector

import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType

/**
  * Physical value types of the engine. Each type has one in-memory representation:
  *
  *   - Bool: [[BoolVec]]
  *   - Int32, Date (days since 1970-01-01): [[IntVec]]
  *   - Int64, Timestamp (microseconds since the epoch, UTC), TimestampTz (an instant, as
  *     microseconds since the epoch; the engine's session time zone is UTC): [[LongVec]]
  *   - Float64: [[DoubleVec]]
  *   - Decimal: [[LongVec]] of unscaled values, or [[ObjVec]] of `java.math.BigDecimal` when the
  *     unscaled values do not fit in a Long
  *   - Str: [[StrVec]]
  *   - Interval: [[ObjVec]] of [[Interval]]
  *   - Binary (BLOB, VARBINARY): [[ObjVec]] of [[Blob]]
  *   - Null (the type of an untyped NULL literal), Any (lists, maps, structs): [[ObjVec]]
  */
sealed trait PType:
  def name: String
  override def toString: String = name

  def isNumeric: Boolean =
    this match
      case PType.Int32 | PType.Int64 | PType.Float64 =>
        true
      case _: PType.Decimal =>
        true
      case _ =>
        false

  def isIntegral: Boolean = this == PType.Int32 || this == PType.Int64

  /** A scalar that a text branch of a set operation turns into text, as DuckDB does */
  def isTextBranchPeer: Boolean =
    isNumeric || isTimestamp || this == PType.Bool || this == PType.Date ||
      this == PType.IntervalT || this == PType.TimeT

  def isDecimal: Boolean = this.isInstanceOf[PType.Decimal]

  /** TIMESTAMP or TIMESTAMP WITH TIME ZONE: both hold microseconds since the epoch */
  def isTimestamp: Boolean = this == PType.Timestamp || this == PType.TimestampTz

  /** Lists, maps, structs, and values of type any, which hold Scala collections at run time */
  def isNested: Boolean =
    this match
      case PType.AnyT | _: PType.ListT | _: PType.StructT | _: PType.MapT =>
        true
      case _ =>
        false

  /** The wvlet DataType used for describing the result schema */
  def toDataType: DataType =
    this match
      case PType.Bool =>
        DataType.BooleanType
      case PType.Int32 =>
        DataType.IntType
      case PType.Int64 =>
        DataType.LongType
      case PType.Float64 =>
        DataType.DoubleType
      case PType.Decimal(p, s) =>
        DataType.DecimalType(DataType.IntConstant(p), DataType.IntConstant(s))
      case PType.Str =>
        DataType.StringType
      case PType.Date =>
        DataType.DateType
      case PType.Timestamp =>
        DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false)
      case PType.TimestampTz =>
        DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = true)
      case PType.IntervalT =>
        PType.IntervalDataType
      case PType.BinaryT =>
        DataType.BinaryType
      case PType.TimeT =>
        DataType.TimestampType(DataType.TimestampField.TIME, withTimeZone = false)
      case PType.Null =>
        DataType.NullType
      case PType.ListT(e) =>
        DataType.ArrayType(e.toDataType)
      case PType.StructT(fields) =>
        DataType.RecordType(
          fields.map((n, t) => DataType.NamedType(Name.termName(n), t.toDataType))
        )
      case PType.MapT(k, v) =>
        DataType.MapType(k.toDataType, v.toDataType)
      case PType.AnyT =>
        DataType.AnyType

end PType

object PType:
  case object Bool extends PType:
    val name = "boolean"

  case object Int32 extends PType:
    val name = "int"

  case object Int64 extends PType:
    val name = "long"

  case object Float64 extends PType:
    val name = "double"

  case object Str extends PType:
    val name = "string"

  case object Date extends PType:
    val name = "date"

  case object Timestamp extends PType:
    val name = "timestamp"

  /** An instant (TIMESTAMP WITH TIME ZONE), shown in the session time zone, UTC */
  case object TimestampTz extends PType:
    val name = "timestamptz"

  /** A time of day (TIME): microseconds since midnight, from 0 to 24:00:00 */
  case object TimeT extends PType:
    val name = "time"

  /** An [[Interval]]: months, days, and microseconds, as DuckDB's INTERVAL */
  case object IntervalT extends PType:
    val name = "interval"

  /** A byte sequence (BLOB, VARBINARY), held as [[Blob]] */
  case object BinaryT extends PType:
    val name = "binary"

  case object Null extends PType:
    val name = "null"

  case object AnyT extends PType:
    val name = "any"

  case class Decimal(precision: Int, scale: Int) extends PType:
    def name: String = s"decimal(${precision},${scale})"

  /** A list of values of type `element`. Its values are Seqs whose elements have that type */
  case class ListT(element: PType) extends PType:
    def name: String = s"${element.name}[]"

  /**
    * A struct of the named fields, in order. Its values are Maps from field name to a value of the
    * field's type, in field order
    */
  case class StructT(fields: List[(String, PType)]) extends PType:
    def name: String = fields.map((n, t) => s"${n} ${t.name}").mkString("struct(", ", ", ")")

    /** The field named `n`, ignoring case as DuckDB does */
    def field(n: String): Option[(String, PType)] = fields
      .find(_._1 == n)
      .orElse(fields.find(_._1.equalsIgnoreCase(n)))

  /** A map from keys of type `key` to values of type `value`. Its values are Maps */
  case class MapT(key: PType, value: PType) extends PType:
    def name: String = s"map(${key.name}, ${value.name})"

  val MaxDecimalPrecision = 38

  /**
    * The largest scale that readers of files and messages take. Decimals have up to 38 digits after
    * the point, or some hundred when made from a double, a product, or another tool's file. Beyond
    * that a few bytes stand for a number of any length
    */
  val MaxDecimalScale = 2048

  def decimal(precision: Int, scale: Int): Decimal = Decimal(
    math.min(MaxDecimalPrecision, math.max(precision, 1)),
    math.max(0, scale)
  )

  /**
    * The type of the decimal value `d`: the decimal of its digits, or Float64 past 38 digits (an
    * exponent literal such as 1e308)
    */
  def decimalOf(d: java.math.BigDecimal): PType =
    val scale = math.max(0, d.scale)
    val ints  = math.max(d.precision - d.scale, 0)
    if ints + scale > MaxDecimalPrecision then
      Float64
    else
      decimal(math.max(ints + scale, 1), scale)

  /** The type of unsigned 64-bit integers (UBIGINT) */
  val UInt64: Decimal = Decimal(20, 0)

  /** The compiler's type of interval values */
  val IntervalDataType: DataType = DataType.DurationType

  /** Map a compiler DataType to the engine's physical type */
  def fromDataType(dt: DataType): PType =
    dt match
      case DataType.BooleanType =>
        Bool
      case DataType.ByteType | DataType.ShortType | DataType.IntType =>
        Int32
      case DataType.LongType =>
        Int64
      case DataType.FloatType | DataType.RealType | DataType.DoubleType =>
        Float64
      // FLOAT(p), whose precision TypeCasts checks
      case t if t.typeName.name.equalsIgnoreCase("float") =>
        Float64
      case d: DataType.DecimalType =>
        (d.precision, d.scale) match
          case (DataType.IntConstant(p), DataType.IntConstant(s)) =>
            decimal(p, s)
          case _ =>
            decimal(18, 3)
      case DataType.StringType | DataType.JsonType =>
        Str
      case _: DataType.VarcharType | _: DataType.CharType =>
        Str
      case DataType.DateType =>
        Date
      // `time` in a Wvlet query, which its parser keeps as a type name
      case DataType.GenericType(n, Nil) if n.name.equalsIgnoreCase("time") =>
        TimeT
      case t: DataType.TimestampType if t.field == DataType.TimestampField.TIME =>
        if t.withTimeZone then
          AnyT
        else
          TimeT
      case t: DataType.TimestampType if t.withTimeZone =>
        TimestampTz
      case _: DataType.TimestampType =>
        Timestamp
      case DataType.NullType =>
        Null
      case n: DataType.NamedType =>
        fromDataType(n.dataType)
      case DataType.DurationType =>
        IntervalT
      case DataType.BinaryType =>
        BinaryT
      // DuckDB's name of the type
      case DataType.GenericType(n, Nil) if n.name.equalsIgnoreCase("blob") =>
        BinaryT
      case a: DataType.ArrayType =>
        ListT(fromDataType(a.elemType))
      case r: DataType.RecordType if r.elems.forall(_.isInstanceOf[DataType.NamedType]) =>
        StructT(
          r.elems
            .collect { case n: DataType.NamedType =>
              n.name.name -> fromDataType(n.dataType)
            }
        )
      case m: DataType.MapType =>
        MapT(fromDataType(m.keyType), fromDataType(m.valueType))
      case _ =>
        AnyT

  /**
    * The common type two values are compared or combined in, following DuckDB's implicit cast rules
    * for the types the engine supports
    */
  def common(a: PType, b: PType): PType =
    (a, b) match
      case (x, y) if x == y =>
        x
      case (Null, y) =>
        y
      case (x, Null) =>
        x
      case (Int32, Int64) | (Int64, Int32) =>
        Int64
      case (Float64, y) if y.isNumeric =>
        Float64
      case (x, Float64) if x.isNumeric =>
        Float64
      case (d: Decimal, Int32) =>
        decimalUnion(d, Decimal(10, 0))
      case (Int32, d: Decimal) =>
        decimalUnion(d, Decimal(10, 0))
      case (d: Decimal, Int64) =>
        decimalUnion(d, Decimal(19, 0))
      case (Int64, d: Decimal) =>
        decimalUnion(d, Decimal(19, 0))
      case (x: Decimal, y: Decimal) =>
        decimalUnion(x, y)
      case (Date, Timestamp) | (Timestamp, Date) =>
        Timestamp
      // DuckDB casts a plain timestamp to TIMESTAMPTZ, not the other way
      case (Date | Timestamp, TimestampTz) | (TimestampTz, Date | Timestamp) =>
        TimestampTz
      case (Str, TimestampTz) | (TimestampTz, Str) =>
        TimestampTz
      case (Str, Date) | (Date, Str) =>
        Date
      case (Str, Timestamp) | (Timestamp, Str) =>
        Timestamp
      case (Str, y) if y.isNumeric =>
        y
      case (x, Str) if x.isNumeric =>
        x
      case (Str, Bool) | (Bool, Str) =>
        Bool
      case (Str, TimeT) | (TimeT, Str) =>
        TimeT
      case (Str, IntervalT) | (IntervalT, Str) =>
        IntervalT
      case (Str, BinaryT) | (BinaryT, Str) =>
        BinaryT
      // Structs of one shape whose fields differ only by NULL, and maps likewise
      case (StructT(xs), StructT(ys))
          if xs.map(_._1) == ys.map(_._1) &&
            xs.zip(ys).forall((x, y) => x._2 == y._2 || x._2 == Null || y._2 == Null) =>
        StructT(
          xs.zip(ys)
            .map((x, y) =>
              (
                x._1,
                if x._2 == Null then
                  y._2
                else
                  x._2
              )
            )
        )
      case (MapT(xk, xv), MapT(yk, yv))
          if (xk == yk || xk == Null || yk == Null) &&
            (xv == yv || xv == Null || yv == Null) =>
        MapT(
          if xk == Null then
            yk
          else
            xk
          ,
          if xv == Null then
            yv
          else
            xv
        )
      case (x: StructT, y: StructT) =>
        commonStruct(x, y, common).getOrElse(AnyT)
      // Lists of numbers widen as their elements do. An empty list's element is Null
      case (ListT(x), ListT(y)) if x == Null || y == Null || x.isNumeric && y.isNumeric =>
        ListT(common(x, y))
      // Other elements widen as values do (a date to a timestamp, a boolean to a number)
      case (ListT(x), ListT(y)) if !nestedConflict(a, b) && commonValue(x, y) != AnyT =>
        ListT(commonValue(x, y))
      case _ =>
        AnyT

  /**
    * The struct of the fields of both, by name as in DuckDB: a field of one struct only is NULL in
    * the other. `ofFields` gives the common type of a field. None if a field is text in one and
    * something else in the other, or has no common type
    */
  private def commonStruct(
      a: StructT,
      b: StructT,
      ofFields: (PType, PType) => PType
  ): Option[StructT] =
    def widen(x: PType, y: PType): Option[PType] =
      (x, y) match
        case _ if x == y || y == Null =>
          Some(x)
        case (Null, _) =>
          Some(y)
        case (Str, _) | (_, Str) | (AnyT, _) | (_, AnyT) =>
          None
        case _ =>
          Some(ofFields(x, y)).filter(_ != AnyT)
    val shared = a.fields.map((n, t) => b.field(n).fold(Some(t))((_, u) => widen(t, u)).map(n -> _))
    Option.when(shared.forall(_.isDefined))(
      StructT(shared.flatten ++ b.fields.filter((n, _) => a.field(n).isEmpty))
    )

  /**
    * Whether lists, structs, or maps of types `a` and `b` have no common type, as DuckDB's binder
    * finds: an element that is text beside a number, a date beside a number, or a list beside a
    * struct. Unknown and NULL parts combine with anything
    */
  def nestedConflict(a: PType, b: PType): Boolean =
    def nested(t: PType): Boolean =
      t match
        case _: (ListT | StructT | MapT) =>
          true
        case _ =>
          false
    def conflict(x: PType, y: PType): Boolean =
      (x, y) match
        case _ if x == y =>
          false
        case (Null | AnyT, _) | (_, Null | AnyT) =>
          false
        case (ListT(p), ListT(q)) =>
          conflict(p, q)
        case (MapT(xk, xv), MapT(yk, yv)) =>
          conflict(xk, yk) || conflict(xv, yv)
        case (StructT(xs), StructT(ys)) =>
          xs.map(_._1) == ys.map(_._1) && xs.zip(ys).exists((p, q) => conflict(p._2, q._2))
        case _ if nested(x) || nested(y) =>
          true
        // Only a text literal is read as another type; text inside a list isn't
        case (Str, _) | (_, Str) =>
          true
        case (Bool, n) if n.isIntegral =>
          false
        case (n, Bool) if n.isIntegral =>
          false
        case _ =>
          common(x, y) == AnyT
    nested(a) && nested(b) && conflict(a, b)

  end nestedConflict

  /**
    * The type of a column holding values of both types (CASE, COALESCE, VALUES, ...): [[common]],
    * except that a decimal past 38 digits keeps its integer digits and loses scale, as in DuckDB.
    * Comparisons keep [[common]], which compares the values exactly
    */
  def commonValue(a: PType, b: PType): PType =
    (a, b) match
      // DuckDB reads the boolean as 0 or 1 beside an integer, and rejects it beside a fraction
      case (Bool, y) if y.isIntegral =>
        y
      case (x, Bool) if x.isIntegral =>
        x
      case (x: StructT, y: StructT) if x != y =>
        commonStruct(x, y, commonValue).getOrElse(AnyT)
      case _ =>
        commonDecimalValue(a, b)

  /**
    * The type of a column of a set operation (UNION, INTERSECT, EXCEPT): [[commonValue]], except
    * that a boolean beside any number is read as 0 or 1 of the number's type, as in DuckDB
    */
  def setOperationValue(a: PType, b: PType): PType =
    (a, b) match
      // A text branch makes the column text, and the other branches print as text, as in DuckDB
      case (Str, y) if y.isTextBranchPeer =>
        Str
      case (x, Str) if x.isTextBranchPeer =>
        Str
      // The boolean needs a digit for 1: decimal(1,1) beside it is decimal(2,1)
      case (Bool, d: Decimal) =>
        decimalUnion(d, Decimal(1, 0))
      case (d: Decimal, Bool) =>
        decimalUnion(d, Decimal(1, 0))
      case (Bool, y) if y.isNumeric =>
        y
      case (x, Bool) if x.isNumeric =>
        x
      case _ =>
        commonValue(a, b)

  private def commonDecimalValue(a: PType, b: PType): PType =
    common(a, b) match
      case d: Decimal =>
        def digits(t: PType): (Int, Int) =
          t match
            case x: Decimal =>
              (x.precision - x.scale, x.scale)
            case Int32 =>
              (10, 0)
            case Int64 =>
              (19, 0)
            case _ =>
              (0, 0)
        val (ai, as) = digits(a)
        val (bi, bs) = digits(b)
        val ints     = math.max(ai, bi)
        if ints + math.max(as, bs) > MaxDecimalPrecision then
          decimal(MaxDecimalPrecision, MaxDecimalPrecision - ints)
        else
          d
      case t =>
        t

  /**
    * The type that values are compared in: their common type, with a boolean beside a number read
    * as the integer 0 or 1, as in DuckDB. For results that only say whether values match. A column
    * that holds the values keeps [[common]]
    */
  def compared(a: PType, b: PType): PType = comparedOf(Seq(a, b))

  def comparedOf(types: Seq[PType]): PType =
    val isFlags =
      types.contains(Bool) && types.exists(_.isNumeric) &&
        types.forall(t => t == Bool || t == Null || t.isNumeric)
    if isFlags then
      types
        .map {
          case Bool =>
            Int32
          case t =>
            t
        }
        .reduce(common)
    else
      types.reduce(common)

  /** The smallest decimal holding every value of both decimals */
  def decimalUnion(x: Decimal, y: Decimal): Decimal =
    val scale = math.max(x.scale, y.scale)
    val ints  = math.max(x.precision - x.scale, y.precision - y.scale)
    decimal(ints + scale, scale)

end PType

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
package wvlet.lang.engine.plan

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.TimestampField

import java.math.BigDecimal as JBigDecimal

/** Casts to the SQL types that the engine holds in a wider physical type */
private[engine] object TypeCasts:
  /** An integer type with fewer values than the physical type holding them */
  final case class IntegerRange(
      name: String,
      min: JBigDecimal,
      max: JBigDecimal,
      ptype: PType,
      limit: String = ""
  ):
    /** The non-NULL value `v` of type `from`; a value out of the range is NULL for a try_cast */
    def cast(v: Any, from: PType, tryCast: Boolean): Any =
      try
        val d =
          ptype match
            case _: PType.Decimal
                if !from.isIntegral && from != PType.Bool && from != PType.Float64 =>
              // Numbers past 64 bits
              try
                ValueOps.cast(v, from, wide).asInstanceOf[JBigDecimal]
              catch
                case e: WvletLangException if from == PType.Str =>
                  ValueOps.radixInteger(v.toString).map(JBigDecimal(_)).getOrElse(throw e)
            case _: PType.Decimal if from == PType.Float64 =>
              wholeNumber(v.asInstanceOf[Double])
            case _ =>
              // Rounds and reads text as the casts to integer and long do
              JBigDecimal.valueOf(ValueOps.cast(v, from, PType.Int64).asInstanceOf[Long])
        if d.compareTo(min) < 0 || d.compareTo(max) > 0 then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${d.toPlainString} is out of the range of ${name}: ${min} to ${max}${limit}"
            )
        ptype match
          case PType.Int32 =>
            d.intValueExact()
          case PType.Int64 =>
            d.longValueExact()
          case _ =>
            d
      catch
        case _: WvletLangException | _: ArithmeticException | _: NumberFormatException if tryCast =>
          null

  end IntegerRange

  private def wholeNumber(d: Double): JBigDecimal =
    if d.isNaN || d.isInfinite then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${d} is not a whole number")
    else
      JBigDecimal(d).setScale(0, java.math.RoundingMode.HALF_EVEN)

  private val wide = PType.decimal(38, 0)

  private def range(name: String, min: String, max: String, t: PType) =
    name -> IntegerRange(name, JBigDecimal(min), JBigDecimal(max), t)

  private val canonicalRanges: Map[String, IntegerRange] = Map(
    range("tinyint", "-128", "127", PType.Int32),
    range("smallint", "-32768", "32767", PType.Int32),
    range("utinyint", "0", "255", PType.Int32),
    range("usmallint", "0", "65535", PType.Int32),
    range("uinteger", "0", "4294967295", PType.Int64),
    // The type of hash(x)
    range("ubigint", "0", "18446744073709551615", PType.decimal(20, 0))
  )

  private val digits38 = "9" * 38

  /** 128-bit integer types: UHUGEINT held as a decimal of up to 38 digits */
  private val int128Ranges: Map[String, IntegerRange] =
    val limit = " (128-bit integers past 38 digits aren't supported by the wvlet engine yet)"
    Map(
      "uhugeint" ->
        IntegerRange(
          "uhugeint",
          JBigDecimal.ZERO,
          JBigDecimal(digits38),
          PType.decimal(38, 0),
          limit
        ),
      // INT128 is HUGEINT, which the compiler types as BIGINT
      "int128" ->
        IntegerRange(
          "int128",
          JBigDecimal.valueOf(Long.MinValue),
          JBigDecimal.valueOf(Long.MaxValue),
          PType.Int64,
          " (held in 64 bits as HUGEINT is on the wvlet engine)"
        )
    )

  /** DuckDB's other names of the unsigned types */
  private val rangeAliases: Map[String, String] = Map(
    "uint8"   -> "utinyint",
    "uint16"  -> "usmallint",
    "uint32"  -> "uinteger",
    "uint64"  -> "ubigint",
    "uint128" -> "uhugeint"
  )

  private val canonical = canonicalRanges ++ int128Ranges

  private val ranges: Map[String, IntegerRange] =
    canonical ++ rangeAliases.map((alias, name) => alias -> canonical(name))

  /** DECIMAL(38, 0), which holds 38 digits, unlike a HUGEINT the engine holds in the same type */
  val decimal38: IntegerRange = IntegerRange(
    "decimal(38,0)",
    JBigDecimal(digits38).negate(),
    JBigDecimal(digits38),
    wide
  )

  /** The range of the integer type `name`, as [[IntegerRange.name]] names it */
  def rangeNamed(name: String): IntegerRange =
    if name == decimal38.name then
      decimal38
    else
      ranges(name)

  /** The sizes of the list levels of a list type, outermost first, -1 for a list of any size */
  def listLevels(t: DataType): List[Int] =
    t match
      case DataType.ArrayType(e) =>
        -1 :: listLevels(e)
      case DataType.FixedSizeArrayType(e, n) =>
        n :: listLevels(e)
      case _ =>
        Nil

  /** The element type inside all list levels of `t` */
  def listElement(t: DataType): DataType =
    t match
      case DataType.ArrayType(e) =>
        listElement(e)
      case DataType.FixedSizeArrayType(e, _) =>
        listElement(e)
      case other =>
        other

  /**
    * DuckDB's TIMESTAMP_S, _MS, _US, _NS, and TIMESTAMPTZ_NS, held as the engine's microseconds:
    * rounded to `unit` microseconds, and within the range of nanoseconds when `nanos`
    */
  final case class TimestampUnit(name: String, ptype: PType, unit: Long, nanos: Boolean):
    /** The non-NULL value `v` of type `from`; a value out of the range is NULL for a try_cast */
    def cast(v: Any, from: PType, tryCast: Boolean): Any =
      if nanos && from == PType.Str && SubMicros.findFirstIn(v.toString).nonEmpty then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"The wvlet engine holds no nanoseconds, so it can't cast '${v}' to ${name.toUpperCase}"
          )
      // A value of unknown type, such as a VARIANT's, may be a DATE's days or a TIMESTAMP's
      // microseconds: don't guess which
      if from == PType.AnyT && !v.isInstanceOf[String] then
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"A cast of a value of unknown type to ${name.toUpperCase} is not supported by the " +
              "wvlet engine yet"
          )
      // The value's own errors, which a try_cast turns into NULL
      try
        val m        = ValueOps.cast(v, from, ptype).asInstanceOf[Long]
        val infinite = ValueOps.isInfinite(m)
        if nanos && !infinite && (m < -MaxNanosMicros || m > MaxNanosMicros) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("Could not convert Timestamp to higher precision.")
        // Half away from zero, as DuckDB rounds, within the range of TIMESTAMP
        val a = m.abs
        val q =
          a / unit + (
            if a % unit >= (unit + 1) / 2 then
              1
            else
              0
          )
        if infinite then
          m
        else if q > MaxTimestampMicros / unit then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"The timestamp can't be cast to the destination type ${name.toUpperCase}"
            )
        else if m < 0 then
          -q * unit
        else
          q * unit
      catch
        case _: WvletLangException if tryCast =>
          null
      end try

    end cast

  end TimestampUnit

  // A fraction of a second with a nonzero digit past the microseconds
  private val SubMicros = """\.\d{6}\d*[1-9]""".r

  // The latest TIMESTAMP, 294247-01-10 04:00:54.775806; the next value is DuckDB's infinity
  private val MaxTimestampMicros = Long.MaxValue - 1

  // Nanoseconds of a 64-bit integer, in whole microseconds
  private val MaxNanosMicros = Long.MaxValue / 1000

  private val timestampUnits: Map[String, TimestampUnit] =
    Seq(
      TimestampUnit("timestamp_s", PType.Timestamp, 1000000L, nanos = false),
      TimestampUnit("timestamp_ms", PType.Timestamp, 1000L, nanos = false),
      TimestampUnit("timestamp_us", PType.Timestamp, 1L, nanos = false),
      TimestampUnit("timestamp_ns", PType.Timestamp, 1L, nanos = true),
      TimestampUnit("timestamptz_ns", PType.TimestampTz, 1L, nanos = true)
    ).map(u => u.name -> u).toMap

  /** The unit of DuckDB's timestamp type `t` of a unit other than microseconds */
  def timestampUnit(t: DataType): Option[TimestampUnit] =
    t match
      // DuckDB rounds a precision up to 0, 3, 6, or 9 digits, and any greater one down to 9
      case DataType.TimestampType(TimestampField.TIMESTAMP, false, Some(DataType.IntConstant(p))) =>
        if p == 0 then
          timestampUnits.get("timestamp_s")
        else if p <= 3 then
          timestampUnits.get("timestamp_ms")
        else if p <= 6 then
          timestampUnits.get("timestamp_us")
        else
          timestampUnits.get("timestamp_ns")
      case _ =>
        timestampUnits.get(t.typeName.name.toLowerCase)

  def timestampUnitNamed(name: String): TimestampUnit = timestampUnits(name)

  /**
    * The engine type of `t` as an element of a list, struct, or map. Elements aren't rounded to a
    * unit or checked for the range of nanoseconds yet, so such a type is not supported
    */
  def elementType(t: DataType, otherEngineHint: String => String): Option[PType] = timestampUnit(t)
    .map { u =>
      if u.unit != 1 || u.nanos then
        notSupported(s"${u.name.toUpperCase} elements", otherEngineHint)
      u.ptype
    }

  /**
    * The range of `t` when it is narrower than the engine computes in: TINYINT, SMALLINT, or an
    * unsigned type
    */
  def narrowRange(t: DataType): Option[IntegerRange] = integerRange(t).filter(r =>
    r.min.signum == 0 || r.name == "tinyint" || r.name == "smallint"
  )

  /** The range of the type with this [[IntegerRange.name]] */
  def narrowRangeOf(name: String): Option[IntegerRange] = ranges.get(name)

  def integerRange(t: DataType): Option[IntegerRange] =
    t match
      case DataType.ByteType =>
        ranges.get("tinyint")
      case DataType.ShortType =>
        ranges.get("smallint")
      case other =>
        ranges.get(other.typeName.name.toLowerCase)

  private val integerNames: Set[String] = Set(
    "tinyint",
    "smallint",
    "integer",
    "int",
    "bigint",
    "hugeint",
    "int2",
    "int4",
    "int8",
    "utinyint",
    "usmallint",
    "uinteger",
    "ubigint"
  )

  /** Report the types whose casts would keep a value of another type */
  def checkSupported(
      t: DataType,
      otherEngineHint: String => String,
      literal: Boolean = false
  ): Unit =
    val name                                 = t.typeName.name.toLowerCase
    def invalidParams(what: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Type ${name.toUpperCase} ${what}")
    if name == "map" && t.typeParams.size != 2 then
      invalidParams("requires a key and a value type: MAP(K, V)")
    if Set("varchar", "char", "character", "string").contains(name) && t.typeParams.size > 1 then
      invalidParams("takes at most one parameter, its length")
    if integerNames.contains(name) && t.typeParams.nonEmpty then
      invalidParams("takes no parameters")
    // DuckDB reads FLOAT(p) as REAL up to 24 bits and as DOUBLE up to 53
    if name == "float" then
      t.typeParams match
        case List(DataType.IntConstant(p)) if p < 1 =>
          invalidParams(s"(${p}) needs a precision of at least 1 bit")
        case List(DataType.IntConstant(p)) if p > 53 =>
          invalidParams(s"(${p}) needs a precision of less than 54 bits")
        case Nil | List(DataType.IntConstant(_)) =>
          ()
        case _ =>
          invalidParams("takes one integer parameter, its precision in bits")
    t match
      case DataType.DecimalType(DataType.IntConstant(p), _)
          if p < 1 || p > PType.MaxDecimalPrecision =>
        invalidParams(s"width must be between 1 and ${PType.MaxDecimalPrecision}, not ${p}")
      case DataType.DecimalType(DataType.IntConstant(p), DataType.IntConstant(s)) if s > p =>
        invalidParams(s"(${p}, ${s}) has a scale greater than its precision")
      case _ =>
        ()
    t match
      case ts: DataType.TimestampType if ts.field == TimestampField.TIME && ts.withTimeZone =>
        notSupported("TIME WITH TIME ZONE", otherEngineHint)
      case ts: DataType.TimestampType if ts.field == TimestampField.TIME =>
        ()
      case other if name == "time" && other.typeParams.isEmpty =>
        ()
      case _ if name == "time" =>
        notSupported("TIME with a precision", otherEngineHint)
      case _ if unsupportedTypeNames.contains(name) =>
        notSupported(name.toUpperCase, otherEngineHint)
      case _ if name == "any" =>
        throw StatusCode.INVALID_ARGUMENT.newException("Type with name ANY does not exist")
      // One letter before a string is a prefix such as E'...', B'...', or X'...'
      case g: DataType.GenericType
          if !(literal && g.typeName.name.length == 1) &&
            !isTypeName(g.typeName.name.toLowerCase) =>
        // Kept untyped, the value would keep its own type
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Type with name ${g.typeName.name} does not exist")
      case _ =>
        // Element, key, value, and field types: `intege[]`, `struct(a intege)`
        t.typeParams
          .foreach {
            case n: DataType.NamedType =>
              checkSupported(n.dataType, otherEngineHint)
            case p: DataType =>
              checkSupported(p, otherEngineHint)
          }
    end match

  end checkSupported

  private def isTypeName(name: String): Boolean =
    (DataType.isKnownTypeName(name) && !trinoTypeNames.contains(name)) ||
      otherTypeNames.contains(name)

  /** Names the compiler knows from Trino, which DuckDB doesn't */
  private val trinoTypeNames: Set[String] = Set(
    "bingtile",
    "ipaddress",
    "jsonpath",
    "joniregexp",
    "tdigest",
    "qdigest",
    "hyperloglog",
    "p4hyperloglog",
    "function",
    "record"
  )

  /** Types a cast would keep untyped, so that the value kept its own type: fail instead */
  private val unsupportedTypeNames: Set[String] = Set(
    "bit",
    "bitstring",
    "bignum",
    "varint",
    "enum",
    "geometry",
    "union",
    "timetz",
    "time_ns"
  )

  /** DuckDB's other type names, which the engine doesn't support yet but must not call unknown */
  private val otherTypeNames: Set[String] =
    Set(
      "blob",
      "bytea",
      "list",
      "timestamp_s",
      "timestamp_ms",
      "timestamp_ns",
      "timestamp_us",
      "variant",
      "tuple",
      "type",
      "dec",
      "timestamptz_ns",
      "nvarchar",
      "guid"
    ) ++ ranges.keySet

  private def notSupported(name: String, otherEngineHint: String => String): Nothing =
    throw StatusCode
      .NOT_IMPLEMENTED
      .newException(
        s"The wvlet engine does not support ${name} values yet." +
          otherEngineHint(" Run the query on a SQL engine (e.g. -t duckdb)")
      )

end TypeCasts

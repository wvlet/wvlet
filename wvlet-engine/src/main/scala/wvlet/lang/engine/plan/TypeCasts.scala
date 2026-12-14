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

  /** The range of the integer type `name`, as [[IntegerRange.name]] names it */
  def rangeNamed(name: String): IntegerRange = ranges(name)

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

  /** The range of the unsigned integer type `t` (UTINYINT to UHUGEINT) */
  def unsignedRange(t: DataType): Option[IntegerRange] = integerRange(t).filter(_.min.signum == 0)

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
      case ts: DataType.TimestampType if ts.field == TimestampField.TIME =>
        notSupported("TIME", otherEngineHint)
      case other if other.typeName.name.equalsIgnoreCase("time") =>
        notSupported("TIME", otherEngineHint)
      case _ if unsupportedTypeNames.contains(name) =>
        notSupported(name.toUpperCase, otherEngineHint)
      // ANY describes function signatures; no value has it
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
    "union"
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
      "timetz",
      "time_ns",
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

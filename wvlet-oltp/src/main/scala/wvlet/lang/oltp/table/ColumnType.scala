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
package wvlet.lang.oltp.table

import java.math.BigDecimal as JBigDecimal
import java.math.RoundingMode

/**
  * A column type, named as in PostgreSQL DDL. Values are Scala `Long`, `Int`, `Double`, `Boolean`,
  * and `String`, with null for SQL NULL.
  */
enum ColumnType(val sqlName: String):
  case Int8   extends ColumnType("bigint")
  case Int4   extends ColumnType("integer")
  case Float8 extends ColumnType("double precision")
  case Bool   extends ColumnType("boolean")
  case Text   extends ColumnType("text")

  /** The value of a text-format parameter or literal */
  def parseText(s: String): Any =
    def invalid = TableError(
      SqlState.InvalidTextRepresentation,
      s"invalid input syntax for type ${sqlName}: \"${s}\""
    )
    val t = s.trim
    this match
      case Int8 =>
        t.toLongOption.getOrElse(throw invalid)
      case Int4 =>
        t.toLongOption.map(ColumnType.toInt).getOrElse(throw invalid)
      case Float8 =>
        t.toLowerCase match
          case "nan" =>
            Double.NaN
          case "infinity" | "+infinity" | "inf" | "+inf" =>
            Double.PositiveInfinity
          case "-infinity" | "-inf" =>
            Double.NegativeInfinity
          case _ =>
            t.toDoubleOption.getOrElse(throw invalid)
      case Bool =>
        t.toLowerCase match
          case "t" | "true" | "y" | "yes" | "on" | "1" =>
            true
          case "f" | "false" | "n" | "no" | "off" | "0" =>
            false
          case _ =>
            throw invalid
      case Text =>
        s

  end parseText

  /** The text format of a non-null value of this type, as PostgreSQL prints it */
  def formatText(v: Any): String =
    this match
      case Float8 =>
        ColumnType.formatDouble(v.asInstanceOf[Double])
      case Bool =>
        if v.asInstanceOf[Boolean] then
          "t"
        else
          "f"
      case _ =>
        v.toString

  /**
    * `v` as a value of this type, as an assignment to a column of this type converts it. Besides
    * the column types' own values, `v` can be a `java.math.BigDecimal`
    */
  def coerce(v: Any): Any =
    def mismatch = TableError(
      SqlState.DatatypeMismatch,
      s"${ColumnType.typeNameOf(v)} can't be assigned to type ${sqlName}"
    )
    if v == null then
      null
    else
      this match
        case Int8 =>
          v match
            case l: Long =>
              l
            case i: Int =>
              i.toLong
            case d: Double =>
              ColumnType.roundToLong(d)
            case d: JBigDecimal =>
              ColumnType.roundToLong(d)
            case s: String =>
              parseText(s)
            case _ =>
              throw mismatch
        case Int4 =>
          v match
            case i: Int =>
              i
            case l: Long =>
              ColumnType.toInt(l)
            case d: Double =>
              ColumnType.toInt(ColumnType.roundToLong(d))
            case d: JBigDecimal =>
              ColumnType.toInt(ColumnType.roundToLong(d))
            case s: String =>
              parseText(s)
            case _ =>
              throw mismatch
        case Float8 =>
          v match
            case d: Double =>
              d
            case l: Long =>
              l.toDouble
            case i: Int =>
              i.toDouble
            case d: JBigDecimal =>
              d.doubleValue
            case s: String =>
              parseText(s)
            case _ =>
              throw mismatch
        case Bool =>
          v match
            case b: Boolean =>
              b
            case s: String =>
              parseText(s)
            case _ =>
              throw mismatch
        case Text =>
          v match
            case s: String =>
              s
            case d: JBigDecimal =>
              d.toPlainString
            // As PostgreSQL casts it to text, unlike the `t` that it prints for a boolean column
            case b: Boolean =>
              b.toString
            case other =>
              ColumnType.ofValue(other).formatText(other)
    end if

  end coerce

end ColumnType

object ColumnType:
  /** The type named `name`, accepting PostgreSQL's aliases */
  def of(name: String): Option[ColumnType] =
    name.trim.toLowerCase.replaceAll("\\s+", " ") match
      case "bigint" | "int8" | "long" =>
        Some(Int8)
      case "integer" | "int" | "int4" =>
        Some(Int4)
      case "double precision" | "double" | "float8" | "float" =>
        Some(Float8)
      case "boolean" | "bool" =>
        Some(Bool)
      case "text" | "varchar" | "character varying" | "string" =>
        Some(Text)
      case _ =>
        None

  /** The type of a non-null value */
  private[table] def ofValue(v: Any): ColumnType =
    v match
      case _: Long =>
        Int8
      case _: Int =>
        Int4
      case _: Double =>
        Float8
      case _: Boolean =>
        Bool
      case _ =>
        Text

  private def typeNameOf(v: Any): String =
    v match
      case _: JBigDecimal =>
        "numeric"
      case _ =>
        ofValue(v).sqlName

  private[table] def toInt(l: Long): Int =
    if l < Int.MinValue || l > Int.MaxValue then
      throw TableError(SqlState.NumericValueOutOfRange, "integer out of range")
    l.toInt

  private def outOfRange = TableError(SqlState.NumericValueOutOfRange, "bigint out of range")

  private[table] def roundToLong(d: Double): Long =
    if d.isNaN || d.isInfinite || math.abs(d) >= 9.223372036854775807e18 then
      throw outOfRange
    math.rint(d).toLong

  /** Rounds a half away from zero, as PostgreSQL does for numeric but not for double precision */
  private[table] def roundToLong(d: JBigDecimal): Long =
    try
      d.setScale(0, RoundingMode.HALF_UP).longValueExact
    catch
      case _: ArithmeticException =>
        throw outOfRange

  /** The shortest decimal that reads back as `d`, in PostgreSQL's notation (`1e+300`, `0.5`) */
  private[table] def formatDouble(d: Double): String =
    if d.isNaN then
      "NaN"
    else if d.isInfinite then
      if d > 0 then
        "Infinity"
      else
        "-Infinity"
    else if d == 0 then
      if 1 / d < 0 then
        "-0"
      else
        "0"
    else
      val b   = JBigDecimal(java.lang.Double.toString(d)).stripTrailingZeros()
      val exp = b.precision() - b.scale() - 1
      if exp >= -4 && exp < 15 then
        b.toPlainString
      else
        val digits = b.unscaledValue().abs().toString
        val sign   =
          if b.signum() < 0 then
            "-"
          else
            ""
        val mantissa =
          if digits.length == 1 then
            digits
          else
            s"${digits.head}.${digits.tail}"
        val e =
          if exp < 0 then
            f"-${-exp}%02d"
          else
            f"+${exp}%02d"
        s"${sign}${mantissa}e${e}"

end ColumnType

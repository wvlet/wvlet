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
package wvlet.lang.oltp.pg

import java.nio.charset.StandardCharsets.UTF_8

/**
  * A column type and its PostgreSQL type OID. Values are Scala `Long`, `Int`, `Double`, `Boolean`,
  * and `String`, with null for SQL NULL.
  */
enum PgType(val oid: Int, val typlen: Int, val sqlName: String):
  case Int8   extends PgType(20, 8, "bigint")
  case Int4   extends PgType(23, 4, "integer")
  case Float8 extends PgType(701, 8, "double precision")
  case Bool   extends PgType(16, 1, "boolean")
  case Text   extends PgType(25, -1, "text")

  /** The value of a text-format parameter or literal */
  def parseText(s: String): Any =
    def invalid = PgError(
      SqlState.InvalidTextRepresentation,
      s"invalid input syntax for type ${sqlName}: \"${s}\""
    )
    val t = s.trim
    this match
      case Int8 =>
        t.toLongOption.getOrElse(throw invalid)
      case Int4 =>
        t.toLongOption.map(PgType.toInt).getOrElse(throw invalid)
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
        PgType.formatDouble(v.asInstanceOf[Double])
      case Bool =>
        if v.asInstanceOf[Boolean] then
          "t"
        else
          "f"
      case _ =>
        v.toString

  /** `v` as a value of this type, as an assignment to a column of this type converts it */
  def coerce(v: Any): Any =
    def mismatch = PgError(
      SqlState.DatatypeMismatch,
      s"${PgType.typeNameOf(v)} can't be assigned to type ${sqlName}"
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
              PgType.roundToLong(d)
            case s: String =>
              parseText(s)
            case _ =>
              throw mismatch
        case Int4 =>
          v match
            case i: Int =>
              i
            case l: Long =>
              PgType.toInt(l)
            case d: Double =>
              PgType.toInt(PgType.roundToLong(d))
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
            case other =>
              PgType.ofValue(other).formatText(other)
    end if

  end coerce

end PgType

object PgType:
  /** The type named `name`, accepting PostgreSQL's aliases */
  def of(name: String): Option[PgType] =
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
  private[pg] def ofValue(v: Any): PgType =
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

  private def typeNameOf(v: Any): String = ofValue(v).sqlName

  private[pg] def toInt(l: Long): Int =
    if l < Int.MinValue || l > Int.MaxValue then
      throw PgError(SqlState.NumericValueOutOfRange, "integer out of range")
    l.toInt

  private[pg] def roundToLong(d: Double): Long =
    if d.isNaN || d.isInfinite || math.abs(d) >= 9.223372036854775807e18 then
      throw PgError(SqlState.NumericValueOutOfRange, "bigint out of range")
    math.rint(d).toLong

  /** The shortest decimal that reads back as `d`, in PostgreSQL's notation (`1e+300`, `0.5`) */
  private[pg] def formatDouble(d: Double): String =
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
      val b   = java.math.BigDecimal(java.lang.Double.toString(d)).stripTrailingZeros()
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

  private[pg] def utf8(s: String): Array[Byte] = s.getBytes(UTF_8)

end PgType

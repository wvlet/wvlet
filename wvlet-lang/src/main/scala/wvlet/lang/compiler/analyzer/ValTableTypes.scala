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
package wvlet.lang.compiler.analyzer

import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.DecimalType
import wvlet.lang.model.DataType.IntConstant
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType.TimestampType
import wvlet.lang.model.expr.*

import scala.util.Try

/**
  * Converts the values of `val t(id: int, name: string) = [...]` to the declared types of the
  * columns. A constant is converted at compile time, and only without a loss: `'10'` is the int 10,
  * while `'ten'` and 1.5 are no ints. Any other expression gets a cast
  */
object ValTableTypes:

  /** A constant that is no value of the declared type of its column */
  case class Mismatch(value: Expression, column: String, declared: DataType):
    def message: String =
      val text =
        value match
          case s: StringLiteral =>
            s"'${s.unquotedValue}'"
          case _ =>
            textOf(value)
      s"Cannot convert ${text} to ${declared} in column ${column}"

  private class NotConvertible(val value: Expression)
      extends Exception
      with scala.util.control.NoStackTrace

  /** The rows with converted values. `onMismatch` gets each value that can't be, which stays */
  def convert(rows: ArrayConstructor, schema: SchemaType)(
      onMismatch: Mismatch => Unit
  ): ArrayConstructor =
    val columns = schema.columnTypes.map(c => c.copy(dataType = builtIn(c.dataType)))
    if !columns.exists(c => isConverted(c.dataType)) then
      rows
    else
      val converted = rows
        .values
        .map {
          case row: ArrayConstructor if row.values.size == columns.size =>
            val values = row
              .values
              .zip(columns)
              .map { (v, c) =>
                try
                  convertValue(v, c.dataType)
                catch
                  case e: NotConvertible =>
                    onMismatch(Mismatch(e.value, c.name.name, c.dataType))
                    v
              }
            if values.corresponds(row.values)(_ eq _) then
              row
            else
              row.copy(values = values)
          case other =>
            other
        }
      if converted.corresponds(rows.values)(_ eq _) then
        rows
      else
        rows.copy(values = converted)

  end convert

  // The parser of table shapes reads timestamp[3] as a type of the user
  private def builtIn(t: DataType): DataType =
    t match
      case g: DataType.GenericType if g.typeParams.nonEmpty =>
        Try(DataType.parse(g.sqlExpr)).getOrElse(g)
      case DataType.ArrayType(e) =>
        DataType.ArrayType(builtIn(e))
      case _ =>
        t

  private def isInteger(t: DataType): Boolean = integerRange(t).isDefined

  private def integerRange(t: DataType): Option[(BigDecimal, BigDecimal)] =
    t match
      case DataType.ByteType =>
        Some((Byte.MinValue.toInt, Byte.MaxValue.toInt))
      case DataType.ShortType =>
        Some((Short.MinValue.toInt, Short.MaxValue.toInt))
      case DataType.IntType =>
        Some((Int.MinValue, Int.MaxValue))
      case DataType.LongType =>
        Some((Long.MinValue, Long.MaxValue))
      case _ =>
        None

  // Other types, such as json or a type of the user, keep their values as written
  private def isConverted(t: DataType): Boolean =
    t match
      case DataType.ArrayType(elem) =>
        isConverted(elem)
      case DataType.FloatType | DataType.RealType | DataType.DoubleType | DataType.StringType |
          DataType.BooleanType | DataType.DateType =>
        true
      case d: DecimalType =>
        d.isResolved
      case t: TimestampType =>
        t.field == DataType.TimestampField.TIMESTAMP
      case _ =>
        isInteger(t)

  private def convertValue(v: Expression, t: DataType): Expression =
    def fail: Nothing                   = throw NotConvertible(v)
    def cast(e: Expression): Expression = Cast(e, t, span = v.span)
    v match
      case _ if !isConverted(t) =>
        v
      case p: ParenthesizedExpression =>
        convertValue(p.child, t)
      case n: NullLiteral =>
        cast(n)
      case c: Cast if c.castType == t =>
        c
      case a: ArrayConstructor =>
        t match
          case DataType.ArrayType(elem) =>
            val values = a.values.map(convertValue(_, elem))
            if values.isEmpty then
              cast(a)
            else if values.corresponds(a.values)(_ eq _) then
              a
            else
              a.copy(values = values)
          case _ =>
            fail
      case _ if !isConstant(v) =>
        cast(v)
      case _ =>
        t match
          case DataType.StringType =>
            v match
              case s: StringLiteral =>
                s
              case _ =>
                SingleQuoteString(textOf(v), v.span)
          case DataType.BooleanType =>
            v match
              case b: BooleanLiteral =>
                b
              case s: StringLiteral if s.unquotedValue.trim.equalsIgnoreCase("true") =>
                TrueLiteral(v.span)
              case s: StringLiteral if s.unquotedValue.trim.equalsIgnoreCase("false") =>
                FalseLiteral(v.span)
              case _ =>
                fail
          case DataType.DateType =>
            dateTimeOf(v) match
              case Some((_, None)) =>
                cast(v)
              case _ =>
                fail
          case ts: TimestampType =>
            dateTimeOf(v) match
              case Some((date, None)) =>
                cast(SingleQuoteString(s"${date} 00:00:00", v.span))
              case Some((date, Some((time, zone))))
                  if (zone.isEmpty || ts.withTimeZone) && fractionDigits(time) <= precisionOf(ts) =>
                cast(SingleQuoteString(s"${date} ${time}${zone}", v.span))
              case _ =>
                fail
          case DataType.DoubleType | DataType.FloatType | DataType.RealType =>
            nonFinite(v) match
              case Some(name) =>
                cast(SingleQuoteString(name, v.span))
              case None if numberOf(v).exists(n => isFinite(n, t)) =>
                cast(v)
              case None =>
                fail
          case DecimalType(IntConstant(p), IntConstant(s)) =>
            val n       = numberOf(v).getOrElse(fail).bigDecimal
            val trimmed =
              if n.signum == 0 then
                java.math.BigDecimal.ZERO
              else
                n.stripTrailingZeros
            if trimmed.scale > s || trimmed.precision - trimmed.scale > p - s then
              fail
            v match
              case _: StringLiteral | _: DoubleLiteral =>
                cast(SingleQuoteString(n.toPlainString, v.span))
              case _ =>
                cast(v)
          case _ =>
            val n = numberOf(v).filter(_.isWhole).getOrElse(fail)
            if !integerRange(t).exists((min, max) => min <= n && n <= max) then
              fail
            val literal =
              v match
                case _: LongLiteral | _: ArithmeticUnaryExpr if isInteger(v.dataType) =>
                  v
                case _ =>
                  LongLiteral(n.toLong, n.toLong.toString, v.span)
            if literal.dataType == t then
              literal
            else
              cast(literal)
    end match

  end convertValue

  private def isFinite(n: BigDecimal, t: DataType): Boolean =
    if t == DataType.DoubleType then
      !n.toDouble.isInfinite
    else
      !n.toFloat.isInfinite

  private def precisionOf(t: TimestampType): Int =
    t.precision match
      case Some(IntConstant(p)) =>
        p
      case _ =>
        6

  private def fractionDigits(time: String): Int =
    val dot = time.indexOf('.')
    if dot < 0 then
      0
    else
      time.substring(dot + 1).reverse.dropWhile(_ == '0').length

  private def isConstant(v: Expression): Boolean =
    v match
      case _: LongLiteral | _: DecimalLiteral | _: DoubleLiteral | _: StringLiteral |
          _: BooleanLiteral =>
        true
      case u: ArithmeticUnaryExpr =>
        u.child match
          case _: LongLiteral | _: DecimalLiteral | _: DoubleLiteral =>
            true
          case _ =>
            false
      case _ =>
        false

  private def textOf(v: Expression): String =
    v match
      case s: StringLiteral =>
        s.unquotedValue
      case l: LongLiteral =>
        l.value.toString
      case d: DecimalLiteral =>
        d.value
      case d: DoubleLiteral =>
        // 1_000.5f is 1000.5
        d.stringValue
          .replace("_", "")
          .stripSuffix("f")
          .stripSuffix("F")
          .stripSuffix("d")
          .stripSuffix("D")
      case u: ArithmeticUnaryExpr if u.sign == Sign.Negative =>
        s"-${textOf(u.child)}"
      case u: ArithmeticUnaryExpr =>
        textOf(u.child)
      case _: ArrayConstructor =>
        "an array"
      case l: Literal =>
        l.stringValue
      case other =>
        other.toString

  private def numberOf(v: Expression): Option[BigDecimal] =
    v match
      case _: BooleanLiteral =>
        None
      case _ =>
        Some(textOf(v).trim)
          .filter(number.matches)
          .flatMap(s => Try(BigDecimal(java.math.BigDecimal(s))).toOption)

  private def nonFinite(v: Expression): Option[String] =
    v match
      case s: StringLiteral =>
        List("NaN", "Infinity", "-Infinity").find(_.equalsIgnoreCase(s.unquotedValue.trim))
      case _ =>
        None

  // At most 3 digits of exponent, so that no value needs a huge expansion
  private val number   = """[+-]?(\d+(\.\d*)?|\.\d+)([eE][+-]?\d{1,3})?""".r
  private val dateTime =
    """(\d{4})-(\d{2})-(\d{2})([ T](\d{2}):(\d{2})(:(\d{2})(\.\d{1,9})?)?(Z|[+-]\d{2}(?::?\d{2})?| [A-Za-z][A-Za-z0-9_/+-]*)?)?"""
      .r

  /** The date, and the time and the zone (empty if there is none) if the text has a time */
  private def dateTimeOf(v: Expression): Option[(String, Option[(String, String)])] =
    v match
      case s: StringLiteral =>
        s.unquotedValue.trim match
          case dateTime(y, m, d, rest, hh, mm, _, ss, fraction, zone)
              if isDate(y.toInt, m.toInt, d.toInt) =>
            if rest == null then
              Some((s"${y}-${m}-${d}", None))
            else if hh.toInt < 24 && mm.toInt < 60 && Option(ss).forall(_.toInt < 60) then
              val time =
                s"${hh}:${mm}:${Option(ss).getOrElse("00")}${Option(fraction).getOrElse("")}"
              Some((s"${y}-${m}-${d}", Some((time, Option(zone).getOrElse("")))))
            else
              None
          case _ =>
            None
      case _ =>
        None

  private[compiler] def isDate(y: Int, m: Int, d: Int): Boolean =
    val isLeap = y % 4 == 0 && (y % 100 != 0 || y % 400 == 0)
    val days   =
      m match
        case 2 =>
          if isLeap then
            29
          else
            28
        case 4 | 6 | 9 | 11 =>
          30
        case _ =>
          31
    y > 0 && m >= 1 && m <= 12 && d >= 1 && d <= days

end ValTableTypes

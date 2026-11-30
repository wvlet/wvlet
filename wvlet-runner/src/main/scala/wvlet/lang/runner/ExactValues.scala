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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*

/**
  * A value with the class of its type, for `should be exactly`. Two are equal only when the class
  * and the value are. The class of a cell is of the schema, as values of different types reach a
  * test as the same text. What can't be known must fail the test, also a negated one
  */
private[runner] enum ExactValue:
  case Null
  case Bool(value: Boolean)
  case Integer(value: BigInt)

  /** Without trailing zeros, as the scale doesn't count */
  case Decimal(value: java.math.BigDecimal)

  /** The bits, which tell 0.0 from -0.0. All NaNs have the same */
  case Dbl(bits: Long)
  case Text(value: String)
  case Date(value: String)
  case Timestamp(value: String)
  case Arr(values: List[ExactValue])

  override def toString: String =
    this match
      case Null =>
        "null"
      case Bool(v) =>
        v.toString
      case Integer(v) =>
        v.toString
      case Decimal(v) =>
        s"${v.toPlainString}::decimal"
      case Dbl(b) =>
        s"${
            if b == java.lang.Double.doubleToLongBits(-0.0) then
              "-0.0"
            else
              java.lang.Double.longBitsToDouble(b).toString
          }::double"
      case Text(v) =>
        s"'${v}'"
      case Date(v) =>
        s"'${v}'::date"
      case Timestamp(v) =>
        s"'${v}'::timestamp"
      case Arr(vs) =>
        vs.mkString("[", ", ", "]")

end ExactValue

private[runner] object ExactValues:
  import ExactValue.*

  private def fail(msg: String): Nothing = throw StatusCode.TEST_FAILED.newException(msg)

  private enum Kind:
    case BoolKind,
      IntegerKind,
      DecimalKind,
      DoubleKind,
      FloatKind,
      TextKind,
      DateKind,
      TimestampKind

    case ArrayKind(elem: DataType)

  import Kind.*

  private val IntegerNames = Set(
    "tinyint",
    "smallint",
    "integer",
    "int",
    "bigint",
    "hugeint",
    "utinyint",
    "usmallint",
    "uinteger",
    "ubigint",
    "uhugeint",
    "byte",
    "short",
    "long"
  )

  private def kindOf(t: DataType): Option[Kind] =
    t match
      case DataType.BooleanType =>
        Some(BoolKind)
      case DataType.DecimalType(_, _) =>
        Some(DecimalKind)
      case DataType.DoubleType =>
        Some(DoubleKind)
      case DataType.FloatType | DataType.RealType =>
        Some(FloatKind)
      case DataType.StringType =>
        Some(TextKind)
      case DataType.VarcharType(_) =>
        Some(TextKind)
      case DataType.DateType =>
        Some(DateKind)
      case DataType.TimestampType(DataType.TimestampField.TIMESTAMP, false, _) =>
        Some(TimestampKind)
      case DataType.ArrayType(e) =>
        Some(ArrayKind(e))
      case DataType.FixedSizeArrayType(e, _) =>
        Some(ArrayKind(e))
      case other =>
        other.typeName.name.toLowerCase match
          case n if IntegerNames(n) =>
            Some(IntegerKind)
          case "boolean" =>
            Some(BoolKind)
          case "double" =>
            Some(DoubleKind)
          case "float" | "real" =>
            Some(FloatKind)
          case "varchar" | "string" | "text" =>
            Some(TextKind)
          case "decimal" =>
            Some(DecimalKind)
          case "date" =>
            Some(DateKind)
          case _ =>
            None

  private def dbl(v: Double): ExactValue = Dbl(java.lang.Double.doubleToLongBits(v))

  private def decimal(v: java.math.BigDecimal): ExactValue = Decimal(
    if v.signum == 0 then
      java.math.BigDecimal.ZERO
    else
      v.stripTrailingZeros
  )

  private val DateText      = """(\d{4}-\d{2}-\d{2})""".r
  private val TimestampText =
    """(\d{4}-\d{2}-\d{2})(?:[ T](\d{2}:\d{2})(?::(\d{2})(?:\.(\d{1,9}))?)?)?""".r

  private def date(s: String): Option[ExactValue] =
    s match
      case DateText(d) =>
        Some(Date(d))
      case _ =>
        None

  private def timestamp(s: String): Option[ExactValue] =
    s match
      case TimestampText(d, hm, sec, frac) =>
        val f = Option(frac).map(_.reverse.dropWhile(_ == '0').reverse).filter(_.nonEmpty)
        Some(
          Timestamp(
            s"${d} ${Option(hm).getOrElse("00:00")}:${Option(sec).getOrElse("00")}${f
                .map("." + _)
                .getOrElse("")}"
          )
        )
      case _ =>
        None

  /** The rows of a result, or a failure when a value of them isn't known */
  def rowsOf(table: TableRows): Seq[List[ExactValue]] =
    if table.valueSource == ValueSource.Text then
      fail("This connector returns values as text, so they can't be compared exactly")
    val fields = table.schema.fields
    val rows   =
      table.positionalRows match
        case Some(rows) =>
          rows
        case None =>
          val names = fields.map(_.name.name)
          if names.distinct.size != names.size then
            fail("Columns of the same name can't be compared exactly on this connector")
          // By name, as the order of a row's entries is the connector's
          table
            .rows
            .map { r =>
              names.map(n => r.getOrElse(n, fail(s"Column ${n} has no value"))).toIndexedSeq
            }
    rows.map { r =>
      if r.size != fields.size then
        fail(s"A row has ${r.size} values, but the schema has ${fields.size} columns")
      fields
        .zip(r)
        .map { (f, v) =>
          cell(v, f.dataType, table.valueSource, nested = false).getOrElse(
            fail(
              s"Column ${f.name.name} of type ${f
                  .dataType
                  .typeDescription} can't be compared exactly"
            )
          )
        }
        .toList
    }

  end rowsOf

  private def cell(
      value: Any,
      tpe: DataType,
      source: ValueSource,
      nested: Boolean
  ): Option[ExactValue] =
    (kindOf(tpe), value) match
      case (_, null) =>
        Some(Null)
      case (Some(BoolKind), b: Boolean) =>
        Some(Bool(b))
      case (Some(IntegerKind), n: (Byte | Short | Int | Long | BigInt | java.math.BigInteger)) =>
        Some(Integer(BigInt(n.toString)))
      case (Some(IntegerKind), s: String) if !nested && s.matches("-?\\d+") =>
        // Integers wider than 64 bits come as text
        Some(Integer(BigInt(s)))
      case (Some(DecimalKind), s: String) if !nested =>
        try
          Some(decimal(java.math.BigDecimal(s)))
        catch
          case _: NumberFormatException =>
            None
      case (Some(DoubleKind | FloatKind), d: Double) =>
        Some(dbl(d))
      case (Some(DoubleKind | FloatKind), f: Float) =>
        Some(dbl(f.toDouble))
      case (Some(TextKind), s: String) =>
        Some(Text(s))
      case (Some(DateKind), s: String) if !nested =>
        date(s)
      case (Some(TimestampKind), s: String) if !nested && source == ValueSource.Engine =>
        // JDBC timestamps pass through java.sql.Timestamp and the local time zone
        timestamp(s)
      case (Some(ArrayKind(e)), vs: Seq[?]) =>
        val cells = vs.map(cell(_, e, source, nested = true))
        Option.when(cells.forall(_.isDefined))(Arr(cells.flatten.toList))
      case _ =>
        None

  /** The rows that a test expects */
  def expectedRows(e: Expression): Seq[List[ExactValue]] =
    val rows =
      e match
        case b: RowBag =>
          b.rows
        case a: ArrayConstructor =>
          a.values
        case other =>
          fail("`exactly` needs rows: [[1, 'a'], [2, 'b']], or {[1, 'a'], [2, 'b']} in any order")
    rows.map {
      case a: ArrayConstructor =>
        a.values.map(literal)
      case other =>
        fail("A row must be a list: [1, 'a']")
    }

  private def literal(e: Expression): ExactValue =
    e match
      case _: NullLiteral =>
        Null
      case b: BooleanLiteral =>
        Bool(b.booleanValue)
      case l: LongLiteral =>
        Integer(BigInt(l.value))
      case d: DoubleLiteral =>
        dbl(d.value)
      case d: DecimalLiteral if d.stringValue.exists(c => c == 'e' || c == 'E') =>
        fail(s"The type of ${d.stringValue} isn't clear. Add ::double or ::decimal")
      case d: DecimalLiteral if d.value.forall(_.isDigit) =>
        // An integer wider than 64 bits
        Integer(BigInt(d.value))
      case d: DecimalLiteral =>
        decimal(java.math.BigDecimal(d.value))
      case s: StringLiteral =>
        Text(s.unquotedValue)
      case a: ArrayConstructor =>
        Arr(a.values.map(literal))
      case p: ParenthesizedExpression =>
        literal(p.child)
      case ArithmeticUnaryExpr(sign, c: Cast, _) if !c.tryCast =>
        // `-128::tinyint` is the sign of a cast to the parser, but is written as a value
        cast(c, sign == Sign.Negative)
      case u: ArithmeticUnaryExpr =>
        (literal(u.child), u.sign) match
          case (Integer(v), Sign.Negative) =>
            Integer(-v)
          case (Decimal(v), Sign.Negative) =>
            decimal(v.negate)
          case (Dbl(b), Sign.Negative) =>
            dbl(-java.lang.Double.longBitsToDouble(b))
          case (n: (Integer | Decimal | Dbl), _) =>
            n
          case _ =>
            fail("A sign needs a number")
      case c: Cast if !c.tryCast =>
        cast(c)
      case other =>
        fail(s"Unsupported value in an exact test: ${other}")

  private def unwrap(e: Expression): Expression =
    e match
      case p: ParenthesizedExpression =>
        unwrap(p.child)
      case other =>
        other

  private def inRange(v: BigInt, t: DataType): Boolean =
    val signed = Map(
      "tinyint"  -> 8,
      "byte"     -> 8,
      "smallint" -> 16,
      "short"    -> 16,
      "int"      -> 32,
      "integer"  -> 32,
      "bigint"   -> 64,
      "long"     -> 64,
      "hugeint"  -> 128
    )
    val unsigned = Map(
      "utinyint"  -> 8,
      "usmallint" -> 16,
      "uinteger"  -> 32,
      "ubigint"   -> 64,
      "uhugeint"  -> 128
    )
    val name = t.typeName.name.toLowerCase
    signed
      .get(name)
      .map(bits => v >= -(BigInt(1) << (bits - 1)) && v < (BigInt(1) << (bits - 1)))
      .orElse(unsigned.get(name).map(bits => v >= 0 && v < (BigInt(1) << bits)))
      .getOrElse(false)

  private def cast(c: Cast, outerNegative: Boolean = false): ExactValue =
    def unsupported: Nothing = fail(
      s"Unsupported cast to ${c.castType.typeDescription} in an exact test"
    )
    // The literal itself would be another value
    def finite(v: Double): ExactValue =
      if v.isInfinite then
        unsupported
      else
        dbl(v)
    // The digits as they are written, also of 1e3
    val (negative, inner) =
      unwrap(c.child) match
        case u: ArithmeticUnaryExpr =>
          (outerNegative ^ (u.sign == Sign.Negative), unwrap(u.child))
        case other =>
          (outerNegative, other)
    val digits: Option[String] =
      inner match
        case l: LongLiteral =>
          Some(l.value.toString)
        case d: DecimalLiteral =>
          Some(d.value.replace("_", ""))
        case d: DoubleLiteral =>
          Some(d.stringValue.replace("_", "").replaceFirst("[fFdD]$", ""))
        case _ =>
          None
    val signed = digits.map { d =>
      if negative then
        s"-${d}"
      else
        d
    }
    (kindOf(c.castType), signed, unwrap(c.child)) match
      // Only numbers have a sign
      case (_, None, s: StringLiteral) if outerNegative =>
        unsupported
      case (Some(_), _, _: NullLiteral) =>
        Null
      case (Some(DoubleKind), Some(d), _) =>
        finite(d.toDouble)
      case (Some(FloatKind), Some(d), _) =>
        finite(d.toFloat.toDouble)
      case (Some(DoubleKind | FloatKind), _, s: StringLiteral) =>
        s.unquotedValue match
          case "NaN" =>
            dbl(Double.NaN)
          case "Infinity" =>
            dbl(Double.PositiveInfinity)
          case "-Infinity" =>
            dbl(Double.NegativeInfinity)
          case _ =>
            unsupported
      case (Some(DecimalKind), Some(d), _) =>
        val v = java.math.BigDecimal(d)
        c.castType match
          case DataType.DecimalType(DataType.IntConstant(precision), DataType.IntConstant(scale))
              if v.signum != 0 &&
                (v.stripTrailingZeros.scale > scale || v.precision - v.scale > precision - scale) =>
            // The cast would round it, or fail
            unsupported
          case _ =>
            decimal(v)
      case (Some(IntegerKind), Some(d), _) if d.matches("-?\\d+") =>
        val v = BigInt(d)
        if inRange(v, c.castType) then
          Integer(v)
        else
          unsupported
      // A length may cut the text
      case (Some(TextKind), _, s: StringLiteral) if c.castType.typeParams.isEmpty =>
        Text(s.unquotedValue)
      case (Some(DateKind), _, s: StringLiteral) =>
        date(s.unquotedValue).getOrElse(unsupported)
      case (Some(TimestampKind), _, s: StringLiteral) =>
        timestamp(s.unquotedValue).getOrElse(unsupported)
      case _ =>
        unsupported
    end match

  end cast

end ExactValues

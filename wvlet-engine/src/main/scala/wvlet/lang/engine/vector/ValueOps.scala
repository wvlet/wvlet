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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

import java.math.BigDecimal as JBigDecimal
import java.math.RoundingMode

/** Conversions between engine values, plus calendar arithmetic on epoch days and micros */
object ValueOps:

  def toBoolean(v: Any): Boolean =
    v match
      case b: Boolean =>
        b
      case s: String =>
        s.toLowerCase match
          case "true" | "t" | "1" | "yes" | "y" =>
            true
          case "false" | "f" | "0" | "no" | "n" =>
            false
          case other =>
            throw castError(s, "boolean")
      case i: Int =>
        i != 0
      case l: Long =>
        l != 0
      // Non-zero numbers are true, NaN included, as in DuckDB
      case d: Double =>
        d != 0.0
      case b: JBigDecimal =>
        b.signum != 0
      case other =>
        throw castError(other, "boolean")

  def toInt(v: Any): Int =
    v match
      case i: Int =>
        i
      case l: Long =>
        if l < Int.MinValue || l > Int.MaxValue then
          throw StatusCode.INVALID_ARGUMENT.newException(s"Integer overflow: ${l}")
        l.toInt
      case other =>
        val l = toLong(other)
        if l < Int.MinValue || l > Int.MaxValue then
          throw StatusCode.INVALID_ARGUMENT.newException(s"Integer overflow: ${l}")
        l.toInt

  def toLong(v: Any): Long =
    v match
      case l: Long =>
        l
      case i: Int =>
        i.toLong
      // DuckDB rounds a double half to even, and rejects values outside the long range
      case d: Double =>
        val r = Math.rint(d)
        if r.isNaN || r < -9.223372036854775808e18 || r >= 9.223372036854775808e18 then
          throw castError(d, "long")
        r.toLong
      case b: JBigDecimal =>
        val n = b.setScale(0, RoundingMode.HALF_UP).toBigInteger
        if n.bitLength() > 63 then
          throw castError(b.toPlainString, "long: it is out of the range of 64 bits")
        n.longValue()
      case b: Boolean =>
        if b then
          1L
        else
          0L
      case s: String =>
        try
          val t = numberText(s)
          t.toLongOption.getOrElse(toLong(exactText(t)))
        catch
          case _: NumberFormatException =>
            radixInteger(s) match
              case Some(n) if n.bitLength() < 64 =>
                n.longValue()
              case _ =>
                throw castError(s, "long")
      case other =>
        throw castError(other, "long")

  private val radixPattern = "(?i)0([xb])([0-9a-f]+(?:_[0-9a-f]+)*)".r

  /**
    * The integer of a hexadecimal (0x) or binary (0b) text, with `_` between digits, which DuckDB
    * reads in casts of text to integer types
    */
  def radixInteger(text: String): Option[java.math.BigInteger] =
    text match
      case radixPattern(kind, digits) =>
        val radix =
          if kind.equalsIgnoreCase("x") then
            16
          else
            2
        try
          Some(java.math.BigInteger(digits.replace("_", ""), radix))
        catch
          case _: NumberFormatException =>
            None
      case _ =>
        None

  def toDouble(v: Any): Double =
    v match
      case d: Double =>
        d
      case i: Int =>
        i.toDouble
      case l: Long =>
        l.toDouble
      case f: Float =>
        f.toDouble
      case b: JBigDecimal =>
        b.doubleValue()
      case s: String =>
        parseDouble(s)
      case b: Boolean =>
        if b then
          1.0
        else
          0.0
      case other =>
        throw castError(other, "double")

  /**
    * The number in `s` without the spaces around it and the `_` between its digits, which DuckDB
    * reads. Fails for what Java's parsers take beyond that: the digits of other scripts, `0x1p3`,
    * and a suffix as in `5f`.
    */
  private def numberText(s: String): String =
    val t                      = s.trim
    def digit(i: Int): Boolean = i >= 0 && i < t.length && isAsciiDigit(t.charAt(i))
    var underscore             = false
    var i                      = 0
    while i < t.length do
      val c = t.charAt(i)
      // Called for each row of a cast
      if !isAsciiDigit(c) && c != '.' && c != '-' && c != '+' && c != 'e' && c != 'E' then
        if c == '_' && digit(i - 1) && digit(i + 1) then
          underscore = true
        else
          throw NumberFormatException(s"Not a number: ${s}")
      i += 1
    if underscore then
      t.replace("_", "")
    else
      t

  private val textExponent = "[eE]([+-]?[0-9]+)$".r.unanchored

  /** The exact number of a text; DuckDB reads its exponent as a 16-bit integer */
  private def exactText(t: String): JBigDecimal =
    t match
      case textExponent(e) if !BigInt(e.stripPrefix("+")).isValidShort =>
        throw NumberFormatException(s"The exponent of ${t} is out of range")
      case _ =>
        JBigDecimal(t)

  def toBigDecimal(v: Any): JBigDecimal =
    v match
      case b: JBigDecimal =>
        b
      case i: Int =>
        JBigDecimal.valueOf(i.toLong)
      case l: Long =>
        JBigDecimal.valueOf(l)
      case d: Double if d.isNaN || d.isInfinite =>
        throw castError(d, "decimal")
      case d: Double =>
        JBigDecimal(java.lang.Double.toString(d))
      case s: String =>
        try
          exactText(numberText(s))
        catch
          case _: NumberFormatException =>
            throw castError(s, "decimal")
      case b: BigDecimal =>
        b.bigDecimal
      case b: BigInt =>
        JBigDecimal(b.bigInteger)
      case b: Boolean =>
        if b then
          JBigDecimal.ONE
        else
          JBigDecimal.ZERO
      case other =>
        throw castError(other, "decimal")

  /** 10^i as the nearest double, for each scale of a DECIMAL. Up to 10^22 it is exact */
  private[engine] val DoublePow10: Array[Double] = Array.tabulate(39)(i => s"1e${i}".toDouble)

  /** A double as a DECIMAL of this scale: DuckDB rounds the product with 10^scale, a double too */
  private def doubleToDecimal(d: Double, scale: Int): JBigDecimal =
    val scaled = d * DoublePow10(scale)
    if scaled.isNaN || scaled.isInfinite then
      throw castError(d, "decimal")
    val abs = math.abs(scaled)
    if abs < (1L << 53) then
      // The fraction is exact here, as adding 0.5 wouldn't be
      val whole   = abs.toLong
      val rounded =
        if abs - whole >= 0.5 then
          whole + 1
        else
          whole
      JBigDecimal.valueOf(
        if scaled < 0 then
          -rounded
        else
          rounded
        ,
        scale
      )
    else
      JBigDecimal(JBigDecimal(scaled).toBigInteger, scale)

  def rescale(v: JBigDecimal, scale: Int): JBigDecimal =
    if v.scale() == scale then
      v
    else
      v.setScale(scale, RoundingMode.HALF_UP)

  def toStr(v: Any): String =
    v match
      case s: String =>
        s
      case d: Double =>
        formatDouble(d)
      case b: JBigDecimal =>
        b.toPlainString
      case xs: Seq[?] =>
        listText(xs)
      case xs: Array[?] =>
        listText(xs.toSeq)
      case other =>
        other.toString

  /** A list as DuckDB prints it: `[1, NULL, 'a,b', c]` */
  def listText(xs: Seq[?]): String = xs.map(elementText).mkString("[", ", ", "]")

  /** A list of elements of type `e` as DuckDB prints it: dates as dates, not days */
  private def typedListText(v: Any, e: PType): String =
    v match
      case xs: Seq[?] =>
        xs.map(nestedText(_, e)).mkString("[", ", ", "]")
      case xs: Array[?] =>
        typedListText(xs.toSeq, e)
      case other =>
        toStr(other)

  private def elementText(v: Any): String =
    v match
      case null =>
        "NULL"
      case s: String =>
        nestedString(s)
      case b: Blob =>
        nestedString(b.toString)
      case other =>
        untypedText(other)

  /** A value of no static type as text, such as a list element */
  def untypedText(v: Any): String =
    v match
      // Before Double: on Scala.js an integer also matches Double
      case i: Int =>
        i.toString
      case other =>
        toStr(other)

  /** An element of a list of `t` as text without quotes, as a list joined to text holds it */
  def joinedText(x: Any, t: PType): String =
    x match
      // On Scala.js, a whole double looks like an integer without its type
      case d: Double if t == PType.Float64 =>
        formatDouble(d)
      case _ if isTemporalOf(x, t) || t.isNested && t != PType.AnyT =>
        toStr(x, t)
      case _ =>
        untypedText(x)

  /** A string in a list, quoted as DuckDB does only when it would read as something else */
  private def nestedString(s: String): String =
    val needsQuotes =
      s.isEmpty || s.head.isWhitespace || s.last.isWhitespace || s.equalsIgnoreCase("null") ||
        s.exists(c => ",[]{}()'\":=\\".indexOf(c) >= 0)
    if needsQuotes then
      s"'${s.replace("\\", "\\\\").replace("'", "\\'")}'"
    else
      s

  /**
    * Format a value of a known engine type as a string. Use this over [[toStr]] when the type is
    * known: on Scala.js an integer is a JS number that also matches `Double`, so the untyped
    * [[toStr]] would format integer 1 as "1.0".
    */
  def toStr(v: Any, ptype: PType): String =
    ptype match
      case PType.Int32 =>
        v.asInstanceOf[Int].toString
      case PType.Int64 =>
        v.asInstanceOf[Long].toString
      case PType.Date =>
        infinityText(v.asInstanceOf[Int].toLong, Int.MaxValue).getOrElse(
          formatDate(v.asInstanceOf[Int])
        )
      case PType.Timestamp =>
        infinityText(v.asInstanceOf[Long], Long.MaxValue).getOrElse(
          formatTimestamp(v.asInstanceOf[Long])
        )
      case PType.TimestampTz =>
        infinityText(v.asInstanceOf[Long], Long.MaxValue).getOrElse(
          formatTimestampTz(v.asInstanceOf[Long])
        )
      case PType.TimeT =>
        formatTime(v.asInstanceOf[Long])
      case PType.ListT(e) =>
        typedListText(v, e)
      case PType.StructT(fields) =>
        v match
          case m: Map[?, ?] =>
            val src = m.asInstanceOf[Map[Any, Any]]
            fields
              .map((n, t) =>
                s"'${n.replace("\\", "\\\\").replace("'", "\\'")}': ${nestedText(
                    src.getOrElse(n, null),
                    t
                  )}"
              )
              .mkString("{", ", ", "}")
          case other =>
            toStr(other)
      case PType.MapT(kt, vt) =>
        v match
          case m: Map[?, ?] =>
            m.map((k, x) => s"${nestedText(k, kt)}=${nestedText(x, vt)}").mkString("{", ", ", "}")
          case other =>
            toStr(other)
      case _ =>
        toStr(v)

  /** A value of type `t` inside a list, struct, or map, as DuckDB prints it */
  private def nestedText(x: Any, t: PType): String =
    x match
      case null =>
        "NULL"
      case s: String =>
        nestedString(s)
      case b: Blob =>
        nestedString(b.toString)
      case _ if isTemporalOf(x, t) =>
        nestedString(toStr(x, t))
      case _ =>
        joinedText(x, t)

  /** Whether `v` of type `t` holds a struct or map whose kind is unknown, which prints by kind */
  private def hasUntypedMap(v: Any, t: PType): Boolean =
    (v, t) match
      case (_: Map[?, ?], PType.AnyT) =>
        true
      case (xs: Seq[?], PType.ListT(e)) =>
        xs.exists(hasUntypedMap(_, e))
      case (xs: Seq[?], _) =>
        xs.exists(hasUntypedMap(_, PType.AnyT))
      case (m: Map[?, ?], PType.StructT(fields)) =>
        val src = m.asInstanceOf[Map[Any, Any]]
        fields.exists((n, ft) => hasUntypedMap(src.getOrElse(n, null), ft))
      case (m: Map[?, ?], PType.MapT(kt, vt)) =>
        m.exists((k, x) => hasUntypedMap(k, kt) || hasUntypedMap(x, vt))
      case _ =>
        false

  /** Text as a double, reading DuckDB's `inf`, `infinity`, and `nan` with any case and sign */
  def parseDouble(s: String): Double =
    val t = s.trim
    // DuckDB reads an optional + and then an optional -: '+-1' is -1, '-+1' fails
    val plus =
      if t.startsWith("+") then
        1
      else
        0
    val neg = t.startsWith("-", plus)
    val off =
      if neg then
        plus + 1
      else
        plus
    def is(word: String): Boolean =
      t.length - off == word.length && t.regionMatches(true, off, word, 0, word.length)
    if is("inf") || is("infinity") then
      if neg then
        Double.NegativeInfinity
      else
        Double.PositiveInfinity
    else if is("nan") then
      Double.NaN
    else
      try
        val number = numberText(t)
        if plus == 1 && neg then
          number.substring(1).toDouble
        else
          number.toDouble
      catch
        case _: NumberFormatException =>
          throw castError(s, "double")

  end parseDouble

  def formatDouble(d: Double): String =
    if d.isNaN then
      "nan"
    else if d.isInfinite then
      if d > 0 then
        "inf"
      else
        "-inf"
    else if d == 0 then
      // Keeps the sign of -0.0, as DuckDB prints it
      if 1 / d < 0 then
        "-0.0"
      else
        "0.0"
    else if d == math.rint(d) && math.abs(d) < 1e15 then
      s"${d.toLong}.0"
    else
      val text = java.lang.Double.toString(d)
      val abs  = math.abs(d)
      if abs >= 1e-4 && abs < 1e16 && text.indexOf('.') >= 0 && text.indexOf('E') < 0 &&
        text.indexOf('e') < 0
      then
        text
      else
        formatDoubleText(d, text)

  /** DuckDB's form of `text`, the digits of `d`: fixed from 1e-4 to below 1e16, else 1e-07 */
  private def formatDoubleText(d: Double, text: String): String =
    val b   = JBigDecimal(text).stripTrailingZeros()
    val exp = b.precision - b.scale - 1
    if exp >= -4 && exp < 16 then
      val t = b.toPlainString
      if t.contains('.') then
        t
      else
        s"${t}.0"
    else
      val digits   = b.unscaledValue.abs.toString
      val mantissa =
        if digits.length == 1 then
          digits
        else
          s"${digits.head}.${digits.tail}"
      val sign =
        if d < 0 then
          "-"
        else
          ""
      val expSign =
        if exp < 0 then
          "-"
        else
          "+"
      val expText = math.abs(exp).toString
      val padded  =
        if expText.length < 2 then
          s"0${expText}"
        else
          expText
      s"${sign}${mantissa}e${expSign}${padded}"
    end if

  end formatDoubleText

  /** Convert an engine value of type `from` into type `to` (SQL CAST semantics) */
  def cast(v: Any, from: PType, to: PType): Any =
    if v == null then
      null
    else if from == to then
      v
    // DuckDB casts a TIME only to text
    else if from == PType.TimeT &&
      (to.isNumeric || to == PType.Bool || to == PType.Date || to.isTimestamp)
    then
      throw castError(v, to.name)
    else
      to match
        case PType.ListT(e) =>
          val f =
            from match
              case PType.ListT(x) =>
                x
              case _ =>
                PType.AnyT
          v match
            case xs: Seq[?] if f != PType.AnyT =>
              xs.map(cast(_, f, e))
            case _ =>
              v
        // A struct of fewer fields gains the others as NULL, as DuckDB widens structs. Values of
        // a struct with a field the target lacks stay as they are
        case to: PType.StructT =>
          (v, from) match
            case (m: Map[?, ?], PType.StructT(ff)) if ff.forall((n, _) => to.field(n).isDefined) =>
              val src = m.asInstanceOf[Map[Any, Any]]
              val st  = PType.StructT(ff)
              scala
                .collection
                .immutable
                .ListMap
                .from(
                  to.fields
                    .map((n, t) =>
                      st.field(n) match
                        case Some((sn, sft)) =>
                          n -> cast(src.getOrElse(sn, null), sft, t)
                        case None =>
                          n -> null
                    )
                )
            case _ =>
              v
        case PType.MapT(kt, vt) =>
          (v, from) match
            case (m: Map[?, ?], PType.MapT(fk, fv)) =>
              scala
                .collection
                .immutable
                .VectorMap
                .from(m.iterator.map((k, x) => cast(k, fk, kt) -> cast(x, fv, vt)))
            case _ =>
              v
        case PType.Bool =>
          toBoolean(v)
        case PType.Int32 =>
          from match
            case PType.Float64 | _: PType.Decimal =>
              toInt(toLong(v))
            case _ =>
              toInt(v)
        case PType.Int64 =>
          toLong(v)
        case PType.Float64 =>
          toDouble(v)
        case d: PType.Decimal =>
          if v == true && d.precision == d.scale then
            throw castError(v, d.toString)
          v match
            case x: Double =>
              doubleToDecimal(x, d.scale)
            case _ =>
              rescale(toBigDecimal(v), d.scale)
        case PType.Str =>
          if hasUntypedMap(v, from) then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                "A cast of a struct or map of unknown type to text is not supported by the " +
                  "wvlet engine yet"
              )
          toStr(v, from)
        case PType.Date =>
          from match
            case PType.Str =>
              parseDate(v.asInstanceOf[String])
            case PType.Timestamp | PType.TimestampTz =>
              timestampToDate(v.asInstanceOf[Long])
            case _ =>
              throw castError(v, "date")
        case PType.Timestamp =>
          from match
            case PType.Str =>
              parseTimestamp(v.asInstanceOf[String])
            case PType.Date =>
              dateToTimestamp(v.asInstanceOf[Int])
            // The session time zone is UTC: the wall-clock time of an instant has the same micros
            case PType.TimestampTz =>
              v
            case _ =>
              throw castError(v, "timestamp")
        case PType.TimestampTz =>
          from match
            case PType.Str =>
              parseTimestampTz(v.asInstanceOf[String])
            case PType.Date =>
              dateToTimestamp(v.asInstanceOf[Int])
            case PType.Timestamp =>
              v
            case _ =>
              throw castError(v, "timestamp with time zone")
        case PType.TimeT =>
          from match
            case PType.Str =>
              parseTimeOfDay(v.asInstanceOf[String])
            case PType.Timestamp =>
              val micros = v.asInstanceOf[Long]
              if infinityText(micros, Long.MaxValue).isDefined then
                throw castError(v, "time")
              Math.floorMod(micros, MicrosPerDay)
            case _ =>
              throw castError(v, "time")
        case PType.IntervalT =>
          from match
            case PType.Str =>
              Interval.parse(v.asInstanceOf[String])
            case _ =>
              throw castError(v, "interval")
        case PType.BinaryT =>
          from match
            case PType.Str =>
              Blob.parseEscaped(v.asInstanceOf[String])
            case _ =>
              throw castError(v, "blob")
        case _ =>
          v

  private def castError(v: Any, tpe: String) = StatusCode
    .INVALID_ARGUMENT
    .newException(s"Could not convert '${v}' to ${tpe}")

  // --- calendar ---------------------------------------------------------------------------

  final val MicrosPerSecond = 1000000L
  final val MicrosPerDay    = 86400L * MicrosPerSecond

  /** Days since 1970-01-01 of a proleptic Gregorian date */
  def daysFromCivil(y0: Int, m: Int, d: Int): Int =
    val y =
      if m <= 2 then
        y0 - 1
      else
        y0
    val era =
      (
        if y >= 0 then
          y
        else
          y - 399
      ) / 400
    val yoe = y - era * 400
    val mp  = (m + 9) % 12
    val doy = (153 * mp + 2) / 5 + d - 1
    val doe = yoe * 365 + yoe / 4 - yoe / 100 + doy
    era * 146097 + doe - 719468

  /** (year, month, day) of days since 1970-01-01 */
  def civilFromDays(days: Int): (Int, Int, Int) =
    // In Long: the shift past 719468 days overflows an Int near DuckDB's infinite dates
    val z   = days.toLong + 719468
    val era =
      (
        if z >= 0 then
          z
        else
          z - 146096
      ) / 146097
    val doe = z - era * 146097
    val yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
    val y   = yoe + era * 400
    val doy = doe - (365 * yoe + yoe / 4 - yoe / 100)
    val mp  = (5 * doy + 2) / 153
    val d   = doy - (153 * mp + 2) / 5 + 1
    val m   =
      if mp < 10 then
        mp + 3
      else
        mp - 9
    (
      (
        if m <= 2 then
          y + 1
        else
          y
      ).toInt,
      m.toInt,
      d.toInt
    )

  end civilFromDays

  def isLeapYear(y: Int): Boolean = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0

  def daysInMonth(y: Int, m: Int): Int =
    m match
      case 2 =>
        if isLeapYear(y) then
          29
        else
          28
      case 4 | 6 | 9 | 11 =>
        30
      case _ =>
        31

  /** DuckDB's timestamp range: 290309-12-22 (BC) to 294247-01-10 04:00:54.775806 */
  val MinTimestampMicros: Long = -9223372022400000000L
  val MaxTimestampMicros: Long = 9223372036854775806L

  /** DuckDB's finite dates, 5877642-06-25 (BC) to 5881580-07-10: the next ones are infinite */
  private val MaxDateDays = Int.MaxValue - 1

  /** `days + n`, failing past DuckDB's range of dates. An infinite date stays infinite */
  def addDays(days: Int, n: Long): Int =
    if days.toLong.abs > MaxDateDays then
      days
    else
      // A sum past 64 bits is far out of the range too
      val sum = days + math.max(-(1L << 33), math.min(1L << 33, n))
      if sum.abs > MaxDateDays then
        throw StatusCode.INVALID_ARGUMENT.newException("Date out of range")
      sum.toInt

  /** The days of a date that the calendar has, as `make_date` takes it */
  def checkedDaysFromCivil(y: Long, m: Long, d: Long): Int =
    def invalid =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Date out of range: ${y}-${m}-${d}")
    if y < -5881580L || y > 5881580L || m < 1 || m > 12 || d < 1 ||
      d > daysInMonth(y.toInt, m.toInt)
    then
      invalid
    val days = daysFromCivil(y.toInt, m.toInt, d.toInt)
    // The sum of days wraps around in the last years of the range
    if days.toLong.abs > MaxDateDays || (days < 0) != (y < 1970) then
      invalid
    days

  /** Add months to a date, clamping the day to the end of the target month */
  def addMonths(days: Int, months: Int): Int =
    val (y, m, d) = civilFromDays(days)
    val total     = y.toLong * 12 + (m - 1) + months
    val ny        = Math.floorDiv(total, 12L)
    if ny > 294247L || ny < -290308L then
      throw StatusCode.INVALID_ARGUMENT.newException("Date out of range")
    val nm = Math.floorMod(total, 12L).toInt + 1
    daysFromCivil(ny.toInt, nm, math.min(d, daysInMonth(ny.toInt, nm)))

  def addMonthsToTimestamp(micros: Long, months: Int): Long =
    val day  = Math.floorDiv(micros, MicrosPerDay)
    val rest = Math.floorMod(micros, MicrosPerDay)
    addDaysAndMicros(0L, addMonths(day.toInt, months), rest)

  /** Fail on a timestamp past DuckDB's range, as DuckDB does, instead of wrapping around */
  def checkTimestamp(micros: Long): Long =
    if micros < MinTimestampMicros || micros > MaxTimestampMicros then
      throw StatusCode.INVALID_ARGUMENT.newException("Date and time not in timestamp range")
    micros

  /** The midnight of a date, where an infinite date is an infinite timestamp */
  private[engine] def dateToTimestamp(days: Int): Long =
    if days == Int.MaxValue then
      Long.MaxValue
    else if days == -Int.MaxValue then
      -Long.MaxValue
    else
      addDaysAndMicros(0L, days, 0L)

  private[engine] def timestampToDate(micros: Long): Int =
    if micros == Long.MaxValue then
      Int.MaxValue
    else if micros == -Long.MaxValue then
      -Int.MaxValue
    else
      Math.floorDiv(micros, MicrosPerDay).toInt

  /** `micros + days + extra`, failing past DuckDB's timestamp range */
  def addDaysAndMicros(micros: Long, days: Long, extra: Long): Long =
    try
      checkTimestamp(
        Math.addExact(Math.addExact(micros, Math.multiplyExact(days, MicrosPerDay)), extra)
      )
    catch
      case _: ArithmeticException =>
        throw StatusCode.INVALID_ARGUMENT.newException("Date and time not in timestamp range")

  /** `v` with leading zeros up to `width` digits */
  private[engine] def pad(v: Int, width: Int): String =
    val s = v.toString
    if s.length >= width then
      s
    else
      ("0" * (width - s.length)) + s

  private[engine] def isInfinite(micros: Long): Boolean =
    micros == Long.MaxValue || micros == -Long.MaxValue

  /** Whether `days` is one of DuckDB's infinite dates */
  private[engine] def isInfiniteDate(days: Int): Boolean =
    days == Int.MaxValue || days == -Int.MaxValue

  /**
    * The microseconds of a TIMESTAMP(NANOS) value, rounded down. DuckDB's infinite ones are the
    * largest number of nanoseconds and its negation
    */
  private[engine] def nanosToMicros(nanos: Long): Long =
    if isInfinite(nanos) then
      nanos
    else
      Math.floorDiv(nanos, 1000L)

  /** The microseconds of a TIMESTAMP(MILLIS) value, whose infinite ones are as of NANOS */
  private[engine] def millisToMicros(millis: Long): Long =
    if isInfinite(millis) then
      millis
    else
      millis * 1000L

  // The infinite values of TIMESTAMP(NANOS) and TIMESTAMP(MILLIS) as instants
  private val InfiniteNanos          = java.time.Instant.ofEpochSecond(0L, Long.MaxValue)
  private val NegativeInfiniteNanos  = java.time.Instant.ofEpochSecond(0L, -Long.MaxValue)
  private val InfiniteMillis         = java.time.Instant.ofEpochMilli(Long.MaxValue)
  private val NegativeInfiniteMillis = java.time.Instant.ofEpochMilli(-Long.MaxValue)

  /** The microseconds of a timestamp of a file, rounded down */
  private[engine] def instantToMicros(t: java.time.Instant): Long =
    if t == InfiniteNanos || t == InfiniteMillis then
      Long.MaxValue
    else if t == NegativeInfiniteNanos || t == NegativeInfiniteMillis then
      -Long.MaxValue
    else
      t.getEpochSecond * MicrosPerSecond + t.getNano / 1000

  /** Whether `v`, a value of type `t`, is an infinite date or timestamp */
  private[engine] def isInfiniteTime(t: PType, v: Any): Boolean =
    v match
      case days: Int =>
        t == PType.Date && isInfiniteDate(days)
      case micros: Long =>
        (t == PType.Timestamp || t == PType.TimestampTz) && isInfinite(micros)
      case _ =>
        false

  /**
    * DuckDB's text of its infinite dates and timestamps, which it stores as the largest value of
    * the type and its negation (Parquet files keep them so)
    */
  private def infinityText(v: Long, max: Long): Option[String] =
    if v == max then
      Some("infinity")
    else if v == -max then
      Some("-infinity")
    else
      None

  def formatDate(days: Int): String =
    val (y, m, d) = civilFromDays(days)
    s"${pad(y, 4)}-${pad(m, 2)}-${pad(d, 2)}"

  def formatTimestamp(micros: Long): String =
    val day  = Math.floorDiv(micros, MicrosPerDay)
    val rest = Math.floorMod(micros, MicrosPerDay)
    s"${formatDate(day.toInt)} ${formatTime(rest)}"

  /** A time of day (TIME) as DuckDB prints it: `10:20:30`, `10:20:30.5`, up to `24:00:00` */
  def formatTime(micros: Long): String =
    val secs = micros / MicrosPerSecond
    val frac = micros % MicrosPerSecond
    val h    = pad((secs / 3600).toInt, 2)
    val m    = pad((secs % 3600 / 60).toInt, 2)
    val base = s"${h}:${m}:${pad((secs % 60).toInt, 2)}"
    if frac == 0 then
      base
    else
      s"${base}.${pad(frac.toInt, 6).reverse.dropWhile(_ == '0').reverse}"

  /**
    * Parse a TIME string as DuckDB does: `h:m`, `h:m:s`, or `h:m:s.f` up to `24:00:00`, with a
    * trailing `:` or `.` allowed, and digits past the microseconds cut off. An offset (`Z`, `+05`,
    * `+05:30`, `-0530`, `+05:30:15`, under 16 hours) is read and dropped; a zone name or other text
    * after the time fails. Text that doesn't start with a time is read as a TIMESTAMP's
    */
  def parseTimeOfDay(s: String): Long =
    val t = s.strip
    if t.takeWhile(_ != ':').exists(c => !isAsciiDigit(c)) then
      Math.floorMod(parseFiniteTimestamp(t), MicrosPerDay)
    else
      def fail = castError(s, "time")
      val end  = t.indexWhere(c => !isAsciiDigit(c) && c != ':' && c != '.')
      val time =
        if end < 0 then
          t
        else
          t.substring(0, end)
      val rest =
        if end < 0 then
          ""
        else
          t.substring(end).strip
      if rest.nonEmpty && rest != "Z" then
        rest match
          case TimeOffset(hh, _, _) if hh.toInt < 16 =>
            ()
          case _ =>
            throw fail
      def number(part: String, empty: Boolean): Int =
        if part.isEmpty && empty then
          0
        else if part.isEmpty || part.length > 2 then
          throw fail
        else
          part.toInt
      val hms = time.split(":", -1)
      if hms.length < 2 || hms.length > 3 then
        throw fail
      val h                 = number(hms(0), empty = false)
      val m                 = number(hms(1), empty = hms.length == 2)
      val (sec, fracMicros) =
        if hms.length < 3 then
          (0, 0L)
        else
          hms(2).indexOf('.') match
            case -1 =>
              (number(hms(2), empty = true), 0L)
            case i =>
              val digits = hms(2).substring(i + 1)
              if digits.contains('.') then
                throw fail
              (number(hms(2).substring(0, i), empty = false), (digits + "000000").take(6).toLong)
      if m > 59 || sec > 59 || h > 24 ||
        h == 24 &&
        (m > 0 || sec > 0 || fracMicros > 0)
      then
        throw fail
      (h * 3600L + m * 60L + sec) * MicrosPerSecond + fracMicros
    end if

  end parseTimeOfDay

  // An offset after a time: +05, +05:30, -0530, +05:30:15
  private val TimeOffset = """[+-](\d{2})(:?\d{2})?(:?\d{2})?""".r

  // Of a timestamp also +9, which DuckDB doesn't read
  private val HourOffset = """[+-]\d""".r

  /** Format an instant in the session time zone, UTC, as DuckDB does (`2024-01-01 01:00:00+00`) */
  def formatTimestampTz(micros: Long): String = s"${formatTimestamp(micros)}+00"

  /**
    * Parse a DATE string as DuckDB does: the year, the month, and the day, with `-`, `/`, or a
    * space between them (the same one twice), and then nothing or a time after a space or `T`.
    * Years run from 1 to 294247. `infinity` and `-infinity` are the infinite dates
    */
  def parseDate(s: String): Int =
    val t        = s.trim
    val infinite = infinitySign(t)
    if infinite != 0 then
      infinite * Int.MaxValue
    else
      val (days, i) = datePrefix(s, t, "date")
      if i < t.length then
        if t(i) != ' ' && t(i) != 'T' then
          throw castError(s, "date")
        // The time must be well-formed, but doesn't change the date; DuckDB ignores the zone
        parseTime(s, t.substring(i + 1).trim, "date")
      days

  /** 1 for the text `infinity` in any case, -1 for `-infinity`, and 0 for another text */
  private[engine] def infinitySign(t: String): Int =
    if t.equalsIgnoreCase("infinity") then
      1
    else if t.equalsIgnoreCase("-infinity") then
      -1
    else
      0

  /** The days of the date at the start of `t`, and the index after it */
  private def datePrefix(s: String, t: String, tpe: String): (Int, Int) =
    var i                     = 0
    def fail                  = castError(s, tpe)
    def number(max: Int): Int =
      val start = i
      while i < t.length && i - start < max && isAsciiDigit(t(i)) do
        i += 1
      if i == start then
        throw fail
      t.substring(start, i).toInt
    // Negative years, BC dates, and years past those of timestamps aren't supported: their
    // date and timestamp arithmetic would overflow
    val year = number(6)
    if i >= t.length || (t(i) != '-' && t(i) != '/' && t(i) != ' ') then
      throw fail
    val sep = t(i)
    i += 1
    val month = number(2)
    if i >= t.length || t(i) != sep then
      throw fail
    i += 1
    val day = number(2)
    if year < 1 || year > 294247 || month < 1 || month > 12 || day < 1 ||
      day > daysInMonth(year, month)
    then
      throw fail
    (daysFromCivil(year, month, day), i)

  /**
    * Parse a TIMESTAMP string. A trailing zone (`Z`, `+09`, `+09:30`, `-0500`, or a zone name such
    * as `Asia/Tokyo`) is dropped, as DuckDB does for a cast to TIMESTAMP. `infinity` and
    * `-infinity` are the infinite timestamps
    */
  def parseTimestamp(s: String): Long =
    val infinite = infinitySign(s.trim)
    if infinite != 0 then
      infinite * Long.MaxValue
    else
      parseFiniteTimestamp(s)

  /** [[parseTimestamp]] for a caller that computes with the micros, which fails on `infinity` */
  private[engine] def parseFiniteTimestamp(s: String): Long =
    val (local, zone) = parseLocalTimestamp(s)
    // The zone is dropped, but it must still be an offset or a known zone name
    zone.foreach(checkZone)
    local

  private def checkZone(zone: String): Unit =
    if parseOffsetSeconds(zone).isEmpty then
      TimeZones.toInstant(0L, zone)

  /**
    * Parse a TIMESTAMP WITH TIME ZONE string: a trailing offset or zone name is applied, and a time
    * without one is in the session time zone, UTC. `infinity` and `-infinity` have no zone
    */
  def parseTimestampTz(s: String): Long =
    val infinite = infinitySign(s.trim)
    if infinite != 0 then
      infinite * Long.MaxValue
    else
      val (local, zone) = parseLocalTimestamp(s)
      zone match
        case None =>
          local
        case Some(z) =>
          parseOffsetSeconds(z) match
            case Some(sec) =>
              addDaysAndMicros(local, 0L, -sec * MicrosPerSecond)
            case None =>
              TimeZones.toInstant(local, z)

  /** A numeric UTC offset (`Z`, `+09`, `+0930`, `+09:30`, `-05`) in seconds */
  private def parseOffsetSeconds(z: String): Option[Long] =
    if z == "Z" || z == "z" then
      Some(0L)
    else if z.nonEmpty && (z.head == '+' || z.head == '-') then
      val sign =
        if z.head == '-' then
          -1L
        else
          1L
      if !TimeOffset.matches(z) && !HourOffset.matches(z) then
        throw castError(z, "time zone offset")
      val digits = z.tail.filter(_ != ':')
      val hh     = digits.take(2).toLong
      val mm     = (digits.slice(2, 4) + "00").take(2).toLong
      val ss     = (digits.slice(4, 6) + "00").take(2).toLong
      Some(sign * (hh * 3600L + mm * 60L + ss))
    else
      None

  /** The wall-clock micros of a timestamp string, and its zone suffix if any */
  private def parseLocalTimestamp(s: String): (Long, Option[String]) =
    val t         = s.trim
    val (days, i) = datePrefix(s, t, "timestamp")
    if i < t.length && t(i) != ' ' && t(i) != 'T' then
      throw castError(s, "timestamp")
    val (micros, zone) =
      if i == t.length then
        (0L, None)
      else
        parseTime(s, t.substring(i + 1).trim, "timestamp")
    // Past 294247-01-10 the micros don't fit a Long
    try
      (addDaysAndMicros(0L, days, micros), zone)
    catch
      case _: WvletLangException =>
        throw castError(s, "timestamp")

  end parseLocalTimestamp

  /**
    * The micros of a time of day (`h:m`, `h:m:s`, or `h:m:s.f`, up to `24:00:00`) and its zone
    * suffix if any
    */
  private def parseTime(s: String, text: String, tpe: String): (Long, Option[String]) =
    var time = text
    var zone = Option.empty[String]
    // A zone name after a space (e.g. `10:00:00 Asia/Tokyo` or `10:00:00 UTC`)
    val sp = time.indexOf(' ')
    if sp > 0 then
      zone = Some(time.substring(sp + 1).trim)
      time = time.substring(0, sp)
    else if time.endsWith("Z") || time.endsWith("z") then
      zone = Some("Z")
      time = time.dropRight(1)
    else
      val zoneIdx = time.indexWhere(c => c == '+' || c == '-')
      if zoneIdx > 0 then
        zone = Some(time.substring(zoneIdx))
        time = time.substring(0, zoneIdx)
    def fail                      = castError(s, tpe)
    def number(part: String): Int =
      if part.isEmpty || part.length > 2 || !part.forall(isAsciiDigit) then
        throw fail
      part.toInt
    val hms = time.split(":", -1)
    if hms.length < 2 || hms.length > 3 then
      throw fail
    val h   = number(hms(0))
    val m   = number(hms(1))
    val sec =
      if hms.length > 2 then
        hms(2)
      else
        "0"
    val (si, fracMicros) =
      sec.indexOf('.') match
        case -1 =>
          (number(sec), 0L)
        case i =>
          val digits = sec.substring(i + 1)
          if !digits.forall(isAsciiDigit) then
            throw fail
          (number(sec.substring(0, i)), (digits + "000000").take(6).toLong)
    if m > 59 || si > 59 || h > 24 ||
      h == 24 &&
      (m > 0 || si > 0 || fracMicros > 0)
    then
      throw fail
    ((h * 3600L + m * 60L + si) * MicrosPerSecond + fracMicros, zone)

  end parseTime

  private def isAsciiDigit(c: Char): Boolean = c >= '0' && c <= '9'

  // --- ordering ---------------------------------------------------------------------------

  /** Compare two non-null engine values of the same physical type */
  def compare(a: Any, b: Any): Int =
    (a, b) match
      case (x: Int, y: Int) =>
        Integer.compare(x, y)
      case (x: Long, y: Long) =>
        java.lang.Long.compare(x, y)
      case (x: Double, y: Double) =>
        Doubles.compare(x, y)
      case (x: String, y: String) =>
        x.compareTo(y)
      case (x: Boolean, y: Boolean) =>
        java.lang.Boolean.compare(x, y)
      case (x: JBigDecimal, y: JBigDecimal) =>
        x.compareTo(y)
      case (x: Interval, y: Interval) =>
        Interval.compare(x, y)
      case (x: Blob, y: Blob) =>
        x.compare(y)
      case (x: Int, y: Long) =>
        java.lang.Long.compare(x.toLong, y)
      case (x: Long, y: Int) =>
        java.lang.Long.compare(x, y.toLong)
      case (x, y) if isNumber(x) && isNumber(y) =>
        toBigDecimal(x).compareTo(toBigDecimal(y))
      case (x: Map[?, ?], y: Map[?, ?]) =>
        compare(x.toSeq.map((k, v) => Seq(k, v)), y.toSeq.map((k, v) => Seq(k, v)))
      case (x: Seq[?], y: Seq[?]) =>
        val it1 = x.iterator
        val it2 = y.iterator
        var c   = 0
        while c == 0 && it1.hasNext && it2.hasNext do
          val v1 = it1.next()
          val v2 = it2.next()
          c =
            if v1 == null && v2 == null then
              0
            else if v1 == null then
              1
            else if v2 == null then
              -1
            else
              compare(v1, v2)
        if c != 0 then
          c
        else
          java.lang.Boolean.compare(it1.hasNext, it2.hasNext)
      case _ =>
        a.toString.compareTo(b.toString)

  // A nested UBIGINT read from Parquet is a BigInt
  private def isNumber(x: Any): Boolean =
    x match
      case _: Int | _: Long | _: Double | _: JBigDecimal | _: BigInt =>
        true
      case _ =>
        false

  /**
    * Normalize an engine value into the value shape `TableRows` rows carry (the same shapes the
    * JDBC result path produces): integers as Long, decimals / dates / timestamps as strings
    */
  def toExternal(v: Any, ptype: PType): Any =
    if v == null then
      null
    else
      ptype match
        case PType.Int32 =>
          v.asInstanceOf[Int].toLong
        case PType.Date =>
          formatDate(v.asInstanceOf[Int])
        case PType.Timestamp =>
          formatTimestamp(v.asInstanceOf[Long])
        case PType.TimestampTz =>
          formatTimestampTz(v.asInstanceOf[Long])
        case PType.TimeT =>
          formatTime(v.asInstanceOf[Long])
        case _: PType.Decimal =>
          v.asInstanceOf[JBigDecimal].toPlainString
        case PType.IntervalT | PType.BinaryT =>
          v.toString
        case PType.ListT(e) =>
          v match
            case xs: Seq[?] =>
              xs.map(externalElement(_, e))
            case xs: Array[?] =>
              xs.toSeq.map(externalElement(_, e))
            case other =>
              externalNested(other)
        case PType.StructT(fields) =>
          v match
            case m: Map[?, ?] =>
              val src = m.asInstanceOf[Map[Any, Any]]
              scala
                .collection
                .immutable
                .ListMap
                .from(fields.map((n, t) => n -> externalElement(src.getOrElse(n, null), t)))
            case other =>
              externalNested(other)
        case PType.MapT(kt, vt) =>
          v match
            case m: Map[?, ?] =>
              m.map((k, x) => externalElement(k, kt) -> externalElement(x, vt))
            case other =>
              externalNested(other)
        case _ =>
          externalNested(v)

  /** Whether `x` is the day or microsecond number of a date or timestamp element */
  private def isTemporalOf(x: Any, e: PType): Boolean =
    (e, x) match
      case (PType.Date, _: Int) =>
        true
      case (PType.Timestamp | PType.TimestampTz | PType.TimeT, _: Long) =>
        true
      case _ =>
        false

  private def externalElement(x: Any, e: PType): Any =
    if x == null then
      null
    else if isTemporalOf(x, e) || e.isNested && e != PType.AnyT then
      toExternal(x, e)
    else
      externalNested(x)

  private def externalNested(v: Any): Any =
    v match
      case s: Seq[?] =>
        s.map(externalNested)
      case m: Map[?, ?] =>
        m.map((k, x) => externalNested(k) -> externalNested(x))
      case i: Int =>
        i.toLong
      case b: JBigDecimal =>
        b.toPlainString
      case other =>
        other

end ValueOps

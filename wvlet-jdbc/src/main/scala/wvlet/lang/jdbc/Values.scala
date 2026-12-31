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
package wvlet.lang.jdbc

import java.nio.charset.StandardCharsets.UTF_8
import java.sql.SQLException
import java.sql.Types
import java.util.Calendar
import scala.jdk.CollectionConverters.*

/**
  * Conversions of result values (`java.lang.Long`, `Double`, `Boolean`, `String`, `Seq`, `Map`;
  * decimals, dates, and timestamps as strings) to the values JDBC getters return
  */
private[jdbc] object Values:

  private def fail(v: Any, to: String): Nothing =
    throw SQLException(s"Cannot convert ${v} (${v.getClass.getSimpleName}) to ${to}", "22018")

  /** The value `getObject` returns for a column of `typeName` */
  def toObject(v: Any, typeName: String): AnyRef =
    if v == null then
      null
    else
      JdbcTypes.sqlType(typeName) match
        case Types.BOOLEAN =>
          java.lang.Boolean.valueOf(toBoolean(v))
        case Types.TINYINT =>
          java.lang.Byte.valueOf(toByte(v))
        case Types.SMALLINT =>
          java.lang.Short.valueOf(toShort(v))
        case Types.INTEGER =>
          java.lang.Integer.valueOf(toInt(v))
        case Types.BIGINT =>
          java.lang.Long.valueOf(toLong(v))
        case Types.REAL =>
          java.lang.Float.valueOf(toDouble(v).toFloat)
        case Types.DOUBLE =>
          java.lang.Double.valueOf(toDouble(v))
        case Types.DECIMAL =>
          toBigDecimal(v)
        case Types.DATE =>
          toDate(v)
        case Types.TIME =>
          toTime(v)
        case Types.TIMESTAMP =>
          toTimestamp(v)
        case Types.TIMESTAMP_WITH_TIMEZONE =>
          toOffsetDateTime(v)
        case Types.VARCHAR =>
          toStringValue(v)
        case _ =>
          toJava(v)

  /** Scala collections as Java ones, so tools can show them */
  def toJava(v: Any): AnyRef =
    v match
      case null =>
        null
      case s: Seq[?] =>
        s.map(toJava).asJava
      case m: Map[?, ?] =>
        m.map((k, x) => toJava(k) -> toJava(x)).asJava
      case other =>
        other.asInstanceOf[AnyRef]

  def toStringValue(v: Any): String =
    v match
      case null =>
        null
      case s: String =>
        s
      case b: Array[Byte] =>
        String(b, java.nio.charset.StandardCharsets.UTF_8)
      case s: (Seq[?] | Map[?, ?]) =>
        toJava(s).toString
      case other =>
        other.toString

  def toBoolean(v: Any): Boolean =
    v match
      case b: java.lang.Boolean =>
        b
      case n: java.lang.Number =>
        n.longValue != 0
      case s: String =>
        s.trim.toLowerCase match
          case "true" | "t" | "1" | "yes" =>
            true
          case "false" | "f" | "0" | "no" =>
            false
          case _ =>
            fail(v, "boolean")
      case _ =>
        fail(v, "boolean")

  def toByte(v: Any): Byte   = toInteger(v, Byte.MinValue, Byte.MaxValue, "byte").toByte
  def toShort(v: Any): Short = toInteger(v, Short.MinValue, Short.MaxValue, "short").toShort
  def toInt(v: Any): Int     = toInteger(v, Int.MinValue, Int.MaxValue, "int").toInt
  def toLong(v: Any): Long   = toInteger(v, Long.MinValue, Long.MaxValue, "long")

  // Drops a fraction, but fails for a value out of range
  private def toInteger(v: Any, min: Long, max: Long, to: String): Long =
    def outOfRange: Nothing = throw SQLException(s"${v} is out of the range of ${to}", "22003")
    def whole(d: java.math.BigDecimal): Long =
      // Before toBigInteger, which writes out all digits of 1e1000000
      if d.precision.toLong - d.scale > 19 then
        outOfRange
      val i = d.toBigInteger
      if i.bitLength > 63 then
        outOfRange
      i.longValue
    val n: Long =
      v match
        case d: java.math.BigDecimal =>
          whole(d)
        case d: (java.lang.Double | java.lang.Float) =>
          if d.doubleValue.isNaN || d.doubleValue.isInfinite then
            outOfRange
          whole(java.math.BigDecimal(d.doubleValue))
        case n: java.lang.Number =>
          n.longValue
        case b: java.lang.Boolean =>
          if b then
            1L
          else
            0L
        case s: String =>
          s.trim.toLongOption.getOrElse(whole(toBigDecimal(s)))
        case _ =>
          fail(v, to)
    if n < min || n > max then
      outOfRange
    n

  end toInteger

  def toDouble(v: Any): Double =
    v match
      case n: java.lang.Number =>
        n.doubleValue
      case s: String =>
        s.trim.toDoubleOption.getOrElse(fail(v, "double"))
      case _ =>
        fail(v, "double")

  def toBigDecimal(v: Any): java.math.BigDecimal =
    v match
      case d: java.math.BigDecimal =>
        d
      case n: (java.lang.Long | java.lang.Integer | java.lang.Short | java.lang.Byte) =>
        java.math.BigDecimal.valueOf(n.longValue)
      case n: java.lang.Number =>
        java.math.BigDecimal.valueOf(n.doubleValue)
      case s: String =>
        try
          java.math.BigDecimal(s.trim)
        catch
          case _: NumberFormatException =>
            fail(v, "decimal")
      case _ =>
        fail(v, "decimal")

  def toDate(v: Any): java.sql.Date =
    v match
      case d: java.sql.Date =>
        d
      case s: String =>
        try
          java.sql.Date.valueOf(s.trim.take(10))
        catch
          case _: IllegalArgumentException =>
            fail(v, "date")
      case _ =>
        fail(v, "date")

  def toTime(v: Any): java.sql.Time =
    v match
      case t: java.sql.Time =>
        t
      case s: String =>
        try
          java.sql.Time.valueOf(java.time.LocalTime.parse(s.trim))
        catch
          case _: java.time.format.DateTimeParseException =>
            fail(v, "time")
      case _ =>
        fail(v, "time")

  def toTimestamp(v: Any): java.sql.Timestamp =
    v match
      case t: java.sql.Timestamp =>
        t
      case s: String =>
        val text = s.trim
        if text.length == 10 then
          java.sql.Timestamp.valueOf(s"${text} 00:00:00")
        else
          try
            java.sql.Timestamp.valueOf(text.replace('T', ' '))
          catch
            case _: IllegalArgumentException =>
              java.sql.Timestamp.from(toOffsetDateTime(text).toInstant)
      case _ =>
        fail(v, "timestamp")

  /** The local date and time in a text without a zone; None for other values */
  private def localDateTimeOf(v: Any): Option[java.time.LocalDateTime] =
    v match
      case s: String =>
        val iso = s.trim.replaceFirst(" ", "T")
        try
          Some(
            if iso.length == 10 then
              java.time.LocalDate.parse(iso).atStartOfDay
            else
              java.time.LocalDateTime.parse(iso)
          )
        catch
          case _: java.time.format.DateTimeParseException =>
            None
      case _ =>
        None

  def toLocalDateTime(v: Any): java.time.LocalDateTime =
    // Not through a Timestamp, which can't hold the hour that the JVM's zone skips
    localDateTimeOf(v).getOrElse(toTimestamp(v).toLocalDateTime)

  /** Like [[toTimestamp]], but a value without a zone is a local time in the zone of `cal` */
  def toTimestamp(v: Any, cal: Calendar): java.sql.Timestamp =
    localDateTimeOf(v).filter(_ => cal != null) match
      case Some(t) =>
        val ts = java.sql.Timestamp(millisIn(cal, t))
        ts.setNanos(t.getNano)
        ts
      case None =>
        toTimestamp(v)

  /** Midnight of the date in the zone of `cal` */
  def toDate(v: Any, cal: Calendar): java.sql.Date =
    val d = toDate(v)
    if cal == null then
      d
    else
      java.sql.Date(millisIn(cal, d.toLocalDate.atStartOfDay))

  /** The time of 1970-01-01 in the zone of `cal` */
  def toTime(v: Any, cal: Calendar): java.sql.Time =
    val t = toTime(v)
    if cal == null then
      t
    else
      java.sql.Time(millisIn(cal, t.toLocalTime.atDate(java.time.LocalDate.EPOCH)))

  // The epoch millis of the seconds of a local time in the zone of `cal`, which stays unchanged
  private def millisIn(cal: Calendar, t: java.time.LocalDateTime): Long =
    val c = cal.clone().asInstanceOf[Calendar]
    c.clear()
    c.set(t.getYear, t.getMonthValue - 1, t.getDayOfMonth, t.getHour, t.getMinute, t.getSecond)
    c.getTimeInMillis

  /** The local date and time of an instant in the zone of `cal`, to bind as a parameter */
  def localTimeIn(cal: Calendar, d: java.util.Date): java.time.LocalDateTime =
    val c = cal.clone().asInstanceOf[Calendar]
    c.setTimeInMillis(d.getTime)
    val nanos =
      d match
        case t: java.sql.Timestamp =>
          t.getNanos
        case _ =>
          0
    java
      .time
      .LocalDateTime
      .of(
        c.get(Calendar.YEAR),
        c.get(Calendar.MONTH) + 1,
        c.get(Calendar.DAY_OF_MONTH),
        c.get(Calendar.HOUR_OF_DAY),
        c.get(Calendar.MINUTE),
        c.get(Calendar.SECOND),
        nanos
      )

  def toOffsetDateTime(v: Any): java.time.OffsetDateTime =
    v match
      case t: java.time.OffsetDateTime =>
        t
      case s: String =>
        // e.g. 2024-01-01 00:00:00+09:00 or 2024-01-01 00:00:00 UTC
        val iso = s.trim.replaceFirst(" ", "T").replace(" UTC", "Z").replace(" ", "")
        try
          java.time.OffsetDateTime.parse(iso)
        catch
          case _: java.time.format.DateTimeParseException =>
            try
              java.time.ZonedDateTime.parse(iso).toOffsetDateTime
            catch
              case _: java.time.format.DateTimeParseException =>
                try
                  java.time.LocalDateTime.parse(iso).atOffset(java.time.ZoneOffset.UTC)
                catch
                  case _: java.time.format.DateTimeParseException =>
                    fail(v, "timestamp with time zone")
      case _ =>
        fail(v, "timestamp with time zone")

  /**
    * The bytes of a binary value, whose text writes some of them as `\xAB`, or of a text's UTF-8
    */
  def toBytes(v: Any, typeName: String): Array[Byte] =
    v match
      case b: Array[Byte] =>
        b
      case s: String if JdbcTypes.sqlType(typeName) == Types.VARBINARY =>
        val escape = java.util.regex.Pattern.compile("\\\\x([0-9A-Fa-f]{2})").matcher(s)
        val out    = java.io.ByteArrayOutputStream(s.length)
        var last   = 0
        while escape.find() do
          out.writeBytes(s.substring(last, escape.start()).getBytes(UTF_8))
          out.write(Integer.parseInt(escape.group(1), 16))
          last = escape.end()
        out.writeBytes(s.substring(last).getBytes(UTF_8))
        out.toByteArray
      case s: String =>
        s.getBytes(UTF_8)
      case _ =>
        fail(v, "bytes")

  /** `getObject(column, type)`: the value as an instance of `type` */
  def as[T](v: Any, typeName: String, tpe: Class[T]): T =
    val out: Any =
      if v == null then
        null
      else if tpe == classOf[String] then
        toStringValue(v)
      else if tpe == classOf[java.lang.Long] then
        java.lang.Long.valueOf(toLong(v))
      else if tpe == classOf[java.lang.Integer] then
        java.lang.Integer.valueOf(toInt(v))
      else if tpe == classOf[java.lang.Short] then
        java.lang.Short.valueOf(toShort(v))
      else if tpe == classOf[java.lang.Byte] then
        java.lang.Byte.valueOf(toByte(v))
      else if tpe == classOf[java.lang.Double] then
        java.lang.Double.valueOf(toDouble(v))
      else if tpe == classOf[java.lang.Float] then
        java.lang.Float.valueOf(toDouble(v).toFloat)
      else if tpe == classOf[java.lang.Boolean] then
        java.lang.Boolean.valueOf(toBoolean(v))
      else if tpe == classOf[java.math.BigDecimal] then
        toBigDecimal(v)
      else if tpe == classOf[java.sql.Date] then
        toDate(v)
      else if tpe == classOf[java.sql.Time] then
        toTime(v)
      else if tpe == classOf[java.sql.Timestamp] then
        toTimestamp(v)
      else if tpe == classOf[java.time.LocalDate] then
        toDate(v).toLocalDate
      else if tpe == classOf[java.time.LocalDateTime] then
        toLocalDateTime(v)
      else if tpe == classOf[java.time.OffsetDateTime] then
        toOffsetDateTime(v)
      else if tpe == classOf[Array[Byte]] then
        toBytes(v, typeName)
      else
        val o = toObject(v, typeName)
        if tpe.isInstance(o) then
          o
        else
          fail(v, tpe.getName)
    tpe.cast(out)

  end as

end Values

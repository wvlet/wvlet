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
package wvlet.lang.connector.codec

import java.sql.ResultSet
import java.sql.ResultSetMetaData
import java.sql.Types
import java.time.DateTimeException
import java.time.LocalDate
import java.time.LocalDateTime
import java.time.LocalTime
import java.time.OffsetTime
import java.time.ZoneOffset

/**
  * The dates and times of DuckDB's JDBC driver as DuckDB prints them, except that a timestamp
  * always has a fraction, as `java.sql.Timestamp` prints it. The classes of `java.sql` can't hold
  * them all: a timestamp without a zone may not exist in the zone of the JVM, and a time has no
  * fraction there
  */
object DuckDBValueText:

  /** Whether the driver is DuckDB's. By name, as the driver may not be on the class path */
  def reads(rs: ResultSet): Boolean = rs.getClass.getName == "org.duckdb.DuckDBResultSet"

  /** Whether the columns are those of a result of DuckDB's driver */
  def describes(md: ResultSetMetaData): Boolean =
    md.getClass.getName == "org.duckdb.DuckDBResultSetMetaData"

  /** Reads column `i` as text, or null, when its type is one that `java.sql` can't hold */
  def readerOf(rs: ResultSet, i: Int): Option[() => String] =
    if !reads(rs) then
      None
    else
      rs.getMetaData.getColumnType(i) match
        case Types.TIMESTAMP =>
          Some(() => timestampAt(rs, i))
        case Types.DATE | Types.TIME | Types.TIME_WITH_TIMEZONE | Types.BIT =>
          Some(() => textAt(rs, i))
        case _ =>
          None

  /** The text of a timestamp without a zone, or null */
  private def timestampAt(rs: ResultSet, i: Int): String =
    rs.getObject(i, classOf[LocalDateTime]) match
      case null =>
        null
      case t =>
        textOf(t)

  /** The text of a date, a time, or a string of bits, or null */
  private def textAt(rs: ResultSet, i: Int): String =
    try
      rs.getObject(i) match
        case null =>
          null
        case v =>
          textOf(v)
    catch
      // The only time that Java doesn't have
      case _: DateTimeException if rs.getMetaData.getColumnTypeName(i) == "TIME" =>
        "24:00:00"

  def textOf(v: Any): String =
    v match
      case d: LocalDate =>
        d.toEpochDay match
          case Int.MaxValue =>
            "infinity"
          case n if n == -Int.MaxValue =>
            "-infinity"
          case _ =>
            s"${dateOf(d)}${eraOf(d)}"
      case t: LocalDateTime =>
        t.toEpochSecond(ZoneOffset.UTC) * 1000000L + t.getNano / 1000 match
          case Long.MaxValue =>
            "infinity"
          case n if n == -Long.MaxValue =>
            "-infinity"
          case _ =>
            val fraction =
              if t.getNano == 0 then
                ".0"
              else
                ""
            s"${dateOf(t.toLocalDate)} ${timeOf(t.toLocalTime)}${fraction}${eraOf(t.toLocalDate)}"
      case t: LocalTime =>
        timeOf(t)
      case t: OffsetTime =>
        val offset =
          if t.getOffset == ZoneOffset.UTC then
            "+00"
          else
            t.getOffset.getId.stripSuffix(":00")
        s"${timeOf(t.toLocalTime)}${offset}"
      case other =>
        other.toString

  private def dateOf(d: LocalDate): String =
    val year =
      if d.getYear > 0 then
        d.getYear
      else
        1 - d.getYear
    s"${padded(year, 4)}-${padded(d.getMonthValue, 2)}-${padded(d.getDayOfMonth, 2)}"

  // Faster than a format string: large results have many dates
  private def padded(n: Int, width: Int): String =
    val s = n.toString
    if s.length < width then
      s"${"0" * (width - s.length)}${s}"
    else
      s

  private def eraOf(d: LocalDate): String =
    if d.getYear > 0 then
      ""
    else
      " (BC)"

  private def timeOf(t: LocalTime): String =
    val fraction =
      if t.getNano == 0 then
        ""
      else
        val digits = padded(t.getNano, 9)
        s".${digits.substring(0, digits.lastIndexWhere(_ != '0') + 1)}"
    s"${padded(t.getHour, 2)}:${padded(t.getMinute, 2)}:${padded(t.getSecond, 2)}${fraction}"

end DuckDBValueText

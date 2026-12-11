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

import java.sql.SQLException

/**
  * `?` parameters of a prepared statement, replaced by literals before the text compiles. A `?`
  * inside a string, a quoted identifier, or a comment is not a parameter.
  */
private[jdbc] object SqlParameters:

  /** The number of `?` parameters in `sql` */
  def count(sql: String): Int = positions(sql).size

  /** `sql` with its `?` parameters replaced by the literals of `values` (1-based) */
  def bind(sql: String, values: Map[Int, Any]): String =
    val ps = positions(sql)
    val b  = StringBuilder()
    var at = 0
    ps.zipWithIndex
      .foreach { (pos, i) =>
        val index = i + 1
        if !values.contains(index) then
          throw SQLException(s"No value is set for parameter ${index}", "07001")
        b.append(sql.substring(at, pos))
        b.append(literal(values(index)))
        at = pos + 1
      }
    b.append(sql.substring(at))
    b.toString

  /** A SQL literal of a JDBC parameter value */
  def literal(v: Any): String =
    v match
      case null =>
        "NULL"
      case s: String =>
        quote(s)
      case b: java.lang.Boolean =>
        b.toString
      case d: java.math.BigDecimal =>
        number(d.toPlainString)
      case n: (java.lang.Byte | java.lang.Short | java.lang.Integer | java.lang.Long) =>
        number(n.toString)
      case n: java.math.BigInteger =>
        number(n.toString)
      case f: java.lang.Float =>
        s"cast(${number(finite(f.doubleValue, f.toString))} as real)"
      case d: java.lang.Double =>
        number(finite(d, d.toString))
      case d: java.sql.Date =>
        s"DATE '${d.toString}'"
      case t: java.sql.Time =>
        s"TIME '${t.toString}'"
      case t: java.sql.Timestamp =>
        s"TIMESTAMP '${t.toString}'"
      case d: java.time.LocalDate =>
        s"DATE '${d.toString}'"
      case t: java.time.LocalDateTime =>
        s"TIMESTAMP '${t.format(timestampFormat)}'"
      case other =>
        quote(other.toString)

  private def quote(s: String): String = s"'${s.replace("'", "''")}'"

  // A negative number in parentheses, so `10-?` doesn't become the comment `10--5`
  private def number(s: String): String =
    if s.startsWith("-") then
      s"(${s})"
    else
      s

  private def finite(d: Double, text: String): String =
    if d.isNaN || d.isInfinite then
      throw SQLException(s"${text} can't be a parameter value", "22023")
    text

  // Formatted without a time zone, unlike java.sql.Timestamp.valueOf
  private val timestampFormat = java
    .time
    .format
    .DateTimeFormatter
    .ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS")

  private def positions(sql: String): Seq[Int] =
    val out = Seq.newBuilder[Int]
    var i   = 0
    val n   = sql.length
    // Skip to the end of a quoted span, where '' or "" inside it is an escaped quote
    def skipQuoted(q: Char): Unit =
      i += 1
      var done = false
      while !done && i < n do
        if sql.charAt(i) == q then
          if i + 1 < n && sql.charAt(i + 1) == q then
            i += 2
          else
            done = true
            i += 1
        else
          i += 1
    while i < n do
      sql.charAt(i) match
        case '\'' | '"' | '`' =>
          skipQuoted(sql.charAt(i))
        case '-' if i + 1 < n && sql.charAt(i + 1) == '-' =>
          while i < n && sql.charAt(i) != '\n' do
            i += 1
        case '/' if i + 1 < n && sql.charAt(i + 1) == '*' =>
          val end = sql.indexOf("*/", i + 2)
          i =
            if end < 0 then
              n
            else
              end + 2
        case '?' =>
          out += i
          i += 1
        case _ =>
          i += 1
    out.result()

  end positions

end SqlParameters

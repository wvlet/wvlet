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
package wvlet.lang.engine.expr

import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.uni.json.JSON.*

/** Engine values as compact JSON text, as DuckDB's `to_json` writes them */
object JsonText:

  /** The JSON text of a non-null value of engine type `ptype` */
  def of(v: Any, ptype: PType): String =
    val sb = StringBuilder()
    appendTyped(sb, v, ptype)
    sb.toString

  /** The compact JSON text of a parsed value */
  def of(v: JSONValue): String =
    val sb = StringBuilder()
    appendJson(sb, v)
    sb.toString

  private def appendJson(sb: StringBuilder, v: JSONValue): Unit =
    v match
      case JSONDouble(d) =>
        appendDouble(sb, d)
      case JSONString(s) =>
        appendString(sb, s)
      case JSONArray(xs) =>
        sb.append('[')
        xs.zipWithIndex
          .foreach { (x, i) =>
            if i > 0 then
              sb.append(',')
            appendJson(sb, x)
          }
        sb.append(']')
      case JSONObject(fields) =>
        sb.append('{')
        fields
          .zipWithIndex
          .foreach { case ((k, x), i) =>
            if i > 0 then
              sb.append(',')
            appendString(sb, k)
            sb.append(':')
            appendJson(sb, x)
          }
        sb.append('}')
      case other =>
        sb.append(other.toJSON)

  private def appendTyped(sb: StringBuilder, v: Any, ptype: PType): Unit =
    (v, ptype) match
      case (null, _) =>
        sb.append("null")
      case (_, PType.Date | PType.Timestamp | PType.TimestampTz | PType.TimeT) =>
        appendString(sb, ValueOps.toStr(v, ptype))
      case (_, PType.Int32 | PType.Int64) =>
        sb.append(ValueOps.toStr(v, ptype))
      case (d: Double, PType.Float64) =>
        appendDouble(sb, d)
      // DuckDB writes a DECIMAL of up to 15 digits as a DOUBLE, and a wider one with its scale
      case (b: java.math.BigDecimal, PType.Decimal(p, _)) if p <= 15 =>
        appendDouble(sb, b.doubleValue)
      case (s: Seq[?], PType.ListT(e)) =>
        sb.append('[')
        s.zipWithIndex
          .foreach { (x, i) =>
            if i > 0 then
              sb.append(',')
            appendTyped(sb, x, e)
          }
        sb.append(']')
      case (m: scala.collection.Map[?, ?], t @ (_: PType.StructT | _: PType.MapT)) =>
        sb.append('{')
        m.zipWithIndex
          .foreach { case ((k, x), i) =>
            if i > 0 then
              sb.append(',')
            t match
              case st: PType.StructT =>
                appendString(sb, k.toString)
                sb.append(':')
                appendTyped(sb, x, st.field(k.toString).map(_._2).getOrElse(PType.AnyT))
              case PType.MapT(kt, vt) =>
                appendString(
                  sb,
                  if k == null then
                    "null"
                  else
                    ValueOps.toStr(k, kt)
                )
                sb.append(':')
                appendTyped(sb, x, vt)
          }
        sb.append('}')
      case _ =>
        append(sb, v)

  private def append(sb: StringBuilder, v: Any): Unit =
    v match
      case null =>
        sb.append("null")
      case b: Boolean =>
        sb.append(b)
      case s: String =>
        appendString(sb, s)
      // Before Double: on Scala.js an Int is a JS number that also matches Double
      case i: Int =>
        sb.append(i)
      case l: Long =>
        sb.append(l)
      case d: Double =>
        appendDouble(sb, d)
      case b: java.math.BigDecimal =>
        sb.append(b.toPlainString)
      case s: Seq[?] =>
        sb.append('[')
        var first = true
        s.foreach { x =>
          if !first then
            sb.append(',')
          first = false
          append(sb, x)
        }
        sb.append(']')
      case m: Map[?, ?] =>
        sb.append('{')
        var first = true
        m.foreach { (k, x) =>
          if !first then
            sb.append(',')
          first = false
          appendString(sb, k.toString)
          sb.append(':')
          append(sb, x)
        }
        sb.append('}')
      case other =>
        appendString(sb, other.toString)

  /**
    * The shortest digits that read back as `d`, in fixed notation for decimal exponents from -6 to
    * 20 and in exponent notation otherwise, as yyjson (DuckDB's JSON writer) prints them
    */
  private def appendDouble(sb: StringBuilder, d: Double): Unit =
    if d.isNaN then
      sb.append("NaN")
    else if d.isInfinite then
      sb.append(
        if d > 0 then
          "Infinity"
        else
          "-Infinity"
      )
    else if d == 0 then
      sb.append(
        if 1 / d < 0 then
          "-0.0"
        else
          "0.0"
      )
    else
      val bd     = java.math.BigDecimal(java.lang.Double.toString(d)).stripTrailingZeros
      val digits = bd.unscaledValue.abs.toString
      val exp    = digits.length - 1 - bd.scale
      if exp > -7 && exp < 21 then
        val plain = bd.toPlainString
        sb.append(plain)
        if !plain.contains('.') then
          sb.append(".0")
      else
        if bd.signum < 0 then
          sb.append('-')
        sb.append(digits.head)
        if digits.length > 1 then
          sb.append('.').append(digits.tail)
        sb.append('e').append(exp)

  /** A JSON string of the text `s`, with its quotes */
  private[engine] def quoted(s: String): String =
    val sb = StringBuilder()
    appendString(sb, s)
    sb.result()

  private[engine] def appendString(sb: StringBuilder, s: String): Unit =
    sb.append('"')
    s.foreach {
      case '"' =>
        sb.append("\\\"")
      case '\\' =>
        sb.append("\\\\")
      case '\n' =>
        sb.append("\\n")
      case '\r' =>
        sb.append("\\r")
      case '\t' =>
        sb.append("\\t")
      case '\b' =>
        sb.append("\\b")
      case '\f' =>
        sb.append("\\f")
      case c if c < ' ' =>
        sb.append(f"\\u${c.toInt}%04X")
      case c =>
        sb.append(c)
    }
    sb.append('"')

end JsonText

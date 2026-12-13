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

/** Engine values as compact JSON text, as DuckDB's `to_json` writes them */
object JsonText:

  /** The JSON text of a non-null value of engine type `ptype` */
  def of(v: Any, ptype: PType): String =
    val sb = StringBuilder()
    ptype match
      case PType.Date | PType.Timestamp | PType.TimestampTz =>
        appendString(sb, ValueOps.toStr(v, ptype))
      case PType.Int32 | PType.Int64 =>
        sb.append(ValueOps.toStr(v, ptype))
      case _ =>
        append(sb, v)
    sb.toString

  private def append(sb: StringBuilder, v: Any): Unit =
    v match
      case null =>
        sb.append("null")
      case b: Boolean =>
        sb.append(b)
      case s: String =>
        appendString(sb, s)
      case d: Double =>
        sb.append(ValueOps.formatDouble(d))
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
        sb.append(ValueOps.toStr(other))

  private def appendString(sb: StringBuilder, s: String): Unit =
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
        sb.append(f"\\u${c.toInt}%04x")
      case c =>
        sb.append(c)
    }
    sb.append('"')

end JsonText

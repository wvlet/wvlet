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

import java.math.BigDecimal as JBigDecimal

/**
  * Values as signature text. [[VExpr.sig]] is matched by text, so equal text must mean an equal
  * value of an equal class
  */
object ValueText:
  /**
    * A value as text that holds its class too, for values whose type doesn't settle it: elements of
    * lists and maps, values of type any, and what a [[KeyedFn]] holds. An Int, a Double, a Boolean,
    * and a string that reads as none of them are written as is
    */
  def typed(v: Any): String =
    v match
      case null =>
        "null"
      case s: String =>
        if readsAsOther(s) then
          quoted(s)
        else
          s
      case b: Boolean =>
        b.toString
      // Scala.js has one class of numbers: Int and Double come before the classes they also match
      case i: Int =>
        i.toString
      case d: Double =>
        double(d)
      case l: Long =>
        s"${l}L"
      case b: JBigDecimal =>
        s"${b}:decimal"
      case xs: Seq[?] =>
        xs.map(typed).mkString("[", ",", "]")
      case m: scala.collection.Map[?, ?] =>
        m.iterator.map((k, x) => s"${typed(k)}:${typed(x)}").mkString("{", ",", "}")
      case xs: Array[?] =>
        s"Array${xs.toSeq.map(typed).mkString("[", ",", "]")}"
      // All fields, as a toString may leave some out (an Interval's fraction of a second)
      case p: Product =>
        p.productIterator.map(typed).mkString(s"${p.productPrefix}(", ",", ")")
      case other =>
        s"${quoted(other.toString)}:${other.getClass.getName}"

  /** A double as text: Scala.js prints -0.0 as 0 */
  def double(d: Double): String =
    if d == 0.0 && 1.0 / d < 0 then
      "-0.0"
    else
      d.toString

  def quoted(s: String): String = s"'${s.replace("'", "''")}'"

  /** True for the characters that delimit values in a signature */
  def isDelimiter(ch: Char): Boolean = ",'()[]{}:".indexOf(ch) >= 0

  private val words = Set("null", "true", "false", "NaN", "Infinity")

  private def readsAsOther(s: String): Boolean =
    s.isEmpty || words.contains(s) || "+-.0123456789".indexOf(s.charAt(0)) >= 0 ||
      s.exists(isDelimiter)

end ValueText

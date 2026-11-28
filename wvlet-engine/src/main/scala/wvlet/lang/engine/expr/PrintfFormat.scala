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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps

import java.math.BigDecimal as JBigDecimal
import java.math.RoundingMode

/**
  * A parsed printf template. It supports the specifiers that DuckDB, Trino, Hive, and BigQuery
  * share: `%d` (integers), `%f` (doubles and decimals), `%s` (other types), and `%%`. Pure Scala,
  * as java.util.Formatter differs across platforms and rounds doubles differently from DuckDB
  */
class PrintfFormat private (parts: Seq[PrintfFormat.Part], argTypes: Seq[PType]):
  import PrintfFormat.*

  /** Fill the template. `args` hold non-null values of the types this format was parsed for */
  def format(args: Int => Any): String =
    val sb   = StringBuilder()
    var next = 0
    parts.foreach {
      case Text(s) =>
        sb.append(s)
      case spec: Spec =>
        formatArg(sb, spec, args(next), argTypes(next))
        next += 1
    }
    sb.result()

/** Parser and value formatting of [[PrintfFormat]] */
object PrintfFormat:
  private sealed trait Part
  private case class Text(s: String) extends Part
  private case class Spec(
      text: String,
      conversion: Char,
      left: Boolean,
      zero: Boolean,
      plus: Boolean,
      width: Int,
      precision: Option[Int]
  ) extends Part

  // Keeps a template from asking for gigabytes of padding
  private val maxSize = 1000

  private def error(msg: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(s"printf: ${msg}")

  /** Parse the template and check each specifier against the type of the argument it takes */
  def parse(template: String, argTypes: Seq[PType]): PrintfFormat =
    val parts = Seq.newBuilder[Part]
    val text  = StringBuilder()
    var count = 0
    var i     = 0
    while i < template.length do
      val c = template.charAt(i)
      if c != '%' then
        text.append(c)
        i += 1
      else if template.startsWith("%%", i) then
        text.append('%')
        i += 2
      else
        val spec = parseSpec(template, i)
        if count >= argTypes.size then
          throw error(s"${spec.text} needs argument ${count + 1}, but got ${argTypes.size}")
        checkType(spec, count + 1, argTypes(count))
        count += 1
        parts += Text(text.result())
        text.clear()
        parts += spec
        i += spec.text.length
    parts += Text(text.result())
    PrintfFormat(parts.result(), argTypes)

  private def parseSpec(template: String, start: Int): Spec =
    var i          = start + 1
    def peek: Char =
      if i < template.length then
        template.charAt(i)
      else
        '\u0000'
    def takeWhile(p: Char => Boolean): String =
      val from = i
      while i < template.length && p(template.charAt(i)) do
        i += 1
      template.substring(from, i)
    def isDigit(c: Char) = c >= '0' && c <= '9'

    val flags        = takeWhile("-+0 #,'(".contains(_))
    val width        = takeWhile(isDigit)
    val hasPrecision = peek == '.'
    if hasPrecision then
      i += 1
    val precision =
      if hasPrecision then
        takeWhile(isDigit)
      else
        ""
    val conversion = peek
    if i >= template.length then
      throw error(
        s"'${template.substring(
            start
          )}' at the end of the format is incomplete; write %% for a literal %"
      )
    // Include the whole character in messages when it is a surrogate pair
    val text = template.substring(start, template.offsetByCodePoints(i, 1))

    def unsupported(reason: String): WvletLangException = error(
      s"${text} is not supported: ${reason}"
    )
    def size(digits: String): Int =
      if digits.isEmpty then
        0
      else if digits.length > 4 || digits.toInt > maxSize then
        throw unsupported(s"the width and precision can be at most ${maxSize}")
      else
        digits.toInt

    val allowedFlags =
      conversion match
        case 'd' | 'f' =>
          "-+0"
        case 's' =>
          "-"
        case _ =>
          throw unsupported("use %d, %f, %s, or %%")
    flags
      .find(f => !allowedFlags.contains(f))
      .foreach(f => throw unsupported(s"%${conversion} does not take the flag '${f}'"))
    if flags.distinct.length != flags.length then
      throw unsupported("a flag is repeated")
    if flags.contains('-') && flags.contains('0') then
      throw unsupported("the flags '-' and '0' cannot be used together")
    if width.isEmpty && flags.exists(f => f == '-' || f == '0') then
      throw unsupported("the flags '-' and '0' need a width")
    if hasPrecision && conversion != 'f' then
      throw unsupported(s"%${conversion} does not take a precision")
    if hasPrecision && precision.isEmpty then
      throw unsupported("the precision needs digits after '.'")

    Spec(
      text,
      conversion,
      left = flags.contains('-'),
      zero = flags.contains('0'),
      plus = flags.contains('+'),
      width = size(width),
      precision = Option.when(hasPrecision)(size(precision))
    )

  end parseSpec

  private def checkType(spec: Spec, position: Int, t: PType): Unit =
    def mismatch(takes: String, hint: String): Nothing =
      throw error(s"${spec.text} takes ${takes}, but argument ${position} is ${t}; ${hint}")
    // The result of a NULL argument is NULL, whatever the specifier is
    if t != PType.Null then
      spec.conversion match
        case 'd' if !t.isIntegral =>
          if t == PType.Float64 || t.isDecimal then
            mismatch("an integer", "cast it with to_long or use %f")
          else
            mismatch("an integer", "cast it with to_long or use %s")
        case 'f' if !(t == PType.Float64 || t.isDecimal) =>
          if t.isIntegral then
            mismatch("a double or decimal", "cast it with to_double or use %d")
          else
            mismatch("a double or decimal", "cast it with to_double or use %s")
        case 's' if t.isIntegral =>
          mismatch("text", "cast it with to_string or use %d")
        case 's' if t.isNumeric =>
          mismatch("text", "cast it with to_string or use %f")
        case _ =>

  private def formatArg(sb: StringBuilder, spec: Spec, v: Any, t: PType): Unit =
    spec.conversion match
      case 'd' =>
        val s = ValueOps.toLong(v).toString
        number(sb, spec, s.startsWith("-"), s.stripPrefix("-"), finite = true)
      case 'f' if t.isDecimal =>
        val d = ValueOps.toBigDecimal(v)
        number(sb, spec, d.signum < 0, digits(d, spec, RoundingMode.HALF_UP), finite = true)
      case 'f' =>
        val d = v.asInstanceOf[Double]
        if d.isNaN then
          number(sb, spec, negative = false, "nan", finite = false)
        else if d.isInfinite then
          number(sb, spec, d < 0, "inf", finite = false)
        else
          val exact    = JBigDecimal(d)
          val negative = d < 0 || (d == 0 && 1 / d < 0)
          number(sb, spec, negative, digits(exact, spec, RoundingMode.HALF_EVEN), finite = true)
      case _ =>
        pad(sb, spec, "", v.asInstanceOf[String], zero = false)

  private def digits(d: JBigDecimal, spec: Spec, rounding: RoundingMode): String =
    d.abs().setScale(spec.precision.getOrElse(6), rounding).toPlainString

  private def number(
      sb: StringBuilder,
      spec: Spec,
      negative: Boolean,
      digits: String,
      finite: Boolean
  ): Unit =
    val sign =
      if negative then
        "-"
      else if spec.plus then
        "+"
      else
        ""
    pad(sb, spec, sign, digits, zero = spec.zero && finite)

  private def pad(sb: StringBuilder, spec: Spec, sign: String, body: String, zero: Boolean): Unit =
    // The width counts characters, not UTF-16 units, as in DuckDB and Java
    val padding = spec.width - sign.length - body.codePointCount(0, body.length)
    if spec.left then
      sb.append(sign).append(body)
      repeat(sb, ' ', padding)
    else if zero then
      sb.append(sign)
      repeat(sb, '0', padding)
      sb.append(body)
    else
      repeat(sb, ' ', padding)
      sb.append(sign).append(body)

  private def repeat(sb: StringBuilder, c: Char, n: Int): Unit =
    var i = 0
    while i < n do
      sb.append(c)
      i += 1

end PrintfFormat

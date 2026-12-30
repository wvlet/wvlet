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
package wvlet.lang.embedded

import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.ScannerBase
import wvlet.lang.compiler.parser.ScannerConfig
import wvlet.lang.compiler.parser.SqlScanner
import wvlet.lang.compiler.parser.SqlToken
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken

import scala.annotation.tailrec

/**
  * A parameter value given as text with its type, for hosts whose own values can't carry the type,
  * such as JSON
  *
  * @param typeName
  *   one of [[TypedParameter.typeNames]]
  */
case class TypedParameter(typeName: String, value: String)

object TypedParameter:
  /** The type names a [[TypedParameter]] takes */
  val typeNames: Seq[String] = Seq("decimal", "double", "date", "time", "timestamp", "timestamptz")

/**
  * The `?` parameters of a query text. Each is replaced by a typed literal before the text
  * compiles. The scanner of the text's language finds them, so a `?` in a string, a quoted name, or
  * a comment is not a parameter, and a value never becomes anything but a literal
  */
private[lang] object QueryParameters:

  /**
    * The number of `?` parameters of `text`. In [[QueryLanguage.Auto]], it is the number in the
    * language that accepts the text, or the most when both do
    */
  def count(text: String, language: QueryLanguage): Int =
    val places = placesIn(text, language)
    val counts = places.map(_._2.offsets.size)
    if counts.distinct.size == 1 then
      counts.head
    else
      places
        .filter((l, p) => accepts(BoundQuery.of(text, p.offsets, p.offsets.map(_ => "1"), l)))
        .map(_._2.offsets.size)
        .maxOption
        .getOrElse(counts.max)

  private def accepts(b: BoundQuery): Boolean =
    try
      WvletEmbed.parse(b.text, b.language)
      true
    catch
      case _: WvletLangException =>
        false

  /**
    * `text` with its parameters replaced by literals of `values`
    *
    * @throws WvletLangException
    *   INVALID_ARGUMENT when the number of values differs from the number of parameters, or a value
    *   has no literal
    */
  def bind(text: String, values: Seq[Any], language: QueryLanguage): BoundQuery =
    val places = placesIn(text, language)
    val fits   = places.filter(_._2.offsets.size == values.size)
    if fits.isEmpty then
      val n = places.head._2.offsets.size
      throw invalid(
        s"The query has ${counted(n, "parameter")} (?), but ${counted(values.size, "value")} " + (
          if values.size == 1 then
            "is given"
          else
            "are given"
        )
      )
    val literals = values.zipWithIndex.map((v, i) => literal(v, i + 1))
    def boundIn(l: QueryLanguage, offsets: Seq[Int]): BoundQuery = BoundQuery
      .of(text, offsets, literals, l)
      .copy(valueTexts = valueTexts(values) ++ literals.flatMap(textsInQuotes).distinct)
    if fits.size == 1 && fits.head._2.isValid then
      boundIn(fits.head._1, fits.head._2.offsets)
    else if fits.map(_._2.offsets).distinct.size == 1 then
      boundIn(language, fits.head._2.offsets)
    else
      // The languages read the text differently: only the one that accepts it can be meant
      fits.map((l, p) => boundIn(l, p.offsets)).filter(accepts) match
        case List(one) =>
          one
        case _ =>
          throw invalid(
            "The parameters (?) of this text differ between SQL and Wvlet: name its language"
          )

  end bind

  private def counted(n: Int, what: String): String =
    if n == 1 then
      s"1 ${what}"
    else
      s"${n} ${what}s"

  private def invalid(message: String): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(message)

  /** The parameters found by one scanner. `isValid` is false for text the scanner rejects */
  private case class Places(offsets: Seq[Int], isValid: Boolean)

  private def placesIn(text: String, language: QueryLanguage): List[(QueryLanguage, Places)] =
    def sql =
      val src = SourceFile.fromSqlString(text)
      QueryLanguage.Sql ->
        scan(text, SqlToken.EOF, SqlToken.ERROR)(from => SqlScanner(src, configFrom(from)))
    def wvlet =
      val src = SourceFile.fromWvletString(text)
      QueryLanguage.Wvlet ->
        scan(text, WvletToken.EOF, WvletToken.ERROR)(from => WvletScanner(src, configFrom(from)))
    language match
      case QueryLanguage.Sql =>
        List(sql)
      case QueryLanguage.Wvlet =>
        List(wvlet)
      case QueryLanguage.Auto =>
        val both = List(sql, wvlet)
        // Text neither scans has a syntax error to report, which the parser does better
        both.filter(_._2.isValid) match
          case Nil =>
            both.take(1)
          case valid =>
            valid

  private def configFrom(offset: Int): ScannerConfig = ScannerConfig(
    startFrom = offset,
    skipComments = true,
    reportErrorToken = true
  )

  private def scan[Token](text: String, eof: Token, error: Token)(
      scannerFrom: Int => ScannerBase[Token]
  ): Places =
    val offsets = Seq.newBuilder[Int]
    var isValid = true

    @tailrec
    def loop(scanner: ScannerBase[Token]): Unit =
      val t = scanner.nextToken()
      if t.token != eof then
        if t.token == error then
          isValid = false
          loop(scanner)
        else
          // An operator's characters are one token, as in `a=?`
          val at =
            if t.token != WvletToken.STRING_PART && isOperator(text.charAt(t.offset)) then
              text.indexOf('?', t.offset)
            else
              -1
          if at < 0 || at >= t.offset + t.length then
            loop(scanner)
          else if scanner.isInterpolating then
            throw invalid(
              "A parameter (?) can't be in ${...} of an interpolated string: concatenate the " +
                "string and the parameter with + instead"
            )
          else
            offsets += at
            // What follows the ? is read as it will be after the literal
            loop(scannerFrom(at + 1))

    loop(scannerFrom(0))
    Places(offsets.result(), isValid)

  end scan

  private def isOperator(c: Char): Boolean = "~!@#$%^*+<>?:=&|\\-./".indexOf(c.toInt) >= 0

  /**
    * The literal of parameter `index` (1-based), with a meaning that SQL and Wvlet share. The
    * `java.sql` and most `java.time` classes don't exist on Scala.js, so they are told by name
    */
  def literal(value: Any, index: Int): String =
    def unsupported(why: String)  = invalid(s"Parameter ${index} ${why}")
    def number(s: String): String =
      // `10-?` must not become the comment `10--5`
      if s.startsWith("-") then
        s"(${s})"
      else
        s
    def decimal(d: java.math.BigDecimal): String =
      // The digits of 1e999999999 would fill the memory
      if d.scale.abs > MaxDecimalScale then
        throw unsupported(s"is out of the range of decimals: ${d}")
      number(d.toPlainString)
    def double(d: Double): String =
      if d.isNaN || d.isInfinite then
        throw unsupported(s"can't be ${d}")
      // Without an exponent it would be a decimal
      val s = d.toString
      number(
        if s.exists(c => c == 'e' || c == 'E') then
          s
        else
          s"${s}e0"
      )
    def castTo(typeName: String, s: String): String = s"cast(${quote(s)} as ${typeName})"
    value match
      case null | None =>
        "null"
      case Some(v) =>
        literal(v, index)
      case s: String =>
        quote(s)
      case c: Char =>
        quote(c.toString)
      case b: Boolean =>
        b.toString
      case n: (Byte | Short | Int | Long | BigInt | java.math.BigInteger) =>
        number(n.toString)
      case d: Double =>
        double(d)
      case f: Float =>
        s"cast(${double(f.toString.toDouble)} as real)"
      case d: BigDecimal =>
        decimal(d.bigDecimal)
      case d: java.math.BigDecimal =>
        decimal(d)
      case TypedParameter(typeName, text) =>
        typeName match
          case "decimal" | "double" =>
            val d =
              try
                java.math.BigDecimal(text.trim)
              catch
                case _: NumberFormatException =>
                  throw unsupported(s"is not a ${typeName}: ${text}")
            if typeName == "decimal" then
              decimal(d)
            else
              double(d.doubleValue)
          case "date" | "time" =>
            castTo(typeName, text)
          case "timestamp" | "timestamptz" =>
            castTo(typeName, timestampText(text))
          case _ =>
            throw unsupported(
              s"has the unknown type ${typeName}: use ${TypedParameter.typeNames.mkString(", ")}"
            )
      case other =>
        other.getClass.getName match
          case "java.time.LocalDate" | "java.sql.Date" =>
            castTo("date", other.toString)
          case "java.time.LocalTime" | "java.sql.Time" =>
            castTo("time", other.toString)
          case "java.time.LocalDateTime" | "java.sql.Timestamp" =>
            castTo("timestamp", timestampText(other.toString))
          case "java.time.Instant" | "java.time.OffsetDateTime" =>
            castTo("timestamptz", timestampText(other.toString))
          case "java.util.UUID" =>
            quote(other.toString)
          case name =>
            throw unsupported(
              s"can't be a ${name}: use a string, a number, a boolean, a date, a time, or null"
            )
    end match

  end literal

  /** The texts of `values` as they were given */
  def valueTexts(values: Seq[Any]): Seq[String] = values.flatMap {
    case null | None =>
      None
    case Some(v) =>
      valueTexts(Seq(v))
    case p: TypedParameter =>
      Some(p.value)
    case v =>
      Some(v.toString)
  }

  // A literal's text can differ from its value, as in 'O''Brien' or a timestamp
  private def textsInQuotes(literal: String): Seq[String] =
    val from = literal.indexOf('\'')
    val to   = literal.lastIndexOf('\'')
    if from < to then
      val quoted = literal.substring(from + 1, to)
      Seq(quoted, quoted.replace("''", "'"))
    else
      Seq(literal)

  /** `message` without the values of parameters, whose forms are `valueTexts` */
  def hideValues(message: String, valueTexts: Seq[String]): String =
    valueTexts.filter(_.nonEmpty).distinct.sortBy(-_.length).foldLeft(message)(replaceWord)

  // Not inside a longer word or number, so that a value such as 1 leaves the rest readable
  private def replaceWord(message: String, value: String): String =
    val out            = StringBuilder()
    var pos            = 0
    var at             = message.indexOf(value)
    def inWord(i: Int) = i >= 0 && i < message.length && message(i).isLetterOrDigit
    while at >= 0 do
      val end = at + value.length
      if (inWord(at - 1) && value.head.isLetterOrDigit) ||
        (inWord(end) && value.last.isLetterOrDigit)
      then
        at = message.indexOf(value, at + 1)
      else
        out.append(message.substring(pos, at)).append("***")
        pos = end
        at = message.indexOf(value, end)
    out.append(message.substring(pos)).toString

  private val MaxDecimalScale = 1000

  private def quote(s: String): String = s"'${s.replace("'", "''")}'"

  // ISO text leaves out zero seconds, and java.time has nanoseconds where the engine has micros
  private val isoTimestamp = """(\d+-\d\d-\d\d)[T ](\d\d:\d\d)(:\d\d)?(\.\d+)?(.*)""".r

  private def timestampText(s: String): String =
    s.trim match
      case isoTimestamp(date, minutes, seconds, fraction, zone) =>
        val sec = Option(seconds).getOrElse(":00")
        s"${date} ${minutes}${sec}${Option(fraction).getOrElse("").take(7)}${zone}"
      case other =>
        other

end QueryParameters

/**
  * A query text whose parameters are literals
  *
  * @param original
  *   the text the caller wrote, with its `?`
  * @param language
  *   the language to run the text in
  * @param edits
  *   the literals in ascending order: the start in `text`, the end in `text`, and the offset of the
  *   `?` in `original`
  * @param valueTexts
  *   the forms in which a message may quote the values of the parameters
  */
private[lang] case class BoundQuery(
    text: String,
    original: String,
    language: QueryLanguage,
    edits: Seq[(Int, Int, Int)],
    valueTexts: Seq[String] = Nil
):
  /**
    * Run `body`, which compiles and runs [[text]], so that its errors point at [[original]] and
    * don't quote the values
    */
  def locatingErrors[A](body: => A): A =
    try
      body
    catch
      case e: WvletLangException =>
        throw inOriginal(e).getOrElse(e)

  /** `e`, an error in [[text]], at its place in [[original]]. None if it is in another text */
  def inOriginal(e: WvletLangException): Option[WvletLangException] =
    if edits.isEmpty then
      None
    else
      originalLocationOf(e.sourceLocation).map(StatusCode.relocated(e, _))

  private lazy val source         = SourceFile.fromWvletString(text)
  private lazy val originalSource = SourceFile.fromWvletString(original)

  private def originalLocationOf(l: SourceLocation): Option[SourceLocation] =
    // An error can also be in a definition of an earlier call, which has another text
    if l.position.isEmpty || source.sourceLine(l.position.line) != l.codeLineAt ||
      l.codeLineAt.isEmpty
    then
      None
    else
      val o = originalSource.sourceLocationAt(originalOffset(source.offsetAt(l.position)))
      Some(l.copy(codeLineAt = o.codeLineAt, position = o.position))

  private def originalOffset(offset: Int): Int =
    edits.takeWhile(_._1 <= offset).lastOption match
      case None =>
        offset
      case Some((_, end, at)) =>
        if offset < end then
          at
        else
          at + 1 + offset - end

end BoundQuery

private[lang] object BoundQuery:
  /** A text without parameters */
  def of(text: String, language: QueryLanguage): BoundQuery = BoundQuery(text, text, language, Nil)

  def of(
      original: String,
      offsets: Seq[Int],
      literals: Seq[String],
      language: QueryLanguage
  ): BoundQuery =
    val b     = StringBuilder()
    val edits = Seq.newBuilder[(Int, Int, Int)]
    var from  = 0
    // Without a space, `e?` would become an escape string, and `'a'?` one string
    def joins(c: Char): Boolean = c.isLetterOrDigit || "_$'\"`.".indexOf(c.toInt) >= 0
    offsets
      .zip(literals)
      .foreach { (at, literal) =>
        b.append(original.substring(from, at))
        val start = b.length
        if at > 0 && joins(original.charAt(at - 1)) then
          b.append(' ')
        b.append(literal)
        from = at + 1
        if from < original.length && original.charAt(from) != '.' && joins(original.charAt(from))
        then
          b.append(' ')
        edits += ((start, b.length, at))
      }
    b.append(original.substring(from))
    BoundQuery(b.result(), original, language, edits.result())

end BoundQuery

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
package wvlet.lang.api

/** A color of a terminal */
enum AnsiColor:
  /** One of the 16 colors that a theme defines: 0 to 7, and 8 to 15 for the bright ones */
  case Named(index: Int)
  case Rgb(red: Int, green: Int, blue: Int)

object AnsiColor:
  /** The color of a number of the 256 colors */
  def of(number: Int): AnsiColor =
    if number < 16 then
      Named(number)
    else if number < 232 then
      def level(i: Int): Int =
        if i == 0 then
          0
        else
          55 + i * 40
      val n = number - 16
      Rgb(level(n / 36), level(n / 6 % 6), level(n % 6))
    else
      val gray = 8 + (number - 232) * 10
      Rgb(gray, gray, gray)

/** How a terminal shows a text */
case class AnsiStyle(
    color: Option[AnsiColor] = None,
    background: Option[AnsiColor] = None,
    bold: Boolean = false,
    dim: Boolean = false,
    italic: Boolean = false,
    underline: Boolean = false
):
  def withColor(c: AnsiColor): AnsiStyle       = copy(color = Some(c))
  def noColor(): AnsiStyle                     = copy(color = None)
  def withBackground(c: AnsiColor): AnsiStyle  = copy(background = Some(c))
  def noBackground(): AnsiStyle                = copy(background = None)
  def withBold(bold: Boolean): AnsiStyle       = copy(bold = bold)
  def withDim(dim: Boolean): AnsiStyle         = copy(dim = dim)
  def withItalic(italic: Boolean): AnsiStyle   = copy(italic = italic)
  def withUnderline(under: Boolean): AnsiStyle = copy(underline = under)

end AnsiStyle

object AnsiStyle:
  val plain: AnsiStyle = AnsiStyle()

/** A part of a line in one style. `text` has no escape sequences or control characters but tabs */
case class AnsiSpan(text: String, style: AnsiStyle = AnsiStyle.plain)

/**
  * Reads the lines that a program wrote for a terminal. It keeps their text, colors, and font
  * styles, and drops everything else that a terminal would act on, such as links, titles, and moves
  * of the cursor: the output isn't trusted.
  *
  * A style goes on over the lines, so read all lines of an output with one reader and in order
  */
class AnsiReader:
  import AnsiReader.*

  private var style = AnsiStyle.plain

  /**
    * The parts of a line, given without its line break. Of a line that was written several times
    * after a carriage return, as by a progress bar, these are the parts of the last time
    */
  def read(line: String): List[AnsiSpan] =
    val text      = StringBuilder()
    var isWritten = false
    var all       = List.newBuilder[AnsiSpan]

    def endSpan(): Unit =
      if text.nonEmpty then
        all += AnsiSpan(text.toString, style)
        text.clear()

    def clear(): Unit =
      text.clear()
      all = List.newBuilder[AnsiSpan]

    var i = 0
    while i < line.length do
      val c = line.charAt(i)
      if c == Escape || c >= '\u0080' && c <= '\u009f' then
        val s = sequenceAt(line, i)
        s.control match
          // Programs also write a line again after a move to its first column
          case Some('G') if s.codes.isEmpty || s.codes == "0" || s.codes == "1" =>
            isWritten = true
          case Some('K') if s.codes == "2" || isWritten && (s.codes.isEmpty || s.codes == "0") =>
            clear()
          case _ =>
        s.style
          .foreach { codes =>
            val next = styled(style, codes)
            if next != style then
              endSpan()
              style = next
          }
        i = s.end
      else
        if c == '\r' then
          isWritten = true
        else if c == '\t' || c >= ' ' && c != '\u007f' then
          if isWritten then
            clear()
            isWritten = false
          text.append(c)
        i += 1
    endSpan()
    all.result()

  end read

end AnsiReader

object AnsiReader:
  private[api] val Escape = '\u001b'
  private val Bell        = '\u0007'

  // Each of these characters looks for its end again, so a line of them must not take long
  private val MaxShortString = 1000

  /**
    * An escape sequence that ends before `end`. One that starts with `ESC [` has a final character
    * and the codes before it
    */
  private[api] case class Sequence(
      end: Int,
      control: Option[Char] = None,
      codes: String = "",
      isComplete: Boolean = true
  ):
    /** The codes of one that sets a style */
    def style: Option[String] =
      Option.when(
        control.contains('m') && codes.forall(c => c >= '0' && c <= '9' || c == ';' || c == ':')
      )(codes)

  /** The text of a line without what is for the terminal */
  def plainText(spans: Seq[AnsiSpan]): String = spans.map(_.text).mkString

  /** One that isn't complete goes to the end of the line */
  private[api] def sequenceAt(line: String, start: Int): Sequence =
    // The characters from U+0080 on stand for an escape and the character 0x40 below
    val isShort = line.charAt(start) != Escape
    val at      =
      if isShort then
        start
      else
        start + 1
    if at >= line.length then
      Sequence(line.length, isComplete = false)
    else
      val kind =
        if isShort then
          (line.charAt(at) - 0x40).toChar
        else
          line.charAt(at)
      kind match
        case '[' =>
          controlAt(line, at + 1)
        case ']' | 'P' | 'X' | '^' | '_' =>
          val until =
            if isShort then
              line.length.min(at + MaxShortString)
            else
              line.length
          endOfString(line, at + 1, until) match
            case Some(end) =>
              Sequence(end)
            // A character of a text in a wrong encoding rather than a string for the terminal
            case None if isShort =>
              Sequence(at + 1)
            case None =>
              Sequence(line.length, isComplete = false)
        case _ if isShort =>
          Sequence(at + 1)
        case _ =>
          var i = at
          while i < line.length && line.charAt(i) >= ' ' && line.charAt(i) <= '/' do
            i += 1
          // Another escape or a control character starts anew
          if i < line.length && line.charAt(i) >= '0' && line.charAt(i) <= '~' then
            Sequence(i + 1)
          else
            Sequence(i, isComplete = i < line.length)
    end if

  end sequenceAt

  /** `ESC [`, parameters, intermediate characters, and a final one */
  private def controlAt(line: String, start: Int): Sequence =
    var i = start
    while i < line.length && line.charAt(i) >= '0' && line.charAt(i) <= '?' do
      i += 1
    val codes = line.substring(start, i)
    val rest  = i
    while i < line.length && line.charAt(i) >= ' ' && line.charAt(i) <= '/' do
      i += 1
    if i < line.length && line.charAt(i) >= '@' && line.charAt(i) <= '~' then
      // With intermediate characters it is another one
      Sequence(i + 1, Option.when(i == rest)(line.charAt(i)), codes)
    else
      Sequence(i, isComplete = i < line.length)

  /** A string for the terminal, such as a link or a title, ends with a bell or `ESC \` */
  private def endOfString(line: String, start: Int, until: Int): Option[Int] =
    var i = start
    while i < until do
      line.charAt(i) match
        case Bell | '\u009c' =>
          return Some(i + 1)
        case Escape if i + 1 < line.length && line.charAt(i + 1) == '\\' =>
          return Some(i + 2)
        case _ =>
          i += 1
    None

  /** `style` after the codes of `ESC [ codes m` */
  private def styled(style: AnsiStyle, codes: String): AnsiStyle =
    // A code has its own parameters after colons, or in older programs, as the next codes
    def number(s: String): Int =
      if s.isEmpty then
        0
      else
        s.toIntOption.getOrElse(-1)

    def color(ns: Seq[Int]): Option[AnsiColor] =
      Option.when(ns.forall(n => n >= 0 && n <= 255))(
        ns match
          case Seq(r, g, b) =>
            AnsiColor.Rgb(r, g, b)
          case _ =>
            AnsiColor.of(ns.head)
      )

    def loop(style: AnsiStyle, codes: List[String]): AnsiStyle =
      codes match
        case Nil =>
          style
        case code :: rest if code.contains(':') =>
          val ns  = code.split(":", -1).toList
          val set =
            ns.map(number) match
              case 4 :: kind :: _ =>
                style.withUnderline(kind != 0)
              case (target @ (38 | 48)) :: 5 :: n :: _ =>
                colored(style, target, color(Seq(n)))
              // There may be an empty color space before the three
              case (target @ (38 | 48)) :: 2 :: params if params.size >= 3 =>
                val rgb =
                  if params.size == 3 then
                    params
                  else
                    params.slice(1, 4)
                colored(style, target, color(rgb))
              case _ =>
                style
          loop(set, rest)
        case code :: rest =>
          (number(code), rest) match
            case (target @ (38 | 48 | 58), "5" :: n :: others) =>
              loop(colored(style, target, color(Seq(number(n)))), others)
            case (target @ (38 | 48 | 58), "2" :: r :: g :: b :: others) =>
              loop(colored(style, target, color(Seq(r, g, b).map(number))), others)
            // Not complete, so that the other numbers aren't codes
            case (38 | 48 | 58, _) =>
              style
            case (n, _) =>
              loop(simple(style, n), rest)

    loop(style, codes.split(";", -1).toList)

  end styled

  private def colored(style: AnsiStyle, target: Int, color: Option[AnsiColor]): AnsiStyle =
    (target, color) match
      case (38, Some(c)) =>
        style.withColor(c)
      case (48, Some(c)) =>
        style.withBackground(c)
      // 58 is the color of an underline
      case _ =>
        style

  private def simple(style: AnsiStyle, code: Int): AnsiStyle =
    code match
      case 0 =>
        AnsiStyle.plain
      case 1 =>
        style.withBold(true)
      case 2 =>
        style.withDim(true)
      case 3 =>
        style.withItalic(true)
      case 4 | 21 =>
        style.withUnderline(true)
      case 22 =>
        style.withBold(false).withDim(false)
      case 23 =>
        style.withItalic(false)
      case 24 =>
        style.withUnderline(false)
      case n if n >= 30 && n <= 37 =>
        style.withColor(AnsiColor.Named(n - 30))
      case 39 =>
        style.noColor()
      case n if n >= 40 && n <= 47 =>
        style.withBackground(AnsiColor.Named(n - 40))
      case 49 =>
        style.noBackground()
      case n if n >= 90 && n <= 97 =>
        style.withColor(AnsiColor.Named(n - 82))
      case n if n >= 100 && n <= 107 =>
        style.withBackground(AnsiColor.Named(n - 92))
      case _ =>
        style

end AnsiReader

/**
  * Makes the output of a program that isn't trusted safe for a terminal, as it comes. It drops what
  * [[AnsiReader]] drops.
  *
  * @param keepsStyles
  *   whether colors, font styles, and the parts of a line that a progress bar erases are for a
  *   terminal. If not, the result has no escape sequences at all
  */
class AnsiFilter(keepsStyles: Boolean):
  import AnsiReader.*

  // The start of a sequence whose end hasn't come yet
  private var held     = ""
  private var isStyled = false

  def read(part: String): String =
    val text  = held + part
    val out   = StringBuilder()
    var start = 0
    held = ""
    while start < text.length do
      val lineEnd = text.indexOf('\n', start)
      if lineEnd < 0 then
        readLine(text.substring(start), isEnded = false, out)
        start = text.length
      else
        readLine(text.substring(start, lineEnd), isEnded = true, out)
        out.append('\n')
        start = lineEnd + 1
    out.toString

  /** What ends the style of the output so far, for text of another source after it */
  def reset(): String =
    if isStyled then
      isStyled = false
      s"${Escape}[0m"
    else
      ""

  private def readLine(line: String, isEnded: Boolean, out: StringBuilder): Unit =
    var i = 0
    while i < line.length do
      val c = line.charAt(i)
      if c == Escape || c >= '\u0080' && c <= '\u009f' then
        val s = sequenceAt(line, i)
        if !s.isComplete && !isEnded && line.length - i <= AnsiFilter.MaxHeld then
          held = line.substring(i)
        else if keepsStyles then
          write(s, out)
        i = s.end
      else
        if c == '\r' || c == '\t' || c >= ' ' && c != '\u007f' then
          out.append(c)
        i += 1

  private def write(s: Sequence, out: StringBuilder): Unit =
    s.control match
      case Some('m') =>
        s.style
          .filter(_.length <= AnsiFilter.MaxCodes)
          .foreach { codes =>
            isStyled = true
            out.append(s"${Escape}[${codes}m")
          }
      case Some('K') if Set("", "0", "1", "2").contains(s.codes) =>
        out.append(s"${Escape}[${s.codes}K")
      case Some('G') if Set("", "0", "1").contains(s.codes) =>
        out.append('\r')
      case _ =>

end AnsiFilter

object AnsiFilter:
  /** A longer sequence isn't waited for, so that output without an end of it isn't held back */
  private val MaxHeld  = 4096
  private val MaxCodes = 200

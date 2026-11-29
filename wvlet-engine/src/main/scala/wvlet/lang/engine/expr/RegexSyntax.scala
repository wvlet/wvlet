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

import java.util.regex.Matcher
import java.util.regex.Pattern

/** Where RE2, whose syntax DuckDB's regular expressions have, differs from java.util.regex */
object RegexSyntax:

  // ASCII ranges, as \p{Lower} etc. ignore CASE_INSENSITIVE, and Native rejects or misreads
  // classes within classes
  private val posixClasses: Map[String, String] = Map(
    "alnum"  -> "09AZaz",
    "alpha"  -> "AZaz",
    "ascii"  -> "\u0000\u007f",
    "blank"  -> "\t\t  ",
    "cntrl"  -> "\u0000\u001f\u007f\u007f",
    "digit"  -> "09",
    "graph"  -> "!~",
    "lower"  -> "az",
    "print"  -> " ~",
    "punct"  -> "!/:@[`{~",
    "space"  -> "\t\r  ",
    "upper"  -> "AZ",
    "word"   -> "09AZ__az",
    "xdigit" -> "09AFaf"
  )

  // The letters a case-insensitive match adds to a class that holds k or s
  private val KelvinSign = (0x212a, 0x212a)
  private val LongS      = (0x17f, 0x17f)

  /** The ranges with the other case of their letters, sorted and without overlaps */
  private def foldCase(ranges: Seq[(Int, Int)]): Seq[(Int, Int)] =
    def letters(from: Int, shift: Int) = ranges.flatMap { (s, e) =>
      val (lo, hi) = (math.max(s, from), math.min(e, from + 25))
      Option.when(lo <= hi)((lo + shift, hi + shift))
    }
    val folded       = ranges ++ letters('a', 'A' - 'a') ++ letters('A', 'a' - 'A')
    def has(c: Char) = folded.exists((s, e) => s <= c && c <= e)
    val kelvin       = Option.when(has('k'))(KelvinSign)
    val longS        = Option.when(has('s'))(LongS)
    (folded ++ kelvin ++ longS)
      .sorted
      .foldLeft(List.empty[(Int, Int)]) {
        case ((s, e) :: rest, (s2, e2)) if s2 <= e + 1 =>
          (s, math.max(e, e2)) :: rest
        case (merged, r) =>
          r :: merged
      }
      .reverse

  /**
    * The members of a POSIX class, or the other characters, as ranges in a class. As RE2, the class
    * is folded before it is negated
    */
  private def posixRanges(name: String, ignoreCase: Boolean): Option[String] = posixClasses
    .get(name.stripPrefix("^"))
    .map { bounds =>
      val plain  = bounds.grouped(2).map(r => (r(0).toInt, r(1).toInt)).toSeq
      val ranges =
        if ignoreCase then
          foldCase(plain)
        else
          plain
      val read =
        if name.startsWith("^") then
          val starts = 0 +: ranges.map(_._2 + 1)
          val ends   = ranges.map(_._1 - 1) :+ Character.MAX_CODE_POINT
          starts.zip(ends).filter((s, e) => s <= e)
        else
          ranges
      read.map((s, e) => s"\\x{${Integer.toHexString(s)}}-\\x{${Integer.toHexString(e)}}").mkString
    }

  /**
    * The RE2 pattern in the syntax of java.util.regex: `$` is the end of the text, or of a line
    * under the flag `m`, and a class ends and has the members that RE2 reads. `lookaround` is false
    * for Scala Native: the anchors under `m` stay there. `caseInsensitive` is the option `i`
    */
  def toJava(p: String, caseInsensitive: Boolean, lookaround: Boolean): String =
    val out        = StringBuilder()
    var multiline  = false
    var ignoreCase = caseInsensitive
    // `m` and `i` outside of each open group
    var outer = List.empty[(Boolean, Boolean)]
    var i     = 0
    while i < p.length do
      p.charAt(i) match
        case '\\' if p.startsWith("\\Q", i) =>
          val end  = p.indexOf("\\E", i + 2)
          val next =
            if end < 0 then
              p.length
            else
              end + 2
          out ++= p.substring(i, next)
          i = next
        case '\\' =>
          val next = math.min(i + 2, p.length)
          out ++= p.substring(i, next)
          i = next
        case '[' =>
          i = charClass(p, i, out, ignoreCase)
        case '$' =>
          out ++= (
            if !multiline then
              "(?:\\z)"
            else if lookaround then
              "(?:(?=\\n|\\z))"
            else
              "$"
          )
          i += 1
        case '^' if multiline && lookaround =>
          out ++= "(?:\\A|(?<=\\n))"
          i += 1
        case '(' =>
          val end = flagsEnd(p, i)
          if end < 0 then
            outer = (multiline, ignoreCase) :: outer
            out += '('
            i += 1
          else
            val flags = p.substring(i + 2, end)
            if flags.exists(f => "ims-".indexOf(f) < 0) then
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"The flags (?${flags}) of a regular expression are not supported in the engine; " +
                    "use i, m, and s"
                )
            val (on, off)   = flags.span(_ != '-')
            val opensGroup  = p.charAt(end) == ':'
            val outerOfThis = (multiline, ignoreCase)
            multiline = (multiline || on.contains('m')) && !off.contains('m')
            ignoreCase = (ignoreCase || on.contains('i')) && !off.contains('i')
            if opensGroup then
              outer = outerOfThis :: outer
            // The rewritten anchors don't read m, which Scala.js rejects
            val kept =
              if lookaround then
                flags.filter(_ != 'm').stripSuffix("-")
              else
                flags
            if opensGroup then
              out ++= s"(?${kept}:"
            else if kept.nonEmpty then
              out ++= s"(?${kept})"
            else if out.nonEmpty then
              // Keeps a quantifier after the flags from applying to what is before them
              out ++= "(?:)"
            i = end + 1
          end if
        case ')' =>
          outer match
            case (m, ic) :: rest =>
              multiline = m
              ignoreCase = ic
              outer = rest
            case Nil =>
          out += ')'
          i += 1
        case c =>
          out += c
          i += 1
    end while
    out.result()

  end toJava

  /** The `)` or `:` after the flags of `(?flags)` or `(?flags:` at i, or -1 for another group */
  private def flagsEnd(p: String, i: Int): Int =
    if !p.startsWith("(?", i) then
      -1
    else
      var j = i + 2
      while j < p.length && (p.charAt(j).isLetter || p.charAt(j) == '-') do
        j += 1
      // (?P<name> has a letter, and ends with another character
      if j < p.length && (p.charAt(j) == ')' || p.charAt(j) == ':') then
        j
      else
        -1

  /** Write the class at p(start), and return the position after it */
  private def charClass(p: String, start: Int, out: StringBuilder, ignoreCase: Boolean): Int =
    out += '['
    var i = start + 1
    if i < p.length && p.charAt(i) == '^' then
      out += '^'
      i += 1
    var first  = true
    var closed = false
    while !closed && i < p.length do
      val c = p.charAt(i)
      if c == ']' && !first then
        out += ']'
        closed = true
        i += 1
      else if c == '\\' && i + 1 < p.length then
        out += c
        out += p.charAt(i + 1)
        i += 2
      else if p.startsWith("[:", i) && p.indexOf(":]", i + 2) >= 0 then
        val end  = p.indexOf(":]", i + 2)
        val name = p.substring(i + 2, end)
        out ++=
          posixRanges(name, ignoreCase).getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Invalid character class range in a regular expression: [:${name}:]")
          )
        i = end + 2
      else
        if "[]&".indexOf(c) >= 0 then
          out += '\\'
        out += c
        i += 1
      end if
      first = false
    end while
    i

  end charClass

  /**
    * Replace the first match of p in s, or all of them, with an RE2 replacement: `\0` to `\9` are
    * groups, `\\` is a backslash, and any other character is text
    */
  def replace(s: String, p: Pattern, replacement: String, global: Boolean): String =
    val m = p.matcher(s)
    checkReplacement(replacement, m.groupCount())
    val out = StringBuilder()
    var pos = 0
    // The end of the last match
    var last = -1
    var more = m.find()
    while more do
      val (start, end) = (m.start(), m.end())
      // As RE2, an empty match doesn't count right after a match
      val skipped = start == end && start == last
      if !skipped then
        out ++= s.substring(pos, start)
        appendReplacement(out, replacement, m)
        pos = end
        last = end
      more = (global || skipped) && findNext(m, s)
    end while
    out ++= s.substring(pos)
    out.result()

  end replace

  /** Append a replacement that `checkReplacement` accepts, for the current match */
  private def appendReplacement(out: StringBuilder, replacement: String, m: Matcher): Unit =
    var i = 0
    while i < replacement.length do
      val c = replacement.charAt(i)
      if c != '\\' then
        out += c
      else
        i += 1
        replacement.charAt(i) match
          case '\\' =>
            out += '\\'
          case digit =>
            val group = m.group(digit - '0')
            if group != null then
              out ++= group
      i += 1

  /**
    * Find the match of `s` after the current one, a code point later if that is empty. On Scala.js,
    * `find()` never returns after an empty match before a surrogate pair
    */
  def findNext(m: Matcher, s: String): Boolean =
    val end = m.end()
    if m.start() < end then
      m.find(end)
    else if end < s.length then
      m.find(end + Character.charCount(s.codePointAt(end)))
    else
      false

  /** Fail unless the replacement is well-formed and reads only groups the pattern has */
  private def checkReplacement(r: String, groups: Int): Unit =
    def invalid(message: String) =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid replacement string for regexp_replace: ${message}")
    var i = r.indexOf('\\')
    while i >= 0 do
      if i + 1 == r.length then
        invalid("'\\' is not allowed at the end")
      val c = r.charAt(i + 1)
      if c >= '0' && c <= '9' then
        if c - '0' > groups then
          invalid(s"it reads group ${c}, but the pattern has ${groups} groups")
      else if c != '\\' then
        invalid("'\\' must be followed by a digit or '\\'")
      i = r.indexOf('\\', i + 2)

end RegexSyntax

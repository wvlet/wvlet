/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.catalog.lstore

import java.util.regex.Pattern
import scala.util.matching.Regex

/**
  * The patterns of `.gitignore` and `.gitattributes`: `*` and `?` match within one name, `**`
  * between slashes matches any folders, and `[...]` is one character other than `/`, with ranges
  * and classes such as `[:space:]`
  */
private[lstore] object GitPattern:
  // The first and last code points of the characters in each class, as git defines them
  private val classes: Map[String, Seq[(Int, Int)]] =
    val digit = Seq('0' -> '9')
    val lower = Seq('a' -> 'z')
    val upper = Seq('A' -> 'Z')
    val punct = Seq('!' -> '/', ':' -> '@', '[' -> '`', '{' -> '~')
    Map(
      "alnum"  -> (digit ++ lower ++ upper),
      "alpha"  -> (lower ++ upper),
      "blank"  -> Seq(' ' -> ' ', '\t' -> '\t'),
      "cntrl"  -> Seq('\u0000' -> '\u001f', '\u007f' -> '\u007f'),
      "digit"  -> digit,
      "graph"  -> Seq('!' -> '~'),
      "lower"  -> lower,
      "print"  -> Seq(' ' -> '~'),
      "punct"  -> punct,
      "space"  -> Seq(' ' -> ' ', '\t' -> '\n', '\r' -> '\r'),
      "upper"  -> upper,
      "xdigit" -> (digit ++ Seq('a' -> 'f', 'A' -> 'F'))
    ).map((k, v) => k -> v.map((a, b) => (a.toInt, b.toInt)))

  /**
    * A regular expression for the whole paths that `glob` matches, or None for a pattern that
    * matches nothing, such as one without the end of its `[`
    */
  def toRegex(glob: String): Option[String] =
    val p                               = codePointsOf(glob)
    val re                              = StringBuilder()
    var i                               = 0
    var valid                           = true
    def isAt(at: Int, c: Char): Boolean = at < p.length && p(at) == c
    def literal(c: Int): Unit           = re ++= Pattern.quote(textOf(c))
    while i < p.length && valid do
      p(i) match
        case '*' if isAt(i + 1, '*') && (i == 0 || p(i - 1) == '/') && isAt(i + 2, '/') =>
          re ++= "(?:.*/)?"
          i += 3
        case '*' if isAt(i + 1, '*') && (i == 0 || p(i - 1) == '/') && i + 2 == p.length =>
          re ++= ".*"
          i += 2
        case '*' =>
          re ++= "[^/]*"
          i += 1
        case '?' =>
          re ++= "[^/]"
          i += 1
        case '[' =>
          characterClass(p, i + 1) match
            case Some((cls, next)) =>
              re ++= cls
              i = next
            case None =>
              valid = false
        case '\\' =>
          if i + 1 < p.length then
            literal(p(i + 1))
          else
            valid = false
          i += 2
        case c =>
          literal(c)
          i += 1
    end while
    Option.when(valid)(re.result())

  end toRegex

  /** The compiled [[toRegex]] */
  def compile(glob: String): Option[Regex] = toRegex(glob).map(_.r)

  // The regular expression of the class whose first character is at `start`, and the index after it
  private def characterClass(p: Array[Int], start: Int): Option[(String, Int)] =
    val negated = start < p.length && (p(start) == '!' || p(start) == '^')
    val first   =
      if negated then
        start + 1
      else
        start
    val ranges = Seq.newBuilder[(Int, Int)]
    var valid  = true
    var i      = first
    // A character, or the one that a backslash escapes
    def member(): Int =
      if p(i) == '\\' then
        i += 1
      if i < p.length then
        i += 1
        p(i - 1)
      else
        valid = false
        0
    while valid && i < p.length && (p(i) != ']' || i == first) do
      val end =
        if p(i) == '[' && i + 1 < p.length && p(i + 1) == ':' then
          p.indexOf(']'.toInt, i + 2)
        else
          -1
      // Without `:]`, the `[` is a character as any other
      if end > i + 2 && p(end - 1) == ':' then
        classes.get(String(p, i + 2, end - i - 3)) match
          case Some(r) =>
            ranges ++= r
            i = end + 1
          case None =>
            valid = false
      else
        val from = member()
        if valid && i + 1 < p.length && p(i) == '-' && p(i + 1) != ']' then
          i += 1
          // git matches the first character also when the range is reversed
          ranges += from -> from
          ranges += from -> member()
        else
          ranges += from -> from
    end while
    // A path separator is never a member, also not of a range around it
    val members =
      ranges
        .result()
        .flatMap((a, b) => Seq(a -> b.min('/' - 1), a.max('/' + 1) -> b))
        .filter(_ <= _)
        .distinct
    Option.when(valid && i < p.length && (negated || members.nonEmpty)) {
      val body = members.map((a, b) => s"${escaped(a)}-${escaped(b)}").mkString
      val cls  =
        if negated then
          s"[^${body}/]"
        else
          s"[${body}]"
      (cls, i + 1)
    }

  end characterClass

  private def escaped(c: Int): String =
    val isPlain = c > 0x7f || c <= ' ' || Character.isLetterOrDigit(c)
    if isPlain then
      textOf(c)
    else
      s"\\${textOf(c)}"

  private def textOf(c: Int): String = String(Character.toChars(c))

  private def codePointsOf(s: String): Array[Int] =
    val b = Array.newBuilder[Int]
    var i = 0
    while i < s.length do
      val c = s.codePointAt(i)
      b += c
      i += Character.charCount(c)
    b.result()

end GitPattern

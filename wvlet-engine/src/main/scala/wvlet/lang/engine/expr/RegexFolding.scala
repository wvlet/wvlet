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

/** How a case-insensitive pattern is made to fold the letters RE2 does */
private[expr] enum CaseFolding:
  /** The library folds as RE2 */
  case Library

  /** The library folds under its flag, and what it folds otherwise is rewritten */
  case Corrected

  /** Each letter becomes a class of the letters it folds with, without a flag */
  case Expanded

/**
  * The letters that RE2's case-insensitive matches fold, which is Unicode's simple case folding,
  * for a regex library that folds others. java.util.regex folds `i` with the dotless and the dotted
  * i under UNICODE_CASE, and only some members of a class
  */
private[expr] object RegexFolding:
  type Ranges = Seq[(Int, Int)]

  // They have no simple folding, although their other cases are I and i
  private val DottedI  = 0x130
  private val DotlessI = 0x131

  // The letters of each group that folds together, under each of them
  private lazy val groups: Map[Int, Seq[Int]] =
    // Later planes have no letters with cases
    (0 to 0x1ffff)
      .filter(c => c != DottedI && c != DotlessI && hasOtherCase(c))
      // Through the upper case, as letters like the final sigma have it in common
      .groupBy(c => Character.toLowerCase(Character.toUpperCase(c)))
      // With the sharp s, which has no upper case but is one's lower case
      .map((lower, cs) => (cs :+ lower).distinct)
      .flatMap(cs => cs.map(_ -> cs))
      .toMap

  /** The ranges with the letters that fold with theirs, sorted and without overlaps */
  def fold(ranges: Ranges): Ranges =
    if ranges.forall(_._2 < 0x80) then
      RegexSyntax.foldCase(ranges)
    else
      val folded = groups
        .iterator
        .filter((c, _) => ranges.exists((s, e) => s <= c && c <= e))
        .flatMap((_, cs) => cs.map(c => (c, c)))
      RegexSyntax.merge(ranges ++ folded)

  /** The letter c, written as `text`, in a case-insensitive pattern */
  def letter(c: Int, text: String, folding: CaseFolding): String =
    c match
      case _ if folding == CaseFolding.Expanded =>
        val folded = fold(Seq((c, c)))
        if folded == Seq((c, c)) then
          text
        else
          s"[${RegexSyntax.members(folded)}]"
      case 'i' | 'I' | DottedI | DotlessI =>
        classOf(false, Seq((c, c)), "", folding)
      case _ if c >= 0x80 && !hasOtherCase(c) && groups.contains(c) =>
        classOf(false, Seq((c, c)), "", folding)
      case _ =>
        text

  // java.util.regex compares the cases of a letter only if it has them
  private def hasOtherCase(c: Int): Boolean =
    Character.toUpperCase(c) != c || Character.toLowerCase(c) != c

  /** A class of the ranges and of `others`, which are escapes that folding doesn't change */
  private def classOf(
      negated: Boolean,
      ranges: Ranges,
      others: String,
      folding: CaseFolding
  ): String =
    val not =
      if negated then
        "^"
      else
        ""
    val folded         = fold(ranges)
    val othersHaveThem = others.contains("\\D") || others.contains("\\S")
    def lacks(c: Int)  = !othersHaveThem && !folded.exists((s, e) => s <= c && c <= e)
    // java.util.regex folds the class again, which adds these only. They are taken out in the
    // class, as a quantifier after a group for a flag recurses on long texts. Written as ranges,
    // they don't fold with i
    val added =
      if folding == CaseFolding.Corrected && folded.exists((s, e) => s <= 'i' && 'i' <= e) then
        Seq(DottedI, DotlessI).filter(lacks)
      else
        Nil
    val without =
      if added.isEmpty then
        ""
      else
        s"&&[^${RegexSyntax.members(added.map(c => (c, c)))}]"
    s"[${not}${RegexSyntax.members(folded)}${others}${without}]"

  /** `\w` or `\W` outside of a class */
  def word(negated: Boolean, folding: CaseFolding): String = classOf(
    negated,
    RegexSyntax.posixClass("word").get,
    "",
    folding
  )

  /** The character written as `\x41` or `\x{41}` at p(i), and the position after it */
  def hex(p: String, i: Int): Option[(Int, Int)] =
    if !p.startsWith("\\x", i) then
      None
    else
      val (from, until, next) =
        if p.startsWith("{", i + 2) then
          val close = p.indexOf('}', i)
          (i + 3, close, close + 1)
        else
          (i + 2, i + 4, i + 4)
      val ok =
        from < until && until <= p.length && until - from <= 6 &&
          (from until until).forall(k => Character.digit(p.charAt(k), 16) >= 0)
      Option
        .when(ok)(Integer.parseInt(p.substring(from, until), 16))
        .filter(_ <= Character.MAX_CODE_POINT)
        .map((_, next))

  /** The character at p(i) in a class, and the position after it */
  private def character(p: String, i: Int): Option[(Int, Int)] =
    if i >= p.length then
      None
    else if p.charAt(i) != '\\' then
      val c = p.codePointAt(i)
      Some((c, i + Character.charCount(c)))
    else if i + 1 >= p.length then
      None
    else
      p.charAt(i + 1) match
        case 'a' =>
          Some((0x07, i + 2))
        case 't' =>
          Some((0x09, i + 2))
        case 'n' =>
          Some((0x0a, i + 2))
        case 'v' =>
          Some((0x0b, i + 2))
        case 'f' =>
          Some((0x0c, i + 2))
        case 'r' =>
          Some((0x0d, i + 2))
        case 'x' =>
          hex(p, i)
        case c if c < 0x80 && !c.isLetterOrDigit =>
          Some((c.toInt, i + 2))
        case _ =>
          None

  /** The bounds of the range or the character at p(i) in a class, and the position after it */
  private def range(p: String, i: Int): Option[(Int, Int, Int)] = character(p, i).flatMap {
    (from, next) =>
      if p.startsWith("-", next) && next + 1 < p.length && p.charAt(next + 1) != ']' then
        character(p, next + 1).collect {
          case (to, after) if from <= to =>
            (from, to, after)
        }
      else
        Some((from, from, next))
  }

  /**
    * The case-insensitive class at p(start) and the position after it, or None for one with members
    * that aren't known here, such as `\p{Lu}`
    */
  def charClass(p: String, start: Int, folding: CaseFolding): Option[(String, Int)] =
    val negated = p.startsWith("^", start + 1)
    val first   =
      if negated then
        start + 2
      else
        start + 1
    val ranges = Seq.newBuilder[(Int, Int)]
    val others = StringBuilder()
    // A loop, as a class can list thousands of letters. It ends with i < 0 for an unknown member
    var i      = first
    var closed = false
    while !closed && i >= 0 && i < p.length do
      if p.charAt(i) == ']' && i > first then
        closed = true
        i += 1
      else if p.startsWith("[:", i) && p.indexOf(":]", i + 2) >= 0 then
        val end = p.indexOf(":]", i + 2)
        RegexSyntax.posixRanges(p.substring(i + 2, end), ignoreCase = true) match
          case Some(r) =>
            ranges ++= r
            i = end + 2
          case None =>
            i = -1
      else if p.charAt(i) == '\\' && i + 1 < p.length && "dDsSwW".indexOf(p.charAt(i + 1)) >= 0 then
        p.charAt(i + 1) match
          case 'w' =>
            ranges ++= RegexSyntax.posixRanges("word", ignoreCase = true).get
          case 'W' =>
            ranges ++= RegexSyntax.posixRanges("^word", ignoreCase = true).get
          case c =>
            others ++= s"\\${c}"
        i += 2
      else
        i =
          range(p, i) match
            case Some((from, to, next)) =>
              ranges += ((from, to))
              next
            case None =>
              -1
    end while
    Option.when(closed)((classOf(negated, ranges.result(), others.result(), folding), i))

  end charClass

end RegexFolding

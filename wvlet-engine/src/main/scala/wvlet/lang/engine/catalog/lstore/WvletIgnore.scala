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
package wvlet.lang.engine.catalog.lstore

import scala.util.chaining.*
import scala.util.control.NonFatal
import scala.util.matching.Regex

/**
  * The rules of a working copy's `.wvletignore`, in git's ignore syntax: `#` comments, `!` to
  * re-include, a trailing `/` for folders only, a leading or inner `/` to anchor a pattern at the
  * folder's root (otherwise it matches a name at any depth), and `*`, `?`, `[...]`, and `**`. The
  * last matching rule wins, and nothing under an ignored folder is re-included. `.wvlet/` and
  * `.git/` are always ignored
  */
case class WvletIgnore(rules: Seq[WvletIgnore.Rule]):
  import WvletIgnore.*

  /** Whether `path` (relative, `/`-separated) is ignored, given whether it is a folder */
  def ignores(path: String, isFolder: Boolean): Boolean =
    val segments = path.split('/')
    // A path under an ignored folder is ignored
    val underIgnored = (1 until segments.length).exists(n =>
      matches(segments.take(n).mkString("/"), true)
    )
    underIgnored || matches(path, isFolder)

  private def matches(path: String, isFolder: Boolean): Boolean =
    Always.contains(path) ||
      rules
        .reverseIterator
        .find(r => (isFolder || !r.folderOnly) && r.regex.matches(path))
        .exists(!_.negated)

end WvletIgnore

object WvletIgnore:
  /** The name of the rules file at a working copy's root */
  val FileName = ".wvletignore"

  // Folders at the root that are never part of a workspace
  private val Always = Set(".wvlet", ".git")

  /** One rule: a pattern as a regular expression over whole paths */
  case class Rule(pattern: String, regex: Regex, negated: Boolean, folderOnly: Boolean)

  val empty: WvletIgnore = WvletIgnore(Nil)

  /** The rules of the text of a `.wvletignore` file */
  def parse(text: String): WvletIgnore = WvletIgnore(
    text.split("\n").toSeq.flatMap(l => rule(l.stripSuffix("\r")))
  )

  private def rule(line: String): Option[Rule] =
    // Trailing spaces don't count, unless escaped
    var l = line
    while l.endsWith(" ") && !l.endsWith("\\ ") do
      l = l.dropRight(1)
    if l.isEmpty || l.startsWith("#") then
      None
    else
      val negated = l.startsWith("!")
      var p       =
        if negated then
          l.drop(1)
        else if l.startsWith("\\!") || l.startsWith("\\#") then
          l.drop(1)
        else
          l
      val folderOnly = p.endsWith("/")
      p = p.stripSuffix("/")
      if p.isEmpty then
        None
      else
        val anchored = p.contains('/')
        p = p.stripPrefix("/")
        val body = toRegex(p)
        val re   =
          if anchored then
            body
          else
            s"(?:.*/)?${body}"
        // A pattern git can't match either, such as the range [z-a], matches nothing
        try
          Some(Rule(line, re.r.tap(_.matches("")), negated, folderOnly))
        catch
          case NonFatal(_) =>
            None
    end if

  end rule

  // The regular expression of a glob over `/`-separated paths
  private def toRegex(p: String): String =
    val re = StringBuilder()
    var i  = 0
    while i < p.length do
      p(i) match
        case '*' if p.startsWith("**/", i) && (i == 0 || p(i - 1) == '/') =>
          re ++= "(?:.*/)?"
          i += 3
        case '*' if p.startsWith("**", i) && i + 2 == p.length && (i == 0 || p(i - 1) == '/') =>
          re ++= ".*"
          i += 2
        case '*' =>
          re ++= "[^/]*"
          i += 1
        case '?' =>
          re ++= "[^/]"
          i += 1
        case '[' if p.indexOf(']', i + 2) > 0 =>
          val end  = p.indexOf(']', i + 2)
          val body = p.substring(i + 1, end)
          val neg  = body.startsWith("!") || body.startsWith("^")
          val cls  =
            (
              if neg then
                body.drop(1)
              else
                body
              // Path names never match `/`, and `&&` is not an intersection in git
            ).filterNot(_ == '/').replace("\\", "\\\\").replace("[", "\\[").replace("&", "\\&")
          re ++= (
            if cls.isEmpty && neg then
              "[^/]"
            else if cls.isEmpty then
              "(?!)"
            else if neg then
              s"[^/${cls}]"
            else
              s"[${cls}]"
          )
          i = end + 1
        case '\\' if i + 1 < p.length =>
          re ++= java.util.regex.Pattern.quote(p(i + 1).toString)
          i += 2
        case c =>
          re ++= java.util.regex.Pattern.quote(c.toString)
          i += 1
    end while
    re.result()

  end toRegex

end WvletIgnore

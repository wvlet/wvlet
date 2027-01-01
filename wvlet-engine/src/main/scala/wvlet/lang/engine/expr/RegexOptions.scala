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
import wvlet.lang.engine.vector.*

import java.util.regex.Pattern
import java.util.regex.PatternSyntaxException
import scala.collection.mutable

/**
  * The options of a regexp function, with DuckDB's meanings: `c` and `i` (case-sensitive, the
  * default, and insensitive), `l` (the pattern is text), `s` (`.` matches a newline), `m`, `n`, and
  * `p` (it doesn't, the default), and `g` (replace all matches). The last of two that conflict wins
  */
case class RegexOptions(
    caseInsensitive: Boolean = false,
    literal: Boolean = false,
    dotAll: Boolean = false,
    global: Boolean = false
):
  /** The options as text */
  def key: String =
    Seq('i' -> caseInsensitive, 'l' -> literal, 's' -> dotAll, 'g' -> global)
      .collect { case (c, true) =>
        c
      }
      .mkString

  private val compiled = mutable.HashMap.empty[String, Pattern]

  private[expr] def keptPatterns: Int = compiled.synchronized(compiled.size)

  /** The pattern as these options read it */
  def pattern(p: String): Pattern = compiled.synchronized {
    if compiled.size >= RegexOptions.MaxPatterns && !compiled.contains(p) then
      compiled.clear()
    compiled.getOrElseUpdate(
      p, {
        val re =
          if literal then
            RegexOptions.quote(p)
          else
            p
        val folding = TextFunctions.regexCaseFolding
        try
          TextFunctions.compileRegex(
            RegexSyntax.toJava(re, caseInsensitive, TextFunctions.regexLookaround, folding),
            caseInsensitive && folding != CaseFolding.Expanded,
            dotAll
          )
        catch
          case e: PatternSyntaxException =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Invalid regular expression '${p}': ${e.getDescription}", e)
      }
    )
  }

  /**
    * [[pattern]] for one call, whose pattern is most often a constant: it keeps the last one, so
    * that threads don't take turns at the lock for every row
    */
  def patternsOfCall: String => Pattern =
    @volatile
    var last: (String, Pattern) = null
    p =>
      val l = last
      if l != null && l._1 == p then
        l._2
      else
        val compiled = pattern(p)
        last = (p, compiled)
        compiled

end RegexOptions

object RegexOptions:
  /** Patterns may come from a column, and [[Default]] lives as long as the process */
  private[expr] val MaxPatterns = 1000

  /** Without options, shared by every call for its compiled patterns */
  val Default: RegexOptions = RegexOptions()

  // Pattern.quote fails on Scala Native for a text with \E
  private[expr] def quote(text: String): String = text.flatMap { c =>
    if "\\.+*?()|[]{}^$".indexOf(c) >= 0 then
      s"\\${c}"
    else
      c.toString
  }

  /** The options of a call of the function `name`, which must be a constant expression */
  def of(name: String, options: Option[VExpr]): RegexOptions =
    def invalid(message: String) = throw StatusCode.INVALID_ARGUMENT.newException(message)
    options match
      case None =>
        Default
      case Some(e) if !e.isConstant =>
        invalid(s"The options of ${name} must be a constant expression")
      case Some(e) =>
        e.eval(Batch.ofRows(1)).get(0) match
          case null =>
            invalid(s"The options of ${name} must not be NULL")
          case s: String =>
            parse(name, s)
          case _ =>
            invalid(s"The options of ${name} must be a string")

  private def parse(name: String, options: String): RegexOptions =
    val o =
      options.foldLeft(Default) { (o, c) =>
        c match
          case 'c' =>
            o.copy(caseInsensitive = false)
          case 'i' =>
            o.copy(caseInsensitive = true)
          case 'l' =>
            o.copy(literal = true)
          case 's' =>
            o.copy(dotAll = true)
          case 'm' | 'n' | 'p' =>
            o.copy(dotAll = false)
          case 'g' if name == "regexp_replace" =>
            o.copy(global = true)
          case 'g' =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Option 'g' (global replace) is only valid for regexp_replace, not for ${name}"
              )
          case ' ' | '\t' | '\n' =>
            o
          case other =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Unrecognized option '${other}' of ${name}")
      }
    if o == Default then
      Default
    else
      o

  end parse

end RegexOptions

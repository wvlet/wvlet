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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException

/** The errors of a query that a test can expect (`_.error`) */
object TestedError:

  /** What a query was sent to when it failed */
  enum Sent:
    case Engine,
      Database

  // The kinds of DuckDB's errors that the values of a query cause. The status code doesn't tell
  // them from time-outs, cancellation, a lack of memory, or bugs
  private val DuckDBDataErrors = List(
    "Conversion Error:",
    "Invalid Input Error:",
    "Out of Range Error:",
    "Constraint Error:"
  )

  // DuckDB may wrap these in an error of another kind
  private val DuckDBOtherErrors = List(
    "INTERRUPT Error",
    "Out of Memory Error",
    "INTERNAL Error",
    "FATAL Error",
    "Not implemented Error",
    "IO Error",
    "Connection Error",
    "TransactionContext Error"
  )

  // The engine's errors that the values of a query cause. They match from the start, as messages
  // of wrong names quote the query
  private val EngineDataErrors = List(
    "^Could not convert ",
    "^Could not parse string ",
    "^A number is out of the range of its type",
    "^\\S+ is out of the range of ",
    "^\\S+ value is out of range",
    "^factorial\\(\\S+\\) is out of range",
    "^\\S+ is not a whole number",
    "^Integer overflow",
    "^A scalar subquery returned more than one row"
  ).map(_.r)

  // How the Native and JS sessions start their messages
  private val SessionPrefix = "duckdb_query failed: "

  /**
    * Whether the values of the query cause the error, so that a test may expect it. Others fail the
    * run, and so do all errors of databases whose errors can't be told apart
    */
  def isDataError(sent: Sent, e: Throwable): Boolean =
    sent match
      case Sent.Engine =>
        e match
          case w: WvletLangException =>
            // Wrong names and types have this code, too
            w.statusCode == StatusCode.INVALID_ARGUMENT && {
              val text = textOf(w)
              EngineDataErrors.exists(_.findFirstIn(text).isDefined)
            }
          case _ =>
            false
      case Sent.Database =>
        val message = Option(e.getMessage).getOrElse("").stripPrefix(SessionPrefix)
        DuckDBDataErrors.exists(message.startsWith) &&
        !textOf(e)
          .linesIterator
          .drop(1)
          .map(_.stripPrefix("Error: "))
          .exists(line => DuckDBOtherErrors.exists(line.startsWith))

  /**
    * The diagnosis without the query text that messages repeat (the source line, the generated SQL,
    * and DuckDB's `LINE 1: ...`): a test must not match its own query
    */
  def textOf(e: Throwable): String =
    val message = Option(e.getMessage).getOrElse("")
    val located =
      e match
        case w: WvletLangException if w.syntaxError.isDefined =>
          w.syntaxError.get.summary
        case w: WvletLangException =>
          val line = UrlRedaction.redact(w.sourceLocation.codeLineAt)
          if line.isEmpty then
            message.stripSuffix(s" (${w.sourceLocation.locationString})")
          else
            before(message, s"\n${line} (${w.sourceLocation.locationString})")
        case _ =>
          message
    val text =
      "\nLINE \\d+: ".r.findFirstMatchIn(located).map(_.start) match
        case Some(i) =>
          located.substring(0, i)
        case None =>
          located
    before(text, "\n[sql]\n").replaceFirst("^\\[[A-Z_]+\\] ", "").stripPrefix(SessionPrefix).trim

  private def before(s: String, marker: String): String =
    s.indexOf(marker) match
      case -1 =>
        s
      case i =>
        s.substring(0, i)

end TestedError

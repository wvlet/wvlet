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

  // These say nothing about the query: it wasn't run, was stopped, or hit a bug
  private val Unexpected = Set(
    StatusCode.OPERATION_TIMED_OUT,
    StatusCode.CONNECTOR_NOT_INSTALLED,
    StatusCode.UNAUTHENTICATED,
    StatusCode.NOT_IMPLEMENTED,
    StatusCode.NON_RETRYABLE_INTERNAL_ERROR,
    StatusCode.COMPILATION_FAILURE,
    StatusCode.UNEXPECTED_STATE,
    StatusCode.QUERY_CANCELLED,
    StatusCode.TEST_FAILED
  )

  /** Whether a test may expect the error. Others fail the run */
  def canExpect(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        w.statusCode.isUserError && !Unexpected(w.statusCode)
      case _ =>
        false

  /**
    * The diagnosis without the query that messages repeat (the source line, the generated SQL, and
    * DuckDB's `LINE 1: ...`): a test must not match its own query
    */
  def textOf(e: Throwable): String =
    val message = Option(e.getMessage).getOrElse("")
    val located =
      e match
        case w: WvletLangException =>
          val line = UrlRedaction.redact(w.sourceLocation.codeLineAt)
          if line.isEmpty then
            message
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
    before(text, "\n[sql]\n").replaceFirst("^\\[[A-Z_]+\\] ", "").trim

  private def before(s: String, marker: String): String =
    s.indexOf(marker) match
      case -1 =>
        s
      case i =>
        s.substring(0, i)

end TestedError

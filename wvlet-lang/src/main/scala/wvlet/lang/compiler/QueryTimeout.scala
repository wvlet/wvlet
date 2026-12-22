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
package wvlet.lang.compiler

import wvlet.lang.api.StatusCode

/** The time a query may take, as the CLI and the REPL read it */
object QueryTimeout:
  private val Format = """(\d+)\s*(ms|s|m|h)?""".r

  // About 24 days, so that a deadline in nanoseconds doesn't overflow
  private val MaxMillis = BigInt(Int.MaxValue)

  /** The milliseconds of `500ms`, `30s`, `5m`, `1h`, or a number of seconds */
  def parseMillis(text: String): Long =
    val millis =
      text.trim.toLowerCase match
        case Format(n, unit) =>
          BigInt(n) * (
            unit match
              case "ms" =>
                1
              case "m" =>
                60 * 1000
              case "h" =>
                60 * 60 * 1000
              case _ =>
                1000
          )
        case _ =>
          BigInt(0)
    if millis <= 0 || millis > MaxMillis then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid timeout: ${text} (use e.g. 500ms, 30s, 5m, or 1h, up to 24 days)")
    millis.toLong

  /** `millis` as [[parseMillis]] reads it */
  def format(millis: Long): String = Seq((60 * 60 * 1000L, "h"), (60 * 1000L, "m"), (1000L, "s"))
    .collectFirst {
      case (size, unit) if millis % size == 0 =>
        s"${millis / size}${unit}"
    }
    .getOrElse(s"${millis}ms")

end QueryTimeout

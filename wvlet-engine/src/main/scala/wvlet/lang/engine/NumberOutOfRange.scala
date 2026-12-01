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
package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

/** The error of a query that computes a number its type can't hold */
object NumberOutOfRange:
  private val Message = "A number is out of the range of its type"

  /**
    * The query's error for `e`. A JVM that has thrown many overflows throws one exception it made
    * ahead, which has no message: the error then has no detail
    */
  def apply(e: ArithmeticException): WvletLangException = StatusCode
    .INVALID_ARGUMENT
    .newException(Option(e.getMessage).map(m => s"${Message}: ${m}").getOrElse(Message), e)

end NumberOutOfRange

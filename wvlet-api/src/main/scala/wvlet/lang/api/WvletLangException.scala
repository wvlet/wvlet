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

/**
  * WvletLangException is a common exeception type for Wvlet related errors.
  *
  * @param statusCode
  * @param message
  * @param sourceLocation
  * @param cause
  * @param syntaxError
  *   the parts of the message of a SYNTAX_ERROR that has a location
  */
case class WvletLangException(
    statusCode: StatusCode,
    message: String,
    sourceLocation: SourceLocation = SourceLocation.NoSourceLocation,
    cause: Throwable = null,
    syntaxError: Option[SyntaxError] = None
) extends Exception(message, cause)
    with TracedError

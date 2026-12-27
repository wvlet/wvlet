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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.json.JSONParseException

import java.nio.charset.StandardCharsets

/** The records of a database that are JSON files */
object JsonRecord:
  /** The value in the file `bytes`; throws UNSUPPORTED_LOG_FORMAT naming `what` for other text */
  def parse(what: String, bytes: Array[Byte]): JSONValue = parse(
    what,
    String(bytes, StandardCharsets.UTF_8)
  )

  /** The value of `text`; throws UNSUPPORTED_LOG_FORMAT naming `what` for other text */
  def parse(what: String, text: String): JSONValue =
    try
      JSON.parse(text)
    catch
      case e: JSONParseException =>
        throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid ${what}: ${e.getMessage}", e)

end JsonRecord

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

import wvlet.lang.api.StatusCode
import wvlet.uni.util.ULID

import java.util.UUID

/**
  * The id of a request to commit some work, which the caller makes once, saves before the first
  * attempt, and passes with every attempt, so that at most one of them commits. It is a ULID or a
  * UUIDv7. A name isn't accepted: reusing one would drop the second write without an error
  */
object RequestId:
  // The canonical text of a UUID whose version is 7 and whose variant is that of RFC 9562
  private val uuidV7 = "[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}".r

  // 26 characters of Crockford's base 32, at most 128 bits
  private val ulid = "[0-7][0-9a-hjkmnp-tv-z]{25}".r

  /**
    * The transaction id that attempts of request `id` commit under: a ULID as is, and a UUIDv7 as
    * the ULID of the same 128 bits, in lower case as every generated id is
    */
  def txIdOf(id: String): String =
    val lower = id.toLowerCase
    if uuidV7.matches(lower) then
      ULID.fromUUID(UUID.fromString(lower)).toString
    else if ulid.matches(lower) then
      lower
    else
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"A request id must be a ULID or a UUIDv7, but found '${id}'")

end RequestId

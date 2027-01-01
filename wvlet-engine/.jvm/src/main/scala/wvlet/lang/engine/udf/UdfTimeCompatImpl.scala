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
package wvlet.lang.engine.udf

import java.time.LocalDateTime
import java.time.ZoneOffset

/** On the JVM, row functions take and return timestamps as java.time.LocalDateTime (UTC) */
trait UdfTimeCompatImpl extends UdfTimeCompat:
  def timestampToHost(micros: Long): AnyRef = LocalDateTime.ofEpochSecond(
    Math.floorDiv(micros, 1000000L),
    (Math.floorMod(micros, 1000000L) * 1000).toInt,
    ZoneOffset.UTC
  )

  def hostTimestampMicros(v: Any): Option[Long] =
    v match
      case t: LocalDateTime =>
        val s      = t.toEpochSecond(ZoneOffset.UTC)
        val micros = (t.getNano / 1000).toLong
        Some(
          if s < 0 then
            // The whole seconds of -infinity, rounded down, are below the range of a Long
            Math.addExact(Math.multiplyExact(s + 1, 1000000L), micros - 1000000L)
          else
            Math.addExact(Math.multiplyExact(s, 1000000L), micros)
        )
      case _ =>
        None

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

import scala.util.DynamicVariable

/**
  * The time a query's `current_date`, `current_timestamp`, and `now()` read: the time it is
  * planned, or a time bound for the queries planned inside [[QueryClock.at]], such as a build's
  * time, which an incremental model records to move its time windows
  */
object QueryClock:
  private val bound = DynamicVariable[Option[Long]](None)

  /** The current time in epoch microseconds, or the bound one */
  def micros(): Long = bound.value.getOrElse(System.currentTimeMillis() * 1000L)

  /** Runs `body` with queries planned in it reading `micros` as the current time */
  def at[A](micros: Long)(body: => A): A = bound.withValue(Some(micros))(body)

end QueryClock

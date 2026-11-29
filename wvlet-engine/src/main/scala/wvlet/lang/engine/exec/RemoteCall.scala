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
package wvlet.lang.engine.exec

/** Runs the network requests of a query so that a cancel doesn't wait for them */
trait RemoteCallCompat:
  /**
    * Run `body`, which blocks on the network. When the current thread's query is cancelled or
    * fails, this stops waiting and throws QUERY_CANCELLED
    */
  def run[A](body: => A): A

  /** Wait before a retry, where the platform can */
  def pause(millis: Long): Unit

  /** Up to how many bytes one request may return */
  def maxResponseBytes: Int

object RemoteCall extends RemoteCallCompatImpl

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

/** Scala.js has a single thread, so a request can't be given up. Node.js caps its responses */
trait RemoteCallCompatImpl extends RemoteCallCompat:
  def run[A](body: => A): A =
    QueryToken.check()
    body

  def pause(millis: Long): Unit = ()

  // uni's synchronous Node.js client returns up to 16 MiB, headers included
  def maxResponseBytes: Int = 8 * 1024 * 1024

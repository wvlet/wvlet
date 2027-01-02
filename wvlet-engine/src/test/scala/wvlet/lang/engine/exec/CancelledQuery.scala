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

/** Runs queries that a test cancels on its own thread */
object CancelledQuery:
  /**
    * [[QueryToken.asQuery]], which leaves a cancelled query's thread interrupted for its caller.
    * The interrupt is cleared here, as it would fail the next test that waits on this thread
    */
  def run[A](body: QueryToken => A): A =
    try QueryToken.asQuery(body)
    finally TaskRunner.takeInterrupt()

end CancelledQuery

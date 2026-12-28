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

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.query.QueryResources

object EndedUsage:
  private val WaitMillis = 100

  /**
    * What a query that ended used. A pool thread adds its CPU time right after the query can see
    * the task's result, so this waits a moment for those that are about to. CPU time stays unknown
    * if a thread works on
    */
  def of(r: QueryResources): ResourceUsage =
    var left = WaitMillis
    while r.isWorking && left > 0 do
      Thread.sleep(1)
      left -= 1
    r.usage

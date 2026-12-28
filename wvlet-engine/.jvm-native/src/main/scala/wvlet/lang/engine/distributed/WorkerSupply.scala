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
package wvlet.lang.engine.distributed

/** What starts workers for a [[ClusterCoordinator]] when its queries need them, and stops them */
trait WorkerSupply:
  /** The most workers it keeps */
  def maxWorkers: Int

  /** The task slots of each */
  def slots: Int

  /** The engine threads of each */
  def threads: Int

  /** How long a worker takes from its start until it takes tasks, as the last ones did */
  def startMillis: Long

  /** Why workers can't be started, once that failed several times in a row */
  def failure: Option[String]

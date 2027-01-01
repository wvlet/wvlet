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

/** Runs each task when it is submitted, but plans as if tasks ran four at a time */
object FourAtATime extends TaskRunner:
  def parallelism: Int                               = 4
  def submit[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)

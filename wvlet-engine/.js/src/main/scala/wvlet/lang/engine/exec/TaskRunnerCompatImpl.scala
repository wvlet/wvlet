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

/** Scala.js has a single thread: tasks run one at a time when submitted */
trait TaskRunnerCompatImpl extends TaskRunnerCompat:
  def default: TaskRunner = TaskRunner.Sequential

  def awaitNotify(lock: AnyRef): Unit =
    throw IllegalStateException("Nothing else runs on Scala.js to wait for")

  def awaitingRemote[A](body: => A): A = body

  def takeInterrupt(): Boolean = false

  def restoreInterrupt(): Unit = ()

  def threadCpuNanos(): Long = -1L

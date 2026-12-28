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
package wvlet.lang.server.job

import wvlet.lang.api.v1.job.TaskAttempt

import java.util.concurrent.Executor
import scala.collection.mutable

/** Records what it is asked for, when the test runs it */
class FakeLauncher extends QuerierLauncher:
  private val queue = mutable.Queue.empty[Runnable]

  val launched = mutable.ListBuffer.empty[TaskAttempt]
  val requests = mutable.ListBuffer.empty[QuerierLaunch]
  val stopped  = mutable.ListBuffer.empty[(TaskAttempt, Boolean)]
  val queriers = mutable.HashMap.empty[TaskAttempt, LaunchedQueriers]

  /** Why the next launches fail */
  var problem = Option.empty[String]

  /** Runs after the next launch, whose answer is then lost */
  var beforeLostAnswer = Option.empty[QuerierLaunch => Unit]

  val executor: Executor = r => synchronized(queue += r)

  def runAll(): Unit =
    while synchronized(queue.nonEmpty) do
      synchronized(queue.dequeue()).run()

  /** Whether others can read the codes */
  var showsCode = false

  override def launch(launch: QuerierLaunch): Option[String] =
    problem.foreach(p => throw IllegalStateException(p))
    launched += launch.attempt
    requests += launch
    beforeLostAnswer.foreach { body =>
      beforeLostAnswer = None
      body(launch)
      throw IllegalStateException("no answer")
    }
    Some(s"container-${launch.id}")

  override def check(attempts: Seq[TaskAttempt]): Map[TaskAttempt, LaunchedQueriers] =
    attempts.flatMap(a => queriers.get(a).map(a -> _)).toMap

  override def stop(attempt: TaskAttempt, hasReported: Boolean): Unit =
    stopped += attempt -> hasReported

  /** What a sweep finds */
  var leftovers = Seq.empty[QuerierLaunch]

  override def sweep(isOver: (TaskAttempt, String) => Boolean): Unit =
    leftovers = leftovers.filterNot(l => isOver(l.attempt, l.id))

end FakeLauncher

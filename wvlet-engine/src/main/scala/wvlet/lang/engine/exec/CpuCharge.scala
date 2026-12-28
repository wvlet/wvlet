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

import wvlet.lang.compiler.query.QueryResources

/**
  * Counts the CPU time that threads spend for a query. The thread's CPU clock is read when it
  * starts and stops working for the query, so once per pool task, and once per pull of a streamed
  * query
  */
private[exec] object CpuCharge:
  /** What a thread is charged to, and the CPU time in it that another query is charged for */
  private final class Frame(val resources: QueryResources):
    var excluded: Long = 0

  private val running = ThreadLocal[Frame]()

  def run[A](resources: QueryResources)(body: => A): A =
    val outer = running.get()
    if outer != null && (outer.resources eq resources) then
      body
    else
      val frame = Frame(resources)
      resources.startWork()
      val start = TaskRunner.threadCpuNanos()
      running.set(frame)
      try
        body
      finally
        running.set(outer)
        val end = TaskRunner.threadCpuNanos()
        if start < 0 || end < 0 then
          resources.endWork(None)
        else
          resources.endWork(Some(end - start - frame.excluded))
          if outer != null then
            outer.excluded += end - start

end CpuCharge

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

import com.sun.management.HotSpotDiagnosticMXBean
import com.sun.management.VMOption
import wvlet.uni.log.LogSupport

import java.lang.management.ManagementFactory
import scala.util.control.NonFatal

/**
  * The heap of a worker process keeps the size that its queries needed. G1 shrinks a heap that is
  * mostly free after each marking cycle, and starts those cycles more often in a small heap. So the
  * heap of a worker that runs a query now and then stays small, and grows again during each query
  */
object WorkerHeap extends LogSupport:
  private[distributed] val Flag = "MaxHeapFreeRatio"

  /** Keep the heap from now on, unless the flag was set for this process, as in `JAVA_OPTS` */
  def keep(): Unit =
    try
      val vm = ManagementFactory.getPlatformMXBean(classOf[HotSpotDiagnosticMXBean])
      if vm != null && vm.getVMOption(Flag).getOrigin == VMOption.Origin.DEFAULT then
        vm.setVMOption(Flag, "100")
    catch
      // A JVM without the flag, or without the module that sets it: the worker runs all the same
      case e @ (NonFatal(_) | _: LinkageError) =>
        debug(s"Can't set ${Flag}: ${e.getMessage}")

end WorkerHeap

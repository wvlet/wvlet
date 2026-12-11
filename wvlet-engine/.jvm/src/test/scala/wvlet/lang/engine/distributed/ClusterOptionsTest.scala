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

import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/** Task slots, tasks per stage, and hash buckets from a cluster's size */
class ClusterOptionsTest extends UniTest:
  private val sized = OptimizerOptions()
  private val fixed = OptimizerOptions().withDisabled(Optimization.DistributedSizedTasks)

  test("should size slots, tasks, and buckets from workers and their threads") {
    val c4 = ClusterOptions().withWorkers(4).withWorkerThreads(5).resolved(sized)
    (c4.taskSlots, c4.stageTasks, c4.hashBuckets) shouldBe (2, 8, 32)
    val c1 = ClusterOptions().withWorkers(1).withWorkerThreads(20).resolved(sized)
    (c1.taskSlots, c1.stageTasks, c1.hashBuckets) shouldBe (10, 10, 64)
    val c8 = ClusterOptions().withWorkers(8).withWorkerThreads(2).resolved(sized)
    (c8.taskSlots, c8.stageTasks, c8.hashBuckets) shouldBe (2, 16, 64)
  }

  test("should keep sizes that are set, and the old constants without distributed_sized_tasks") {
    val set = ClusterOptions().withWorkers(4).withSlots(3).withTasks(5).withBuckets(8)
    val r   = set.resolved(sized)
    (r.taskSlots, r.stageTasks, r.hashBuckets) shouldBe (3, 5, 8)
    val off = ClusterOptions().withWorkers(8).withWorkerThreads(20).resolved(fixed)
    (off.taskSlots, off.stageTasks, off.hashBuckets) shouldBe (2, 4, 16)
    // Resolving twice changes nothing
    r.resolved(sized) shouldBe r
  }

  test("should give a worker process the slots its coordinator plans for") {
    // A worker with more slots than planned leases more than its share of a stage's tasks
    ClusterWorkerMain.defaultSlots(WvletEngine(optimizer = sized)) shouldBe
      ClusterOptions().withWorkers(2).resolved(sized).taskSlots
    ClusterWorkerMain.defaultSlots(WvletEngine(optimizer = fixed)) shouldBe
      TaskRunner.default.parallelism
  }

end ClusterOptionsTest

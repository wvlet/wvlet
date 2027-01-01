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

import wvlet.lang.test.Eventually
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** [[ThreadPoolRunner]]'s tasks of [[TaskGroup]]s, on the fair pool */
class ThreadPoolRunnerFairTest extends UniTest with Eventually:

  test("should run tasks in the submitter's group, and their own tasks too") {
    val runner = ThreadPoolRunner(2)
    try
      val g                           = TaskGroup.newGroup()
      val (outer, inner, coordinated) =
        TaskGroup.withGroup(g) {
          runner
            .submit { () =>
              val inner = runner.submit(() => TaskGroup.current).get()
              (TaskGroup.current, inner, runner.coordinate(() => TaskGroup.current).get())
            }
            .get()
        }
      outer shouldBeTheSameInstanceAs g
      inner shouldBeTheSameInstanceAs g
      coordinated shouldBeTheSameInstanceAs g
      // Outside a group, tasks run on the FIFO pool, without a group
      runner.submit(() => TaskGroup.current).get() shouldBe null
      g.runNanos > 0 shouldBe true
    finally
      runner.shutdown()
  }

  test("should rethrow a task's exception") {
    val runner = ThreadPoolRunner(2)
    try
      val h = TaskGroup.asQuery()(runner.submit(() => throw IllegalStateException("boom")))
      intercept[IllegalStateException](h.get()).getMessage shouldBe "boom"
    finally
      runner.shutdown()
  }

  // Runs out of memory in the given calls of add, poll, and finished, counted from 0
  private class FailingQueue(
      adds: Set[Int] = Set.empty,
      polls: Set[Int] = Set.empty,
      finishes: Set[Int] = Set.empty
  ) extends FairTaskQueue[PoolTask[?]]:
    private var added  = 0
    private var polled = 0
    private var ended  = 0

    override def finished(p: FairTaskQueue.Picked[PoolTask[?]], nanos: Long): Unit =
      ended += 1
      if finishes(ended - 1) then
        throw OutOfMemoryError("test finished")
      super.finished(p, nanos)

    override def add(group: TaskGroup, task: PoolTask[?], now: Long): Unit =
      added += 1
      if adds(added - 1) then
        throw OutOfMemoryError("test add")
      super.add(group, task, now)

    override def poll(now: Long): FairTaskQueue.Picked[PoolTask[?]] =
      polled += 1
      if polls(polled - 1) then
        throw OutOfMemoryError("test poll")
      super.poll(now)

  private def withPool[A](queue: FairTaskQueue[PoolTask[?]])(f: FairPool => A): A =
    val pool = FairPool(
      1,
      r =>
        val t = Thread(r)
        t.setDaemon(true)
        t
      ,
      queue
    )
    try f(pool)
    finally pool.shutdown()

  test("should fail a task that can't be queued for lack of memory, and run the next ones") {
    withPool(FailingQueue(adds = Set(0, 2))) { pool =>
      val g       = TaskGroup.newGroup()
      val results = (0 until 5).map { i =>
        val f = pool.submit(g, () => i)
        try
          f.get(10, TimeUnit.SECONDS)
        catch
          case e: ExecutionException =>
            e.getCause.getMessage
      }
      results shouldBe Seq("test add", 1, "test add", 3, 4)
    }
  }

  test("should run a task that couldn't be taken for lack of memory later") {
    withPool(FailingQueue(polls = Set(0, 1, 3))) { pool =>
      val g     = TaskGroup.newGroup()
      val tasks = (0 until 5).map(i => pool.submit(g, () => i))
      tasks.map(_.get(10, TimeUnit.SECONDS)) shouldBe (0 until 5)
    }
  }

  test("should keep its workers when accounting a task runs out of memory") {
    withPool(FailingQueue(finishes = Set(0, 1, 3))) { pool =>
      val g     = TaskGroup.newGroup()
      val tasks = (0 until 5).map(i => pool.submit(g, () => i))
      tasks.map(_.get(10, TimeUnit.SECONDS)) shouldBe (0 until 5)
      pool.submit(g, () => 5).get(10, TimeUnit.SECONDS) shouldBe 5
    }
  }

  test("should run a short query's tasks before a long query's queued tasks") {
    val runner = ThreadPoolRunner(2)
    try
      val done                            = ConcurrentLinkedQueue[String]()
      def busy(label: String): () => Unit =
        () =>
          Thread.sleep(2)
          done.add(label)
      val longs  = TaskGroup.asQuery()((1 to 200).map(_ => runner.submit(busy("long"))))
      val shorts = TaskGroup.asQuery()((1 to 10).map(_ => runner.submit(busy("short"))))
      shorts.foreach(_.get())
      val longsBefore = AtomicInteger(0)
      val it          = done.iterator()
      var shortsSeen  = 0
      while shortsSeen < 10 && it.hasNext do
        if it.next() == "short" then
          shortsSeen += 1
        else
          longsBefore.incrementAndGet()
      // FIFO would run all 200 long tasks first; the groups take turns instead
      longsBefore.get() < 50 shouldBe true
      longs.foreach(_.get())
    finally
      runner.shutdown()
  }

  test("should run fair coordinator tasks in their group, counting coordinator time") {
    val runner = ThreadPoolRunner(2)
    try
      val g                       = TaskGroup.newGroup(fairCoordinators = true)
      val (inCoordinator, inTask) =
        TaskGroup.withGroup(g) {
          runner
            .coordinate { () =>
              Thread.sleep(2)
              (TaskGroup.current, runner.submit(() => TaskGroup.current).get())
            }
            .get()
        }
      inCoordinator shouldBeTheSameInstanceAs g
      inTask shouldBeTheSameInstanceAs g
      // A worker accounts a task after completing its future: wait for it
      eventually("the worker to count its tasks", seconds = 10) {
        g.finishedCoordinators >= 1 && g.finishedTasks >= 1
      }
      g.finishedCoordinators shouldBe 1L
      g.coordinatorNanos >= 2000000L shouldBe true
      // Only the pool task counts as run time
      g.finishedTasks shouldBe 1L
    finally
      runner.shutdown()
  }

end ThreadPoolRunnerFairTest

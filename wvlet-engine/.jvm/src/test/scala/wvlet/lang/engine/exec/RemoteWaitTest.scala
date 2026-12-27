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

import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** Tasks of a [[FairPool]] that wait for remote reads (`lend_remote_waits`) */
class RemoteWaitTest extends UniTest:
  private def withPool[A](threads: Int, spares: Int)(f: FairPool => A): A =
    val pool = FairPool(
      threads,
      r =>
        val t = Thread(r)
        t.setDaemon(true)
        t
      ,
      FairTaskQueue(),
      spares
    )
    try f(pool)
    finally pool.shutdown()

  /** Counts how many bodies run at once */
  private class Gauge:
    private val now             = AtomicInteger(0)
    private val most            = AtomicInteger(0)
    def peak: Int               = most.get()
    def apply[A](body: => A): A =
      val n = now.incrementAndGet()
      most.updateAndGet(math.max(_, n))
      try body
      finally now.decrementAndGet()

  private val lending = TaskGroup.newGroup(lendsRemoteWaits = true)

  test("should run queued tasks while others wait for remote reads, up to the spare threads") {
    withPool(2, 4) { pool =>
      // Six tasks wait at once only when the pool's two threads and its four spares run them
      val all   = CountDownLatch(6)
      val tasks = (0 until 6).map { i =>
        pool.submit(
          lending,
          () =>
            TaskRunner.awaitingRemote {
              all.countDown()
              all.await(10, TimeUnit.SECONDS)
            }
        )
      }
      tasks.map(_.get(20, TimeUnit.SECONDS)) shouldBe Seq.fill(6)(true)
      pool.spareThreads shouldBe 4
    }
  }

  test("should add no thread for a query without the option, nor for tasks that don't wait") {
    withPool(2, 4) { pool =>
      val waits                                  = Gauge()
      def run(g: TaskGroup, wait: Boolean): Unit =
        val tasks = (0 until 8).map { _ =>
          pool.submit(
            g,
            () =>
              if wait then
                TaskRunner.awaitingRemote(waits(Thread.sleep(5)))
              else
                waits(Thread.sleep(5))
          )
        }
        tasks.foreach(_.get(10, TimeUnit.SECONDS))
      run(TaskGroup.newGroup(), wait = true)
      run(lending, wait = false)
      pool.spareThreads shouldBe 0
      waits.peak <= 2 shouldBe true
    }
  }

  test("should start no more tasks than its threads while none of them waits") {
    withPool(2, 6) { pool =>
      val starting = Gauge()
      val tasks    = (0 until 60).map { i =>
        pool.submit(
          lending,
          () =>
            // Before its wait, a task runs only in a slot of its own
            starting(Thread.sleep(1))
            TaskRunner.awaitingRemote(Thread.sleep(3))
            i
        )
      }
      tasks.map(_.get(20, TimeUnit.SECONDS)) shouldBe (0 until 60)
      starting.peak <= 2 shouldBe true
      // Every slot was given back
      val deadline = System.nanoTime() + 5000000000L
      while pool.load.busy > 0 && System.nanoTime() < deadline do
        Thread.sleep(5)
      pool.load shouldBe TaskRunner.Load(threads = 2, busy = 0, waitingTasks = 0)
    }
  }

  test("should finish when a waiting task holds a lock that the tasks run meanwhile need") {
    withPool(1, 3) { pool =>
      val lock  = Object()
      val tasks = (0 until 8).map { i =>
        pool.submit(
          lending,
          () =>
            lock.synchronized {
              TaskRunner.awaitingRemote(Thread.sleep(5))
              i
            }
        )
      }
      tasks.map(_.get(20, TimeUnit.SECONDS)) shouldBe (0 until 8)
    }
  }

  test("should give the slot back when a remote read fails") {
    withPool(1, 1) { pool =>
      val failed = pool.submit(
        lending,
        () => TaskRunner.awaitingRemote[Int](throw IllegalStateException("boom"))
      )
      intercept[java.util.concurrent.ExecutionException](failed.get(10, TimeUnit.SECONDS))
      pool.submit(lending, () => 1).get(10, TimeUnit.SECONDS) shouldBe 1
    }
  }

  test("should fail no task when a spare thread can't be started") {
    val started = AtomicInteger(0)
    val pool    = FairPool(
      1,
      r =>
        if started.incrementAndGet() > 1 then
          throw OutOfMemoryError("test thread")
        val t = Thread(r)
        t.setDaemon(true)
        t
      ,
      FairTaskQueue(),
      4
    )
    try
      val tasks = (0 until 10).map { i =>
        pool.submit(
          lending,
          () =>
            TaskRunner.awaitingRemote(Thread.sleep(2))
            i
        )
      }
      tasks.map(_.get(10, TimeUnit.SECONDS)) shouldBe (0 until 10)
      started.get() > 1 shouldBe true
      pool.spareThreads shouldBe 0
    finally
      pool.shutdown()
  }

  test("should count tasks that wait for remote reads as busy") {
    withPool(2, 0) { pool =>
      val waiting = CountDownLatch(2)
      val done    = CountDownLatch(1)
      val tasks   = (0 until 2).map(_ =>
        pool.submit(
          lending,
          () =>
            TaskRunner.awaitingRemote {
              waiting.countDown()
              done.await(10, TimeUnit.SECONDS)
            }
        )
      )
      waiting.await(10, TimeUnit.SECONDS) shouldBe true
      pool.load.busy shouldBe 2
      done.countDown()
      tasks.foreach(_.get(10, TimeUnit.SECONDS))
    }
  }

  test("should end its spare threads under local tasks once no remote read is left") {
    withPool(1, 3) { pool =>
      val tasks = (0 until 12).map(_ =>
        pool.submit(lending, () => TaskRunner.awaitingRemote(Thread.sleep(20)))
      )
      tasks.foreach(_.get(10, TimeUnit.SECONDS))
      pool.spareThreads > 0 shouldBe true
      val deadline = System.nanoTime() + 20000000000L
      while pool.spareThreads > 0 && System.nanoTime() < deadline do
        pool.submit(lending, () => Thread.sleep(1)).get(10, TimeUnit.SECONDS)
      pool.spareThreads shouldBe 0
    }
  }

  test("should end its spare threads once they are idle") {
    withPool(1, 3) { pool =>
      val tasks = (0 until 12).map(_ =>
        pool.submit(lending, () => TaskRunner.awaitingRemote(Thread.sleep(20)))
      )
      tasks.foreach(_.get(10, TimeUnit.SECONDS))
      pool.spareThreads > 0 shouldBe true
      val deadline = System.nanoTime() + 20000000000L
      while pool.spareThreads > 0 && System.nanoTime() < deadline do
        Thread.sleep(50)
      pool.spareThreads shouldBe 0
    }
  }

end RemoteWaitTest

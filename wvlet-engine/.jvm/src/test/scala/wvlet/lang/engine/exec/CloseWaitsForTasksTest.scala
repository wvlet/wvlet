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

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

/** A query that ends before it has read every row leaves no task running and no memory counted */
class CloseWaitsForTasksTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
  private val k      = ColRef(0, PType.Int64, "k")

  private def input: Operator = BatchesOp(
    schema,
    (0 until 10).map { b =>
      val n = 1000
      Batch(
        Array(
          LongVec(PType.Int64, Array.tabulate(n)(i => (b * n + i).toLong), null),
          LongVec(PType.Int64, Array.fill(n)(1L), null)
        ),
        n
      )
    }
  )

  /** Runs tasks on `pool`, holding those after the first `free` ones until [[gate]] opens */
  private class GatedRunner(pool: TaskRunner, free: Int) extends TaskRunner:
    private val submitted = AtomicInteger()
    val held              = CountDownLatch(1)
    val gate              = CountDownLatch(1)
    val running           = AtomicInteger()

    def parallelism: Int = pool.parallelism

    def submit[A](task: () => A): TaskRunner.Handle[A] =
      val isFree = submitted.getAndIncrement() < free
      pool.submit { () =>
        running.incrementAndGet()
        try
          if !isFree then
            held.countDown()
            gate.await()
          task()
        finally
          running.decrementAndGet()
      }

  end GatedRunner

  /** Closes an operator after its first batch, while tasks for its later batches run */
  private def closeEarly(free: Int)(newOp: TaskRunner => Operator): Unit =
    val pool    = ThreadPoolRunner(4)
    val runner  = GatedRunner(pool, free)
    val memory  = MemoryPool()
    val query   = memory.newQuery()
    val op      = MemoryContext.withCurrent(query)(newOp(runner))
    var atClose = -1
    val closing = Thread { () =>
      op.close()
      query.close()
      atClose = runner.running.get()
    }
    try
      op.next().size > 0 shouldBe true
      runner.held.await(30, TimeUnit.SECONDS) shouldBe true
      closing.start()
      // Without the wait, the operator is closed by now
      closing.join(200)
      runner.gate.countDown()
      closing.join()
      // Tasks that outlive the query reserve memory that nothing returns
      while runner.running.get() > 0 do
        Thread.sleep(1)
      (atClose, memory.reservedBytes) shouldBe (0, 0L)
    finally
      runner.gate.countDown()
      pool.shutdown()

  end closeEarly

  test("should wait for the partitions of an aggregation") {
    // The routing runs on the calling thread, so each task is a partition
    closeEarly(free = 1) { runner =>
      PartitionedAggOp(
        input,
        IndexedSeq(k),
        IndexedSeq(AggCall("count", Nil, false, None, PType.Int64)),
        Schema(IndexedSeq(Field("k", PType.Int64), Field("n", PType.Int64))),
        runner,
        minParallelRows = 0,
        parallelPartitioning = false
      )
    }
  }

  test("should wait for the output ranges of a sort") {
    // Four tasks sort chunks of the input before those that merge them
    closeEarly(free = 5) { runner =>
      SortOp(input, Seq(SortKey(k, false, false)), None, runner, minParallelRows = 0)
    }
  }

  test("should keep no result that was taken, and stop only the tasks left") {
    val calls                                  = Seq.newBuilder[String]
    def handle(i: Int): TaskRunner.Handle[Int] =
      new TaskRunner.Handle[Int]:
        def get(): Int =
          calls += s"get ${i}"
          i
        def cancel(): Unit = calls += s"cancel ${i}"
    val results = TaskRunner.Results((0 until 3).map(handle))
    results.next() shouldBe 0
    results.stop()
    results.stop()
    results.hasNext shouldBe false
    calls.result() shouldBe Seq("get 0", "cancel 1", "cancel 2", "get 1", "get 2")
  }

end CloseWaitsForTasksTest

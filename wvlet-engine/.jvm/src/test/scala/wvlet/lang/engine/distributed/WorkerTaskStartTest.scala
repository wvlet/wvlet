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
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit

/** Consumers that ask for the pages of an attempt before its worker started it */
class WorkerTaskStartTest extends UniTest:
  private val attempt = AttemptId("q1", 0, 0, 1)

  /** Leases what is put into `leases`, to the worker whose task threads ask */
  private class Api extends CoordinatorApi:
    val leases = LinkedBlockingQueue[TaskLease]()

    def register(r: WorkerRegistration): Unit                                          = ()
    def heartbeat(worker: String, load: WorkerLoad, draining: Boolean): HeartbeatReply =
      HeartbeatReply(Set.empty)

    def lease(worker: String, leafOnly: Boolean, waitMillis: Long): Option[TaskLease] = Option(
      leases.poll(waitMillis, TimeUnit.MILLISECONDS)
    )

    def locate(task: ProducerTask, avoid: Int, waitMillis: Long): ProducerLocation =
      ProducerLocation.Wait

    def complete(
        worker: String,
        attempt: AttemptId,
        stats: IndexedSeq[BucketStats],
        keys: Map[Int, KeyStats],
        files: Seq[WrittenFile]
    ): Unit = ()

    def fail(worker: String, attempt: AttemptId, error: Throwable, cause: TaskFailure): Unit = ()
    def bloom(query: String, id: Long): Array[Byte] = Array.emptyByteArray

  end Api

  private def withWorker[A](f: (Api, ClusterWorker) => A): A =
    val api    = Api()
    val worker = ClusterWorker(
      WorkerInfo("w1", "local/w1"),
      WvletEngine(),
      api,
      (_, _, _, _) => (_, _, _) => FetchResult.UnknownAttempt,
      ClusterOptions().withSlots(1).withHeartbeatMillis(20)
    )
    worker.start()
    try f(api, worker)
    finally worker.close()

  test("should wake a consumer when the attempt it waits for starts") {
    withWorker { (api, worker) =>
      val waiting = CountDownLatch(1)
      // Leased once the consumer found that the attempt hasn't started. Its fragment is invalid, but
      // the attempt has an output from its start on
      val coordinator = Thread { () =>
        waiting.await()
        api
          .leases
          .put(
            TaskLease(
              attempt,
              Array.emptyByteArray,
              LocalObjects.none,
              1,
              ExchangePartitioning.Hash(IndexedSeq(0), 1),
              Map.empty,
              None,
              ExchangeDurability.None,
              1000,
              None
            )
          )
      }
      coordinator.start()
      val t0  = System.nanoTime()
      val out = PageTransport.started(
        worker.output,
        attempt,
        60_000L,
        (a, millis) =>
          waiting.countDown()
          worker.awaitStart(a, millis)
      )
      out.isRight shouldBe true
      (System.nanoTime() - t0 < 30_000_000_000L) shouldBe true
    }
  }

  test("should stop waiting for an attempt that doesn't start") {
    withWorker { (_, worker) =>
      PageTransport.started(worker.output, attempt, 20L, worker.awaitStart) shouldBe Left(false)
    }
  }

end WorkerTaskStartTest

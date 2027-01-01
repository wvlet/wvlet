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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.vector.*

import java.net.ServerSocket
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/** Workers that the server, or another worker, can't reach at their advertised address */
class ClusterReachabilityTest extends TpchClusterSuite:
  private val token = ClusterToken("reachability-token")

  private val engine = tpchEngine()

  private val options = ClusterOptions()
    .withWorkers(2)
    .withSlots(2)
    .withTasks(4)
    .withHeartbeatMillis(20)
    .withLeaseMillis(300)

  private def withCluster[A](f: HttpCluster => A): A =
    val cluster = HttpCluster(engine, options, "127.0.0.1", 0, token)
    try f(cluster)
    finally cluster.close()

  private def worker(coordinatorPort: Int, advertise: String): HttpClusterWorker = localWorker(
    "w1",
    s"http://127.0.0.1:${coordinatorPort}",
    token,
    options,
    advertisedHost = advertise
  )

  private def freePort(): Int =
    val s = ServerSocket(0)
    try s.getLocalPort
    finally s.close()

  test("should refuse a worker until the server reaches its address") {
    withCluster { cluster =>
      val port    = freePort()
      val address = s"http://127.0.0.1:${port}"
      def join()  = HttpCoordinatorClient(s"http://127.0.0.1:${cluster.boundPort}", token).register(
        WorkerRegistration(WorkerInfo("w1", address), slots = 1, threads = 1)
      )
      val e = intercept[WvletLangException](join())
      e.statusCode shouldBe StatusCode.WORKER_UNREACHABLE
      e.getMessage shouldContain s"can't reach worker w1 at ${address}"
      e.getMessage shouldContain "--advertise"
      cluster.coordinator.liveWorkers shouldBe 0

      val server = WorkerServer(_ => Left(false), "127.0.0.1", port, token, 10)
      try
        join()
        cluster.coordinator.liveWorkers shouldBe 1
      finally
        server.close()
    }
  }

  test("should say that the host name of a worker doesn't resolve") {
    withCluster { cluster =>
      val e = intercept[WvletLangException] {
        HttpCoordinatorClient(s"http://127.0.0.1:${cluster.boundPort}", token).register(
          WorkerRegistration(WorkerInfo("w1", "http://no-such-host.invalid:1"), 1, 1)
        )
      }
      e.getMessage shouldContain "its host name doesn't resolve"
    }
  }

  test("should join again after a refusal") {
    withCluster { cluster =>
      val refusals = AtomicInteger(3)
      val api      =
        ForwardingCoordinator(cluster.coordinator) { r =>
          if refusals.getAndDecrement() > 0 then
            throw StatusCode.WORKER_UNREACHABLE.newException("not yet")
        }
      val server = CoordinatorServer(api, "127.0.0.1", 0, token)
      try
        val w = worker(server.boundPort, "127.0.0.1")
        try eventually("one live worker")(cluster.coordinator.liveWorkers == 1)
        finally w.close()
      finally
        server.close()
    }
  }

  test("should answer a failed read of a worker in this process as one over HTTP") {
    val spool =
      new MemorySpool:
        override def read(loc: SpoolLocation): ExchangePage =
          throw java.io.IOException("unreadable")
    val buf = ExchangeBuffer(
      ProducerTask("q1", 1, 0),
      1,
      ExchangeDurability.Local,
      spool,
      Long.MaxValue,
      0L
    )
    buf.setReaders(0, Set("a"))
    buf.add(0, Batch(Array(LongVec(PType.Int64, Array(1L), null)), 1))
    buf.fetch("a", 0, 1L, Long.MaxValue)
    buf.memorySeqs(0) shouldBe Seq()
    val f = PageTransport.direct(
      _ => Right(AttemptOutput(buf)),
      AttemptId("q1", 1, 0, 1),
      "a",
      waitMillis = 1,
      idleMillis = 1
    )
    f.fetch(0, 0L, Long.MaxValue) shouldBe FetchResult.UnknownAttempt
    // The stream's own fetch then asks for another attempt
    f.fetchStarts(IndexedSeq(0), Long.MaxValue) shouldBe IndexedSeq.empty
  }

  // Runs q3 on two workers in this process. `drops` says which fetches by a worker, or by the
  // "server", from another one fail
  private def runWith(drops: (String, ProducerTask) => Boolean): (ClusterStats, Long) =
    val workers                                    = ConcurrentHashMap[String, ClusterWorker]()
    def transportOf(reader: String): PageTransport =
      (w: WorkerInfo, task: ProducerTask, attempt: Int, consumer: String) =>
        val f = PageTransport.direct(
          workers.get(w.id).output,
          AttemptId(task.query, task.stage, task.task, attempt),
          consumer,
          options.heartbeatMillis,
          1
        )
        (bucket: Int, from: Long, maxBytes: Long) =>
          if w.id != reader && drops(reader, task) then
            FetchResult.UnknownAttempt
          else
            f.fetch(bucket, from, maxBytes)
    val coordinator = ClusterCoordinator(engine, options, transportOf("server"))
    try
      Seq("w1", "w2").foreach { id =>
        workers.put(
          id,
          ClusterWorker(
            WorkerInfo(id, s"local/${id}"),
            WvletEngine(),
            coordinator,
            transportOf(id),
            options
          )
        )
      }
      workers.values.forEach(_.start())
      val plan = withQuery("q3")(engine.runtimePlan(_))
      val rows = coordinator.run(coordinator.prepare(plan), ClusterCancel())
      try coordinator.stats -> rows.rowCount.toLong
      finally rows.close()
    finally
      coordinator.close()
      workers.values.forEach(_.kill())
    end try

  end runWith

  test("should fetch again after a dropped connection between two workers") {
    val dropped       = ConcurrentHashMap.newKeySet[ProducerTask]()
    val (stats, rows) = runWith((_, task) => dropped.add(task))
    dropped.isEmpty shouldBe false
    rows shouldBe 10L
    stats.queryRetries.get() shouldBe 0L
    stats.lostWorkers.get() shouldBe 0L
  }

  test("should end a query whose workers can't reach each other") {
    val e = intercept[WvletLangException](runWith((reader, _) => reader != "server"))
    e.statusCode shouldBe StatusCode.WORKER_UNREACHABLE
    e.getMessage shouldContain "got no pages from worker w"
    e.getMessage shouldContain "--advertise"
  }

  test("should end a query whose result the server can't fetch, without another run") {
    val e = intercept[WvletLangException](runWith((reader, _) => reader == "server"))
    e.statusCode shouldBe StatusCode.WORKER_UNREACHABLE
    e.getMessage.startsWith("The server got no pages from worker w") shouldBe true
  }

end ClusterReachabilityTest

/** Passes every call to `api`, after `onRegister` for a registration */
private class ForwardingCoordinator(api: CoordinatorApi)(onRegister: WorkerRegistration => Unit)
    extends CoordinatorApi:
  def register(r: WorkerRegistration): Option[ObjectDatabase] =
    onRegister(r)
    api.register(r)

  export api.{register as _, *}

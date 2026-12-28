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

import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.uni.test.UniTest

/**
  * A shared Bloom filter fetched over HTTP (`distributed_worker_shared_blooms`) reaches the worker
  * as the coordinator stored it, so the worker reads it as it would from an in-process coordinator
  */
class HttpBloomFetchTest extends UniTest:
  private val filter = KeyBloom.empty(1 << 16)
  Seq(1L, 42L, 1L << 40).foreach(filter.add)

  private object Api extends CoordinatorApi:
    def register(r: WorkerRegistration): Option[ObjectDatabase]                        = None
    def heartbeat(worker: String, load: WorkerLoad, draining: Boolean): HeartbeatReply = ???
    def lease(
        worker: String,
        leafOnly: Boolean,
        waitMillis: Long,
        call: LeaseCall
    ): Option[TaskLease] = None

    def locate(task: ProducerTask, avoid: Int, waitMillis: Long): ProducerLocation = ???
    def complete(
        worker: String,
        attempt: AttemptId,
        stats: IndexedSeq[BucketStats],
        keys: Map[Int, KeyStats],
        files: Seq[WrittenFile],
        used: ResourceUsage
    ): Unit = ()

    def fail(worker: String, attempt: AttemptId, error: Throwable, cause: TaskFailure): Unit = ()
    def bloom(query: String, id: Long): Array[Byte]                                          =
      if query == "q1" && id == 7L then
        ClusterWire.write(filter.write(_))
      else
        Array.emptyByteArray

  private val server = CoordinatorServer(Api, "127.0.0.1", 0, ClusterToken("t"))
  private val client = HttpCoordinatorClient(
    s"http://127.0.0.1:${server.boundPort}",
    ClusterToken("t")
  )

  override def afterAll: Unit = server.close()

  test("should read a fetched Bloom filter as the coordinator wrote it") {
    val b = ClusterWire.read(client.bloom("q1", 7L))(KeyBloom.read)
    b.words.toSeq shouldBe filter.words.toSeq
    b.mayContain(42L) shouldBe true
  }

  test("should fetch no bytes for a query that ended") {
    client.bloom("q2", 7L).length shouldBe 0
  }

end HttpBloomFetchTest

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
package wvlet.lang.oltp

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class ReplicaClientTest extends UniTest:
  private def k(i: Int): Bytes = Bytes(f"key-${i}%05d")

  private case class Setup(store: OltpStore, server: HttpServer, checkpoints: CheckpointStore):
    def connect(maxTailBytes: Long = 64L << 20): ReplicaClient = ReplicaClient(
      RemoteStore(s"http://127.0.0.1:${server.localPort}"),
      checkpoints,
      maxTailBytes = maxTailBytes,
      waitMillis = 200
    )

    def close(): Unit =
      server.stop()
      store.close()

  private def setup(config: OltpConfig = OltpConfig()): Setup =
    val checkpoints = CheckpointStore(MemoryObjectStore(), ObjectUri("test", "replicas"))
    val store       = OltpStore.inMemory(config, checkpoints = Some(checkpoints))
    Setup(store, ReplicaServer.start(store), checkpoints)

  private def put(store: OltpStore, from: Int, until: Int, value: String): Long =
    val t = store.begin()
    (from until until).foreach(i => t.put(k(i), Bytes(value)))
    t.commit()

  /** Waits until the latest checkpoint is at least `v` */
  private def checkpointAt(cs: CheckpointStore, v: Long): Checkpoint =
    HeldLog.eventually(s"No checkpoint at ${v}")(cs.latest.exists(_.version >= v))
    cs.latest.get

  test("should read at a version from a checkpoint without fetching the whole database") {
    val s = setup(OltpConfig().withMemtableBytes(64 << 10))
    try
      var v = 0L
      (0 until 20).foreach(b => v = put(s.store, b * 500, b * 500 + 500, s"v${b}"))
      val c = checkpointAt(s.checkpoints, 10)
      (c.runs.size > 0) shouldBe true
      val client = s.connect()
      try
        client.replica.waitFor(v, 10000) shouldBe true
        val txn = client.replica.begin()
        txn.get(k(7777)) shouldBe Some(Bytes("v15"))
        txn.close()
        val blocks = c.runs.map(_.size).sum / BlockRun.defaultBlockBytes
        (client.replica.cache.fetches < blocks / 10) shouldBe true
        client.lag shouldBe 0L
      finally
        client.close()
    finally
      s.close()
  }

  test("should see the client's own commits, on its replica and on another one") {
    val s = setup()
    try
      val a = s.connect()
      val b = s.connect()
      try
        val session = a.newSession()
        val t       = session.begin(a.replica)
        t.put(k(1), Bytes("mine"))
        val v = session.commit(t)
        session.token shouldBe v
        a.replica.appliedVersion >= v shouldBe true
        val onB = session.begin(b.replica)
        onB.get(k(1)) shouldBe Some(Bytes("mine"))
        onB.close()
      finally
        a.close()
        b.close()
    finally
      s.close()
  }

  test("should start from a checkpoint and follow later commits, with no history before it") {
    val s = setup(OltpConfig().withMemtableBytes(1000).withMergeWidth(2))
    try
      var v = 0L
      (0 until 40).foreach(i => v = put(s.store, i % 7, i % 7 + 1, s"v${i}" * 50))
      // Only a flush publishes a checkpoint, and the last one may come before the first merge
      HeldLog.eventually("No checkpoint without the first versions") {
        v = put(s.store, 0, 1, "more" * 50)
        s.checkpoints.latest.exists(_.horizon > 1)
      }
      val client = s.connect()
      try
        val r = client.replica
        r.waitFor(v, 10000) shouldBe true
        val last = put(s.store, 7, 8, "later")
        r.waitFor(last, 10000) shouldBe true
        r.scan(KeyRange(Bytes.empty, None), last).toList shouldBe
          s.store.scan(KeyRange(Bytes.empty, None), last).toList
        intercept[WvletLangException](r.get(k(0), 1)).statusCode shouldBe StatusCode.VERSION_EXPIRED
      finally
        client.close()
    finally
      s.close()
  }

  test("should check commits from replica snapshots against the store's newer writes") {
    val s = setup(OltpConfig().withIsolation(Isolation.SSI))
    try
      val client = s.connect()
      try
        val v = put(s.store, 1, 2, "0")
        client.replica.waitFor(v, 10000) shouldBe true
        val t = client.replica.begin()
        t.get(k(1)) shouldBe Some(Bytes("0"))
        put(s.store, 1, 2, "1")
        t.put(k(2), Bytes("from-stale-read"))
        intercept[WvletLangException](t.commit()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      finally
        client.close()
    finally
      s.close()
  }

  test("should keep up with concurrent writers through flushes and compactions") {
    val s = setup(OltpConfig().withMemtableBytes(4000).withMergeWidth(2))
    try
      val client = s.connect(maxTailBytes = 8000)
      try
        val pool = Executors.newFixedThreadPool(8)
        (0 until 8).foreach { c =>
          pool.execute { () =>
            // A replica looks for a newer checkpoint a second after its start at the earliest
            val deadline = System.currentTimeMillis() + 30000
            var i        = 0
            while i < 100 ||
              client.replica.checkpointVersion == 0 && System.currentTimeMillis() < deadline
            do
              put(s.store, c * 10 + i % 10, c * 10 + i % 10 + 1, s"${i}")
              i += 1
          }
        }
        pool.shutdown()
        pool.awaitTermination(1, TimeUnit.MINUTES) shouldBe true
        val v = s.store.currentVersion
        (v >= 800L) shouldBe true
        (client.replica.checkpointVersion > 0) shouldBe true
        client.replica.waitFor(v, 60000) shouldBe true
        client.replica.scan(KeyRange(Bytes.empty, None), v).toList shouldBe
          s.store.scan(KeyRange(Bytes.empty, None), v).toList
        client.lag shouldBe 0L
      finally
        client.close()
    finally
      s.close()
  }

  test("should report a commit conflict from the store") {
    val s = setup()
    try
      val a = s.connect()
      try
        val t1 = a.replica.begin()
        val t2 = a.replica.begin()
        t1.get(k(5))
        t2.get(k(5))
        t1.put(k(5), Bytes("one"))
        t2.put(k(5), Bytes("two"))
        t1.commit()
        intercept[WvletLangException](t2.commit()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
      finally
        a.close()
    finally
      s.close()
  }

  test("should move to a newer checkpoint when its tail grows") {
    val s = setup(OltpConfig().withMemtableBytes(16 << 10))
    try
      val client = s.connect(maxTailBytes = 8 << 10)
      try
        var v = 0L
        (0 until 30).foreach(b => v = put(s.store, b * 100, b * 100 + 100, s"v${b}"))
        client.replica.waitFor(v, 10000) shouldBe true
        checkpointAt(s.checkpoints, 1)
        val deadline = System.currentTimeMillis() + 10000
        while client.replica.checkpointVersion == 0 && System.currentTimeMillis() < deadline do
          put(s.store, 0, 1, "again")
          Thread.sleep(20)
        (client.replica.checkpointVersion > 0) shouldBe true
        val txn = client.replica.begin()
        txn.get(k(2950)) shouldBe Some(Bytes("v29"))
        txn.close()
      finally
        client.close()
    finally
      s.close()
  }

  test("should start from the latest checkpoint when the store dropped the old tail") {
    val s = setup(OltpConfig().withMemtableBytes(16 << 10).withTailRecords(2))
    try
      var v = 0L
      (0 until 30).foreach(b => v = put(s.store, b * 100, b * 100 + 100, s"v${b}"))
      checkpointAt(s.checkpoints, 5)
      val remote = RemoteStore(s"http://127.0.0.1:${s.server.localPort}")
      remote.tail(1, 10, 0).records shouldBe None
      remote.tail(v, 10, 0).records.map(_.map(_.version)) shouldBe Some(IndexedSeq(v))
      remote.close()
      val client = s.connect()
      try
        client.replica.waitFor(v, 10000) shouldBe true
        val txn = client.replica.begin()
        txn.get(k(50)) shouldBe Some(Bytes("v0"))
        txn.close()
      finally
        client.close()
    finally
      s.close()
  }

  test("should not upload a restarted store's runs again") {
    val dir         = OltpTestDirs.newDir("replica-restart")
    val checkpoints = CheckpointStore(MemoryObjectStore(), ObjectUri("test", "restart"))
    val config      = OltpConfig().withMemtableBytes(16 << 10)
    val first       = OltpStore.open(dir, config, checkpoints = Some(checkpoints))
    (0 until 10).foreach(b => put(first, b * 100, b * 100 + 100, s"v${b}"))
    first.close()
    val c          = checkpoints.latest.get
    def runObjects = checkpoints.store.list(checkpoints.root.resolve("runs/")).size
    val before     = runObjects
    // Closing waits for the publish the reopened store starts with
    OltpStore.open(dir, config, checkpoints = Some(checkpoints)).close()
    runObjects shouldBe before
    checkpoints.latest.map(_.runs) shouldBe Some(c.runs)
  }

  test("should encode commit requests for the wire") {
    val req = CommitRequest(
      Isolation.SI,
      7,
      IndexedSeq(k(1)),
      IndexedSeq(KeyRange(k(2), Some(k(3))), KeyRange(k(4), None)),
      IndexedSeq(Write(k(1), Some(Bytes("x"))), Write(k(9), None))
    )
    ReplicaWire.decodeRequest(ReplicaWire.encodeRequest(req)) shouldBe req
  }

end ReplicaClientTest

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
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch

class CheckpointGcTest extends UniTest:
  private def k(i: Int): Bytes = Bytes(f"key-${i}%05d")

  private def newStore(): CheckpointStore = CheckpointStore(
    MemoryObjectStore(),
    ObjectUri("test", "gc")
  )

  /** Publishes checkpoint v with one new run holding key 0 = "v<v>" */
  private def publish(cs: CheckpointStore, v: Long): Checkpoint =
    val ref = cs.publishRun(Iterator(Versioned(k(0), v, Some(Bytes(s"v${v}")))), v)
    val c   = Checkpoint(v, v, IndexedSeq(ref))
    cs.publish(c)
    c

  private class Clock(var t: Long = 0L):
    def now(): Long = t

  private def collector(
      cs: CheckpointStore,
      clock: Clock,
      retention: CheckpointRetention = CheckpointRetention()
        .withLeaseMillis(100)
        .withGraceMillis(1000)
  ): CheckpointCollector = CheckpointCollector(
    cs,
    retention,
    CheckpointLeases(retention.leaseMillis, clock.now),
    clock.now
  )

  test("should find the latest checkpoint through the pointer, and by listing without it") {
    val cs = newStore()
    cs.latest shouldBe None
    publish(cs, 3)
    publish(cs, 7)
    cs.latest.map(_.version) shouldBe Some(7L)
    cs.store.delete(cs.root.resolve("checkpoints/latest"))
    cs.latest.map(_.version) shouldBe Some(7L)
    cs.versions shouldBe IndexedSeq(3L, 7L)
  }

  test("should keep the newest checkpoints once the grace period passed") {
    val cs    = newStore()
    val clock = Clock()
    val gc    = collector(cs, clock)
    (1 to 5).foreach(v => publish(cs, v))
    // Leases are not ready yet: a restarted store waits for replicas to report
    gc.collect() shouldBe CollectedObjects(Nil, Nil)
    clock.t = 200
    gc.collect().checkpoints shouldBe Nil
    cs.versions shouldBe (1L to 5L)
    clock.t = 1200
    val c = gc.collect()
    c.checkpoints shouldBe Seq(1L, 2L, 3L)
    c.runs.size shouldBe 3
    cs.versions shouldBe IndexedSeq(4L, 5L)
    cs.runNames.size shouldBe 2
  }

  test("should keep every checkpoint at or above a live lease") {
    val cs    = newStore()
    val clock = Clock(1000)
    val gc    = collector(cs, clock, CheckpointRetention().withLeaseMillis(100).withGraceMillis(0))
    (1 to 5).foreach(v => publish(cs, v))
    clock.t = 1100
    gc.leases.renew("a", 2)
    gc.collect().checkpoints shouldBe Seq(1L)
    cs.versions shouldBe IndexedSeq(2L, 3L, 4L, 5L)
    // The lease ends when the replica stops reporting
    clock.t = 1300
    gc.collect().checkpoints shouldBe Seq(2L, 3L)
    cs.versions shouldBe IndexedSeq(4L, 5L)
  }

  test("should refuse a lease below the floor a collection fixed") {
    val clock  = Clock()
    val leases = CheckpointLeases(100, clock.now)
    leases.renew("a", 3) shouldBe true
    leases.fixFloor(5) shouldBe 3L
    leases.renew("b", 2) shouldBe false
    leases.get("b") shouldBe None
    leases.renew("a", 4) shouldBe true
    clock.t = 200
    leases.fixFloor(5) shouldBe 5L
    leases.renew("a", 4) shouldBe false
    leases.renew("a", 5) shouldBe true
  }

  test("should sweep runs no checkpoint names") {
    val cs    = newStore()
    val clock = Clock()
    val gc    = collector(cs, clock)
    publish(cs, 1)
    cs.publishRun(Iterator(Versioned(k(1), 1, None)), 1)
    cs.runNames.size shouldBe 2
    clock.t = 200
    gc.collect().runs.size shouldBe 1
    cs.runNames shouldBe cs.latest.get.runs.map(_.name)
  }

  test("should keep nothing extra with collection turned off") {
    val cs    = newStore()
    val clock = Clock()
    val gc    = collector(cs, clock, CheckpointRetention().withLeaseMillis(0).noCollection())
    (1 to 5).foreach(v => publish(cs, v))
    gc.collect() shouldBe CollectedObjects(Nil, Nil)
    cs.versions.size shouldBe 5
  }

  test("should fail a read of a collected run as an expired version") {
    val cs      = newStore()
    val c       = publish(cs, 1)
    val replica = ClientReplica(cs, c)
    cs.store.delete(cs.runUri(c.runs.head.name))
    intercept[WvletLangException](replica.get(k(0), 1)).statusCode shouldBe
      StatusCode.VERSION_EXPIRED
  }

  test("should stop reading once the replica's lease may have ended") {
    val cs      = newStore()
    val replica = ClientReplica(cs, publish(cs, 1))
    replica.get(k(0), 1) shouldBe Some(Bytes("v1"))
    replica.holdLease(System.nanoTime() + 60_000_000_000L)
    replica.get(k(0), 1) shouldBe Some(Bytes("v1"))
    replica.holdLease(System.nanoTime() - 1)
    replica.leaseExpired shouldBe true
    intercept[WvletLangException](replica.get(k(0), 1)).statusCode shouldBe
      StatusCode.VERSION_EXPIRED
  }

  test("should bound a store's published checkpoints while a replica reads") {
    val cs     = newStore()
    val config = OltpConfig()
      .withMemtableBytes(8 << 10)
      .withCheckpointRetention(
        CheckpointRetention().withKeepCheckpoints(2).withLeaseMillis(600000).withGraceMillis(0)
      )
    // Leases outlast any pause of the test, and the clock moves past the first lease period, so
    // the store collects from the start
    val clock  = java.util.concurrent.atomic.AtomicLong()
    val store  = OltpStore.inMemory(config, checkpoints = Some(cs), leaseClock = () => clock.get)
    val server = ReplicaServer.start(store)
    clock.addAndGet(600000)
    try
      def put(b: Int): Long =
        val t = store.begin()
        (0 until 100).foreach(i => t.put(k(b * 100 + i), Bytes(s"v${b}")))
        t.commit()
      val first  = put(0)
      val client = ReplicaClient(
        RemoteStore(s"http://127.0.0.1:${server.localPort}"),
        cs,
        waitMillis = 50,
        checkpointLookMillis = 100
      )
      try
        // A transaction on the replica keeps reading while the store publishes and collects.
        // The token matters: the client may start from a checkpoint published before put(0).
        val txn = client.replica.begin(first)
        txn.readVersion shouldBe first
        var v = 0L
        (1 until 60).foreach(b => v = put(b))
        client.replica.waitFor(v, 10000) shouldBe true
        store.checkpointLeases.ready shouldBe true
        (1 until 30).foreach(b => v = put(b))
        txn.get(k(0)) shouldBe Some(Bytes("v0"))
        txn.get(k(150)) shouldBe None
        txn.close()
        client.replica.waitFor(v, 10000) shouldBe true
        val deadline = System.currentTimeMillis() + 10000
        def bounded  = cs.versions.size <= 3
        var reached  = bounded
        while !reached && System.currentTimeMillis() < deadline do
          put(0)
          Thread.sleep(50)
          reached = bounded
        reached shouldBe true
        val after = client.replica.begin()
        after.get(k(2950)) shouldBe Some(Bytes("v29"))
        after.close()
        // A publish writes runs before the checkpoint naming them, and a collection deletes them
        // after it, so compare them once closing the store has finished both
        store.close()
        cs.runNames.toSet shouldBe
          cs.versions.flatMap(cs.readOption).flatMap(_.runs.map(_.name)).toSet
      finally
        client.close()
      end try
    finally
      server.stop()
      store.close()
    end try
  }

  test("should not publish runs compacted since the checkpoint at the same version") {
    val cs                = newStore()
    val publisher         = CheckpointPublisher(cs)
    def run(v: Long)      = SortedRun.fromSorted(Iterator(Versioned(k(0), v, Some(k(1)))), v)
    def state(runs: Run*) = LsmState(Memtable(), Vector.empty, runs.toVector, 2)
    val c                 = publisher.publish(state(run(2), run(1)), 1)
    publisher.publish(state(run(2)), 2) shouldBe c
    // Nor after a restart
    CheckpointPublisher(cs).publish(state(run(2)), 2) shouldBe c
    cs.runNames.toSet shouldBe c.runs.map(_.name).toSet
  }

  test("should keep committing while a checkpoint's upload hangs") {
    val release = CountDownLatch(1)
    val objects =
      new MemoryObjectStore():
        override def putIfAbsent(uri: ObjectUri, content: Array[Byte], contentType: String) =
          release.await()
          super.putIfAbsent(uri, content, contentType)
    val cs     = CheckpointStore(objects, ObjectUri("test", "hang"))
    val config = OltpConfig().withMemtableBytes(2000).withMaxFrozenMemtables(1).withMergeWidth(2)
    val store  = OltpStore.inMemory(config, checkpoints = Some(cs))
    try
      val writer = Thread { () =>
        for i <- 0 until 100 do
          val t = store.begin()
          t.put(k(i), Bytes("x" * 1000))
          t.commit()
      }
      writer.setDaemon(true)
      writer.start()
      writer.join(20000)
      store.currentVersion shouldBe 100L
      cs.runNames shouldBe Nil
    finally
      release.countDown()
      store.close()
    val latest = cs.latest.get
    (latest.version > 0) shouldBe true
    latest.runs.map(_.name).toSet.subsetOf(cs.runNames.toSet) shouldBe true
  }

end CheckpointGcTest

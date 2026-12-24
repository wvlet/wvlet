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

class ClientReplicaTest extends UniTest:
  private def k(i: Int): Bytes    = Bytes(f"key-${i}%05d")
  private def v(s: String): Bytes = Bytes(s)

  /** Keys 0 until n at version 1, key i holding "v<i>" */
  private def entries(n: Int): IndexedSeq[Versioned] = (0 until n).map(i =>
    Versioned(k(i), 1, Some(v(s"v${i}")))
  )

  private def newStore(): CheckpointStore = CheckpointStore(
    MemoryObjectStore(),
    ObjectUri("test", "replica")
  )

  private def checkpoint(cs: CheckpointStore, n: Int): Checkpoint =
    val c = Checkpoint(1, 1, IndexedSeq(cs.publishRun(entries(n).iterator, 1)))
    cs.publish(c)
    c

  test("should read every entry of a published run back, across blocks") {
    val cs  = newStore()
    val ref = cs.publishRun(entries(500).iterator, 1, blockBytes = 256)
    val run = RemoteRun(ref, cs.store, cs.runUri(ref.name), BlockCache())
    run.entries.toIndexedSeq shouldBe entries(500)
    run.get(k(123), 1).flatMap(_.value) shouldBe Some(v("v123"))
    run.get(k(123), 0) shouldBe None
    run.get(Bytes("key-"), 1) shouldBe None
    run.get(Bytes("zzz"), 1) shouldBe None
    run.scan(k(98), Some(k(203)), 1).map(_.key).toIndexedSeq shouldBe (98 until 203).map(k)
  }

  test("should read a run that an older build published") {
    val cs    = newStore()
    val bytes = OldRunFiles.published(1, entries(500), perBlock = 7)
    cs.store.put(cs.runUri("old.run"), bytes)
    val ref = RunRef("old.run", bytes.length, 1, k(0), k(499))
    val run = RemoteRun(ref, cs.store, cs.runUri(ref.name), BlockCache())
    run.entries.toIndexedSeq shouldBe entries(500)
    run.get(k(123), 1).flatMap(_.value) shouldBe Some(v("v123"))
    run.get(Bytes("key-"), 1) shouldBe None
    run.scan(k(98), Some(k(203)), 1).map(_.key).toIndexedSeq shouldBe (98 until 203).map(k)
  }

  test("should fetch only the blocks a read touches") {
    val cs      = newStore()
    val c       = checkpoint(cs, 20000)
    val replica = ClientReplica(cs, c)
    val total   = c.runs.map(_.size).sum
    replica.get(k(777), 1) shouldBe Some(v("v777"))
    // The index leaf and the data block
    replica.cache.fetches shouldBe 2L
    (replica.cache.fetchedBytes * 50 < total) shouldBe true
    replica.get(k(778), 1) shouldBe Some(v("v778"))
    replica.cache.hits shouldBe 2L
  }

  test("should read the tail over the checkpoint and reject a batch with a gap") {
    val cs      = newStore()
    val replica = ClientReplica(cs, checkpoint(cs, 10))
    replica.offer(IndexedSeq(TxnRecord(3, IndexedSeq(Write(k(1), None))))) shouldBe false
    replica.offer(
      IndexedSeq(
        TxnRecord(2, IndexedSeq(Write(k(1), Some(v("new"))))),
        TxnRecord(3, IndexedSeq(Write(k(2), None)))
      )
    ) shouldBe true
    replica.appliedVersion shouldBe 3L
    replica.get(k(1), 1) shouldBe Some(v("v1"))
    replica.get(k(1), 2) shouldBe Some(v("new"))
    replica.get(k(2), 3) shouldBe None
    replica.scan(KeyRange(k(0), Some(k(4))), 3).map(_._1).toIndexedSeq shouldBe
      IndexedSeq(k(0), k(1), k(3))
    val e = intercept[WvletLangException](replica.get(k(1), 4))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should wait for the session's token before reading") {
    val cs      = newStore()
    val replica = ClientReplica(cs, checkpoint(cs, 10))
    val t       = Thread { () =>
      Thread.sleep(50)
      replica.offer(IndexedSeq(TxnRecord(2, IndexedSeq(Write(k(1), Some(v("mine")))))))
      ()
    }
    t.start()
    val txn = replica.begin(token = 2)
    try txn.get(k(1)) shouldBe Some(v("mine"))
    finally txn.close()
    t.join()
    val e = intercept[WvletLangException](replica.begin(token = 3, timeoutMillis = 10))
    e.statusCode shouldBe StatusCode.OPERATION_TIMED_OUT
  }

  test("should defer a checkpoint switch while a transaction reads below its horizon") {
    val cs      = newStore()
    val replica = ClientReplica(cs, checkpoint(cs, 10))
    replica.offer(
      IndexedSeq(
        TxnRecord(2, IndexedSeq(Write(k(1), Some(v("a"))))),
        TxnRecord(3, IndexedSeq(Write(k(1), Some(v("b")))))
      )
    ) shouldBe true
    val newer = Checkpoint(
      2,
      2,
      IndexedSeq(
        cs.publishRun(Iterator(Versioned(k(1), 2, Some(v("a")))), 2),
        cs.publishRun(entries(10).iterator, 1)
      )
    )
    val old = replica.beginAt(1)
    replica.switchTo(newer) shouldBe false
    old.get(k(1)) shouldBe Some(v("v1"))
    old.close()
    replica.switchTo(newer) shouldBe true
    replica.checkpointVersion shouldBe 2L
    replica.get(k(1), 2) shouldBe Some(v("a"))
    replica.get(k(1), 3) shouldBe Some(v("b"))
    intercept[WvletLangException](replica.get(k(1), 1)).statusCode shouldBe
      StatusCode.VERSION_EXPIRED
    replica.switchTo(Checkpoint(1, 1, IndexedSeq.empty)) shouldBe false
  }

  test("should lease the checkpoint a scan started on until the scan ends") {
    val cs = newStore()
    val c1 = Checkpoint(1, 1, IndexedSeq(cs.publishRun(entries(500).iterator, 1, blockBytes = 256)))
    cs.publish(c1)
    val replica = ClientReplica(cs, c1)
    val c2 = Checkpoint(2, 2, IndexedSeq(cs.publishRun(entries(500).iterator, 2, blockBytes = 256)))
    cs.publish(c2)
    var now       = 0L
    val leases    = CheckpointLeases(1000, () => now)
    val collector = CheckpointCollector(
      cs,
      CheckpointRetention().withKeepCheckpoints(1).withGraceMillis(0),
      leases,
      () => now
    )
    now = 1000
    def renewAndCollect(): Unit =
      leases.renew("r", replica.leasedCheckpoint) shouldBe true
      collector.collect()

    replica.reading {
      val it = replica.scan(KeyRange(k(0), None), 1)
      it.take(10).map(_._1).toIndexedSeq shouldBe (0 until 10).map(k)
      replica.switchTo(c2) shouldBe true
      replica.checkpointVersion shouldBe 2L
      replica.leasedCheckpoint shouldBe 1L
      renewAndCollect()
      cs.versions shouldBe IndexedSeq(1L, 2L)
      // The rest of the scan fetches blocks of checkpoint 1 that no read fetched before
      it.map(_._1).toIndexedSeq shouldBe (10 until 500).map(k)
    }
    replica.leasedCheckpoint shouldBe 2L
    renewAndCollect()
    cs.versions shouldBe IndexedSeq(2L)
  }

  test("should release a read's checkpoint when the read ends") {
    val cs      = newStore()
    val replica = ClientReplica(cs, checkpoint(cs, 10))
    val newer   = Checkpoint(2, 2, IndexedSeq(cs.publishRun(entries(10).iterator, 1)))
    cs.publish(newer)
    val txn = replica.begin()
    try
      txn.scan(k(0), limit = 3).map(_._1) shouldBe (0 until 3).map(k)
      txn.get(k(4)) shouldBe Some(v("v4"))
    finally
      txn.close()
    replica.switchTo(newer) shouldBe true
    replica.leasedCheckpoint shouldBe 2L
    intercept[WvletLangException](replica.get(k(1), 0))
    replica.leasedCheckpoint shouldBe 2L
  }

  test("should round-trip a checkpoint through the object store") {
    val cs = newStore()
    val c  = checkpoint(cs, 3)
    cs.publish(c) shouldBe false
    cs.latest shouldBe Some(c)
  }

end ClientReplicaTest

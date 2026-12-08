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
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

/** Object-store spools, spool indexes, and first-commit-wins markers */
class ExchangeSpoolTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64)))
  private val task   = ProducerTask("q1", 2, 5)
  private val root   = ObjectUri("bucket", "exchange")

  private def batch(keys: Seq[Long]): Batch = Batch(
    Array(LongVec(PType.Int64, keys.toArray, null)),
    keys.size
  )

  private def page(bucket: Int, seq: Long): ExchangePage = ExchangePage.encode(
    task.pageKey(bucket, seq),
    batch(Seq(seq * 10, seq * 10 + 1))
  )

  private def keysOf(pages: Seq[ExchangePage]): Seq[Long] = pages.flatMap { p =>
    val b = p.batch(schema)
    (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long])
  }

  test("should write pages into segment objects and read them before and after upload") {
    val store = MemoryObjectStore()
    val spool = ObjectStoreSpool(store, root, task, 0)
    val one   = page(0, 0).size
    // Two pages per segment
    val small = new ObjectStoreSpool(store, spool.prefix, segmentBytes = 2 * one)
    val locs  = (0 until 5).map(i => small.write(page(0, i)))
    locs.map(_.segment) shouldBe Seq(0, 0, 1, 1, 2)
    store.keys shouldBe
      Seq("s3://bucket/exchange/q1/2/5/0/seg-000000", "s3://bucket/exchange/q1/2/5/0/seg-000001")
    // The last page is still pending in memory
    locs.zipWithIndex.foreach((l, i) => small.read(l).key shouldBe task.pageKey(0, i))
    small.flush()
    store.keys.size shouldBe 3
    small.read(locs(4)).key.seq shouldBe 4L
    small.bytesWritten shouldBe 5L * one
    // Another spool of the attempt (a sweep) deletes what this one wrote, and nothing else
    store.put(ObjectUri("bucket", "exchange/q1/2/5/01"), Array[Byte](1))
    spool.delete()
    store.keys shouldBe Seq("s3://bucket/exchange/q1/2/5/01")
  }

  test("should round-trip a spool index and reject a damaged one") {
    val index = SpoolIndex(
      task,
      3,
      IndexedSeq(
        SpoolEntry(0, 0L, SpoolLocation(0, 0L, 10)),
        SpoolEntry(1, 0L, SpoolLocation(1, 7L, 9))
      ),
      IndexedSeq(BucketStats(0, 1, 2, 10), BucketStats(1, 1, 3, 9))
    )
    val bytes = index.encode
    SpoolIndex.decode(bytes) shouldBe index
    SpoolIndex.decode(bytes).pagesOf(1).map(_.location) shouldBe Seq(SpoolLocation(1, 7L, 9))
    (0 until bytes.length).foreach { i =>
      val damaged = bytes.clone()
      damaged(i) = (damaged(i) ^ 1).toByte
      intercept[WvletLangException] {
        SpoolIndex.decode(damaged)
      }.statusCode shouldBe StatusCode.CORRUPTED_EXCHANGE_PAGE
    }
  }

  test("should let the first commit win and keep a superseded task from committing") {
    val store = MemoryObjectStore()
    Seq[CommitMarkers](MemoryCommitMarkers(), ObjectStoreCommitMarkers(store, root)).foreach { m =>
      m.committed(task) shouldBe None
      m.commit(task, 1) shouldBe CommitRecord.Committed(1)
      m.commit(task, 0) shouldBe CommitRecord.Committed(1)
      m.supersede(task) shouldBe CommitRecord.Committed(1)
      m.committed(task) shouldBe Some(CommitRecord.Committed(1))
      val other = task.copy(task = 6)
      m.supersede(other) shouldBe CommitRecord.Superseded
      m.commit(other, 0) shouldBe CommitRecord.Superseded
    }
    store.keys shouldContain "s3://bucket/exchange/q1/2/5/_commit"
  }

  test(
    "should serve a committed durable attempt from the object store after its producer is gone"
  ) {
    val store                           = MemoryObjectStore()
    val markers                         = ObjectStoreCommitMarkers(store, root)
    def attempt(n: Int): ExchangeBuffer =
      val buf = ExchangeBuffer(
        task,
        2,
        ExchangeDurability.Durable,
        new ObjectStoreSpool(
          store,
          ObjectStoreSpool(store, root, task, n).prefix,
          segmentBytes = 200
        ),
        Long.MaxValue,
        0L
      )
      val sink = ExchangeSink(
        schema,
        ExchangePartitioning.Hash(IndexedSeq(0), 2),
        buf,
        pageRows = 3
      )
      sink.add(batch(0L until 20L))
      sink.finish()
      buf
    val first  = attempt(0)
    val second = attempt(1)
    second.commit(1, markers) shouldBe CommitRecord.Committed(1)
    first.commit(0, markers) shouldBe CommitRecord.Committed(1)
    val out = CommittedOutput.open(store, root, task, markers).get
    out.index.attempt shouldBe 1
    out.index.stats.map(_.rows).sum shouldBe 20L
    val read = (0 until 2).flatMap { b =>
      val all = out.fetch(b, 0L, Long.MaxValue)
      all.finished shouldBe true
      all.pages.map(_.key.seq) shouldBe (0L until all.next)
      // From a later token, in small fetches
      val tail = out.fetch(b, 1L, 1L)
      tail.pages.map(_.key.seq) shouldBe Seq(1L)
      keysOf(all.pages)
    }
    read.sorted shouldBe (0L until 20L)
  }

end ExchangeSpoolTest

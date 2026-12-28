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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.SharedMemoryLimit
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Spools over tiers, and a worker's count of buffered page bytes */
class TieredSpoolTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64)))
  private val task   = ProducerTask("q1", 1, 0)

  private def page(seq: Long): ExchangePage = ExchangePage.encode(
    task.pageKey(0, seq),
    Batch(Array(LongVec(PType.Int64, Array.tabulate(10)(i => seq * 10 + i), null)), 10)
  )

  private def keys(p: ExchangePage): Seq[Long] =
    val b = p.batch(schema)
    (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long])

  test("should fill each tier up to its capacity, then the next, and read pages back") {
    val size   = page(0).size
    val first  = MemorySpool()
    val second = MemorySpool()
    var opened = 0
    val spool  = TieredSpool(
      IndexedSeq(
        SpoolTier(
          "disk",
          2L * size,
          () =>
            opened += 1;
            first
        ),
        SpoolTier(
          "s3",
          Long.MaxValue,
          () =>
            opened += 1;
            second
        )
      )
    )
    val locs = (0 until 5).map(i => spool.write(page(i)))
    locs.map(_.tier) shouldBe Seq(0, 0, 1, 1, 1)
    first.pages.size shouldBe 2
    second.pages.size shouldBe 3
    opened shouldBe 2
    locs.zipWithIndex.foreach((l, i) => keys(spool.read(l)) shouldBe keys(page(i)))
    spool.bytesWritten shouldBe 5L * size
    spool.tierBytes shouldBe Seq("disk" -> 2L * size, "s3" -> 3L * size)
    spool.delete()
    first.deleted shouldBe true
    second.deleted shouldBe true
  }

  test("should open a later tier only when an earlier one is full") {
    var opened = Seq.empty[String]
    val spool  = TieredSpool(
      IndexedSeq(
        SpoolTier(
          "disk",
          Long.MaxValue,
          () =>
            opened :+= "disk";
            MemorySpool()
        ),
        SpoolTier(
          "s3",
          Long.MaxValue,
          () =>
            opened :+= "s3";
            MemorySpool()
        )
      )
    )
    spool.write(page(0)).tier shouldBe 0
    opened shouldBe Seq("disk")
  }

  test("should write an index only for pages in the first tier") {
    val first = MemorySpool()
    val one   = TieredSpool(IndexedSeq(SpoolTier("disk", Long.MaxValue, () => first)))
    val loc   = one.write(page(0))
    one.writeIndex(SpoolIndex(task, 0, IndexedSeq(SpoolEntry(0, 0L, loc)), IndexedSeq.empty))
    (first.index != null) shouldBe true
    val two = TieredSpool(
      IndexedSeq(
        SpoolTier("disk", 0L, () => MemorySpool()),
        SpoolTier("s3", Long.MaxValue, () => MemorySpool())
      )
    )
    val later = two.write(page(0))
    later.tier shouldBe 1
    intercept[WvletLangException] {
      two.writeIndex(SpoolIndex(task, 0, IndexedSeq(SpoolEntry(0, 0L, later)), IndexedSeq.empty))
    }
  }

  test("should count a worker's buffered page bytes until pages leave memory") {
    val memory = ExchangeMemory(limitBytes = 1L)
    // Of the query of `b` only
    val query = SharedMemoryLimit(Long.MaxValue)
    val a     = ExchangeBuffer(
      task,
      1,
      ExchangeDurability.None,
      MemorySpool(),
      Long.MaxValue,
      0L,
      workerMemory = memory
    )
    val b = ExchangeBuffer(
      ProducerTask("q1", 1, 1),
      1,
      ExchangeDurability.None,
      null,
      Long.MaxValue,
      0L,
      workerMemory = memory,
      queryMemory = Some(query)
    )
    a.setReaders(0, Set("c"))
    b.setReaders(0, Set("c"))
    a.add(0, page(0).batch(schema))
    b.add(0, page(1).batch(schema))
    memory.bytes shouldBe a.memoryBytes + b.memoryBytes
    query.bytes shouldBe b.memoryBytes
    query.bytes > 0L shouldBe true
    memory.isOver shouldBe true
    a.finish()
    a.spillAll()
    a.memoryBytes shouldBe 0L
    memory.bytes shouldBe b.memoryBytes
    // An acknowledged page leaves memory
    b.ack("c", 0, 1L)
    memory.bytes shouldBe 0L
    query.bytes shouldBe 0L
    b.add(0, page(2).batch(schema))
    b.discard()
    memory.bytes shouldBe 0L
    query.bytes shouldBe 0L
  }

  test("should spill a full buffer at once while its worker is over its share") {
    def run(limit: Long): Long =
      val spool = MemorySpool()
      val buf   = ExchangeBuffer(
        task,
        1,
        ExchangeDurability.None,
        spool,
        memoryLimitBytes = 1L,
        spillAfterMillis = 60_000L,
        clock = () => 0L,
        workerMemory = ExchangeMemory(limit)
      )
      buf.setReaders(0, Set("c"))
      (0 until 3).foreach(i => buf.add(0, page(i).batch(schema)))
      spool.pages.size.toLong
    // Within the worker's share, a full buffer waits for its consumers first
    run(Long.MaxValue) shouldBe 0L
    (run(1L) > 0L) shouldBe true
  }

end TieredSpoolTest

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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.util.Try

/**
  * Writes through the engine compact an L-Store catalog once its inline rows pass the warehouse's
  * budget, or once many log batches follow the root (`log_catalog_compaction`); reads and pruning
  * see the same files after it
  */
class LogCatalogRootsTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  // A table of five appends, with a 1-byte compaction budget
  private def appended(): LogWarehouse =
    val root =
      s"target/engine-lstore-roots/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root), compactionBytes = 1)
    w.replace("t", schema, rows(1, 2))
    (1 to 4).foreach(i => w.append("t", schema, rows(i * 10, i * 10 + 1)))
    w.refresh()
    w

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  private def pruned(w: LogWarehouse): Seq[String] = w
    .table("t")
    .asInstanceOf[LogTable]
    .pruned(ParquetFilter.col("id") >= 30L)
    .asInstanceOf[LogTable]
    .logFiles
    .map(_.path)

  // A write through the engine: setting a default keeps the rows
  private def write(engine: WvletEngine, w: LogWarehouse): Unit =
    engine.catalog.register(w.table("t"))
    TableWriter(engine, Some(w)).alterTable("t", Seq(AlterOp.SetDefault("id", 0L, PType.Int64)))
    w.refresh()

  test("compact after a write past the budget, with the same reads") {
    val w      = appended()
    val before = (ids(w.table("t")), pruned(w))
    before._2.size shouldBe 2
    w.catalog.root shouldBe None
    write(WvletEngine(), w)
    w.catalog.root.isDefined shouldBe true
    w.catalog.inlineBytes shouldBe 0
    (ids(w.table("t")), pruned(w)) shouldBe before
    // Another process adopts the root when it opens the database
    val other = LogWarehouse(w.root)
    other.catalog.root shouldBe w.catalog.root
    (ids(other.table("t")), pruned(other)) shouldBe before
  }

  test("never compact with log_catalog_compaction off, or under the budget") {
    val w   = appended()
    val off = WvletEngine().withOptimizer(
      OptimizerOptions().withDisabled(Optimization.LogCatalogCompaction)
    )
    write(off, w)
    w.catalog.root shouldBe None
    val root  = s"${w.root}-big"
    val under = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    under.replace("t", schema, rows(1))
    under.compactIfDue() shouldBe None
  }

  // Small commits compact once more than `batches` log batches follow the root
  private def small(root: String, batches: Long): LogWarehouse =
    new LogWarehouse(root, LogWarehouse.openOrCreate(root), compactionBatches = batches)

  private def newRoot(): String =
    s"target/engine-lstore-roots/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def append(w: LogWarehouse, id: Long): Option[CatalogRoot] =
    w.append("t", schema, rows(id))
    w.refresh()
    val before = w.catalog.root.map(_.seq)
    w.compactIfDue().filterNot(r => before.contains(r.seq))

  test("compact once many small commits follow the root, whatever their bytes") {
    val w = small(newRoot(), 10)
    w.replace("t", schema, rows(0))
    val written = (1 to 50).flatMap(i => append(w, i)).map(_.seq)
    written.size > 1 shouldBe true
    written.sliding(2).foreach(s => s(1) - s(0) shouldBe 11L)
    w.catalog.tailBatches <= 10 shouldBe true
    // A new process reads only the batches after the root
    val other = small(w.root, 10)
    other.catalog.root.map(_.seq) shouldBe Some(written.last)
    other.catalog.tailBatches shouldBe w.catalog.tailBatches
    ids(other.table("t")) shouldBe (0L to 50L)
  }

  test("adopt the root that another writer of small commits wrote, instead of writing one more") {
    val a = small(newRoot(), 10)
    a.replace("t", schema, rows(0))
    val b       = small(a.root, 10)
    val written = (1 to 60).flatMap { i =>
      val w =
        if i % 2 == 0 then
          a
        else
          b
      w.catalog.head
      append(w, i)
    }
    val roots = LogRootCodec.seqs(a.catalog.storage)
    // One writer alone writes a root every 11 commits
    roots.size <= 60 / 11 + 1 shouldBe true
    written.map(_.seq).distinct.sorted shouldBe roots.sorted
    ids(small(a.root, 10).table("t")) shouldBe (0L to 60L)
  }

  test("write one root for the same batches when another thread is writing it") {
    // The put of the first root waits until the other thread has committed and asks for one too
    val inner    = MemoryLogStorage()
    val building = CountDownLatch(1)
    val go       = CountDownLatch(1)
    val storage  = InterruptedStorage(inner)
    val c        = LogCatalog.create(storage)
    val w        = new LogWarehouse("memory", c, compactionBatches = 10)
    c.commit(Seq(CatalogOp.CreateTable("t", Seq(ColumnDef("id", "long")))))
    val t                 = c.latest.tableId("t").get
    def add(i: Int): Unit = c.commit(
      Seq(CatalogOp.AddFiles(t, 1, Seq(DataFile(s"data/${i}", 1, 1))))
    )
    (1 to 10).foreach(add)
    storage.arm(4) {
      building.countDown()
      go.await(30, TimeUnit.SECONDS)
    }
    // A thread that compacts `on`, and its result once it ended
    class Compaction(on: => LogWarehouse):
      @volatile
      private var result: Option[Try[Option[CatalogRoot]]] = None

      val thread = Thread(() => result = Some(Try(on.compactIfDue())))
      thread.setDaemon(true)
      thread.start()

      def finish(): Option[CatalogRoot] =
        thread.join(30000)
        result.getOrElse(fail(s"The compaction is still ${thread.getState}")).get

    val first = Compaction(w)
    building.await(30, TimeUnit.SECONDS) shouldBe true
    add(11)
    val second   = Compaction(w.sibling())
    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
    // Blocked on the first one's lock, so it decided before that root was there
    try
      while second.thread.getState != Thread.State.BLOCKED do
        if second.thread.getState == Thread.State.TERMINATED || System.nanoTime() > deadline then
          fail(s"The second compaction is ${second.thread.getState}, not blocked")
        Thread.sleep(1)
    finally go.countDown()
    val roots = Seq(first.finish(), second.finish()).flatten
    LogRootCodec.seqs(inner).size shouldBe 1
    roots.map(_.seq).distinct shouldBe LogRootCodec.seqs(inner)
  }

  test("count only a branch's own commits, so that a short-lived branch writes no root") {
    val w = small(newRoot(), 10)
    w.replace("t", schema, rows(0))
    (1 to 8).foreach(i => w.append("t", schema, rows(i)))
    w.refresh()
    val b = w.catalog
    b.createBranch("b")
    val c = b.onBranch("b")
    c.tailBatches shouldBe 0
    b.tailBatches shouldBe 9
    w.useBranch("b")
    (1 to 5).foreach(i => append(w, 100 + i) shouldBe None)
    c.tailBatches shouldBe 5
    (6 to 11).flatMap(i => append(w, 100 + i)).size shouldBe 1
    c.tailBatches shouldBe 0
  }

end LogCatalogRootsTest

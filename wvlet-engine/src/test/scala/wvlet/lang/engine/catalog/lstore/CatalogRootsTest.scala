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

import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

/**
  * Roots move the statistics of files up to their seq into root partition sets; every read, at
  * every version, sees the files and statistics of full replay
  */
class CatalogRootsTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val t = LogId(1, 0, 0)

  // A file whose column 0 holds `lo` to `hi`
  private def file(name: String, lo: Long, hi: Long): DataFile = DataFile(
    s"data/${name}.parquet",
    10,
    100,
    Seq(ColumnStats(0, LongValue(lo), LongValue(hi), 0))
  )

  private def committed(c: LogCatalog, ops: CatalogOp*): Long =
    c.commit(ops) match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  // A table with ten single-file appends, holding 0..9, 10..19, ...
  private def appended(storage: LogStorage = newStorage()): LogCatalog =
    val c = LogCatalog.create(storage)
    committed(c, CreateTable("t", Seq(ColumnDef("id", "long"))))
    for i <- 0 until 10 do
      committed(c, AddFiles(t, 1, Seq(file(s"f${i}", i * 10, i * 10 + 9))))
    c

  // Every read of a table at every version, with statistics
  private def reads(c: LogCatalog, table: LogId, p: Seq[ColumnRange] = Nil) = (0L to c.head).map(
    s => c.at(s).files(table, p).map((f, r) => (f, r.file, r.schemaVersion))
  )

  private def partitions(c: LogCatalog) = (0L to c.head).map(s => c.at(s).partitions.toSeq)

  private def ignoringRoots(c: LogCatalog): LogCatalog = LogCatalog.open(c.database, maxRootSeq = 0)

  test("should encode and decode a root") {
    val set = PartitionSet("partition_sets/1.0.0/root-3-x-0.parquet", 2, 20, 1234L, Nil)
    val r   = CatalogRoot(
      3,
      Map(t -> TableRoot(Seq(RootSet(set, true), RootSet(set, false)), Seq(LogId(2, 0, 0)))),
      RootState(0L, 1L, 0L, 0L, SegmentRef("segments/3-a", 1L, 5), Map.empty, Nil)
    )
    CatalogRoots.decode(CatalogRoots.encode(r)) shouldBe r
  }

  test("should compact inline statistics without changing any read") {
    val c      = appended()
    val before = (reads(c, t), partitions(c))
    c.inlineBytes > 0 shouldBe true
    val root = c.compact().get
    root.seq shouldBe c.head
    c.inlineBytes shouldBe 0
    root.tables(t).sets.map(_.live) shouldBe Seq(true)
    // Replay keeps the files, and the root their statistics
    c.latest.ownFiles(t).map(_._2.file.stats).toSeq.distinct shouldBe Seq(Nil)
    (reads(c, t), partitions(c)) shouldBe before
    // A process that opens the catalog adopts the root
    val follower = LogCatalog.open(c.database)
    follower.root shouldBe Some(root)
    follower.latest.ownFiles(t).map(_._2.file.stats).toSeq.distinct shouldBe Seq(Nil)
    (reads(follower, t), partitions(follower)) shouldBe before
    (reads(ignoringRoots(c), t), partitions(ignoringRoots(c))) shouldBe before
  }

  test("should prune by the statistics of a root as by inline ones") {
    val c      = appended()
    val p      = Seq(ColumnRange(0, LongValue(25), LongValue(41)))
    val before = reads(c, t, p)
    before.last.map(_._2.path) shouldBe Seq("data/f2.parquet", "data/f3.parquet", "data/f4.parquet")
    c.compact()
    reads(c, t, p) shouldBe before
    reads(LogCatalog.open(c.database), t, p) shouldBe before
  }

  test("should keep retires, retire-all, and clones after a root") {
    val c = appended()
    committed(c, RetireFiles(t, Seq(FileId(3, 0, 0, 0))))
    c.compact()
    // After the root: retire a covered file, clone, then retire everything of the parent
    committed(c, RetireFiles(t, Seq(FileId(5, 0, 0, 0))))
    val cloneSeq = committed(c, CloneTable("u", t, c.head))
    val u        = LogId(cloneSeq, 0, 0)
    committed(c, RetireFiles(u, Seq(FileId(6, 0, 0, 0))))
    committed(c, AddFiles(u, 1, Seq(file("g", 100, 109))))
    committed(c, RetireAll(t))
    val with2 = (reads(c, t), reads(c, u), partitions(c))
    c.compact()
    (reads(c, t), reads(c, u), partitions(c)) shouldBe with2
    val plain = ignoringRoots(c)
    (reads(plain, t), reads(plain, u), partitions(plain)) shouldBe with2
    reads(c, t).last shouldBe Nil
    // The second root keeps the files removed by then in a history set
    c.root.get.tables(t).sets.exists(!_.live) shouldBe true
  }

  test("should absorb small partition sets into the root") {
    val storage = newStorage()
    val c       = appended(storage)
    val fs      = (0 until 3).map(i => file(s"s${i}", 500 + i, 500 + i))
    val bytes   = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Int64), fs)
    storage.put("partition_sets/1.0.0/set.parquet", bytes)
    val ptr = committed(
      c,
      AttachPartitionSet(
        t,
        1,
        PartitionSets.pointer("partition_sets/1.0.0/set.parquet", bytes, Seq(0), fs)
      )
    )
    committed(c, RetireFiles(t, Seq(FileId(ptr, 0, 0, 1))))
    val before = (reads(c, t), reads(c, t, Seq(ColumnRange(0, LongValue(500), NullValue))))
    c.compact().get.tables(t).absorbed shouldBe Seq(LogId(ptr, 0, 0))
    // Reads no longer need the partition set itself
    storage.delete("partition_sets/1.0.0/set.parquet")
    (reads(c, t), reads(c, t, Seq(ColumnRange(0, LongValue(500), NullValue)))) shouldBe before
  }

  test("should check a delete's conflicts by the root's merged statistics") {
    val c    = appended()
    val base = c.head
    committed(c, AddFiles(t, 1, Seq(file("late", 50, 59))))
    c.compact()
    val far  = NoMatchingFileSince(t, base, Seq(ColumnRange(0, LongValue(1000), NullValue)))
    val near = NoMatchingFileSince(t, base, Seq(ColumnRange(0, LongValue(55), LongValue(55))))
    c.commit(Seq(RetireFiles(t, Seq(FileId(2, 0, 0, 0)))), Seq(far)) shouldMatch {
      case CommitResult.Committed(_) =>
    }
    c.commit(Seq(RetireFiles(t, Seq(FileId(3, 0, 0, 0)))), Seq(near)) shouldMatch {
      case CommitResult.Conflict(_) =>
    }
  }

  test("should fall back to an earlier root or to replay when a root is damaged") {
    val c     = appended()
    val first = c.compact().get
    committed(c, AddFiles(t, 1, Seq(file("more", 0, 1))))
    val second = c.compact().get
    val before = reads(c, t)
    c.database.put(LogStorage.rootPath(second.seq), Array[Byte](1, 2, 3)) // not via the branch
    val reopened = LogCatalog.open(c.database)
    reopened.root.map(_.seq) shouldBe Some(first.seq)
    reads(reopened, t) shouldBe before
    first.tables.values.flatMap(_.sets).foreach(s => c.database.put(s.set.path, Array[Byte](0)))
    val replayed = LogCatalog.open(c.database)
    replayed.root shouldBe None
    reads(replayed, t) shouldBe before
  }

  test("should adopt another process's root at the same seq") {
    val storage = newStorage()
    val a       = appended(storage)
    val b       = LogCatalog.open(storage)
    val ra      = a.compact().get
    b.compact() shouldBe Some(ra)
    reads(b, t) shouldBe reads(a, t)
  }

  test("should let a branch use its parent's root up to the fork, and write its own") {
    val c = appended()
    c.compact()
    val br = c.createBranch("b")
    val b  = c.onBranch("b")
    b.root.map(_.seq) shouldBe Some(br.forkSeq)
    committed(b, AddFiles(t, 1, Seq(file("onb", 7, 7))))
    val before = reads(b, t)
    val own    = b.compact().get
    own.seq shouldBe b.head
    c.root.map(_.seq) shouldBe Some(br.forkSeq)
    reads(b, t) shouldBe before
    reads(LogCatalog.open(c.database, branch = "b"), t) shouldBe before
  }

end CatalogRootsTest

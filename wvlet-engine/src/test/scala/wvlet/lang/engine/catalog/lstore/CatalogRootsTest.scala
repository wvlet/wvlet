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
    val i   = RootSetIndex(
      SegmentRef("segments/3-b", 2L, 2),
      FileId(2, 0, 0, 0),
      FileId(3, 0, 0, 0),
      200,
      2,
      2
    )
    val gone = i.copy(removedFrom = Some(3), removedTo = Some(3))
    val r    = CatalogRoot(
      3,
      Map(
        t ->
          TableRoot(
            Seq(RootSet(set, true, Some(i)), RootSet(set, false, Some(gone))),
            Seq(LogId(2, 0, 0))
          )
      ),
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
    // Only the root's partition sets hold the files
    c.latest.ownFiles(t).toSeq shouldBe Nil
    (reads(c, t), partitions(c)) shouldBe before
    // A process that opens the catalog adopts the root
    val follower = LogCatalog.open(c.database)
    follower.root shouldBe Some(root)
    follower.latest.ownFiles(t).toSeq shouldBe Nil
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

  test("should fall back to an earlier root when a root is damaged") {
    val c     = appended()
    val first = c.compact().get
    committed(c, AddFiles(t, 1, Seq(file("more", 0, 1))))
    val second = c.compact().get
    val before = reads(c, t)
    c.database.put(LogStorage.rootPath(second.seq), Array[Byte](1, 2, 3)) // not via the branch
    val reopened = LogCatalog.open(c.database)
    reopened.root.map(_.seq) shouldBe Some(first.seq)
    reads(reopened, t) shouldBe before
  }

  test("should keep a small partition set retired that an older build retired by its pointer") {
    val storage = newStorage()
    val c       = appended(storage)
    val fs      = (0 until 3).map(i => file(s"s${i}", 500 + i, 500 + i))
    val bytes   = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Int64), fs)
    val path    = "partition_sets/1.0.0/set.parquet"
    storage.put(path, bytes)
    committed(c, AttachPartitionSet(t, 1, PartitionSets.pointer(path, bytes, Seq(0), fs)))
    committed(c, RetireAll(t))
    committed(c, AddFiles(t, 1, Seq(file("new", 1, 2))))
    // The marker format 3 roots persist, which a root of an older build doesn't have
    c.relations.retiredAll.retainVersions((_, _) => false)
    val before = reads(c, t)
    before.last.size shouldBe 1
    c.compact()
    reads(c, t) shouldBe before
    reads(LogCatalog.open(storage), t) shouldBe before
  }

  test("should keep a file retired in a batch being validated when a root is adopted meanwhile") {
    val c       = appended()
    val f       = FileId(3, 0, 0, 0)
    val overlay = Overlay(CatalogView(c.relations, c.head))
    CatalogSemantics.applyTx(
      overlay,
      c.head + 1,
      0,
      c.transaction(Seq(RetireFiles(t, Seq(f)))),
      0L
    ) shouldBe None
    c.compact()
    c.latest.liveFile(t, f) shouldBe Some(FileHold.Covered)
    overlay.liveFile(t, f) shouldBe None
    overlay.files(t).exists(_._1 == f) shouldBe false
  }

  test("should count the small files of a table without reading its root sets") {
    val c = appended()
    c.latest.smallFiles(t) shouldBe 10
    val r = c.compact().get
    r.sets.foreach(s => c.database.delete(s.set.path))
    val opened = LogCatalog.open(c.database)
    opened.latest.smallFiles(t) shouldBe 10
    committed(opened, RetireFiles(t, Seq(FileId(3, 0, 0, 0), FileId(4, 0, 0, 0))))
    committed(opened, AddFiles(t, 1, Seq(file("x", 1, 2))))
    opened.latest.smallFiles(t) shouldBe 9
    committed(opened, RetireAll(t))
    opened.latest.smallFiles(t) shouldBe 0
  }

  test("should fail the reads that need a damaged set or index, and no others") {
    val c = appended()
    val r = c.compact().get
    committed(c, CreateTable("u", Seq(ColumnDef("id", "long"))))
    val i     = r.sets.head.index.get.segment.path
    val s     = r.sets.head.set.path
    val saved = (c.database.read(s).get, c.database.read(i).get)
    c.database.put(s, Array[Byte](0))
    c.database.delete(i)
    // Opening reads neither; a retire needs the index, and a read the set
    val opened = LogCatalog.open(c.database)
    opened.root shouldBe Some(r)
    opened.latest.table(LogId(c.head, 0, 0)).isDefined shouldBe true
    intercept[Exception](opened.latest.files(t, Nil)).getMessage shouldContain "checksum"
    opened.commit(Seq(RetireFiles(t, Seq(FileId(3, 0, 0, 0))))) match
      case CommitResult.Conflict(reason) =>
        reason shouldContain "missing"
      case other =>
        fail(s"Expected a rejection: ${other}")
    LogCatalogCheck.run(c.database).issues.map(_.kind).contains("root") shouldBe true
    // Neither failure is kept
    c.database.put(s, saved._1)
    c.database.put(i, saved._2)
    committed(opened, RetireFiles(t, Seq(FileId(3, 0, 0, 0))))
    reads(opened, t) shouldBe reads(ignoringRoots(c), t)
  }

  test("should apply a clone that retires its parent's files again after a failed read") {
    val c      = appended()
    val r      = c.compact().get
    val opened = LogCatalog.open(c.database)
    committed(c, CloneTable("u", t, c.head), RetireFiles(LogId.created(0), Seq(FileId(3, 0, 0, 0))))
    val i     = r.sets.head.index.get.segment.path
    val saved = c.database.read(i).get
    c.database.delete(i)
    intercept[Exception](opened.head)
    c.database.put(i, saved)
    opened.head shouldBe c.head
    val u = opened.latest.tableId("u").get
    opened.latest.files(u).size shouldBe opened.latest.files(t).size - 1
  }

  test("should index files by id, whatever their order, dates, and removals") {
    val rnd = scala.util.Random(11)
    for _ <- 0 until 200 do
      val ids =
        Seq
          .fill(rnd.nextInt(60) + 1)(
            FileId(rnd.nextInt(8) + 1, rnd.nextInt(3), rnd.nextInt(3), rnd.nextInt(5))
          )
          .distinct
          .sorted
      val files = ids.map(f =>
        IndexedFile(
          f,
          Option.when(rnd.nextInt(4) == 0)(f.seq - rnd.nextInt(2)),
          if rnd.nextInt(4) == 0 then
            f.seq + rnd.nextInt(3)
          else
            Long.MaxValue
        )
      )
      val index = FileIndex.decode(FileIndex.encode(FileIndex.of(files)))
      index.files.toSeq shouldBe files
      index.size shouldBe files.size
      for
        seq <- 0 to 9
        tx  <- 0 to 3
        op  <- 0 to 3
        n   <- 0 to 5
      do
        val f = FileId(seq, tx, op, n)
        index.lookup(f) shouldBe files.find(_.id == f)
    // One file per commit is one run, however many
    FileIndex.of((1 to 10000).map(s => IndexedFile(FileId(s, 0, 0, 0), None))).runCount shouldBe 1
  }

  test("should rewrite only the root sets that lost files, and merge small neighbours") {
    val c = appended()
    c.rootSetFiles = 4
    val first = c.compact().get.tables(t).sets
    first.map(_.set.count) shouldBe Seq(4, 4, 2)
    committed(c, RetireFiles(t, Seq(FileId(3, 0, 0, 0))))
    val before = reads(c, t)
    val second = c.compact().get.tables(t).sets
    second.map(s => (s.set.count, s.live)) shouldBe Seq((3, true), (4, true), (2, true), (1, false))
    second.slice(1, 3) shouldBe first.drop(1)
    committed(c, RetireFiles(t, Seq(FileId(2, 0, 0, 0), FileId(4, 0, 0, 0))))
    c.compact()
    committed(c, RetireFiles(t, Seq(FileId(7, 0, 0, 0))))
    val last = reads(c, t)
    // The set left with one file joins its rewritten neighbour
    c.compact().get.tables(t).sets.filter(_.live).map(_.set.count) shouldBe Seq(4, 2)
    reads(c, t) shouldBe last
    reads(c, t).take(before.size) shouldBe before
    reads(LogCatalog.open(c.database), t) shouldBe last
    reads(ignoringRoots(c), t) shouldBe last
  }

  test("should serve a process that adopts a root while it holds later retires") {
    val storage = newStorage()
    val a       = appended(storage)
    val b       = LogCatalog.open(storage)
    b.head
    val r = a.compact().get
    committed(b, RetireFiles(t, Seq(FileId(4, 0, 0, 0))))
    committed(b, RetireAll(t))
    committed(b, AddFiles(t, 1, Seq(file("z", 1, 2))))
    val before = (reads(b, t), partitions(b))
    b.relations.adopt(r, 0L)
    (reads(b, t), partitions(b)) shouldBe before
    (reads(ignoringRoots(b), t), partitions(ignoringRoots(b))) shouldBe before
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

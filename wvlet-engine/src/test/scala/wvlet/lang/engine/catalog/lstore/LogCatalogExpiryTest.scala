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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

/**
  * File expiry: reads at retained versions are unchanged, and the files of a clone's old fork, a
  * branch, and a snapshot stay, while the rest of what older versions read is deleted
  */
class LogCatalogExpiryTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols = Seq(ColumnDef("id", "long"))
  // Every commit is older than any window at this time
  private val later = Long.MaxValue / 2

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  // Writes a data file to storage and returns its entry
  private def file(storage: LogStorage, path: String): DataFile =
    storage.put(path, Array.fill(10)(1.toByte))
    DataFile(path, 1, 10, Nil)

  private def paths(v: CatalogView, name: String): Seq[String] =
    v.tableNamed(name).toSeq.flatMap((id, _) => v.files(id).map(_._2.file.path)).sorted

  // Every table's files at every version from `from` to `to` (the latest by default); expiry past
  // the grace period also commits a horizon, a version after them
  private def reads(c: LogCatalog, from: Long, to: Long = -1L): Seq[(Long, String, Seq[String])] =
    for
      seq <-
        from to (
          if to < 0 then
            c.head
          else
            to
        )
      (_, t) <- c.at(seq).tables.toSeq
    yield (seq, t.name, paths(c.at(seq), t.name))

  private def keepLast(n: Int) = Some(RetentionPolicy(0, n))

  test("should keep only the last versions' files of a table replaced again and again") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    for i <- 1 to 10 do
      committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    val before = reads(c, 9)
    val head   = c.head
    val r      = c.expire(keepLast(3), now = later)
    r.floor shouldBe 9L
    r.files shouldBe 7
    r.bytes shouldBe 70L
    r.tables.map(t => (t.table, t.versions, t.files)) shouldBe Seq(("t", 8, 7))
    storage.list("data/").sorted shouldBe Seq("data/10", "data/8", "data/9")
    reads(c, 9, head) shouldBe before
    c.latest.horizon shouldBe 9L
    // A floor never moves back, even when a later policy keeps more
    c.expire(keepLast(100), now = later).floor shouldBe 9L
    c.floor.floor shouldBe 9L
  }

  test("should keep versions committed within the window") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    for i <- 1 to 3 do
      committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    val r = c.expire(Some(RetentionPolicy(days = 1, versions = 1)))
    r.floor shouldBe 1L
    r.files shouldBe 0
    storage.list("data/").size shouldBe 3
  }

  test("should fail a read below the floor with VERSION_EXPIRED unless a snapshot pins it") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/1"))))))
    committed(c.commit(Seq(CreateSnapshot("s", None, 2))))
    committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/2"))))))
    committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/3"))))))
    c.expire(keepLast(1), now = later).floor shouldBe 5L
    // The snapshot's version keeps its file; version 4 is gone
    storage.list("data/").sorted shouldBe Seq("data/1", "data/3")
    CatalogExpiry.checkRetained(c, Some(t), 2, "t")
    CatalogExpiry.checkRetained(c, Some(t), 5, "t")
    val e = intercept[WvletLangException] {
      CatalogExpiry.checkRetained(c, Some(t), 4, "t")
    }
    e.statusCode shouldBe StatusCode.VERSION_EXPIRED
    e.getMessage shouldContain "oldest readable version is 5"
    intercept[WvletLangException](c.createBranch("old", Some(3L))).statusCode shouldBe
      StatusCode.VERSION_EXPIRED
  }

  test("should keep the files a clone of an old version inherits") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/1"))))))
    committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/2"))))))
    // Cloned from version 2, whose file t retired at version 3
    committed(c.commit(Seq(CloneTable("c", t, 2))))
    committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/3"))))))
    val before = reads(c, 5)
    c.expire(keepLast(1), now = later).floor shouldBe 5L
    storage.list("data/").sorted shouldBe Seq("data/1", "data/3")
    reads(c, 5, 5) shouldBe before
  }

  test("should keep the files of a table restored after a floor at its drop") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/1"))))))
    committed(c.commit(Seq(DropTable(t))))
    // Files unchanged since the drop, so the restore commits no file operation
    committed(c.commit(Seq(RestoreTable(t, "t", 2))))
    val before = reads(c, 3)
    c.expire(keepLast(2), now = later).floor shouldBe 3L
    storage.list("data/") shouldBe Seq("data/1")
    reads(c, 3, 4) shouldBe before
  }

  test("should keep the files a branch reads, and those of a parent at the fork") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    val t = main.latest.tableId("t").get
    committed(main.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/1"))))))
    main.createBranch("exp")
    val exp = main.onBranch("exp")
    committed(exp.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/b"))))))
    committed(exp.commit(Seq(RetireFiles(t, Seq(FileId(3, 0, 0, 0))))))
    for i <- 2 to 4 do
      committed(main.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    val r = main.expire(keepLast(1), now = later)
    r.floor shouldBe 5L
    // data/1 stays for the branch; the branch's retired file and main's middle copies go
    storage.list("data/").sorted shouldBe Seq("data/1", "data/4")
    paths(exp.latest, "t") shouldBe Seq("data/1")
    exp.floor.floor shouldBe 4L
  }

  test("should start a new branch with its parent's floors") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    val t = main.latest.tableId("t").get
    for i <- 1 to 3 do
      committed(main.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    main.expire(keepLast(1), now = later).floor shouldBe 4L
    main.createBranch("b")
    val b = main.onBranch("b")
    b.floor.floor shouldBe 4L
    intercept[WvletLangException](CatalogExpiry.checkRetained(b, Some(t), 2, "t"))
      .statusCode shouldBe StatusCode.VERSION_EXPIRED
  }

  test("should name the versions of a branch forked at a snapshot below the floor") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    val t = main.latest.tableId("t").get
    committed(main.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/1"))))))
    committed(main.commit(Seq(CreateSnapshot("s", None, 2))))
    for i <- 2 to 9 do
      committed(main.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    main.expire(keepLast(1), now = System.currentTimeMillis() + 1000).floor shouldBe 11L
    main.createBranch("b", Some(2))
    val b = main.onBranch("b")
    b.floor.floor shouldBe 2L
    committed(b.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/b"))))))
    val tx = b.begin()
    tx.stage(Seq(CreateSnapshot("latest", None, 3)))
    committed(tx.commit())
    intercept[WvletLangException](CatalogExpiry.checkRetained(b, Some(t), 1, "t"))
      .statusCode shouldBe StatusCode.VERSION_EXPIRED

    // Once the log before the horizon is gone, a branch can't replay up to the snapshot
    main.dropBranch("b")
    main.expire(keepLast(1), now = later).logBatches > 0 shouldBe true
    paths(main.at(2), "t") shouldBe Seq("data/1")
    val e = intercept[WvletLangException](main.createBranch("c", Some(2)))
    e.statusCode shouldBe StatusCode.VERSION_EXPIRED
    main.branches shouldBe Nil
  }

  test("should not fork a branch between the horizon and the root that replaced the log") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    val t = main.latest.tableId("t").get
    for i <- 1 to 3 do
      committed(main.commit(Seq(AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    // Version 4 is retained, but the truncation commits the horizon as version 5 and writes its
    // root there
    main.expire(keepLast(1), now = later).logBatches > 0 shouldBe true
    main.latest.horizon shouldBe 4L
    paths(main.at(4), "t").size shouldBe 3
    val e = intercept[WvletLangException](main.createBranch("b", Some(4)))
    e.statusCode shouldBe StatusCode.VERSION_EXPIRED
    main.branches shouldBe Nil
    main.createBranch("b", Some(5))
    LogCatalog.open(storage, branch = "b").latest.files(t).size shouldBe 3
  }

  test("should not fork a branch at a version whose table expired by its own policy") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    val t = main.latest.tableId("t").get
    committed(main.commit(Seq(SetProperties(t, Map(RetentionPolicy.VersionsProperty -> "1")))))
    for i <- 1 to 3 do
      committed(main.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    main.expire(keepLast(100), now = later).floor shouldBe 0L
    storage.list("data/") shouldBe Seq("data/3")
    val e = intercept[WvletLangException](main.createBranch("b", Some(3)))
    e.statusCode shouldBe StatusCode.VERSION_EXPIRED
    e.getMessage shouldContain "of t has expired"
    main.branches shouldBe Nil
    main.createBranch("b", Some(5))
    paths(main.onBranch("b").latest, "t") shouldBe Seq("data/3")
  }

  test("should expire nothing while a changeset can't be read, until its grace period ends") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    for i <- 1 to 3 do
      committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    storage.put("staging/newer", "not a changeset".getBytes("UTF-8"))
    val now = System.currentTimeMillis() + 1000
    c.expire(keepLast(1), now).files shouldBe 0
    storage.list("data/").size shouldBe 3
    // This pass discards the changeset, and the next one expires the files
    c.expire(keepLast(1), later).orphans.staging shouldBe 1
    c.expire(keepLast(1), later).files shouldBe 2
    storage.list("data/") shouldBe Seq("data/3")
  }

  test("should keep a partition set while a retained version holds its pointer") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t   = c.latest.tableId("t").get
    val fs  = Seq(file(storage, "data/s0"), file(storage, "data/s1"))
    val set = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Int64), fs)
    storage.put("partition_sets/t/1.parquet", set)
    committed(
      c.commit(
        Seq(
          AttachPartitionSet(
            t,
            1,
            PartitionSets.pointer("partition_sets/t/1.parquet", set, Seq(0), fs)
          )
        )
      )
    )
    // Retiring one file of the set keeps the set; retiring all drops it
    committed(c.commit(Seq(RetireFiles(t, Seq(FileId(2, 0, 0, 0))))))
    c.expire(keepLast(1), now = later)
    storage.list("data/").sorted shouldBe Seq("data/s1")
    // Besides the root partition sets of the root truncation wrote
    storage.list("partition_sets/").filterNot(_.contains("/root-")).size shouldBe 1
    committed(c.commit(Seq(RetireAll(t))))
    val r = c.expire(keepLast(1), now = later)
    r.partitionSets shouldBe 1
    storage.list("data/") shouldBe Nil
    storage.list("partition_sets/").filterNot(_.contains("/root-")) shouldBe Nil
  }

  test("should keep a table's own policy from its properties") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols), CreateTable("u", cols))))
    val t = c.latest.tableId("t").get
    val u = c.latest.tableId("u").get
    committed(c.commit(Seq(SetProperties(u, Map(RetentionPolicy.VersionsProperty -> "3")))))
    for i <- 1 to 4 do
      committed(
        c.commit(
          Seq(
            RetireAll(t),
            AddFiles(t, 1, Seq(file(storage, s"data/t${i}"))),
            RetireAll(u),
            AddFiles(u, 1, Seq(file(storage, s"data/u${i}")))
          )
        )
      )
    c.expire(keepLast(1), now = later)
    c.floor.of(t) shouldBe 6L
    c.floor.of(u) shouldBe 4L
    storage.list("data/").sorted shouldBe Seq("data/t4", "data/u2", "data/u3", "data/u4")
  }

  test("should write retention records put-if-absent, never moving a floor back") {
    val storage = newStorage()
    val a       =
      RetentionRecord.update(storage)(_ =>
        RetentionRecord(branches = Map("main" -> BranchFloor(5)))
      )
    val b =
      RetentionRecord.update(storage)(_ =>
        RetentionRecord(branches = Map("main" -> BranchFloor(3)))
      )
    a.floorOf("main").floor shouldBe 5L
    b.floorOf("main").floor shouldBe 5L
    RetentionRecord.latest(storage)._1 shouldBe 2L
    RetentionRecord.decode(b.encode) shouldBe b
    // A damaged table id is an error, not another table's
    val tables = RetentionRecord(branches =
      Map("main" -> BranchFloor(5, Map(LogId(4, 0, 0) -> 7L)))
    )
    val text = String(tables.encode, "UTF-8")
    text shouldContain "4.0.0"
    intercept[WvletLangException](
      RetentionRecord.decode(text.replace("4.0.0", "4.x.0.0").getBytes("UTF-8"))
    ).statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
  }

  test("should write a root after expiry deleted a partition set that no root holds") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols), CreateTable("u", cols))))
    val t     = c.latest.tableId("t").get
    val files = (1 to 3).map(i => file(storage, s"data/t/${i}.parquet"))
    val path  = "partition_sets/t/1.parquet"
    val bytes = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Int64), files)
    storage.put(path, bytes)
    committed(
      c.commit(Seq(AttachPartitionSet(t, 1, PartitionSets.pointer(path, bytes, Seq(0), files))))
    )
    committed(c.commit(Seq(DropTable(t))))
    c.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 1000).files shouldBe
      3
    storage.read(path) shouldBe None
    // Another process, which has no row of the partition set in memory
    val other = LogCatalog.open(storage)
    other.compact().map(_.seq) shouldBe Some(other.head)
    LogCatalog.open(storage).latest.tables.map(_._2.name).toSeq shouldBe Seq("u")
  }

  // Each test below leaves a file in a root partition set that expiry has no reason to read, while
  // a set it reads names the same path for a file no version needs
  private def expireNow(c: LogCatalog): Unit = c.expire(
    Some(RetentionPolicy(0, 1, 0)),
    now = System.currentTimeMillis() + 1000
  )

  test("should keep a file a branch still has after its parent removed it") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/1"), file(storage, "data/2"))))))
    c.compact()
    c.createBranch("b")
    committed(c.commit(Seq(RetireFiles(t, c.latest.files(t).take(1).map(_._1)))))
    // The root of main now lists the files in other sets than the branch's
    c.compact()
    expireNow(c)
    storage.list("data/") shouldBe Seq("data/1", "data/2")
    c.onBranch("b").compact()
    paths(c.onBranch("b").latest, "t") shouldBe Seq("data/1", "data/2")
  }

  test("should keep a file that a restore added again") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t   = c.latest.tableId("t").get
    val old = file(storage, "data/1")
    val at  = committed(c.commit(Seq(AddFiles(t, 1, Seq(old)))))
    committed(c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/2"))))))
    committed(c.commit(Seq(RestoreTable(t, "t", at, None), RetireAll(t), AddFiles(t, 1, Seq(old)))))
    c.compact()
    expireNow(c)
    storage.list("data/") shouldBe Seq("data/1")
    paths(c.latest, "t") shouldBe Seq("data/1")
  }

  test("should keep a file that a dropped clone had added again by a restore") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t      = c.latest.tableId("t").get
    val shared = file(storage, "data/1")
    committed(c.commit(Seq(AddFiles(t, 1, Seq(shared)))))
    val at = committed(c.commit(Seq(CloneTable("u", t, c.head))))
    val u  = c.latest.tableId("u").get
    committed(c.commit(Seq(RetireAll(u), AddFiles(u, 1, Seq(file(storage, "data/2"))))))
    committed(
      c.commit(Seq(RestoreTable(u, "u", at, None), RetireAll(u), AddFiles(u, 1, Seq(shared))))
    )
    committed(c.commit(Seq(DropTable(u))))
    c.compact()
    expireNow(c)
    storage.list("data/") shouldBe Seq("data/1")
    paths(c.latest, "t") shouldBe Seq("data/1")
  }

  test("should keep a file that a clone had added again when the log forgot the clone") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t      = c.latest.tableId("t").get
    val shared = file(storage, "data/1")
    committed(c.commit(Seq(AddFiles(t, 1, Seq(shared)))))
    val at = committed(c.commit(Seq(CloneTable("u", t, c.head))))
    val u  = c.latest.tableId("u").get
    committed(c.commit(Seq(RetireAll(u), AddFiles(u, 1, Seq(file(storage, "data/2"))))))
    committed(
      c.commit(Seq(RestoreTable(u, "u", at, None), RetireAll(u), AddFiles(u, 1, Seq(shared))))
    )
    committed(c.commit(Seq(DropTable(u))))
    committed(c.commit(Seq(CreateTable("v", cols))))
    // Past the grace period, so that the horizon passes the drop
    c.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 6 * day)
    committed(c.commit(Seq(CreateTable("w", cols))))
    c.compact()

    val reopened = LogCatalog.open(storage)
    reopened.relations.tables.versions(u) shouldBe Nil
    reopened.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 1000)
    storage.list("data/") shouldBe Seq("data/1")
    paths(reopened.latest, "t") shouldBe Seq("data/1")
  }

  test("should keep a file of a forgotten clone whose id another branch gave to its own table") {
    val storage = newStorage()
    val main    = LogCatalog.create(storage)
    committed(main.commit(Seq(CreateTable("t", cols))))
    val t      = main.latest.tableId("t").get
    val shared = file(storage, "data/1")
    committed(main.commit(Seq(AddFiles(t, 1, Seq(shared)))))
    main.createBranch("b")
    val b  = main.onBranch("b")
    val at = committed(b.commit(Seq(CloneTable("u", t, b.head))))
    val u  = b.latest.tableId("u").get
    committed(main.commit(Seq(CreateTable("x", cols))))
    main.latest.tableId("x") shouldBe Some(u)
    committed(b.commit(Seq(RetireAll(u), AddFiles(u, 1, Seq(file(storage, "data/2"))))))
    committed(
      b.commit(Seq(RestoreTable(u, "u", at, None), RetireAll(u), AddFiles(u, 1, Seq(shared))))
    )
    committed(b.commit(Seq(DropTable(u))))
    committed(b.commit(Seq(CreateTable("v", cols))))
    main.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 6 * day)
    committed(b.commit(Seq(CreateTable("w", cols))))
    b.compact()
    main.compact()

    val reopened = LogCatalog.open(storage)
    reopened.onBranch("b").relations.tables.versions(u) shouldBe Nil
    reopened.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 1000)
    storage.list("data/") shouldBe Seq("data/1")
    paths(reopened.latest, "t") shouldBe Seq("data/1")
    paths(reopened.onBranch("b").latest, "t") shouldBe Seq("data/1")
  }

  // Counts the reads of partition sets
  private class CountingStorage extends MemoryLogStorage:
    def exists(path: String): Boolean = super.read(path).isDefined

    val reads = scala.collection.mutable.ArrayBuffer.empty[String]

    override def read(path: String): Option[Array[Byte]] =
      if path.startsWith("partition_sets/") then
        synchronized(reads += path)
      super.read(path)

  private val day = 24L * 3600 * 1000

  // The passes run past the grace period and the day of files that the next pass looks at again
  // Ten tables with one root partition set each, after a first pass that checked all of them
  private def checkedTables(storage: LogStorage): LogCatalog =
    val c = LogCatalog.create(storage)
    for i <- 1 to 10 do
      committed(c.commit(Seq(CreateTable(s"t${i}", cols))))
      val t = c.latest.tableId(s"t${i}").get
      committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, s"data/${i}"))))))
    c.compact()
    c.expire(keepLast(1), now = System.currentTimeMillis() + 6 * day)
    c

  test("should read no partition set when nothing expired since the last pass") {
    val storage = CountingStorage()
    val c       = checkedTables(storage)
    storage.reads.clear()
    c.expire(keepLast(1), now = System.currentTimeMillis() + 7 * day).files shouldBe 0
    storage.reads.toSeq shouldBe Nil
  }

  test("should not read again the partition sets a root absorbed when nothing expired") {
    val storage = CountingStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    for i <- 1 to 3 do
      val files = Seq(file(storage, s"data/${i}a"), file(storage, s"data/${i}b"))
      val bytes = PartitionSets.encode(t.toString, 1, Seq(0 -> PType.Int64), files)
      val path  = s"partition_sets/${t}/own-${i}.parquet"
      storage.putIfAbsent(path, bytes)
      committed(
        c.commit(
          Seq(AttachPartitionSet(t, 1, PartitionSets.pointer(path, bytes, cols.indices, files)))
        )
      )
    c.compact()
    c.expire(keepLast(1), now = System.currentTimeMillis() + 6 * day)
    (c.latest.horizon > 0) shouldBe true
    c.relations.root.get.tables(t).absorbed.size shouldBe 3
    storage.reads.clear()
    c.expire(keepLast(1), now = System.currentTimeMillis() + 7 * day).files shouldBe 0
    storage.reads.toSeq shouldBe Nil
  }

  test("should read only the partition sets of the tables with expired files") {
    val storage = CountingStorage()
    val c       = checkedTables(storage)
    committed(c.commit(Seq(DropTable(c.latest.tableId("t3").get))))
    storage.reads.clear()
    c.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 1000).files shouldBe
      1
    storage.reads.size shouldBe 1
    storage.list("data/").contains("data/3") shouldBe false
  }

  // Drops `t3` of [[checkedTables]] and runs a pass past its drop
  private def dropT3(c: LogCatalog): LogId =
    val t = c.latest.tableId("t3").get
    committed(c.commit(Seq(DropTable(t))))
    committed(c.commit(Seq(CreateTable("later", cols))))
    c.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 7 * day)
    t

  test("should not read the partition sets of a dropped table again once its files are gone") {
    val storage = CountingStorage()
    val t       = dropT3(checkedTables(storage))
    storage.exists("data/3") shouldBe false
    val c = LogCatalog.open(storage)
    c.relations.tables.versions(t) shouldBe Nil
    c.relations.root.get.tables.contains(t) shouldBe true
    storage.reads.clear()
    committed(c.commit(Seq(DropTable(c.latest.tableId("t4").get))))
    c.expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 8 * day)
      .files shouldBe 1
    storage.exists("data/4") shouldBe false
    storage.reads.toSeq.distinct.size shouldBe 1
  }

  test("should delete the files of a dropped table with the last branch that reads it") {
    val storage = CountingStorage()
    val c       = checkedTables(storage)
    c.createBranch("b")
    dropT3(c)
    storage.exists("data/3") shouldBe true
    c.dropBranch("b")
    LogCatalog
      .open(storage)
      .expire(Some(RetentionPolicy(0, 1, 0)), now = System.currentTimeMillis() + 8 * day)
      .files shouldBe 1
    storage.exists("data/3") shouldBe false
  }

  test("should check every partition set again 30 days after the last full check") {
    val storage                = CountingStorage()
    val c                      = checkedTables(storage)
    def readAt(days: Int): Int =
      storage.reads.clear()
      c.expire(keepLast(1), now = System.currentTimeMillis() + days * day).files shouldBe 0
      storage.reads.distinct.size
    readAt(7) shouldBe 0
    readAt(14) shouldBe 0
    readAt(37) shouldBe 10
    PassRecord.read(storage, System.currentTimeMillis() + 38 * day).isDefined shouldBe true
    storage.put(PassRecord.path, "{".getBytes)
    PassRecord.read(storage, System.currentTimeMillis() + 38 * day) shouldBe None
  }

end LogCatalogExpiryTest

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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

/**
  * Garbage collection: files of crashed and discarded writes, stale staged changesets, dropped
  * branches, superseded roots, and old retention records go once older than the grace period, and
  * nothing a log, an open changeset, or a retained root names ever does
  */
class LogCatalogOrphansTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols = Seq(ColumnDef("id", "long"))
  private val day  = 24L * 3600 * 1000
  // Past the grace period of everything written during the test
  private def afterGrace = System.currentTimeMillis() + 4 * day

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def file(storage: LogStorage, path: String): DataFile =
    storage.put(path, Array.fill(10)(1.toByte))
    DataFile(path, 1, 10, Nil)

  private def withTable(): (LogStorage, LogCatalog, LogId) =
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    (storage, c, c.latest.tableId("t").get)

  test("should delete a crashed write's files after the grace period, and not before") {
    val (storage, c, t) = withTable()
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, s"data/${t}/a.parquet"))))))
    // Written, then the process crashed before its commit
    file(storage, s"data/${t}/crashed.parquet")
    storage.put(s"partition_sets/${t}/crashed.parquet", Array.fill(5)(1.toByte))
    c.removeOrphans() shouldBe Orphans()
    storage.list("data/").size shouldBe 2
    c.removeOrphans(now = afterGrace) shouldBe Orphans(files = 2, bytes = 15)
    storage.list("data/") shouldBe Seq(s"data/${t}/a.parquet")
    storage.list("partition_sets/") shouldBe Nil
  }

  test("should discard a stale staged changeset, then delete its files") {
    val (storage, c, t) = withTable()
    val tx              = c.begin()
    val f               = file(storage, s"data/${t}/${tx.txId}-0.parquet")
    tx.append(AddFiles(t, 1, Seq(f)))
    // An open changeset's files stay, and so does the changeset
    c.removeOrphans() shouldBe Orphans()
    StagedChanges.pending(c) shouldBe Seq(tx.txId)
    val r = c.removeOrphans(now = afterGrace)
    r shouldBe Orphans(files = 1, bytes = 10, staging = 1)
    StagedChanges.pending(c) shouldBe Nil
    storage.list("data/") shouldBe Nil
  }

  test("should fail to commit a changeset garbage collection discarded") {
    val (storage, c, t) = withTable()
    val tx              = c.begin()
    tx.append(AddFiles(t, 1, Seq(file(storage, s"data/${t}/${tx.txId}-0.parquet"))))
    c.removeOrphans(now = afterGrace).staging shouldBe 1
    intercept[wvlet.lang.api.WvletLangException](tx.commit()).statusCode shouldBe
      wvlet.lang.api.StatusCode.UNEXPECTED_STATE
    c.latest.files(t).isEmpty shouldBe true
  }

  test("should delete a discarded changeset's files after the grace period") {
    val (storage, c, t) = withTable()
    val tx              = c.begin()
    tx.append(AddFiles(t, 1, Seq(file(storage, s"data/${t}/${tx.txId}-0.parquet"))))
    tx.discard()
    c.removeOrphans().files shouldBe 0
    c.removeOrphans(now = afterGrace) shouldBe Orphans(files = 1, bytes = 10)
    storage.list("data/") shouldBe Nil
  }

  test("should remove a dropped branch's log and files once its drop is older than the grace") {
    val (storage, main, t) = withTable()
    committed(main.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/main.parquet"))))))
    val branch = main.createBranch("exp")
    val exp    = main.onBranch("exp")
    committed(exp.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/exp.parquet"))))))
    val folder = LogBranches.folder("exp", branch.id)
    // A live branch's log and files stay. The one file is the retention record before the branch's
    val live = storage.list(folder) ++ storage.list("data/")
    main.removeOrphans(now = afterGrace) shouldBe
      Orphans(files = 1, bytes = RetentionRecord().encode.length)
    storage.list(folder) ++ storage.list("data/") shouldBe live
    main.dropBranch("exp")
    storage.list(folder).nonEmpty shouldBe true
    // The first pass marks the drop; its grace period starts then
    main.removeOrphans(now = afterGrace).branches shouldBe 0
    storage.list(folder).nonEmpty shouldBe true
    main.removeOrphans().branches shouldBe 0
    val r = main.removeOrphans(now = afterGrace)
    r.branches shouldBe 1
    storage.list(folder) shouldBe Nil
    storage.list("data/") shouldBe Seq("data/main.parquet")
    // A branch re-created with the same name starts over
    main.createBranch("exp")
    main.onBranch("exp").latest.tableId("t").isDefined shouldBe true
  }

  test("should keep the latest root and its sets, and delete superseded ones below the floor") {
    val (storage, c, t) = withTable()
    for i <- 1 to 3 do
      committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, s"data/${i}.parquet"))))))
      c.compact()
    val roots = storage.list("roots/").filter(LogStorage.rootSeqOf(_).isDefined)
    roots.size shouldBe 3
    val before = c.latest.files(t).map(_._2.file.path).toSeq
    // Every version stays retained: roots at or above the floor stay
    c.removeOrphans(now = afterGrace).files shouldBe 0
    c.expire(Some(RetentionPolicy(0, 1)), now = afterGrace)
    storage.list("roots/").filter(LogStorage.rootSeqOf(_).isDefined) shouldBe roots.takeRight(1)
    val kept = CatalogRoots.read(storage, storage, Long.MaxValue).get
    val sets = kept.tables.values.flatMap(_.sets.map(_.set.path)).toSeq.sorted
    storage.list("partition_sets/").filter(_.contains("/root-")).sorted shouldBe sets
    LogCatalog.open(storage).latest.files(t).map(_._2.file.path).toSeq shouldBe before
  }

  test("should prune retention records but the latest after the grace period") {
    val (storage, c, _) = withTable()
    for _ <- 1 to 3 do
      c.expire(Some(RetentionPolicy(30, 1)))
    // Record 1, put at creation, and one per expiry
    def listed  = storage.list(RetentionRecord.folder).filter(RetentionRecord.numberOf(_).isDefined)
    val records = listed
    records.size shouldBe 4
    c.removeOrphans().files shouldBe 0
    c.removeOrphans(now = afterGrace).files shouldBe 3
    listed shouldBe records.takeRight(1)
    RetentionRecord.hint(storage) shouldBe Some(4L)
    c.retention.policy shouldBe RetentionPolicy(30, 1)
  }

  test("should report the garbage in the result of expire") {
    val (storage, c, t) = withTable()
    file(storage, s"data/${t}/crashed.parquet")
    // The record put at creation is garbage too once expiry puts the next one
    val created = storage.read(RetentionRecord.path(1)).get.length
    val r       = c.expire(now = afterGrace)
    r.orphans shouldBe Orphans(files = 2, bytes = 10L + created)
    r.toJSON shouldContain "\"orphan_files\":2"
  }

  test("should delete the temporary files of killed writes in a local database") {
    if FileSystem.isBrowser then
      skip("Browsers have no file system")
    val dir = IOPath.parse(s"target/orphans-test/${ULID.newULIDString}")
    val tmp = dir / LocalLogStorage.tmpFolder / "killed"
    try
      val c = LogCatalog.create(LocalLogStorage(dir.toString))
      FileSystem.createDirectoryIfNotExists(dir / LocalLogStorage.tmpFolder)
      FileSystem.writeBytes(tmp, Array.fill(7)(1.toByte))
      c.removeOrphans() shouldBe Orphans()
      FileSystem.isFile(tmp) shouldBe true
      c.removeOrphans(now = afterGrace) shouldBe Orphans(files = 1, bytes = 7)
      FileSystem.exists(tmp) shouldBe false
    finally
      FileSystem.deleteRecursively(dir)
  }

end LogCatalogOrphansTest

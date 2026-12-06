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
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

/**
  * The storage each branch alone holds, and when it was last written, so forgotten branches can be
  * found and dropped
  */
class BranchUsageTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val cols = Seq(ColumnDef("id", "long"))
  private val day  = 24L * 3600 * 1000
  // Past the grace period of everything written during the test
  private def afterGrace = System.currentTimeMillis() + 4 * day
  // Commit times run ahead of the wall clock when commits share a millisecond, so `days: 0`
  // expiry and usage use a time past every commit
  private def later = System.currentTimeMillis() + 1000

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def file(storage: LogStorage, path: String, bytes: Int = 10): DataFile =
    storage.put(path, Array.fill(bytes)(1.toByte))
    DataFile(path, 1, bytes, Nil)

  private def withTable(): (LogStorage, LogCatalog, LogId) =
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", cols))))
    val t = c.latest.tableId("t").get
    committed(c.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/main.parquet", 100))))))
    (storage, c, t)

  private def own(c: LogCatalog, name: String): (Int, Long) =
    val u = BranchUsage.of(c, later)(name)
    (u.ownFiles, u.ownBytes)

  test("should count a branch's own writes, and nothing for a branch with none") {
    val (storage, main, t) = withTable()
    main.createBranch("idle")
    main.createBranch("exp")
    val exp = main.onBranch("exp")
    committed(exp.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/exp.parquet", 30))))))
    val usage = BranchUsage.of(main, later)
    usage.keySet shouldBe Set("main", "idle", "exp")
    // The file main wrote before the forks is read by every branch, so no one holds it alone
    own(main, "main") shouldBe (0, 0L)
    own(main, "idle") shouldBe (0, 0L)
    own(main, "exp") shouldBe (1, 30L)
    // A branch with no commits was last written when it was created
    val idle = main.branches.find(_.name == "idle").get
    usage("idle").lastCommitMillis shouldBe Some(ULID(idle.id).epochMillis)
    usage("exp").lastCommitMillis.get >= usage("idle").lastCommitMillis.get shouldBe true
    usage("main").lastCommitMillis.isDefined shouldBe true
  }

  test("should count files main retired that a branch still reads") {
    val (storage, main, t) = withTable()
    main.createBranch("exp")
    committed(
      main.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/main2.parquet", 20)))))
    )
    // Under the default policy main still retains the version that reads data/main.parquet
    own(main, "exp") shouldBe (0, 0L)
    main.expire(Some(RetentionPolicy(0, 1)), later)
    own(main, "main") shouldBe (1, 20L)
    own(main, "exp") shouldBe (1, 100L)
  }

  test("should count no file that only sibling branches share, and a parent's shared files") {
    val (storage, main, t) = withTable()
    main.createBranch("parent")
    val parent = main.onBranch("parent")
    committed(parent.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/p.parquet", 40))))))
    parent.createBranch("a")
    parent.createBranch("b")
    // a and b both read data/p.parquet: neither holds it alone, and neither does parent
    own(main, "parent") shouldBe (0, 0L)
    own(main, "a") shouldBe (0, 0L)
    own(main, "b") shouldBe (0, 0L)
  }

  test("should count a snapshot made on a branch toward that branch") {
    val (storage, main, t) = withTable()
    main.createBranch("exp")
    val exp = main.onBranch("exp")
    val seq = committed(exp.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/e1.parquet", 5))))))
    committed(exp.commit(Seq(CreateSnapshot("s", Some(t), seq))))
    committed(exp.commit(Seq(RetireAll(t))))
    exp.expire(Some(RetentionPolicy(0, 1)), later)
    // Only the snapshot reads data/e1.parquet now
    own(main, "exp") shouldBe (1, 5L)
  }

  test("should free a dropped branch's own bytes through expiry and garbage collection") {
    val (storage, main, t) = withTable()
    main.createBranch("exp")
    val exp = main.onBranch("exp")
    committed(exp.commit(Seq(AddFiles(t, 1, Seq(file(storage, "data/exp.parquet", 30))))))
    committed(
      main.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(file(storage, "data/main2.parquet", 20)))))
    )
    main.expire(Some(RetentionPolicy(0, 1)), later)
    own(main, "exp") shouldBe (2, 130L)
    main.dropBranch("exp")
    // The file main retired goes at once; the one written on the branch goes as garbage
    val r = main.expire()
    r.bytes shouldBe 100L
    storage.list("data/").sorted shouldBe Seq("data/exp.parquet", "data/main2.parquet")
    main.removeOrphans(now = afterGrace)
    storage.list("data/") shouldBe Seq("data/main2.parquet")
  }

end BranchUsageTest

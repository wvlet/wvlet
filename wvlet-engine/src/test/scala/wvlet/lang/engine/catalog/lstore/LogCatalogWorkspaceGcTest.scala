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
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

class LogCatalogWorkspaceGcTest extends UniTest:
  private val day        = 24L * 3600 * 1000
  private val keepLast1  = Some(RetentionPolicy(0, 1))
  private def afterGrace = System.currentTimeMillis() + 4 * day

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def commit(
      c: LogCatalog,
      txId: String,
      ops: Seq[CatalogOp],
      conditions: Seq[CatalogCondition] = Nil
  ): Long = committed(c.commitAll(Seq(c.transaction(ops, conditions, txId = txId))).head)

  private def upload(storage: LogStorage, txId: String, text: String): WorkspaceEntry =
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    val path  = s"workspaces/w/${txId}-0"
    storage.put(path, bytes)
    WorkspaceEntry(path, bytes.length, PartitionSets.checksum(bytes), Encoding.sha256(bytes))

  private def withDocs(): (LogStorage, LogCatalog, LogId) =
    val storage = MemoryLogStorage()
    val c       = LogCatalog.create(storage)
    commit(c, "t0", Seq(CreateWorkspace("docs", Map.empty)))
    (storage, c, c.latest.tableId("docs").get)

  private def objects(storage: LogStorage): Seq[String] = storage.list("workspaces/")

  test("should leave table databases without marks") {
    val storage = MemoryLogStorage()
    val c       = LogCatalog.create(storage)
    committed(c.commit(Seq(CreateTable("t", Seq(ColumnDef("id", "long"))))))
    c.removeOrphans(now = afterGrace) shouldBe Orphans()
    storage.list(WorkspaceGc.MarkFolder) shouldBe Nil
  }

  test("should mark an object no retained version names, and sweep it a grace period later") {
    val (storage, c, w) = withDocs()
    commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t2", "two")))))
    val first = afterGrace
    val r1    = c.expire(keepLast1, now = first)
    r1.orphans.workspaces shouldBe Some(WorkspaceGc.Result(marked = 1))
    // Marked, not deleted
    objects(storage) shouldBe Seq("workspaces/w/t1-0", "workspaces/w/t2-0")
    storage.list(WorkspaceGc.MarkFolder).size shouldBe 1
    // Before the grace period passes, the mark stays and nothing is marked twice
    c.removeOrphans(now = first + day).workspaces shouldBe Some(WorkspaceGc.Result())
    val r2 = c.removeOrphans(now = first + 4 * day)
    r2.workspaces shouldBe Some(WorkspaceGc.Result(swept = 1, sweptBytes = 3))
    objects(storage) shouldBe Seq("workspaces/w/t2-0")
    storage.list(WorkspaceGc.MarkFolder) shouldBe Nil
    LogCatalogCheck.run(storage).issues shouldBe Nil
  }

  test("should check a branch whose creation stopped before its floor was recorded") {
    val (storage, c, w) = withDocs()
    // Keeps the versions of the swept object in the log
    commit(c, "t0b", Seq(CreateTable("t", Seq(ColumnDef("id", "long")))))
    commit(
      c,
      "t0c",
      Seq(SetProperties(c.latest.tableId("t").get, Map(RetentionPolicy.VersionsProperty -> "100")))
    )
    commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t2", "two")))))
    val first = afterGrace
    c.expire(keepLast1, now = first)
    c.expire(keepLast1, now = first + 4 * day)
    objects(storage) shouldBe Seq("workspaces/w/t2-0")
    LogCatalogCheck.run(storage).issues shouldBe Nil
    LogBranches.create(storage, "b", LogBranches.Main, c.head)
    LogCatalogCheck.run(storage).issues shouldBe Nil
  }

  test("should not sweep an object a commit after the mark names") {
    val (storage, c, w) = withDocs()
    commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    val old  = c.latest.entry(w, "a.md").get
    val read = System.currentTimeMillis()
    commit(c, "t2", Seq(DeleteFiles(w, Seq("a.md"))))
    val first = afterGrace
    c.expire(keepLast1, now = first).orphans.workspaces shouldBe
      Some(WorkspaceGc.Result(marked = 1))
    // A copy that read the object before the mark commits after it
    commit(
      c,
      "t3",
      Seq(PutFiles(w, Seq("b.md" -> old))),
      Seq(ReusesObjects("main", 2, read, Seq(old.objectPath)))
    )
    commit(c, "t4", Seq(DeleteFiles(w, Seq("b.md"))))
    // No retained version names it any more, but the commit after the mark does
    c.expire(keepLast1, now = first + 4 * day).orphans.workspaces shouldBe
      Some(WorkspaceGc.Result(marked = 1))
    objects(storage) shouldBe Seq("workspaces/w/t1-0")
  }

  test("should keep objects of retained versions and snapshots") {
    val (storage, c, w) = withDocs()
    val s1 = commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t2", "two")))))
    committed(c.commit(Seq(CreateSnapshot("v1", Some(w), s1))))
    c.expire(keepLast1, now = afterGrace).orphans.workspaces shouldBe Some(WorkspaceGc.Result())
    c.expire(keepLast1, now = afterGrace + 4 * day)
    objects(storage) shouldBe Seq("workspaces/w/t1-0", "workspaces/w/t2-0")
  }

  test("should keep the objects of an open transaction and mark a crashed upload") {
    val (storage, c, w) = withDocs()
    val tx              = c.begin()
    tx.append(PutFiles(w, Seq("a.md" -> upload(storage, tx.txId, "staged"))))
    upload(storage, "crashed", "lost")
    c.removeOrphans().workspaces shouldBe Some(WorkspaceGc.Result(marked = 1))
    storage
      .list(WorkspaceGc.MarkFolder)
      .flatMap(storage.read)
      .map(WorkspaceMark.decode)
      .flatMap(_.paths) shouldBe Seq("workspaces/w/crashed-0")
  }

  test("should hold sweeps back while a dropped branch's folder remains") {
    val (storage, c, w) = withDocs()
    commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    commit(c, "t2", Seq(DeleteFiles(w, Seq("a.md"))))
    val first = afterGrace
    c.expire(keepLast1, now = first).orphans.workspaces shouldBe
      Some(WorkspaceGc.Result(marked = 1))
    // A branch that may have named the object after the mark, dropped before the sweep
    c.createBranch("exp")
    commit(c.onBranch("exp"), "t3", Seq(CommitMessage("on exp")))
    c.dropBranch("exp")
    c.removeOrphans(now = first + 4 * day).workspaces shouldBe Some(WorkspaceGc.Result())
    objects(storage) shouldBe Seq("workspaces/w/t1-0")
    // Its folder goes a grace period after the drop is seen, then the mark is swept
    c.removeOrphans(now = first + 8 * day).branches shouldBe 1
    c.removeOrphans(now = first + 8 * day).workspaces shouldBe
      Some(WorkspaceGc.Result(swept = 1, sweptBytes = 3))
  }

  test("should sweep no sooner than the grace period with a shorter one given") {
    val (storage, c, w) = withDocs()
    commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> upload(storage, "t1", "one")))))
    commit(c, "t2", Seq(DeleteFiles(w, Seq("a.md"))))
    val first = afterGrace
    c.expire(keepLast1, now = first)
    c.removeOrphans(now = first + 3600 * 1000L, graceMillis = 60 * 1000L).workspaces shouldBe
      Some(WorkspaceGc.Result())
    objects(storage) shouldBe Seq("workspaces/w/t1-0")
  }

  test("should skip an unreadable mark, and check should report it") {
    val (storage, c, w) = withDocs()
    upload(storage, "crashed", "lost")
    storage.put(WorkspaceGc.markPath(1), "{".getBytes(StandardCharsets.UTF_8))
    c.removeOrphans(now = afterGrace).workspaces shouldBe Some(WorkspaceGc.Result(marked = 1))
    storage.list(WorkspaceGc.MarkFolder) shouldBe
      Seq(WorkspaceGc.markPath(1), WorkspaceGc.markPath(2))
    LogCatalogCheck.run(storage).issues.map(_.kind) shouldBe Seq("workspace_mark")
  }

  test("should report a missing or changed workspace object in check") {
    val (storage, c, w) = withDocs()
    commit(
      c,
      "t1",
      Seq(
        PutFiles(
          w,
          Seq("a.md" -> upload(storage, "t1", "one"), "b.md" -> upload(storage, "t1x", "two"))
        )
      ),
      Seq(ReusesObjects("main", 1, System.currentTimeMillis(), Seq("workspaces/w/t1x-0")))
    )
    LogCatalogCheck.run(storage).issues shouldBe Nil
    storage.delete("workspaces/w/t1-0")
    storage.put("workspaces/w/t1x-0", "twx".getBytes(StandardCharsets.UTF_8))
    LogCatalogCheck.run(storage).issues.map(i => (i.kind, i.path, i.detail)) shouldBe
      Seq(
        ("workspace_object", "workspaces/w/t1-0", "is missing"),
        ("workspace_object", "workspaces/w/t1x-0", "fails the checksum of the entry at offset 0")
      )
  }

end LogCatalogWorkspaceGcTest

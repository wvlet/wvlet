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
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogCatalogWorkspacesTest extends UniTest:
  private val sha = "0" * 64

  private def entry(tx: String, k: Int, bytes: Long = 3): WorkspaceEntry = WorkspaceEntry(
    s"workspaces/w/${tx}-${k}",
    bytes,
    0L,
    sha,
    Some("text/markdown")
  )

  private def commit(
      c: LogCatalog,
      txId: String,
      ops: Seq[CatalogOp],
      conditions: Seq[CatalogCondition] = Nil
  ): CommitResult = c.commitAll(Seq(c.transaction(ops, conditions, txId = txId))).head

  private def committed(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"Expected a commit: ${other}")

  private def conflict(r: CommitResult): String =
    r match
      case CommitResult.Conflict(reason) =>
        reason
      case other =>
        fail(s"Expected a conflict: ${other}")

  // A catalog with workspace `docs`, and its id
  private def withDocs(): (LogCatalog, LogId) =
    val c = LogCatalog.create(MemoryLogStorage())
    committed(commit(c, "t0", Seq(CreateWorkspace("docs", Map.empty))))
    (c, c.latest.tableId("docs").get)

  private def paths(c: LogCatalog, w: LogId): Seq[String] = c.latest.entries(w).map(_._1).toSeq

  test("should add reader feature workspaces and replay entries on open") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(c.commit(Seq(CreateTable("t", Seq(ColumnDef("id", "int"))))))
    c.protocol.readerFeatures shouldBe Nil
    committed(commit(c, "t1", Seq(CreateWorkspace("docs", Map("k" -> "v")))))
    c.protocol.readerFeatures shouldContain "workspaces"
    val w = c.latest.tableId("docs").get
    committed(
      commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> entry("t2", 0), "b/c.md" -> entry("t2", 1)))))
    )
    val reopened = LogCatalog.open(c.database)
    reopened.latest.workspace(w).map(_.properties) shouldBe Some(Map("k" -> "v"))
    reopened.latest.entries(w).toSeq shouldBe c.latest.entries(w).toSeq
    CatalogStateHash.of(reopened.latest) shouldBe CatalogStateHash.of(c.latest)
  }

  test("should share names between tables and workspaces") {
    val (c, _) = withDocs()
    conflict(c.commit(Seq(CreateTable("docs", Nil)))) shouldContain "workspace"
    committed(c.commit(Seq(CreateTable("t", Nil))))
    conflict(commit(c, "t1", Seq(CreateWorkspace("t", Map.empty)))) shouldContain "table"
  }

  test("should reject a path that is a folder of another entry") {
    val (c, w) = withDocs()
    committed(commit(c, "t1", Seq(PutFiles(w, Seq("a/b.md" -> entry("t1", 0))))))
    conflict(commit(c, "t2", Seq(PutFiles(w, Seq("a" -> entry("t2", 0)))))) shouldContain "folder"
    conflict(commit(c, "t3", Seq(PutFiles(w, Seq("a/b.md/c" -> entry("t3", 0)))))) shouldContain
      "is a file"
    conflict(
      commit(c, "t4", Seq(PutFiles(w, Seq("x" -> entry("t4", 0), "x/y" -> entry("t4", 1)))))
    ) shouldContain "folder"
    conflict(
      commit(c, "t5", Seq(PutFiles(w, Seq("x" -> entry("t5", 0), "x" -> entry("t5", 1)))))
    ) shouldContain "repeats"
    for p <- Seq("", "/a", "a/", "a//b", "a/../b", "./a") do
      conflict(
        commit(c, s"t6${p.length}", Seq(PutFiles(w, Seq(p -> entry(s"t6${p.length}", 0)))))
      ) shouldContain "invalid workspace path"
  }

  test("should replace entries and delete paths and folders") {
    val (c, w) = withDocs()
    committed(
      commit(
        c,
        "t1",
        Seq(
          PutFiles(
            w,
            Seq("a.md" -> entry("t1", 0), "d/x" -> entry("t1", 1), "d/y" -> entry("t1", 2))
          )
        )
      )
    )
    committed(commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> entry("t2", 0, bytes = 9))))))
    c.latest.entry(w, "a.md").map(_.bytes) shouldBe Some(9L)
    conflict(c.commit(Seq(DeleteFiles(w, Seq("missing"))))) shouldContain "no entry"
    conflict(c.commit(Seq(DeleteFiles(w, Seq("e/"))))) shouldContain "no entry"
    committed(c.commit(Seq(DeleteFiles(w, Seq("d/", "d/x")))))
    paths(c, w) shouldBe Seq("a.md")
    committed(c.commit(Seq(DeleteFiles(w, Seq("/")))))
    paths(c, w) shouldBe Nil
  }

  test("should reject a commit whose base paths changed") {
    val (c, w) = withDocs()
    val base   = committed(
      commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> entry("t1", 0), "d/x" -> entry("t1", 1)))))
    )
    committed(commit(c, "t2", Seq(PutFiles(w, Seq("d/x" -> entry("t2", 0))))))
    conflict(
      commit(
        c,
        "t3",
        Seq(PutFiles(w, Seq("d/x" -> entry("t3", 0)))),
        Seq(NoPathChangeSince(w, base, Seq("d/x")))
      )
    ) shouldContain "changed at seq"
    conflict(
      commit(c, "t4", Seq(DeleteFiles(w, Seq("d/"))), Seq(NoPathChangeSince(w, base, Seq("d/"))))
    ) shouldContain "changed at seq"
    committed(
      commit(
        c,
        "t5",
        Seq(PutFiles(w, Seq("a.md" -> entry("t5", 0)))),
        Seq(NoPathChangeSince(w, base, Seq("a.md", "e/")))
      )
    )
  }

  test("should require reused objects to be listed and recent") {
    val (c, w) = withDocs()
    committed(commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> entry("t1", 0))))))
    val copy = Seq(PutFiles(w, Seq("b.md" -> entry("t1", 0))))
    conflict(commit(c, "t2", copy)) shouldContain "nor listed as reused"
    val now = System.currentTimeMillis()
    val old = now - CatalogSemantics.reuseWindowMillis - 60000L
    conflict(
      commit(c, "t3", copy, Seq(ReusesObjects("main", 2, old, Seq("workspaces/w/t1-0"))))
    ) shouldContain "reused objects were read"
    val ahead = now + CatalogSemantics.maxClockSkewMillis + 60000L
    conflict(
      commit(c, "t3b", copy, Seq(ReusesObjects("main", 2, ahead, Seq("workspaces/w/t1-0"))))
    ) shouldContain "after the committer's clock"
    committed(commit(c, "t4", copy, Seq(ReusesObjects("main", 2, now, Seq("workspaces/w/t1-0")))))
    c.latest.entry(w, "b.md").map(_.objectPath) shouldBe Some("workspaces/w/t1-0")
  }

  test("should keep one commit message and show it in changesets") {
    val (c, w) = withDocs()
    conflict(commit(c, "t1", Seq(CommitMessage("a"), CommitMessage("b")))) shouldContain
      "at most one"
    val seq = committed(
      commit(c, "t2", Seq(PutFiles(w, Seq("a.md" -> entry("t2", 0))), CommitMessage("Add a")))
    )
    val cs = LogChangesets.read(c, seq - 1, seq)
    cs.map(_.message) shouldBe Seq(Some("Add a"))
    LogChangesets.relations(c.latest, cs.head, "main") shouldBe
      Seq(Seq(w.toString, "docs", "workspace", "put"))
  }

  test("should drop, rename, restore, and set properties of a workspace") {
    val (c, w) = withDocs()
    val put    = committed(commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> entry("t1", 0))))))
    committed(c.commit(Seq(SetProperties(w, Map("retention.days" -> "inf")))))
    committed(c.commit(Seq(RenameTable(w, "notes"))))
    c.latest.tableId("notes") shouldBe Some(w)
    committed(c.commit(Seq(DropTable(w))))
    c.latest.workspace(w) shouldBe None
    committed(c.commit(Seq(CreateTable("notes", Nil))))
    committed(c.commit(Seq(CreateSnapshot("before", Some(w), put))))
    committed(c.commit(Seq(RestoreTable(w, "docs", put))))
    c.latest.workspace(w).map(_.name) shouldBe Some("docs")
    paths(c, w) shouldBe Seq("a.md")
    conflict(c.commit(Seq(CloneTable("copy", w, put)))) shouldContain "doesn't exist"
  }

  test("should keep a schema with a workspace") {
    val c = LogCatalog.create(MemoryLogStorage())
    committed(
      commit(
        c,
        "t1",
        Seq(CreateSchema("s"), CreateWorkspace("docs", Map.empty, Some(LogId.created(0))))
      )
    )
    val s = c.latest.schemaRows.head._1
    conflict(c.commit(Seq(DropSchema(s)))) shouldContain "has tables"
  }

  test("should read the same workspaces from a full root") {
    val (c, w) = withDocs()
    committed(
      commit(c, "t1", Seq(PutFiles(w, Seq("a.md" -> entry("t1", 0), "b.md" -> entry("t1", 1)))))
    )
    val base = c.latest.seq
    c.compact().flatMap(_.full).isDefined shouldBe true
    committed(
      commit(
        c,
        "t2",
        Seq(DeleteFiles(w, Seq("b.md"))),
        Seq(NoPathChangeSince(w, base, Seq("b.md")))
      )
    )
    val reopened = LogCatalog.open(c.database)
    CatalogStateHash.of(reopened.latest) shouldBe CatalogStateHash.of(c.latest)
    (1L to c.latest.seq).foreach { v =>
      reopened.latest.past(v).entries(w).toSeq shouldBe c.latest.past(v).entries(w).toSeq
    }
    conflict(
      reopened.commit(Seq(PutFiles(w, Nil)), Seq(NoPathChangeSince(w, base, Seq("b.md"))))
    ) shouldContain "changed at seq"
  }

  test("should round-trip the workspace codec") {
    val ops = Seq(
      CreateWorkspace("docs", Map("a" -> "1"), Some(LogId(3, 0, 0))),
      PutFiles(
        LogId(4, 0, 0),
        Seq(
          "x/y.png" ->
            WorkspaceEntry(
              "workspaces/w/t-pack-0",
              10,
              7,
              sha,
              None,
              "executable",
              Seq("k" -> "v"),
              Some(20)
            )
        )
      ),
      DeleteFiles(LogId(4, 0, 0), Seq("x/", "z")),
      CommitMessage("m")
    )
    ops.foreach(op => CatalogCodec.decode(CatalogCodec.encode(op)) shouldBe op)
    val conds = Seq(
      NoPathChangeSince(LogId(4, 0, 0), 5, Seq("x/")),
      ReusesObjects("main", 5, 100, Seq("workspaces/w/t-0"))
    )
    conds.foreach(c => CatalogCodec.decode(CatalogCodec.encode(c)) shouldBe c)
  }

end LogCatalogWorkspacesTest

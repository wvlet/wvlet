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

import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

class LogMergesTest extends UniTest:
  import CatalogOp.*

  private val day = 24 * 3600 * 1000L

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

  private def put(w: LogId, txId: String, path: String): PutFiles = PutFiles(
    w,
    Seq(path -> WorkspaceEntry(s"workspaces/w/${txId}-0", 3, 0L, "a" * 64))
  )

  // Commits a put of `path` on `c`
  private def write(c: LogCatalog, w: LogId, txId: String, path: String): Long = committed(
    commit(c, txId, Seq(put(w, txId, path)))
  )

  // Main with workspace `docs` and one file, and branch `dev` of it with one more
  private def withDev(
      properties: Map[String, String] = Map.empty
  ): (LogCatalog, LogCatalog, LogId) =
    val main = LogCatalog.create(MemoryLogStorage())
    committed(commit(main, "t0", Seq(CreateWorkspace("docs", properties))))
    val w = main.latest.tableId("docs").get
    committed(main.commit(Seq(CreateTable("t", Seq(ColumnDef("id", "int"))))))
    main.createBranch("dev")
    val dev = main.onBranch("dev")
    write(dev, w, "d1", "dev.md")
    (main, dev, w)

  private def mergeOf(
      source: LogCatalog,
      target: LogCatalog,
      base: Option[(String, Long)] = None
  ): MergeFrom = LogMerges.mergeFrom(source -> source.head, target -> target.head, base)

  test("should record a merge and replay it from the log and a root") {
    val (main, dev, _) = withDev()
    val m              = mergeOf(dev, main, Some(LogBranches.Main -> 2L))
    m.ancestors shouldBe Seq(dev.branchId -> 3L)
    val seq      = committed(commit(main, "m1", Seq(m, CommitMessage("Merge dev"))))
    val replayed = LogCatalog.open(main.database)
    main.compact(stateHash = true)
    val fromRoot = LogCatalog.open(main.database)
    for c <- Seq(replayed, fromRoot) do
      c.latest.merges.toSeq shouldBe
        Seq(
          LogId(seq, 0, 0) ->
            MergeRow("dev", dev.branchId, 3, Some(LogBranches.Main -> 2L), Nil, m.ancestors)
        )
      LogMerges.clock(c, seq) shouldBe Map(LogBranches.Main -> seq, dev.branchId -> 3L)
      LogMerges.clock(c, seq - 1) shouldBe Map(LogBranches.Main -> 2L)
      CatalogStateHash.of(c.latest) shouldBe CatalogStateHash.of(main.latest)
    (CatalogStateHash.of(main.latest) == CatalogStateHash.of(main.at(seq - 1))) shouldBe false
    LogChangesets.read(main, seq - 1, seq).head.merge.map(_.name) shouldBe Some("dev")
    // A branch inherits the merges before its fork
    main.createBranch("later")
    LogMerges.clock(main.onBranch("later"), seq) shouldBe
      Map(LogBranches.Main -> seq, dev.branchId -> 3L)
  }

  test("should reject a merge when another one landed after the version it read") {
    val (main, dev, w) = withDev()
    val first          = mergeOf(dev, main)
    write(main, w, "m0", "main.md")
    // A plain commit in between keeps the base
    committed(commit(main, "m1", Seq(first)))
    conflict(commit(main, "m2", Seq(first))) shouldContain "another merge committed at seq 4"
    write(dev, w, "d2", "dev2.md")
    val again = mergeOf(dev, main)
    main
      .commitAll(Seq("m3", "m4").map(id => main.transaction(Seq(again), txId = id)))
      .count(_.isInstanceOf[CommitResult.Committed]) shouldBe 1
  }

  test("should reject a malformed merge") {
    val (main, dev, w) = withDev()
    val m              = mergeOf(dev, main)
    conflict(commit(main, "m1", Seq(m, m))) shouldContain "at most one merge"
    conflict(commit(main, "m2", Seq(m.copy(ancestors = Nil)))) shouldContain "ancestors"
    conflict(commit(main, "m3", Seq(m.copy(targetSeq = 99)))) shouldContain "isn't committed"
    val missing = MergedRelation(dev.branchId, LogId(3, 0, 0), LogId(9, 0, 0))
    conflict(commit(main, "m4", Seq(m.copy(relations = Seq(missing))))) shouldContain
      "doesn't exist"
    // A relation the same transaction creates is named by its relative id
    val created = MergedRelation(dev.branchId, LogId(3, 0, 0), LogId(0, 0, 0))
    val seq     = committed(
      commit(main, "m5", Seq(CreateWorkspace("notes", Map.empty), m.copy(relations = Seq(created))))
    )
    main.latest.merges.next()._2.relations.map(_.id) shouldBe Seq(LogId(seq, 0, 0))
  }

  test("should take only merges of a workspace on main under workspace.main_commits: merges") {
    val (main, dev, w) = withDev(Map("workspace.main_commits" -> "merges"))
    conflict(commit(main, "t1", Seq(put(w, "t1", "a.md")))) shouldContain "only by merges"
    write(dev, w, "d2", "dev2.md")
    committed(commit(main, "m1", Seq(put(w, "m1", "dev.md"), mergeOf(dev, main))))
    conflict(
      commit(LogCatalog.open(main.database), "t2", Seq(DeleteFiles(w, Seq("/"))))
    ) shouldContain "only by merges"
    // The transaction that creates the workspace may fill it
    committed(
      commit(
        main,
        "t3",
        Seq(
          CreateWorkspace("other", Map("workspace.main_commits" -> "merges")),
          put(LogId(0, 0, 0), "t3", "a.md")
        )
      )
    )
    // A restore brings the rule back with the workspace
    val live = main.head
    committed(commit(main, "t6", Seq(DropTable(w))))
    conflict(
      commit(main, "t7", Seq(RestoreTable(w, "docs", live), put(w, "t7", "a.md")))
    ) shouldContain "only by merges"
    committed(commit(main, "t8", Seq(RestoreTable(w, "docs", live))))
    conflict(
      commit(main, "t9", Seq(SetProperties(w, Map("workspace.main_commits" -> "merge"))))
    ) shouldContain "use direct or merges"
    committed(commit(main, "t4", Seq(SetProperties(w, Map("workspace.main_commits" -> "direct")))))
    write(main, w, "t5", "a.md")
  }

  test("should find the base of a second merge, and after the source was dropped") {
    val (main, dev, w)                     = withDev()
    def base(a: LogCatalog, b: LogCatalog) = LogMerges.baseOf(
      a -> a.head,
      b -> b.head,
      main.onBranch("main") +: main.branches.map(b => main.onBranch(b.name))
    )
    base(main, dev) shouldBe MergeBase.At(LogBranches.Main, 2)
    committed(commit(main, "m1", Seq(mergeOf(dev, main, Some(LogBranches.Main -> 2L)))))
    write(dev, w, "d2", "dev2.md")
    write(main, w, "t1", "main.md")
    base(main, dev) shouldBe MergeBase.At(dev.branchId, 3)
    // Another branch that merged dev shares dev's version with main, whose log is then gone
    main.createBranch("qa", Some(2L))
    val qa = main.onBranch("qa")
    committed(commit(qa, "q1", Seq(mergeOf(dev, qa))))
    base(main, qa) shouldBe MergeBase.At(dev.branchId, 3)
    main.dropBranch("dev")
    base(main, qa) shouldBe
      MergeBase.Unknown(Seq(LogBranches.Main -> 2L, dev.branchId -> 3L).sortBy(_._1))
  }

  test("should keep workspace versions another branch's merge may need, and expire tables") {
    val (main, dev, w) = withDev()
    (1 to 3).foreach(i => write(main, w, s"t${i}", s"f${i}.md"))
    val keepOne = RetentionPolicy().withDays(0).withVersions(1).withDroppedDays(0)
    val now     = System.currentTimeMillis() + 10 * day
    // Expires as of a head, which the pass may follow with a horizon; returns that head
    def expire(): Long =
      val head = main.head
      main.expire(Some(keepOne), now)
      head
    val first = expire()
    main.floor.of(w) shouldBe 2L
    main.floor.floor shouldBe first
    // A merge of main into dev moves the base, and with it the pin
    committed(commit(dev, "d2", Seq(mergeOf(main, dev, Some(LogBranches.Main -> 2L)))))
    val merged = main.head
    (4 to 6).foreach(i => write(main, w, s"t${i}", s"f${i}.md"))
    expire()
    main.floor.of(w) shouldBe merged
    main.dropBranch("dev")
    val last = expire()
    main.floor.of(w) shouldBe last
  }

end LogMergesTest

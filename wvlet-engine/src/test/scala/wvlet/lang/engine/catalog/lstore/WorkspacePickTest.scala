package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogWarehouse.ResolveUsing
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.StagedMerges.Outcome
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge.ConflictReason
import wvlet.lang.engine.catalog.lstore.WorkspaceMerge.PickOp
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/** Reverts and cherry-picks of workspace changesets (`WvletFormal/LogCatalog/Merge.lean`) */
class WorkspacePickTest extends UniTest:
  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private var storage = MemoryLogStorage()

  // Each test starts from a new database with workspace docs
  private def fresh(): Unit =
    storage = MemoryLogStorage()
    LogCatalog.create(storage)
    on("main").createWorkspace("docs", Map.empty, ifNotExists = false)

  private def on(branch: String): LogWarehouse =
    val w = new LogWarehouse("memory", LogCatalog.open(storage))
    if branch != "main" then
      w.useBranch(branch)
    w

  // Puts the files on the branch as one commit, and returns its version
  private def put(branch: String, files: (String, String)*): Long =
    val w = on(branch)
    w.putFiles("docs", files.map((p, s) => Upload(p, bytes(s))), Some(s"put ${files.map(_._1)}"))
    w.catalog.head

  private def files(branch: String): Map[String, String] =
    val w    = on(branch)
    val head = w.catalog.head
    w.catalog
      .latest
      .entries(w.workspaceIdAt("docs", head).get)
      .map((p, _) => p -> String(w.readFile("docs", p, head)._2, StandardCharsets.UTF_8))
      .toMap

  private def revert(v: Long, ordinal: Option[Int] = None, into: String = "main"): Outcome = on(
    into
  ).pickChangeset(PickOp.Revert, v, ordinal)

  private def pick(v: Long, from: String, into: String = "main"): Outcome = on(into).pickChangeset(
    PickOp.CherryPick,
    v,
    from = Some(from)
  )

  private def merged(o: Outcome): Long =
    o match
      case Outcome.Merged(v, _) =>
        v
      case other =>
        fail(s"Expected a commit: ${other}")

  private def failure(body: => Any): String = intercept[WvletLangException](body).getMessage

  private def lastChangeset(branch: String): LogChangesets.Changeset =
    val c = on(branch).catalog
    LogChangesets.read(c, c.head - 1, c.head).last

  private val lines = "1\n2\n3\n4\n5\n6\n7\n8\n"

  test("should revert a changeset as a commit that merges its inverse with later changes") {
    fresh()
    put("main", "a.md" -> lines, "gone.md" -> "g")
    val v = put("main", "a.md" -> lines.replace("1\n", "one\n"), "new.md" -> "n")
    on("main").removeFiles("docs", Seq("gone.md"))
    put("main", "a.md" -> lines.replace("1\n", "one\n").replace("8\n", "eight\n"))
    val seq = merged(revert(v))
    files("main") shouldBe Map("a.md" -> lines.replace("8\n", "eight\n"))
    val cs = lastChangeset("main")
    cs.seq shouldBe seq
    cs.message shouldBe Some(s"Revert changeset ${v} of branch main")
    cs.merge shouldBe None
    // Reverting it again changes nothing
    revert(v) shouldBe Outcome.UpToDate
  }

  test("should stage a revert that conflicts, list it, and commit it with the resolution") {
    fresh()
    put("main", "a.md" -> lines)
    val v        = put("main", "a.md" -> lines.replace("1\n", "one\n"))
    put("main", "a.md" -> lines.replace("1\n", "uno\n"))
    val (id, cs) =
      revert(v) match
        case Outcome.Conflicts(id, cs, true) =>
          (id, cs)
        case other =>
          fail(s"Expected conflicts: ${other}")
    cs.map(c => (c.path, c.reason)) shouldBe Seq("a.md" -> ConflictReason.Text)
    val c    = on("main").catalog
    val rows = StagedMerges.of(c)
    rows.map(s => (s.id, s.operation, s.run.seq)) shouldBe Seq((id, "revert", v))
    // Running it again finds the staged one
    revert(v) shouldBe Outcome.Conflicts(id, cs, false)
    merged(on("main").resolveConflict("docs", "a.md", ResolveUsing.Theirs))
    files("main") shouldBe Map("a.md" -> lines)
    StagedMerges.of(on("main").catalog) shouldBe Nil

    // A pick its resolutions leave without a change ends without a commit
    val head = on("main").catalog.head
    put("main", "a.md" -> lines.replace("2\n", "two\n"))
    put("main", "a.md" -> lines.replace("2\n", "deux\n"))
    val w    = on("main")
    w.pickChangeset(PickOp.Revert, head + 1) match
      case Outcome.Conflicts(_, _, _) =>
      case other                      =>
        fail(s"Expected conflicts: ${other}")
    on("main").resolveConflict("docs", "a.md", ResolveUsing.Ours) shouldBe Outcome.UpToDate
    on("main").catalog.head shouldBe head + 2
  }

  test("should cherry-pick a changeset of another branch, taking files by reference") {
    fresh()
    put("main", "a.md" -> lines)
    on("main").catalog.createBranch("dev")
    put("dev", "b.md"  -> "b")
    val v  = put("dev", "a.md" -> lines.replace("8\n", "eight\n"), "c.md" -> "c")
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    merged(pick(v, "dev"))
    files("main") shouldBe
      Map("a.md" -> lines.replace("1\n", "one\n").replace("8\n", "eight\n"), "c.md" -> "c")
    lastChangeset("main").merge shouldBe None
    val main = on("main").catalog
    val dev  = on("dev").catalog
    val id   = main.latest.tableId("docs").get
    main.latest.entry(id, "c.md").map(_.objectPath) shouldBe
      dev.latest.entry(id, "c.md").map(_.objectPath)
    pick(v, "dev") shouldBe Outcome.UpToDate
  }

  test("should pick one transaction of a version that holds several") {
    fresh()
    put("main", "a.md" -> "a", "b.md" -> "b")
    val c                                            = on("main").catalog
    val id                                           = c.latest.tableId("docs").get
    val like                                         = c.latest.entry(id, "a.md").get
    def tx(txId: String, changes: (String, String)*) = c.transaction(
      Seq(
        CatalogOp.PutFiles(
          id,
          changes.map((p, s) => p -> WorkspaceMerge.upload(c, id, txId, p, bytes(s), like))
        )
      ),
      txId = txId
    )
    val group = c.commitAll(Seq(tx("g0", "a.md" -> "a2"), tx("g1", "b.md" -> "b2")))
    val v     =
      group.head match
        case CommitResult.Committed(seq) =>
          seq
        case other =>
          fail(s"Expected a commit: ${other}")
    merged(revert(v, Some(1)))
    files("main") shouldBe Map("a.md" -> "a2", "b.md" -> "b")
    failure(revert(v, Some(2))) shouldContain "has transactions 0 to 1"
    merged(revert(v))
    files("main") shouldBe Map("a.md" -> "a", "b.md" -> "b")

    // A transaction that shares a path with another one of its version is picked with it
    c.commitAll(Seq(tx("h0", "a.md" -> "a3"), tx("h1", "a.md" -> "a4"))).size shouldBe 2
    failure(revert(c.head, Some(1))) shouldContain "transaction 0 of the same version changed"
  }

  test("should refuse a changeset that does more than change files") {
    fresh()
    put("main", "a.md" -> "a")
    on("main").createWorkspace("notes", Map.empty, ifNotExists = false)
    failure(revert(on("main").catalog.head)) shouldContain "does more than change workspace files"
    failure(revert(99)) shouldContain "has no version 99"
  }

  test("should refuse a pick into a workspace the target doesn't have") {
    fresh()
    on("main").catalog.createBranch("dev")
    on("dev").createWorkspace("notes", Map.empty, ifNotExists = false)
    val w = on("dev")
    w.putFiles("notes", Seq(Upload("n.md", bytes("n"))))
    failure(pick(w.catalog.head, "dev")) shouldContain "has no workspace notes"
  }

  test("should keep a revert off a main that takes only merges, and allow it on a branch") {
    fresh()
    on("main").createWorkspace("ws", Map("workspace.main_commits" -> "merges"), ifNotExists = false)
    on("main").catalog.createBranch("dev")
    val w = on("dev")
    w.putFiles("ws", Seq(Upload("a.md", bytes("a"))))
    val v = w.catalog.head
    on("main").mergeBranch("dev")
    val m = on("main").catalog.head
    failure(revert(m)) shouldContain "only by merges"
    merged(on("dev").pickChangeset(PickOp.Revert, v))
  }

end WorkspacePickTest

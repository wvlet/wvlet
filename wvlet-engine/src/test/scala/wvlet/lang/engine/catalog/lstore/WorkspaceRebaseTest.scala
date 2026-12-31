package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.lstore.LogWarehouse.ResolveUsing
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.WorkspaceRebase.Outcome
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/** Rebases of workspace branches onto another branch's head */
class WorkspaceRebaseTest extends UniTest:
  private def bytes(s: String): Array[Byte] = s.getBytes(StandardCharsets.UTF_8)

  private var storage = MemoryLogStorage()

  // A new database with workspace docs holding `lines` at a.md, and branch dev of it
  private def fresh(): Unit =
    storage = MemoryLogStorage()
    LogCatalog.create(storage)
    on("main").createWorkspace("docs", Map.empty, ifNotExists = false)
    put("main", "a.md" -> lines)
    on("main").catalog.createBranch("dev")

  private def on(branch: String): LogWarehouse =
    val w = new LogWarehouse("memory", LogCatalog.open(storage))
    if branch != "main" then
      w.useBranch(branch)
    w

  private def put(branch: String, files: (String, String)*): Long =
    val w = on(branch)
    w.putFiles(
      "docs",
      files.map((p, s) => Upload(p, bytes(s))),
      Some(s"${branch}: ${files.map(_._1).mkString}")
    )
    w.catalog.head

  private def files(branch: String): Map[String, String] =
    val w    = on(branch)
    val head = w.catalog.head
    w.catalog
      .latest
      .entries(w.workspaceIdAt("docs", head).get)
      .map((p, _) => p -> String(w.readFile("docs", p, head)._2, StandardCharsets.UTF_8))
      .toMap

  private def messages(branch: String, n: Int): Seq[String] =
    val c = on(branch).catalog
    LogChangesets.read(c, c.head - n, c.head).flatMap(_.message)

  private def branches: Seq[String] = on("main").catalog.branches.map(_.name).sorted

  private def rebase(source: String, as: Option[String], onto: String = "main"): Outcome = on(
    "main"
  ).rebaseBranch(source, onto, as)

  private val lines = "1\n2\n3\n4\n5\n6\n7\n8\n"

  test("should replay a branch's changesets onto the other branch's head as a new branch") {
    fresh()
    put("dev", "a.md"  -> lines.replace("8\n", "eight\n"))
    put("dev", "b.md"  -> "b")
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    val devFiles = files("dev")
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 2)
    files("dev2") shouldBe
      Map("a.md" -> lines.replace("1\n", "one\n").replace("8\n", "eight\n"), "b.md" -> "b")
    messages("dev2", 2) shouldBe Seq("dev: a.md", "dev: b.md")
    files("dev") shouldBe devFiles
    // Running it again replays nothing
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 0)
    on("main").mergeBranch("dev2")
    files("main") shouldBe files("dev2")
  }

  test("should stop at a conflict, and go on once it is settled") {
    fresh()
    val first   = put("dev", "a.md" -> lines.replace("1\n", "uno\n"))
    put("dev", "b.md"  -> "b")
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    val stopped =
      rebase("dev", Some("dev2")) match
        case x: Outcome.Conflicts =>
          x
        case other =>
          fail(s"Expected conflicts: ${other}")
    stopped.version shouldBe first
    stopped.conflicts.conflicts.map(_.path) shouldBe Seq("a.md")
    on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Theirs)
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 1)
    files("dev2") shouldBe Map("a.md" -> lines.replace("1\n", "uno\n"), "b.md" -> "b")
  }

  // Branch dev with two changesets, the first in conflict with main, rebased as dev2 up to there
  private def stoppedAtConflict(): Unit =
    fresh()
    put("dev", "a.md"  -> lines.replace("1\n", "uno\n"))
    put("dev", "b.md"  -> "b")
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    rebaseConflicts()

  private def rebaseConflicts(): Unit =
    rebase("dev", Some("dev2")) match
      case x: Outcome.Conflicts =>
        x.conflicts.conflicts.map(_.path) shouldBe Seq("a.md")
      case other =>
        fail(s"Expected conflicts: ${other}")

  test("should go on after a conflict was settled with the version of the new branch") {
    stoppedAtConflict()
    on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Ours) shouldBe
      StagedMerges.Outcome.UpToDate
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 1)
    files("dev2") shouldBe Map("a.md" -> lines.replace("1\n", "one\n"), "b.md" -> "b")
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 0)
  }

  test("should stage a conflict again when the new branch changed after it was settled") {
    fresh()
    put("dev", "b.md"  -> "b")
    put("dev", "a.md"  -> lines.replace("1\n", "uno\n"))
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    rebaseConflicts()
    on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Ours)
    put("dev2", "a.md" -> lines.replace("1\n", "eins\n"))
    rebaseConflicts()
    on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Theirs)
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 0)
    files("dev2") shouldBe Map("a.md" -> lines.replace("1\n", "uno\n"), "b.md" -> "b")
  }

  test("should stage a conflict again after its merge was aborted") {
    stoppedAtConflict()
    on("dev2").abortMerge()
    rebaseConflicts()
    on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Theirs)
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 1)
    files("dev2") shouldBe Map("a.md" -> lines.replace("1\n", "uno\n"), "b.md" -> "b")
  }

  test("should go on when the new branch changed after its first conflict was settled") {
    Seq(true, false).foreach { settled =>
      stoppedAtConflict()
      if settled then
        on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Ours)
      else
        on("dev2").abortMerge()
      put("dev2", "c.md" -> "c")
      if !settled then
        rebaseConflicts()
        on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Ours)
      rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 1)
      files("dev2") shouldBe
        Map("a.md" -> lines.replace("1\n", "one\n"), "b.md" -> "b", "c.md" -> "c")
    }
  }

  test("should go on past records that this build can't read") {
    stoppedAtConflict()
    val c      = on("dev2").catalog
    val staged = StagedMerges.of(c).head
    on("dev2").abortMerge()
    c.database
      .put(StagedMerges.path(c.branchId, staged.id, 3), """{"kind":"newer"}""".getBytes("UTF-8"))
    rebaseConflicts()
    on("dev2").resolveConflict("docs", "a.md", ResolveUsing.Theirs)
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 1)
  }

  test("should rebase a branch in place, and leave it as it was on a conflict") {
    fresh()
    put("dev", "b.md"  -> "b")
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    val before = on("dev").catalog.branchId
    val w      = on("dev")
    w.rebaseBranch("dev", "main", None) shouldBe Outcome.Rebased("dev", 1)
    // The session on dev reads the new branch
    w.catalog.branchId shouldNotBe before
    files("dev") shouldBe Map("a.md" -> lines.replace("1\n", "one\n"), "b.md" -> "b")
    messages("dev", 1) shouldBe Seq("dev: b.md")
    branches shouldBe Seq("dev")

    put("dev", "a.md"  -> lines.replace("1\n", "uno\n"))
    put("main", "a.md" -> lines.replace("1\n", "eins\n"))
    val devFiles = files("dev")
    intercept[WvletLangException](rebase("dev", None)).statusCode shouldBe StatusCode.MERGE_CONFLICT
    files("dev") shouldBe devFiles
    branches shouldBe Seq("dev")
  }

  test("should skip merges of versions the other branch has") {
    fresh()
    put("main", "a.md" -> lines.replace("1\n", "one\n"))
    on("dev").mergeBranch("main")
    put("dev", "b.md"  -> "b")
    put("main", "a.md" -> lines.replace("1\n", "eins\n"))
    rebase("dev", Some("dev2")) shouldBe Outcome.Rebased("dev2", 1)
    files("dev2") shouldBe Map("a.md" -> lines.replace("1\n", "eins\n"), "b.md" -> "b")
  }

  test("should refuse what it can't replay before creating a branch") {
    fresh()
    put("dev", "b.md" -> "b")
    on("dev").createWorkspace("notes", Map.empty, ifNotExists = false)
    intercept[WvletLangException](rebase("dev", Some("dev2"))).getMessage shouldContain
      "Can't rebase branch dev onto main. Can't cherry-pick changeset 4 of branch dev: it does more"
    branches shouldBe Seq("dev")

    fresh()
    put("dev", "b.md" -> "b")
    on("main").catalog.createBranch("other")
    // An empty fork of main is taken as an earlier run's; one with commits of its own isn't
    rebase("dev", Some("other")) shouldBe Outcome.Rebased("other", 1)
    put("other", "x.md" -> "x")
    on("main").catalog.createBranch("taken")
    put("taken", "x.md" -> "x")
    intercept[WvletLangException](rebase("dev", Some("taken"))).getMessage shouldContain "exists"
    intercept[WvletLangException](rebase("main", None)).getMessage shouldContain "can't be rebased"
    on("dev").catalog.createBranch("child")
    intercept[WvletLangException](rebase("dev", None)).getMessage shouldContain "start from it"
  }

end WorkspaceRebaseTest

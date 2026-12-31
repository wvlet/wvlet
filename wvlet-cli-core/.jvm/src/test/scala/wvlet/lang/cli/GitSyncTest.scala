package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogChangesets
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.git.*
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.File
import java.io.IOException
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
  * Rounds of [[GitSync]] over [[LocalGitRemote]] against bare repositories under target/, with git
  * as the oracle for trees and histories
  */
class GitSyncTest extends UniTest:
  private val root = File(s"target/git-sync-test/${System.nanoTime()}").getAbsoluteFile

  private def text(b: Array[Byte]): String = String(b, StandardCharsets.UTF_8)

  private def git(dir: File, args: String*): String =
    val o = GitProcessCompat.run(
      Seq(
        "-c",
        "user.name=Test",
        "-c",
        "user.email=test@example.com",
        "-c",
        "init.defaultBranch=main",
        // Not the signing or the hooks of the developer's own configuration
        "-c",
        "commit.gpgsign=false",
        "-c",
        "core.hooksPath=/dev/null"
      ) ++ args,
      Some(dir.getPath),
      Array.emptyByteArray
    )
    if o.exitCode != 0 then
      throw IllegalStateException(s"git ${args.mkString(" ")}: ${o.stderr}")
    o.text.trim

  // A bare repository and a work tree that pushes to it
  private class Repo(name: String):
    val bare = File(root, s"${name}.git")
    val work = File(root, name)
    bare.mkdirs()
    work.mkdirs()
    git(bare, "init", "--bare", "-q")
    git(work, "init", "-q")
    git(work, "remote", "add", "origin", bare.getPath)

    def write(path: String, content: String): Unit =
      val f = File(work, path)
      f.getParentFile.mkdirs()
      Files.write(f.toPath, content.getBytes(StandardCharsets.UTF_8))

    def commit(message: String): String =
      git(work, "add", "-A")
      git(work, "commit", "-q", "--allow-empty", "-m", message)
      git(work, "rev-parse", "HEAD")

    def push(rev: String = "HEAD"): Unit = git(
      work,
      "push",
      "-q",
      "-f",
      "origin",
      s"${rev}:refs/heads/main"
    )

    def pull(): Unit =
      git(work, "fetch", "-q", "origin")
      git(work, "reset", "-q", "--hard", "origin/main")

    def tip: String = git(bare, "rev-parse", "main")

    def chain: Seq[String] = git(bare, "rev-list", "--first-parent", "main").linesIterator.toSeq

    def tree(c: String): String = git(bare, "rev-parse", s"${c}^{tree}")

    def show(path: String): String = git(bare, "show", s"main:${path}")

    def messages: Seq[String] =
      git(bare, "log", "--first-parent", "--format=%B%x00", "main")
        .split('\u0000')
        .map(_.trim)
        .filter(_.nonEmpty)
        .toSeq

    def remote: GitRemote = LocalGitRemote(
      bare.getPath,
      IOPath.parse(File(root, "mirrors").getPath)
    )

  end Repo

  // A database with source workspace `src`, whose main takes merges only
  private class Db:
    val path = File(root, s"db-${System.nanoTime()}").getPath
    LogWarehouse(path)
    on("main").createWorkspace(
      "src",
      Map("workspace.main_commits" -> "merges"),
      ifNotExists = false
    )

    def on(branch: String): LogWarehouse =
      val w = new LogWarehouse(path, LogWarehouse.open(path))
      if branch != "main" then
        w.useBranch(branch)
      w

    def sync(repo: Repo, options: GitSync.Options = GitSync.Options()): GitSync.Result = GitSync(
      on("main"),
      "src",
      repo.remote,
      options
    ).round()

    // An agent's change: a commit on a branch, merged into main
    def agent(message: String, files: (String, String)*): Unit =
      val m = on("main")
      if !m.catalog.branches.exists(_.name == "agent") then
        m.catalog.createBranch("agent")
      val a = on("agent")
      a.mergeBranch("main")
      a.putFiles(
        "src",
        files.map((p, s) => Upload(p, s.getBytes(StandardCharsets.UTF_8))),
        Some(message)
      )
      m.mergeBranch("agent", None, Some(s"Merge ${message}"))

    def files(branch: String = "main"): Map[String, String] =
      val w    = on(branch)
      val head = w.catalog.head
      w.catalog
        .latest
        .entries(w.workspaceIdAt("src", head).get)
        .map((p, _) => p -> text(w.readFile("src", p, head)._2))
        .toMap

    def syncRows(branch: String): Seq[(String, String, String)] =
      val w = on(branch)
      w.tableAtVersion("src$git", w.catalog.head, "git")
        .scan(ScanSpec())
        .flatMap(b =>
          (0 until b.size).map(r =>
            (
              b.column(0).get(r).toString,
              b.column(1).get(r).toString,
              Option(b.column(10).get(r)).fold("")(_.toString)
            )
          )
        )
        .toSeq

    def importedCommits: Seq[String] =
      val c = on(GitSync.importBranchOf("main")).catalog
      LogChangesets.read(c, 0, c.head).flatMap(_.message).flatMap(GitTrailers.gitCommit).map(_.hex)

  end Db

  // A history with adds, edits, deletes, an executable, a rename, nested folders, and a merge
  private def history(repo: Repo): Seq[String] =
    repo.write("README.md", "# Project\n")
    repo.write("src/a.wv", "from t\n")
    val c1 = repo.commit("Start")
    repo.write("src/a.wv", "from t\nwhere x > 1\n")
    repo.write("docs/guide/intro.md", "Intro\n")
    val c2 = repo.commit("Add a guide\n\nWith a body line.")
    Files.write(File(repo.work, "run.sh").toPath, "#!/bin/sh\necho hi\n".getBytes)
    File(repo.work, "run.sh").setExecutable(true)
    val c3 = repo.commit("Add a script")
    git(repo.work, "mv", "docs/guide/intro.md", "docs/intro.md")
    new File(repo.work, "README.md").delete()
    val c4 = repo.commit("Move the guide")
    git(repo.work, "checkout", "-q", "-b", "side")
    repo.write("src/b.wv", "from u\n")
    repo.commit("Side work")
    git(repo.work, "checkout", "-q", "main")
    repo.write("src/a.wv", "from t\nwhere x > 2\n")
    repo.commit("Edit on main")
    git(repo.work, "merge", "-q", "--no-ff", "-m", "Merge side", "side")
    val c6 = git(repo.work, "rev-parse", "HEAD")
    Seq(c1, c2, c3, c4, git(repo.work, "rev-parse", "HEAD~1"), c6)

  test("should import a history and export it to a fresh repository with equal trees") {
    val a       = Repo("import-a")
    val commits = history(a)
    val db      = Db()
    // One round per commit, so main has a changeset per commit
    commits.foreach { c =>
      a.push(c)
      val r = db.sync(a)
      r.imported.map(_.hex) shouldBe Seq(c)
      r.exported shouldBe Nil
    }
    db.files() shouldBe
      Map(
        "src/a.wv"      -> "from t\nwhere x > 2\n",
        "src/b.wv"      -> "from u\n",
        "docs/intro.md" -> "Intro\n",
        "run.sh"        -> "#!/bin/sh\necho hi\n"
      )
    db.importedCommits shouldBe commits
    // Imports cross once: another round changes nothing
    val again = db.sync(a)
    again.imported shouldBe Nil
    again.exported shouldBe Nil
    a.tip shouldBe commits.last

    val b = Repo("export-b")
    val r = db.sync(b)
    r.exported.size shouldBe commits.size
    b.chain.reverse.map(b.tree) shouldBe commits.map(a.tree)
    git(b.bare, "ls-tree", "main", "run.sh").split("\\s+").head shouldBe "100755"
    b.messages.foreach(m => GitTrailers.changeset(m).isDefined shouldBe true)
    // Two exports of the same changesets give the same commits
    val c = Repo("export-c")
    db.sync(c)
    c.chain shouldBe b.chain
    db.sync(b).exported shouldBe Nil
  }

  test("should sync a file replaced by a folder of its name, and the way back") {
    val a = Repo("folder-a")
    a.write("x", "a file\n")
    a.write("y/z.md", "in a folder\n")
    a.write("z.md", "stays\n")
    val c1 = a.commit("Start")
    File(a.work, "x").delete()
    a.write("x/n.md", "nested\n")
    File(a.work, "y/z.md").delete()
    File(a.work, "y").delete()
    a.write("y", "now a file\n")
    val c2 = a.commit("Swap files and folders")
    val db = Db()
    a.push(c1)
    db.sync(a).imported.map(_.hex) shouldBe Seq(c1)
    a.push(c2)
    db.sync(a).imported.map(_.hex) shouldBe Seq(c2)
    db.files() shouldBe Map("x/n.md" -> "nested\n", "y" -> "now a file\n", "z.md" -> "stays\n")
    val b = Repo("folder-b")
    db.sync(b)
    b.chain.reverse.map(b.tree) shouldBe Seq(a.tree(c1), a.tree(c2))
  }

  test("should import the files of a folder that replaces a skipped symlink") {
    val a = Repo("link-to-folder")
    a.write("a.md", "a\n")
    Files.createSymbolicLink(File(a.work, "vendor").toPath, File("a.md").toPath)
    a.push(a.commit("Start"))
    val db = Db()
    db.sync(a)
    File(a.work, "vendor").delete()
    a.write("vendor/a.c", "code\n")
    a.push(a.commit("Vendor the code"))
    db.sync(a)
    db.files() shouldBe Map("a.md" -> "a\n", "vendor/a.c" -> "code\n")
  }

  private def numbered(edits: (Int, String)*): String = (1 to 9)
    .map(i => edits.toMap.getOrElse(i, i.toString))
    .mkString("", "\n", "\n")

  // A repository and a database with a.md of 9 lines, whose line 1 an export changed last, and a
  // commit of `edits` on top of it while main changed line 1 again
  private def bothEdit(name: String, edits: (Int, String)*): (Repo, Db) =
    val a  = Repo(name)
    val db = Db()
    a.write("a.md", numbered())
    a.push(a.commit("Start"))
    db.sync(a)
    db.agent("one", "a.md" -> numbered(1 -> "one"))
    db.sync(a).exported.size shouldBe 1
    a.pull()
    db.agent("two", "a.md" -> numbered(1 -> "uno"))
    a.write("a.md", numbered(edits*))
    a.push(a.commit("Human edit"))
    (a, db)

  test("should merge a file that both sides changed since the last export") {
    val (a, db) = bothEdit("same-file", 1 -> "one", 9 -> "nine")
    db.sync(a).conflicts shouldBe None
    val both = numbered(1 -> "uno", 9 -> "nine")
    db.files() shouldBe Map("a.md" -> both)
    a.show("a.md") shouldBe both.trim
    // The next commit starts from the merged state
    a.pull()
    db.agent("three", "a.md" -> numbered(1 -> "eins", 9 -> "nine"))
    a.write("a.md", numbered(1 -> "uno", 5 -> "five", 9 -> "nine"))
    a.push(a.commit("Human again"))
    db.sync(a).conflicts shouldBe None
    a.show("a.md") shouldBe numbered(1 -> "eins", 5 -> "five", 9 -> "nine").trim
  }

  test("should stage a conflict when both sides changed a line since the last export") {
    val (a, db) = bothEdit("same-line", 1 -> "human")
    db.sync(a).conflicts.map(_.conflicts.map(_.path)) shouldBe Some(Seq("a.md"))
    db.files() shouldBe Map("a.md" -> numbered(1 -> "uno"))
    a.show("a.md") shouldBe numbered(1 -> "human").trim
  }

  test("should merge both sides of two workspaces that follow branches of the same name") {
    val (a, db) = bothEdit("workspace-1", 1 -> "one", 9 -> "nine")
    // Workspace src2 of the same database, synced with another repository
    val b = Repo("workspace-2")
    b.write("b.md", numbered())
    b.push(b.commit("Start"))
    db.on("main").createWorkspace("src2", Map.empty, ifNotExists = false)
    def sync2() = GitSync(db.on("main"), "src2", b.remote).round()
    def text2() =
      val w = db.on("main")
      text(w.readFile("src2", "b.md", w.catalog.head)._2)
    sync2().conflicts shouldBe None
    db.on("main")
      .putFiles(
        "src2",
        Seq(Upload("b.md", numbered(2 -> "zwei").getBytes(StandardCharsets.UTF_8))),
        Some("edit")
      )
    b.write("b.md", numbered(8 -> "eight"))
    b.push(b.commit("Human edit of b"))
    sync2().conflicts shouldBe None
    db.sync(a).conflicts shouldBe None
    text2() shouldBe numbered(2 -> "zwei", 8 -> "eight")
    db.files() shouldBe Map("a.md" -> numbered(1 -> "uno", 9 -> "nine"))
    a.show("a.md") shouldBe numbered(1 -> "uno", 9 -> "nine").trim
    b.show("b.md") shouldBe text2().trim
    sync2().exported shouldBe Nil
    db.sync(a).exported shouldBe Nil
  }

  test("should take an amended commit in place of the one that a force-push dropped") {
    val a  = Repo("amended")
    val db = Db()
    a.write("a.md", numbered())
    a.write("b.md", numbered())
    a.push(a.commit("Start"))
    db.sync(a)
    def amend(files: (String, String)*): Unit =
      git(a.work, "reset", "-q", "--hard", "HEAD~1")
      files.foreach(a.write(_, _))
      a.push(a.commit("Amended"))
    a.write("a.md", numbered(1 -> "one"))
    a.write("new.md", "one\n")
    a.push(a.commit("Edit"))
    db.sync(a).imported.size shouldBe 1
    amend("a.md" -> numbered(1 -> "uno"), "new.md" -> "uno\n")
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe
      Map("a.md" -> numbered(1 -> "uno"), "b.md" -> numbered(), "new.md" -> "uno\n")
    // Main's own change of such a file is a conflict, and one of another file stays
    db.agent("own", "a.md" -> numbered(1 -> "eins"), "b.md" -> numbered(1 -> "eins"))
    amend("a.md"           -> numbered(1 -> "un"), "b.md"   -> numbered(9 -> "neuf"))
    db.sync(a).conflicts.map(_.conflicts.map(_.path)) shouldBe Some(Seq("a.md"))
    db.files()("a.md") shouldBe numbered(1 -> "eins")
  }

  test("should take back all that a force-push dropped, also what the next commit doesn't write") {
    val a  = Repo("taken-back")
    val db = Db()
    a.write("a.md", numbered())
    a.write("b.md", numbered())
    a.write("x", "file\n")
    a.push(a.commit("Start"))
    db.sync(a)
    a.write("a.md", numbered(1 -> "one"))
    a.write("b.md", numbered(1 -> "one"))
    a.write("added.md", "added\n")
    git(a.work, "rm", "-q", "x")
    a.write("x/n.md", "in a folder\n")
    a.push(a.commit("Edit"))
    db.sync(a).imported.size shouldBe 1
    git(a.work, "reset", "-q", "--hard", "HEAD~1")
    a.write("x", "file 2\n")
    a.commit("Another")
    a.write("a.md", numbered(1 -> "uno"))
    a.push(a.commit("Edit a.md only"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe Map("a.md" -> numbered(1 -> "uno"), "b.md" -> numbered(), "x" -> "file 2\n")
    db.sync(a).exported shouldBe Nil
  }

  test("should keep main's files in a folder that a dropped commit made in place of a file") {
    val a  = Repo("own-in-folder")
    val db = Db()
    a.write("a.md", "a\n")
    a.write("x", "file\n")
    a.push(a.commit("Start"))
    db.sync(a)
    git(a.work, "rm", "-q", "x")
    a.write("x/n.md", "in a folder\n")
    a.push(a.commit("Edit"))
    db.sync(a).imported.size shouldBe 1
    db.agent("own", "x/m.md" -> "own\n")
    git(a.work, "reset", "-q", "--hard", "HEAD~1")
    a.write("a.md", "a 2\n")
    a.push(a.commit("Amended"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe Map("a.md" -> "a 2\n", "x/m.md" -> "own\n", "x/n.md" -> "in a folder\n")
    a.show("x/m.md") shouldBe "own"
    // A commit to the file itself is a conflict to settle
    db.agent("again", "x/m.md" -> "own 2\n")
    git(a.work, "reset", "-q", "--hard", "HEAD~1")
    a.write("x", "file 2\n")
    a.push(a.commit("Amended again"))
    db.sync(a).conflicts.isDefined shouldBe true
    db.files()("x/m.md") shouldBe "own 2\n"
  }

  test("should tell dropped imports from those that an export holds") {
    val a  = Repo("on-an-export")
    val db = Db()
    a.write("a.md", "1\n")
    a.push(a.commit("Start"))
    db.sync(a)
    // Main has more versions than the import branch, and the reverse
    (1 to 9).foreach(i => db.agent(s"n${i}", "n.md" -> s"${i}\n"))
    db.sync(a).exported.size shouldBe 9
    a.pull()
    a.write("a.md", "2\n")
    a.push(a.commit("Edit"))
    db.sync(a).imported.size shouldBe 1
    git(a.work, "reset", "-q", "--hard", "HEAD~1")
    a.write("a.md", "3\n")
    a.push(a.commit("Amended"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe Map("a.md" -> "3\n", "n.md" -> "9\n")
    (1 to 60).foreach { i =>
      a.write("m.md", s"${i}\n")
      a.commit(s"Edit ${i}")
    }
    a.push()
    db.sync(a).imported.size shouldBe 60
    db.agent("other", "a.md" -> "4\n")
    db.sync(a).exported.size shouldBe 1
    // Main goes back to what an import had, while a commit follows the export
    db.agent("back", "a.md" -> "3\n")
    a.pull()
    a.write("b.md", "b\n")
    a.push(a.commit("On the export"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe Map("a.md" -> "3\n", "b.md" -> "b\n", "m.md" -> "60\n", "n.md" -> "9\n")
  }

  test("should sync a workspace that was created while another one had a conflict") {
    val (a, db) = bothEdit("conflict-1", 1 -> "human")
    val c       = db.sync(a).conflicts.get
    db.on("main").createWorkspace("src2", Map.empty, ifNotExists = false)
    db.on("main")
      .resolveConflict("src", "a.md", LogWarehouse.ResolveUsing.Ours, mergeId = Some(c.id))
    val b = Repo("conflict-2")
    b.write("b.md", "b\n")
    b.push(b.commit("Start"))
    GitSync(db.on("main"), "src2", b.remote).round().imported.size shouldBe 1
    db.files() shouldBe Map("a.md" -> numbered(1 -> "uno"))
  }

  test("should go on after another round merged main between a state and its merge") {
    val (a, db) = bothEdit("crosswise", 1 -> "one", 9 -> "nine")
    // Main changes while the round reads git's files, and another round merges that version into
    // the import branch, which lacks what this round merges into main
    var late   = 0L
    val remote =
      new GitRemote:
        private val r = a.remote
        export r.{files as _, *}
        override def files(sha: GitSha) =
          if late == 0L then
            db.agent("late", "b.md" -> "b\n")
            late = db.on("main").catalog.head
          r.files(sha)
    GitSync(db.on("main"), "src", remote).round().conflicts shouldBe None
    db.on(GitSync.importBranchOf("main")).mergeBranch("main", None, None, Some(late))
    a.pull()
    a.write("a.md", numbered(1 -> "uno", 5 -> "five", 9 -> "nine"))
    a.push(a.commit("Human again"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe
      Map("a.md" -> numbered(1 -> "uno", 5 -> "five", 9 -> "nine"), "b.md" -> "b\n")
    a.show("b.md") shouldBe "b"
    db.sync(a).exported shouldBe Nil
  }

  test("should converge when both sides change, without duplicates or loops") {
    val a = Repo("two-way")
    a.write("a.md", "one\n")
    a.commit("First")
    a.push()
    val db = Db()
    db.sync(a).imported.size shouldBe 1

    // An agent's change, exported as one commit on top of the imported one
    db.agent("Agent edit", "b.md" -> "agent\n")
    val r1 = db.sync(a)
    r1.imported shouldBe Nil
    r1.exported.size shouldBe 1
    a.show("b.md") shouldBe "agent"
    a.messages.head shouldContain "Merge Agent edit"

    // Both sides change: the human's commit merges with the agent's into one git merge commit
    a.pull()
    a.write("a.md", "two\n")
    a.commit("Human edit")
    a.push()
    db.agent("Agent again", "c.md" -> "more\n")
    val r2 = db.sync(a)
    r2.imported.size shouldBe 1
    r2.exported.size shouldBe 2
    a.show("a.md") shouldBe "two"
    a.show("c.md") shouldBe "more"
    git(a.bare, "rev-list", "--parents", "-n", "1", "main").split(' ').size shouldBe 3
    db.files() shouldBe Map("a.md" -> "two\n", "b.md" -> "agent\n", "c.md" -> "more\n")

    // A human commit on top of the export maps to itself: nothing goes back
    a.pull()
    a.write("d.md", "human\n")
    val human = a.commit("Human only")
    a.push()
    val r3 = db.sync(a)
    r3.imported.map(_.hex) shouldBe Seq(human)
    r3.exported shouldBe Nil
    a.tip shouldBe human
    val r4 = db.sync(a)
    r4.imported shouldBe Nil
    r4.exported shouldBe Nil
    db.importedCommits.size shouldBe 3
    db.importedCommits.distinct.size shouldBe 3
    a.chain.size shouldBe 5
  }

  test("should resume after a crash between the push and its bookkeeping") {
    val a = Repo("crash")
    a.write("a.md", "one\n")
    a.commit("First")
    a.push()
    val db = Db()
    db.sync(a)
    db.agent("Agent edit", "b.md" -> "agent\n")
    // A remote that pushes, then fails before the round records the export
    val crashing =
      new GitRemote:
        private val r                                        = a.remote
        def url: String                                      = r.url
        def readRef(branch: String): Option[GitSha]          = r.readRef(branch)
        def firstParents(tip: GitSha): Iterator[GitLogEntry] = r.firstParents(tip)
        def fetch(after: Option[GitSha], tip: GitSha)        = r.fetch(after, tip)
        def readBlob(sha: GitSha): Array[Byte]               = r.readBlob(sha)
        def files(sha: GitSha)                               = r.files(sha)
        def push(b: String, c: Seq[GitStreamCommand], m: Int, e: Option[GitSha]): GitPushResult =
          r.push(b, c, m, e)
          throw IllegalStateException("crashed after the push")
    intercept[IllegalStateException] {
      GitSync(db.on("main"), "src", crashing).round()
    }
    val pushed = a.tip
    db.syncRows("main").map(_._1) shouldNotContain pushed
    val r = db.sync(a)
    r.imported shouldBe Nil
    r.exported shouldBe Nil
    a.tip shouldBe pushed
    db.syncRows("main").filter(_._2 == GitSync.Export).map(_._1) shouldBe Seq(pushed)
  }

  test("should read the history of signed commits when git log shows signatures") {
    val repo = Repo("signed")
    val key  = File(root, "signing-key")
    val made =
      try
        ProcessBuilder("ssh-keygen", "-q", "-t", "ed25519", "-N", "", "-f", key.getPath)
          .inheritIO()
          .start()
          .waitFor()
      catch
        case e: IOException =>
          skip(s"No ssh-keygen: ${e.getMessage}")
    made shouldBe 0
    repo.write("a.txt", "a\n")
    git(repo.work, "add", "-A")
    git(
      repo.work,
      "-c",
      "gpg.format=ssh",
      "-c",
      s"user.signingkey=${key.getPath}",
      "commit",
      "-q",
      "-S",
      "-m",
      "Signed"
    )
    repo.push()
    val remote = repo.remote
    val tip    = remote.readRef("main").get
    // The settings of the mirror stand in for the user's
    File(root, "mirrors")
      .listFiles
      .filter(_.isDirectory)
      .foreach(m => git(m, "config", "log.showSignature", "true"))
    remote.firstParents(tip).toSeq.map(_.message.trim) shouldBe Seq("Signed")
  }

  test("should land each commit once when two rounds import at the same time") {
    val a = Repo("concurrent")
    a.write("a.md", "0\n")
    a.commit("Start")
    a.push()
    val db = Db()
    db.sync(a)
    (1 to 5).foreach { i =>
      a.write(s"f${i}.md", s"${i}\n")
      a.commit(s"Commit ${i}")
    }
    a.push()
    // Both rounds have read what is imported already before either writes
    val read                     = CyclicBarrier(2)
    def meetingRemote: GitRemote =
      new GitRemote:
        private val r = a.remote
        export r.{fetch as _, *}
        override def fetch(after: Option[GitSha], tip: GitSha) =
          read.await(60, TimeUnit.SECONDS)
          r.fetch(after, tip)
    val pool = Executors.newFixedThreadPool(2)
    try
      val runs = (1 to 2).map(_ =>
        pool.submit(
          new Callable[Either[Throwable, GitSync.Result]]:
            def call() =
              try
                Right(GitSync(db.on("main"), "src", meetingRemote).round())
              catch
                case e: Throwable =>
                  Left(e)
        )
      )
      val results = runs.map(_.get())
      results
        .collect { case Left(e) =>
          e
        }
        .foreach {
          case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
            ()
          case e =>
            throw e
        }
    finally
      pool.shutdown()
    // Whatever each round did, another one finishes the work
    db.sync(a)
    db.importedCommits.size shouldBe 6
    db.importedCommits.distinct.size shouldBe 6
    db.syncRows(GitSync.importBranchOf("main")).count(_._2 == GitSync.Import) shouldBe 6
    db.files().size shouldBe 6
    db.sync(a).exported shouldBe Nil
  }

  test("should skip symlinks and submodules, recording them") {
    val a = Repo("links")
    a.write("a.md", "one\n")
    Files.createSymbolicLink(File(a.work, "link.md").toPath, java.nio.file.Paths.get("a.md"))
    git(a.work, "add", "-A")
    git(a.work, "update-index", "--add", "--cacheinfo", s"160000,${"1" * 40},vendor/lib")
    git(a.work, "commit", "-q", "-m", "With links")
    a.push()
    val db = Db()
    val r  = db.sync(a)
    r.imported.size shouldBe 1
    r.skipped.exists(_.contains("link.md: a symlink")) shouldBe true
    r.skipped.exists(_.contains("vendor/lib: a submodule")) shouldBe true
    db.files() shouldBe Map("a.md" -> "one\n")
    val row = db.syncRows(GitSync.importBranchOf("main")).find(_._2 == GitSync.Import).get
    row._3 shouldContain "link.md: a symlink"
    // An export keeps the skipped entries of the tree it builds on
    db.agent("Agent edit", "b.md" -> "two\n")
    db.sync(a).exported.size shouldBe 1
    git(a.bare, "ls-tree", "main", "link.md").split("\\s+").head shouldBe "120000"
    a.show("b.md") shouldBe "two"
  }

  test("should keep in a merge commit what a git commit has and a workspace can't hold") {
    val a = Repo("links-merged")
    a.write("a.md", "one\n")
    a.write("b.md", "one\n")
    a.write("to-link.md", "a file\n")
    a.push(a.commit("Start"))
    val db = Db()
    db.sync(a)
    db.agent("Agent edit", "a.md" -> "two\n")
    Files.createSymbolicLink(File(a.work, "link.md").toPath, java.nio.file.Paths.get("a.md"))
    File(a.work, "to-link.md").delete()
    Files.createSymbolicLink(File(a.work, "to-link.md").toPath, java.nio.file.Paths.get("a.md"))
    a.write("b.md", "two\n")
    git(a.work, "add", "-A")
    git(a.work, "update-index", "--add", "--cacheinfo", s"160000,${"2" * 40},vendor/lib")
    git(a.work, "commit", "-q", "-m", "Human links")
    a.push()
    val r = db.sync(a)
    r.imported.size shouldBe 1
    r.conflicts shouldBe None
    db.files() shouldBe Map("a.md" -> "two\n", "b.md" -> "two\n")
    a.show("a.md") shouldBe "two"
    a.show("b.md") shouldBe "two"
    def entry(p: String) = git(a.bare, "ls-tree", "main", p).split("\\s+").take(3).toSeq
    entry("link.md").head shouldBe "120000"
    entry("to-link.md").head shouldBe "120000"
    entry("vendor/lib") shouldBe Seq("160000", "commit", "2" * 40)
    db.sync(a).exported shouldBe Nil
  }

  test("should keep a file of main at the name of a link that git changed") {
    val a = Repo("links-taken")
    a.write("a.md", "one\n")
    a.write("dir/old.md", "old\n")
    Files.createSymbolicLink(File(a.work, "link.md").toPath, java.nio.file.Paths.get("a.md"))
    a.push(a.commit("Start"))
    val db = Db()
    db.sync(a)
    db.agent("Agent files", "link.md" -> "agent\n", "dir/new.md" -> "new\n")
    File(a.work, "link.md").delete()
    Files.createSymbolicLink(File(a.work, "link.md").toPath, java.nio.file.Paths.get("dir"))
    File(a.work, "dir/old.md").delete()
    File(a.work, "dir").delete()
    Files.createSymbolicLink(File(a.work, "dir").toPath, java.nio.file.Paths.get("a.md"))
    a.push(a.commit("Human links"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe Map("a.md" -> "one\n", "link.md" -> "agent\n", "dir/new.md" -> "new\n")
    a.show("link.md") shouldBe "agent"
    a.show("dir/new.md") shouldBe "new"
  }

  test("should keep files of main whose paths don't fit those that git changed") {
    val a = Repo("folders")
    a.write("a", "one\n")
    a.write("b.md", "b\n")
    a.push(a.commit("Start"))
    val db = Db()
    db.sync(a)
    // A folder in place of a file that git deletes, and a file where git has a folder of a link
    db.on("main").catalog.createBranch("agent")
    db.on("agent").removeFiles("src", Seq("a"), Some("Agent delete"))
    db.agent("Agent folder", "a/new.md" -> "new\n", "vendor" -> "agent\n")
    File(a.work, "a").delete()
    File(a.work, "vendor").mkdir()
    Files.createSymbolicLink(File(a.work, "vendor/lib").toPath, java.nio.file.Paths.get("../b.md"))
    a.push(a.commit("Human delete"))
    db.sync(a).conflicts shouldBe None
    db.files() shouldBe Map("b.md" -> "b\n", "a/new.md" -> "new\n", "vendor" -> "agent\n")
    a.show("a/new.md") shouldBe "new"
    a.show("vendor") shouldBe "agent"
  }

  test("should refuse unrelated histories unless allowed") {
    val a = Repo("unrelated")
    a.write("a.md", "git\n")
    a.commit("Git side")
    a.push()
    val db = Db()
    db.agent("Agent side", "b.md" -> "wvlet\n")
    val e  = intercept[WvletLangException](db.sync(a))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "--allow-unrelated"
    val r = db.sync(a, GitSync.Options().withAllowUnrelated(true))
    r.imported.size shouldBe 1
    db.files() shouldBe Map("a.md" -> "git\n", "b.md" -> "wvlet\n")
    a.show("a.md") shouldBe "git"
    a.show("b.md") shouldBe "wvlet"
    db.sync(a).exported shouldBe Nil
  }

  test("should keep both sides of unrelated histories when the import branch has the workspace") {
    val a  = Repo("unrelated-1")
    val db = Db()
    db.on("main").createWorkspace("src2", Map.empty, ifNotExists = false)
    db.on("main")
      .putFiles(
        "src2",
        Seq("b.md", "both.md").map(p => Upload(p, "wvlet\n".getBytes(StandardCharsets.UTF_8))),
        Some("Files")
      )
    // This round takes main, with src2, into the import branch
    a.write("a.md", "a\n")
    a.push(a.commit("Start"))
    db.sync(a)
    val b = Repo("unrelated-2")
    b.write("a.md", "git\n")
    b.write("both.md", "git\n")
    b.push(b.commit("Git side"))
    val r = GitSync(db.on("main"), "src2", b.remote, GitSync.Options().withAllowUnrelated(true))
      .round()
    r.conflicts.map(_.conflicts.map(_.path)) shouldBe Some(Seq("both.md"))
    val w = db.on("main")
    Seq("b.md", "both.md").map(p => text(w.readFile("src2", p, w.catalog.head)._2)) shouldBe
      Seq("wvlet\n", "wvlet\n")
  }

  // A loop over `remote` whose sleeps move a clock, calling `onSleep` with each sleep's number
  private class Ticks(db: Db, remote: GitRemote, options: GitSyncLoop.Options)(
      onSleep: Int => Unit
  ):
    var now    = 0L
    var sleeps = Seq.empty[Long]
    val sync   = GitSync(db.on("main"), "src", remote)
    val loop   = GitSyncLoop(
      db.on("main"),
      "src",
      sync,
      options,
      ms =>
        now += ms
        sleeps :+= ms
        onSleep(sleeps.size)
      ,
      () => now
    )

    def run(rounds: Int): Seq[GitSync.Result] =
      var results = Seq.empty[GitSync.Result]
      loop.run(r => results :+= r, rounds)
      results

  test("should run a round as soon as the workspace changes when following") {
    val repo = Repo("follow")
    val db   = Db()
    db.agent("Add a", "a.md" -> "a")
    val t    =
      Ticks(db, repo.remote, GitSyncLoop.Options().withFollow(true)) { n =>
        if n == 3 then
          db.agent("Add b", "b.md" -> "b")
      }
    val results = t.run(rounds = 2)
    results.map(_.exported.size) shouldBe Seq(1, 1)
    // Woken by the third poll of the log tail, long before the next remote check
    t.now shouldBe 3000L
    repo.show("b.md") shouldBe "b"
    // Each round moved the subscription past what it exported
    db.on("main").subscriptionPending(t.sync.wakeName, "src")._1 shouldBe None
  }

  test("should run a round every --every without a subscription") {
    val repo = Repo("every")
    val db   = Db()
    db.agent("Add a", "a.md" -> "a")
    val t    =
      Ticks(db, repo.remote, GitSyncLoop.Options().withEveryMillis(300000L)) { _ =>
        repo.pull()
        repo.write("c.md", "c")
        repo.push(repo.commit("Add c"))
      }
    val results = t.run(rounds = 2)
    t.sleeps shouldBe Seq(300000L)
    results.map(_.imported.size) shouldBe Seq(0, 1)
    db.files()("c.md") shouldBe "c"
    val e = intercept[WvletLangException] {
      db.on("main").subscriptionPending(t.sync.wakeName, "src")
    }
    e.statusCode shouldBe StatusCode.SUBSCRIPTION_NOT_FOUND
  }

  test("should try a failed round again at the next tick") {
    val repo  = Repo("flaky")
    val db    = Db()
    var calls = 0
    // Fails the first read, as an unreachable remote does, then fails with a user error
    val flaky =
      new GitRemote:
        private val r                                        = repo.remote
        def url: String                                      = r.url
        def firstParents(tip: GitSha): Iterator[GitLogEntry] = r.firstParents(tip)
        def fetch(after: Option[GitSha], tip: GitSha)        = r.fetch(after, tip)
        def readBlob(sha: GitSha): Array[Byte]               = r.readBlob(sha)
        def files(sha: GitSha)                               = r.files(sha)
        def push(b: String, c: Seq[GitStreamCommand], m: Int, e: Option[GitSha]): GitPushResult = r
          .push(b, c, m, e)

        def readRef(branch: String): Option[GitSha] =
          calls += 1
          calls match
            case 1 =>
              // A change the failed round leaves pending
              db.agent("Add a", "a.md" -> "a")
              throw StatusCode.UNEXPECTED_STATE.newException("git fetch failed")
            case 3 =>
              throw StatusCode.INVALID_ARGUMENT.newException("a user error")
            case _ =>
              r.readRef(branch)
    // Following: the change still pending after a failure doesn't skip the wait
    val t       = Ticks(db, flaky, GitSyncLoop.Options().withFollow(true))(_ => ())
    var results = Seq.empty[GitSync.Result]
    val e       = intercept[WvletLangException] {
      t.loop.run(r => results :+= r)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    results.map(_.exported.size) shouldBe Seq(1)
    // The full wait after the failure, then polls of the tail until the next remote check
    t.sleeps.head shouldBe 60000L
    t.sleeps.tail shouldBe Seq.fill(60)(1000L)
  }

  test("should parse --every durations") {
    GitSyncLoop.parseEvery("30s") shouldBe 30000L
    GitSyncLoop.parseEvery("5m") shouldBe 300000L
    GitSyncLoop.parseEvery("1h") shouldBe 3600000L
    GitSyncLoop.parseEvery("500ms") shouldBe 500L
    GitSyncLoop.parseEvery("2 hours") shouldBe 7200000L
    GitSyncLoop.parseEvery("1 day") shouldBe 86400000L
    Seq("0s", "abc", "5 weeks", "-1m", "99999999999999999999s", "9999999999999999d").foreach { s =>
      intercept[WvletLangException](GitSyncLoop.parseEvery(s)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }
  }

  test("should name import branches after git branches") {
    GitSync.importBranchOf("main") shouldBe "github_main"
    GitSync.importBranchOf("release_1") shouldBe "github_release_1"
    GitSync.importBranchOf("feature/X").startsWith("github_feature_x_") shouldBe true
    GitSync.importBranchOf("feature/x") shouldNotBe GitSync.importBranchOf("feature_x")
  }

  test("should fail with the remote's message when it refuses a push to an unmoved branch") {
    val a = Repo("protected")
    a.write("a.md", "one\n")
    a.push(a.commit("First"))
    val db = Db()
    db.sync(a)
    val hook = File(a.bare, "hooks/pre-receive")
    hook.getParentFile.mkdirs()
    Files.write(hook.toPath, "#!/bin/sh\necho 'use a pull request' >&2\nexit 1\n".getBytes)
    hook.setExecutable(true)
    db.agent("Edit", "b.md" -> "two\n")
    val e = intercept[WvletLangException](db.sync(a))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "use a pull request"
    hook.delete()
    db.sync(a).exported.size shouldBe 1
  }

  test("should keep the metadata and content type of a file that git changed") {
    val a  = Repo("metadata")
    val db = Db()
    val m  = db.on("main")
    m.catalog.createBranch("agent")
    val metadata = Seq("owner" -> "docs")
    db.on("agent")
      .putFiles(
        "src",
        Seq("a.md", "b.md").map(p =>
          Upload(p, s"${p} one\n".getBytes, Some("text/x-notes"), metadata = metadata)
        ),
        Some("Notes")
      )
    m.mergeBranch("agent", None, Some("Merge notes"))
    db.sync(a)
    a.pull()
    a.write("a.md", "a.md two\n")
    git(a.work, "mv", "b.md", "c.md")
    a.push(a.commit("Human edit"))
    db.sync(a).imported.size shouldBe 1
    val c  = db.on("main").catalog.latest
    val id = c.tableId("src").get
    db.files() shouldBe Map("a.md" -> "a.md two\n", "c.md" -> "b.md one\n")
    c.entry(id, "a.md").map(e => (e.contentType, e.metadata)) shouldBe
      Some((Some("text/x-notes"), metadata))
  }

  test("should skip paths that a workspace can't hold, and import the rest of the commit") {
    val a = Repo("odd-paths")
    a.write("ok.md", "ok\n")
    a.push(a.commit("Start"))
    // Added to the index only, as not every file system can hold them
    val blob  = git(a.work, "rev-parse", "HEAD:ok.md")
    val index = File(root, "odd-paths-index")
    Files.write(
      index.toPath,
      Seq("\"a\\\\b.txt\"", s"${"d/".repeat(600)}x.txt", "\"\\350.txt\"", "\"\\351.txt\"", "new.md")
        .map(p => s"100644 ${blob}\t${p}\n")
        .mkString
        .getBytes(StandardCharsets.UTF_8)
    )
    val o = GitProcessCompat.run(
      Seq("update-index", "--index-info"),
      Some(a.work.getPath),
      Files.readAllBytes(index.toPath)
    )
    (o.exitCode, o.stderr) shouldBe (0, "")
    git(a.work, "commit", "-q", "-m", "Odd paths")
    a.push()
    val db = Db()
    val r  = db.sync(a)
    db.files() shouldBe Map("ok.md" -> "ok\n", "new.md" -> "ok\n")
    r.skipped.count(_.endsWith("not a workspace path")) shouldBe 4
  }

  test("should drop credentials from remote URLs and resolve local paths") {
    LocalGitRemote.redact("https://user:token@github.com/org/repo.git") shouldBe
      "https://github.com/org/repo.git"
    LocalGitRemote.redact("https://user:p@ss@github.com/org/repo.git") shouldBe
      "https://github.com/org/repo.git"
    LocalGitRemote.redact("https://github.com/org/repo@v1.git") shouldBe
      "https://github.com/org/repo@v1.git"
    LocalGitRemote.redact("/tmp/repo.git") shouldBe "/tmp/repo.git"
    LocalGitRemote.redact("git@github.com:org/repo.git") shouldBe "git@github.com:org/repo.git"
    LocalGitRemote.resolve("git@github.com:org/repo.git") shouldBe "git@github.com:org/repo.git"
    LocalGitRemote.resolve("https://github.com/org/repo.git") shouldBe
      "https://github.com/org/repo.git"
    LocalGitRemote.resolve("repo.git") shouldBe File("repo.git").getAbsolutePath
  }

  test("should refuse a remote that git would take for an option") {
    val mirrors = IOPath.parse(File(root, "mirrors").getPath)
    for remote <- Seq("--upload-pack=touch x://y", "-oProxyCommand=touch:x", "-c") do
      intercept[WvletLangException](LocalGitRemote(remote, mirrors)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
  }

  test("should keep the files in git that working copies leave out") {
    val repo = Repo("meta")
    val db   = Db()
    repo.write("a.md", "A\n")
    repo.commit("Start")
    repo.push()
    db.sync(repo)
    // Both sides change, so the sync pushes a merge
    db.agent("Add b", "b.md" -> "B\n")
    repo.write("sub/.wvlet/workspace.json", "{}")
    repo.commit("Add settings")
    repo.push()
    db.sync(repo)
    repo.show("b.md") shouldBe "B"
    repo.show("sub/.wvlet/workspace.json") shouldBe "{}"
  }

end GitSyncTest

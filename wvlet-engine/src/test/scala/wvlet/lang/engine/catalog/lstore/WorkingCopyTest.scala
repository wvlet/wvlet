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
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.WorkingCopy.*
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.nio.charset.StandardCharsets

class WorkingCopyTest extends UniTest:
  private val base = s"target/working-copy/${System.nanoTime()}"
  private var n    = 0

  // A database with workspace docs holding a.md, notes/b.md, and img.png
  private def database(): String =
    n += 1
    val root = s"${base}/db${n}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
    val w = LogWarehouse(root)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.putFiles(
      "docs",
      Seq(
        upload("a.md", "one\ntwo\nthree\nfour\nfive\n"),
        upload("notes/b.md", "# B\n"),
        Upload("img.png", Array[Byte](1, 2, 3))
      ),
      Some("first")
    )
    root

  private def upload(path: String, s: String): Upload = Upload(
    path,
    s.getBytes(StandardCharsets.UTF_8)
  )

  // Another writer of the database
  private def writer(root: String): LogWarehouse = new LogWarehouse(root, LogWarehouse.open(root))

  private def folder(): IOPath = IOPath.parse(s"${base}/wc${n}-${System.nanoTime()}")

  private def read(dir: IOPath, path: String): String = FileSystem.readString(dir / path)

  private def write(dir: IOPath, path: String, s: String): Unit = FileSystem.writeString(
    dir / path,
    s
  )

  private def headText(root: String, path: String): String =
    val w = writer(root)
    String(w.readFile("docs", path, w.catalog.head)._2, StandardCharsets.UTF_8)

  test("should clone a workspace's files and metadata") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    read(dir, "a.md") shouldBe "one\ntwo\nthree\nfour\nfive\n"
    read(dir, "notes/b.md") shouldBe "# B\n"
    FileSystem.readBytes(dir / "img.png").toSeq shouldBe Seq[Byte](1, 2, 3)
    FileSystem.isFile(dir / ".wvlet/workspace.json") shouldBe true
    wc.status().changes shouldBe Nil
    wc.base shouldBe writer(root).catalog.head
    // Opening from a subfolder finds the working copy
    WorkingCopy.open(dir / "notes").status().changes shouldBe Nil
    intercept[WvletLangException](WorkingCopy.clone(root, "docs", dir)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

  test("should show local changes and commit them as one commit") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, "a.md", "one\nTWO\nthree\nfour\nfive\n")
    write(dir, "c.md", "new\n")
    FileSystem.delete(dir / "notes/b.md")
    wc.status().changes shouldBe
      Seq(
        Change("a.md", ChangeKind.Modified),
        Change("c.md", ChangeKind.Added),
        Change("notes/b.md", ChangeKind.Deleted)
      )
    val d = wc.diff()
    d shouldContain "--- a/a.md\n+++ b/a.md\n@@ -1,5 +1,5 @@\n one\n-two\n+TWO\n"
    d shouldContain "--- /dev/null\n+++ b/c.md\n@@ -0,0 +1 @@\n+new\n"
    d shouldContain "--- a/notes/b.md\n+++ /dev/null\n"
    wc.diff(Seq("c.md")) shouldNotContain "a.md"
    val r = wc.commit(Some("edit"))
    r.version shouldBe Some(writer(root).catalog.head)
    r.committed.size shouldBe 3
    wc.status().changes shouldBe Nil
    wc.base shouldBe r.version.get
    headText(root, "a.md") shouldBe "one\nTWO\nthree\nfour\nfive\n"
    wc.commit(Some("again")).version shouldBe None
    val log = writer(root).workspaceLog("docs", "log")
    log.scan(wvlet.lang.engine.catalog.ScanSpec()).toSeq.map(_.size).sum shouldBe 2
  }

  test("should commit and pull a file replaced by a folder of its name, and the way back") {
    val root  = database()
    val dir   = folder()
    val other = folder()
    val wc    = WorkingCopy.clone(root, "docs", dir)
    val wc2   = WorkingCopy.clone(root, "docs", other)
    FileSystem.delete(dir / "a.md")
    FileSystem.createDirectoryIfNotExists(dir / "a.md")
    write(dir, "a.md/x.md", "x\n")
    wc.commit(Some("to a folder")).committed shouldBe
      Seq(Change("a.md", ChangeKind.Deleted), Change("a.md/x.md", ChangeKind.Added))
    headText(root, "a.md/x.md") shouldBe "x\n"
    wc2.pull().conflicts shouldBe Nil
    read(other, "a.md/x.md") shouldBe "x\n"

    FileSystem.deleteRecursively(dir / "a.md")
    write(dir, "a.md", "a file again\n")
    wc.commit(Some("to a file")).committed shouldBe
      Seq(Change("a.md", ChangeKind.Added), Change("a.md/x.md", ChangeKind.Deleted))
    headText(root, "a.md") shouldBe "a file again\n"
    wc2.pull().conflicts shouldBe Nil
    read(other, "a.md") shouldBe "a file again\n"
  }

  test("should bring other writers' changes of untouched paths into the folder on commit") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles("docs", Seq(upload("notes/b.md", "# B2\n"), upload("d.md", "d\n")))
    write(dir, "a.md", "local\n")
    val r = wc.commit(Some("mine"))
    r.updated shouldBe Seq("d.md", "notes/b.md")
    read(dir, "notes/b.md") shouldBe "# B2\n"
    read(dir, "d.md") shouldBe "d\n"
    wc.status().changes shouldBe Nil
    wc.base shouldBe r.version.get
  }

  test("should refuse a commit of a path another writer changed, and merge it on pull") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles("docs", Seq(upload("a.md", "one\ntwo\nthree\nfour\nFIVE\n")))
    write(dir, "a.md", "ONE\ntwo\nthree\nfour\nfive\n")
    val e = intercept[WvletLangException](wc.commit(Some("mine")))
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    e.getMessage shouldContain "a.md"
    e.getMessage shouldContain "pull"
    val p = wc.pull()
    p.merged shouldBe Seq("a.md")
    p.conflicts shouldBe Nil
    read(dir, "a.md") shouldBe "ONE\ntwo\nthree\nfour\nFIVE\n"
    wc.status().changes shouldBe Seq(Change("a.md", ChangeKind.Modified))
    wc.commit(Some("mine")).version.isDefined shouldBe true
    headText(root, "a.md") shouldBe "ONE\ntwo\nthree\nfour\nFIVE\n"
  }

  test("should leave conflict markers on overlapping edits until resolved") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles("docs", Seq(upload("a.md", "one\ntheirs\nthree\nfour\nfive\n")))
    write(dir, "a.md", "one\nours\nthree\nfour\nfive\n")
    val p = wc.pull()
    p.conflicts shouldBe Seq(Conflict("a.md", ConflictReason.Text))
    read(dir, "a.md") shouldBe
      "one\n<<<<<<< ours\nours\n||||||| base\ntwo\n=======\ntheirs\n>>>>>>> theirs\nthree\nfour\nfive\n"
    intercept[WvletLangException](wc.commit(Some("x"))).statusCode shouldBe
      StatusCode.COMMIT_CONFLICT
    intercept[WvletLangException](wc.pull()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
    intercept[WvletLangException](wc.resolve(Seq("a.md"))).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    // The conflict survives reopening the folder
    WorkingCopy.open(dir).conflicted.map(_.path) shouldBe Seq("a.md")
    write(dir, "a.md", "one\nboth\nthree\nfour\nfive\n")
    wc.resolve(Seq("a.md"))
    wc.conflicted shouldBe Nil
    wc.commit(Some("merged")).version.isDefined shouldBe true
    headText(root, "a.md") shouldBe "one\nboth\nthree\nfour\nfive\n"
  }

  test("should take a resolved text that has a line of equals signs") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles("docs", Seq(upload("a.md", "one\ntheirs\nthree\nfour\nfive\n")))
    write(dir, "a.md", "one\nours\nthree\nfour\nfive\n")
    wc.pull().conflicts.size shouldBe 1
    Seq("<<<<<<< ours", "||||||| base", ">>>>>>> theirs").foreach { marker =>
      write(dir, "a.md", s"both\n${marker}\n")
      intercept[WvletLangException](wc.resolve(Seq("a.md"))).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    }
    write(dir, "a.md", "Title\n=======\nboth\n")
    wc.resolve(Seq("a.md"))
    wc.conflicted shouldBe Nil
  }

  test("should keep the local version of a binary conflict, or take theirs on resolve") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles("docs", Seq(Upload("img.png", Array[Byte](9))))
    FileSystem.writeBytes(dir / "img.png", Array[Byte](7, 7))
    wc.pull().conflicts shouldBe Seq(Conflict("img.png", ConflictReason.Binary))
    FileSystem.readBytes(dir / "img.png").toSeq shouldBe Seq[Byte](7, 7)
    wc.resolve(Seq("img.png"), theirs = true)
    FileSystem.readBytes(dir / "img.png").toSeq shouldBe Seq[Byte](9)
    wc.status().changes shouldBe Nil
  }

  test("should report a file deleted locally and changed on the branch as a conflict") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles("docs", Seq(upload("notes/b.md", "# B2\n")))
    FileSystem.delete(dir / "notes/b.md")
    wc.pull().conflicts shouldBe Seq(Conflict("notes/b.md", ConflictReason.Deleted))
    wc.status().changes shouldBe Seq(Change("notes/b.md", ChangeKind.Deleted))
    wc.resolve(Seq("notes/b.md"))
    wc.commit(Some("delete")).version.isDefined shouldBe true
    val w  = writer(root)
    val id = w.workspaceIdAt("docs", w.catalog.head).get
    w.catalog.latest.entry(id, "notes/b.md") shouldBe None
    w.catalog.latest.entry(id, "a.md").isDefined shouldBe true
  }

  test("should take the branch's changes of unedited paths on pull") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    val w    = writer(root)
    w.putFiles("docs", Seq(upload("e/f.md", "f\n")))
    w.removeFiles("docs", Seq("notes/"))
    val p = wc.pull()
    p.updated shouldBe Seq("notes/b.md", "e/f.md")
    read(dir, "e/f.md") shouldBe "f\n"
    FileSystem.exists(dir / "notes") shouldBe false
    wc.status().changes shouldBe Nil
    wc.base shouldBe writer(root).catalog.head
  }

  // Commits an edit of a.md while `edit` runs after the folder was scanned, before the branch's
  // changes come into it: opening the database asks for its options
  private def editedDuring(dir: IOPath)(edit: => Unit): WorkingCopy = WorkingCopy.open(
    dir,
    options =
      _ =>
        edit
        DatabaseStoreOptions.default
  )

  private def commitDuring(root: String, dir: IOPath)(edit: => Unit): WorkingCopy =
    write(dir, "a.md", "local\n")
    val wc     = editedDuring(dir)(edit)
    val result = wc.commit(None)
    result.version.isDefined shouldBe true
    result.conflicts shouldBe wc.status().conflicts
    wc

  test("should merge an edit saved while a commit brings in the branch's changes") {
    val root = database()
    val dir  = folder()
    WorkingCopy.clone(root, "docs", dir)
    val other = writer(root)
    other.putFiles("docs", Seq(upload("notes/b.md", "# B2\n"), Upload("img.png", Array[Byte](4))))
    val wc =
      commitDuring(root, dir) {
        write(dir, "notes/b.md", "# B\nedited meanwhile\n")
        FileSystem.writeBytes(dir / "img.png", Array[Byte](5, 6))
      }
    read(dir, "notes/b.md") shouldContain "edited meanwhile"
    read(dir, "notes/b.md") shouldContain "# B2"
    FileSystem.readBytes(dir / "img.png").toSeq shouldBe Seq[Byte](5, 6)
    wc.status().conflicts shouldBe
      Seq(Conflict("img.png", ConflictReason.Binary), Conflict("notes/b.md", ConflictReason.Text))
  }

  test("should keep an edit of a file that the branch deleted, saved while a commit runs") {
    val root = database()
    val dir  = folder()
    WorkingCopy.clone(root, "docs", dir)
    writer(root).removeFiles("docs", Seq("notes/b.md"), None)
    val wc = commitDuring(root, dir)(write(dir, "notes/b.md", "edited meanwhile\n"))
    read(dir, "notes/b.md") shouldBe "edited meanwhile\n"
    wc.status().conflicts shouldBe Seq(Conflict("notes/b.md", ConflictReason.Deleted))
  }

  test("should park an edit saved while a checkpoint brings in the branch's changes") {
    val root = database()
    val dir  = folder()
    WorkingCopy.clone(root, "docs", dir)
    val other = writer(root)
    other.putFiles("docs", Seq(upload("notes/b.md", "# B2\n")))
    other.removeFiles("docs", Seq("img.png"), None)
    write(dir, "a.md", "local\n")
    var first = true
    val wc    =
      editedDuring(dir) {
        if first then
          first = false
          write(dir, "notes/b.md", "# B\nedited meanwhile\n")
          FileSystem.writeBytes(dir / "img.png", Array[Byte](5, 6))
      }
    val r = wc.checkpoint()
    r.commit.committed.map(_.path) shouldBe Seq("a.md")
    r.parked.map(c => c.path -> c.reason) shouldBe
      Seq("img.png" -> ConflictReason.Parked, "notes/b.md" -> ConflictReason.Parked)
    read(dir, "notes/b.md") shouldBe "# B\nedited meanwhile\n"
    headText(root, "notes/b.md") shouldBe "# B2\n"
    // The parked branch starts from the version the edits were made on
    val side = writer(root)
    side.useBranch(r.parked.head.branch.get)
    side.mergeBranch("main", None, None) match
      case c: StagedMerges.Outcome.Conflicts =>
        c.conflicts.map(_.path) shouldBe Seq("img.png", "notes/b.md")
      case other =>
        fail(s"Expected conflicts: ${other}")
    // Later checkpoints go on without them
    write(dir, "a.md", "again\n")
    wc.checkpoint().commit.committed.map(_.path) shouldBe Seq("a.md")
  }

  test("should merge an edit saved during a checkout with the version it was made on") {
    val root = database()
    val dir  = folder()
    writer(root).catalog.createBranch("dev")
    writer(root).putFiles("docs", Seq(upload("a.md", "one\ntwo\nthree\nfour\nmain\n")))
    writer(root).putFiles("docs", Seq(upload("a.md", "one\ntwo\nthree\nfour\nfive\n")))
    val dev = writer(root)
    dev.useBranch("dev")
    dev.putFiles("docs", Seq(upload("a.md", "ONE\ntwo\nthree\nfour\nfive\n")))
    WorkingCopy.clone(root, "docs", dir)
    val wc = editedDuring(dir)(write(dir, "a.md", "one\ntwo\nthree\nfour\nfive\nsix\n"))
    wc.checkout("dev").merged shouldBe Seq("a.md")
    read(dir, "a.md") shouldBe "ONE\ntwo\nthree\nfour\nfive\nsix\n"
  }

  test("should merge the content and the mode of a file changed on both sides") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    if FileSystem.info(dir / "a.md").permissions.isEmpty then
      skip("this file system has no modes")
    val text = "one\ntwo\nthree\nfour\nfive\n"
    writer(root).putFiles(
      "docs",
      Seq(
        upload("a.md", text).copy(mode = WorkspaceEntry.ExecutableMode),
        Upload("img.png", Array[Byte](1, 2, 3), mode = WorkspaceEntry.ExecutableMode)
      )
    )
    write(dir, "a.md", text + "six\n")
    FileSystem.writeBytes(dir / "img.png", Array[Byte](7))
    wc.pull().conflicts shouldBe Nil
    wc.commit(None).committed.map(_.path) shouldBe Seq("a.md", "img.png")
    val w = writer(root)
    val c = w.catalog.latest
    val e = w.workspaceIdAt("docs", c.seq).get
    Seq("a.md", "img.png").map(c.entry(e, _).get.mode).distinct shouldBe
      Seq(WorkspaceEntry.ExecutableMode)
    headText(root, "a.md") shouldBe text + "six\n"
    FileSystem.readBytes(dir / "img.png").toSeq shouldBe Seq[Byte](7)
  }

  test("should not overwrite an untracked ignored file on pull") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, ".wvletignore", "*.log\n")
    write(dir, "run.log", "mine\n")
    wc.status().changes shouldBe Seq(Change(".wvletignore", ChangeKind.Added))
    writer(root).putFiles("docs", Seq(upload("run.log", "theirs\n")))
    wc.pull().conflicts shouldBe Seq(Conflict("run.log", ConflictReason.Folder))
    read(dir, "run.log") shouldBe "mine\n"
  }

  // Runs on macOS and Windows; other file systems keep the two names apart
  private def onlyWhereCaseIsIgnored(): Unit =
    if !LocalNames.ignoresCaseAt(folder()) then
      skip("The file system tells names that differ only in case apart")

  test("should find the paths that differ only in case, also those of folders") {
    LocalNames.clashes(Seq("A.md", "a.md", "b.md")) shouldBe Seq("A.md" -> "a.md")
    LocalNames.clashes(Seq("Docs/a.md", "Docs/b.md", "docs/c.md", "docs/d.md")) shouldBe
      Seq("Docs/a.md" -> "docs/c.md", "Docs/a.md" -> "docs/d.md")
    LocalNames.clashes(Seq("x/Docs", "x/docs/a.md")) shouldBe Seq("x/Docs" -> "x/docs/a.md")
    LocalNames.clashes(Seq("a/b.md", "b/a.md", "a/a.md")) shouldBe Nil
  }

  test("should refuse to clone paths that differ only in case, where the folder can't hold both") {
    onlyWhereCaseIsIgnored()
    Seq("A.md" -> "a.md", "Notes/c.md" -> "notes/b.md").foreach { (added, existing) =>
      val root = database()
      val dir  = folder() / "new/wc"
      writer(root).putFiles("docs", Seq(upload(added, "other\n")), None)
      Seq(false, true).foreach { lazyFiles =>
        val e = intercept[WvletLangException](
          WorkingCopy.clone(root, "docs", dir, lazyFiles = lazyFiles)
        )
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
        e.getMessage shouldContain s"${added} and ${existing}"
        FileSystem.exists(dir.parent.get) shouldBe false
      }
    }
  }

  test("should report a pulled path that differs only in case from a local one as a conflict") {
    onlyWhereCaseIsIgnored()
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    writer(root).putFiles(
      "docs",
      Seq(upload("A.md", "other\n"), upload("Notes/c.md", "c\n"), upload("new/d.md", "d\n")),
      None
    )
    wc.pull().conflicts shouldBe
      Seq(Conflict("A.md", ConflictReason.Folder), Conflict("Notes/c.md", ConflictReason.Folder))
    read(dir, "a.md") shouldBe "one\ntwo\nthree\nfour\nfive\n"
    read(dir, "new/d.md") shouldBe "d\n"
    FileSystem.exists(dir / "notes/c.md") shouldBe false
    intercept[WvletLangException](wc.commit(None)).statusCode shouldBe StatusCode.COMMIT_CONFLICT
    // Theirs would replace the other file
    intercept[WvletLangException](wc.resolve(Seq("A.md"), theirs = true)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    read(dir, "a.md") shouldBe "one\ntwo\nthree\nfour\nfive\n"
    // Once the local names are changed, the branch's files have room
    FileSystem.writeString(dir / "a2.md", read(dir, "a.md"))
    FileSystem.delete(dir / "a.md")
    FileSystem.createDirectoryIfNotExists(dir / "notes2")
    FileSystem.writeString(dir / "notes2/b.md", read(dir, "notes/b.md"))
    FileSystem.delete(dir / "notes/b.md")
    FileSystem.delete(dir / "notes")
    wc.resolve(Seq("A.md", "Notes/c.md"), theirs = true)
    wc.commit(None)
    headText(root, "A.md") shouldBe "other\n"
    headText(root, "Notes/c.md") shouldBe "c\n"
    headText(root, "a2.md") shouldBe "one\ntwo\nthree\nfour\nfive\n"
    wc.status().changes shouldBe Nil
  }

  test("should keep both files when a name and its deletion differ only in case") {
    onlyWhereCaseIsIgnored()
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, "a.md", "mine\n")
    val w = writer(root)
    w.removeFiles("docs", Seq("a.md"), None)
    w.putFiles("docs", Seq(upload("A.md", "theirs\n")), None)
    wc.pull().conflicts shouldBe
      Seq(Conflict("A.md", ConflictReason.Folder), Conflict("a.md", ConflictReason.Deleted))
    FileSystem.writeString(dir / "mine.md", read(dir, "a.md"))
    FileSystem.delete(dir / "a.md")
    // One at a time, the second finds the first's file under its own name
    wc.resolve(Seq("A.md"), theirs = true)
    wc.resolve(Seq("a.md"), theirs = true)
    read(dir, "A.md") shouldBe "theirs\n"
    wc.status().changes shouldBe Seq(Change("mine.md", ChangeKind.Added))
  }

  test("should leave out a large file next to a name that differs only in case") {
    onlyWhereCaseIsIgnored()
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir, lazyFiles = true)
    val big  = Array.fill[Byte](LogWorkspaces.PackThreshold.toInt)(7)
    writer(root).putFiles("docs", Seq(Upload("A.md", big)), None)
    wc.pull().conflicts shouldBe Nil
    wc.status().changes shouldBe Nil
    Seq(() => wc.fetch(), () => wc.read("A.md")).foreach { get =>
      val e = intercept[WvletLangException](get())
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "A.md"
    }
    FileSystem.delete(dir / "a.md")
    wc.fetch() shouldBe Seq("A.md")
    wc.read("A.md").length shouldBe big.length
  }

  test("should go on following the branch in a read-only folder") {
    onlyWhereCaseIsIgnored()
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir, readOnly = true)
    writer(root).putFiles("docs", Seq(upload("Notes/c.md", "c\n")), None)
    wc.pull().conflicts shouldBe Nil
    read(dir, "Notes/c.md") shouldBe "c\n"
    writer(root).putFiles("docs", Seq(upload("d.md", "d\n")), None)
    wc.pull().conflicts shouldBe Nil
    read(dir, "d.md") shouldBe "d\n"
  }

  test("should follow a rename on the branch that only changes the case") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    val w    = writer(root)
    w.removeFiles("docs", Seq("notes/b.md"), None)
    w.putFiles("docs", Seq(upload("Notes/b.md", "# B\n"), upload("Notes/c.md", "c\n")), None)
    wc.pull().conflicts shouldBe Nil
    FileSystem.list(dir).map(_.fileName).toSet shouldBe Set("a.md", "img.png", "Notes")
    wc.status().changes shouldBe Nil
  }

  test("should ignore untracked files that .wvletignore names, but not tracked ones") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, ".wvletignore", "# outputs\nbuild/\n*.md\n!keep.md\n")
    FileSystem.createDirectoryIfNotExists(dir / "build")
    write(dir, "build/out.txt", "x")
    write(dir, "skip.md", "x")
    write(dir, "keep.md", "x")
    write(dir, "a.md", "changed\n")
    FileSystem.createDirectoryIfNotExists(dir / ".git")
    write(dir, ".git/HEAD", "x")
    wc.status().changes.map(_.path) shouldBe Seq(".wvletignore", "a.md", "keep.md")
  }

  test("should notice an edit that keeps a file's size right after a clone") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, "notes/b.md", "# C\n")
    wc.status().changes shouldBe Seq(Change("notes/b.md", ChangeKind.Modified))
  }

  // Puts a file without the checks of this version's writers, as an older one could
  private def putUnchecked(root: String, path: String, text: String): Unit =
    val w     = writer(root)
    val c     = w.catalog
    val id    = w.workspaceIdAt("docs", c.head).get
    val bytes = text.getBytes(StandardCharsets.UTF_8)
    val tx    = ULID.newULIDString
    val file  = s"workspaces/test/${tx}-0"
    write(IOPath.parse(root), file, text)
    val entry = WorkspaceEntry(file, bytes.length, LogFiles.checksum(bytes), Encoding.sha256(bytes))
    val put   = c.transaction(Seq(CatalogOp.PutFiles(id, Seq(path -> entry))), Nil, txId = tx)
    c.commitAll(Seq(put)).head shouldMatch { case _: wvlet.lang.lstore.CommitResult.Committed =>
    }

  private val reservedPaths = Seq(
    ".wvlet/workspace.json",
    ".WVLET/index.json",
    ".git/config",
    ".Git/config",
    "notes/.git/config",
    "notes/.wvlet/workspace.json",
    ".git",
    ".git./config",
    ".git /config",
    ".git . /config",
    "git~1/config",
    ".git::$INDEX_ALLOCATION/config",
    ".g\u200cit/config",
    ".git\\config",
    "notes\\.git\\config",
    "..\\wv-escaped.md",
    "C:wv-escaped.md"
  )

  test("should never write the metadata of git or of a working copy into the folder") {
    val root = database()
    reservedPaths
      .filter(_ != ".git")
      .take(6)
      .foreach(p => putUnchecked(root, p, "[core]\n\tfsmonitor = echo\n"))
    val dir           = folder()
    val wc            = WorkingCopy.clone(root, "docs", dir)
    def check(): Unit =
      FileSystem.exists(dir / ".git") shouldBe false
      FileSystem.exists(dir / "notes/.git") shouldBe false
      FileSystem.exists(dir / "notes/.wvlet") shouldBe false
      FileSystem.readString(dir / ".wvlet/workspace.json") shouldNotContain "fsmonitor"
      FileSystem.exists(IOPath.parse("C:wv-escaped.md")) shouldBe false
      WorkingCopy.open(dir).status().changes shouldBe Nil
    check()
    // No version commits a path with a backslash
    reservedPaths
      .drop(7)
      .filterNot(_.contains('\\'))
      .foreach(p => putUnchecked(root, p, "fsmonitor"))
    putUnchecked(root, "c.md", "C\n")
    wc.pull()
    read(dir, "c.md") shouldBe "C\n"
    check()
    FileSystem.list(dir, ListOptions(includeHidden = true)).map(_.fileName).sorted shouldBe
      Seq(".wvlet", "a.md", "c.md", "img.png", "notes")
  }

  test("should never write a file named .git, which points git to another repository") {
    val root = database()
    putUnchecked(root, ".git", "gitdir: elsewhere\n")
    val dir = folder()
    val wc  = WorkingCopy.clone(root, "docs", dir)
    FileSystem.exists(dir / ".git") shouldBe false
    putUnchecked(root, ".git", "gitdir: another\n")
    putUnchecked(root, "c.md", "C\n")
    wc.pull()
    read(dir, "c.md") shouldBe "C\n"
    FileSystem.exists(dir / ".git") shouldBe false
  }

  test("should refuse to put a file at the metadata of git or of a working copy") {
    val root = database()
    val w    = writer(root)
    for path <- reservedPaths do
      intercept[WvletLangException](w.putFiles("docs", Seq(upload(path, "x")))).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    // Names that only look alike are fine
    val fine = Seq(".gitignore", ".github/ci.yml", ".gitattributes", "git/config", "x.git/a")
    w.putFiles("docs", fine.map(upload(_, "x")))
    val dir = folder()
    WorkingCopy.clone(root, "docs", dir)
    fine.foreach(p => read(dir, p) shouldBe "x")
    // One that an older version put can be removed
    putUnchecked(root, ".git/config", "x")
    writer(root).removeFiles("docs", Seq(".git/config")).isDefined shouldBe true
  }

  test("should leave a repository inside the folder out of its commits") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, ".git/config", "[core]\n")
    write(dir, "notes/.git/config", "[core]\n")
    wc.status().changes shouldBe Nil
  }

  test("should not delete from the workspace the metadata that an older clone tracks") {
    val root = database()
    putUnchecked(root, ".git/config", "x")
    val dir = folder()
    WorkingCopy.clone(root, "docs", dir)
    // The index of a clone that an older version made names the file
    val index = FileSystem.readString(dir / ".wvlet/index.json")
    FileSystem.writeString(
      dir / ".wvlet/index.json",
      index.replace("\"path\":\"a.md\"", "\"path\":\".git/config\"")
    )
    WorkingCopy.open(dir).status().changes shouldBe Seq(Change("a.md", ChangeKind.Added))
  }

  test("should switch branches only without local changes") {
    val root = database()
    val w    = writer(root)
    w.catalog.createBranch("exp")
    w.useBranch("exp")
    w.putFiles("docs", Seq(upload("exp.md", "exp\n")))
    w.removeFiles("docs", Seq("img.png"))
    val dir = folder()
    val wc  = WorkingCopy.clone(root, "docs", dir)
    write(dir, "a.md", "edit\n")
    intercept[WvletLangException](wc.checkout("exp")).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    write(dir, "a.md", "one\ntwo\nthree\nfour\nfive\n")
    val r = wc.checkout("exp")
    r.updated shouldBe Seq("img.png", "exp.md")
    wc.branch shouldBe "exp"
    read(dir, "exp.md") shouldBe "exp\n"
    FileSystem.exists(dir / "img.png") shouldBe false
    write(dir, "a.md", "on exp\n")
    wc.commit(Some("exp edit")).version.isDefined shouldBe true
    val main = writer(root)
    String(main.readFile("docs", "a.md", main.catalog.head)._2, StandardCharsets.UTF_8) shouldBe
      "one\ntwo\nthree\nfour\nfive\n"
    WorkingCopy.open(dir).branch shouldBe "exp"
  }

  test("should refuse a folder whose branch was dropped and created again") {
    val root = database()
    val w    = writer(root)
    w.catalog.createBranch("exp")
    val dir = folder()
    WorkingCopy.clone(root, "docs", dir, branch = "exp")
    w.catalog.dropBranch("exp")
    w.catalog.createBranch("exp")
    val e = intercept[WvletLangException](WorkingCopy.open(dir).pull())
    e.getMessage shouldContain "clone it again"
  }

  private def rows(t: wvlet.lang.engine.catalog.MemTable): Int =
    t.scan(wvlet.lang.engine.catalog.ScanSpec()).toSeq.map(_.size).sum

  test("should start a branch at the folder's version and commit local edits to it") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, "a.md", "edit\n")
    writer(root).putFiles("docs", Seq(upload("later.md", "later\n")))
    wc.startBranch("exp")
    wc.branch shouldBe "exp"
    wc.base shouldBe 2
    wc.commit(Some("on exp")).version.isDefined shouldBe true
    headText(root, "a.md") shouldBe "one\ntwo\nthree\nfour\nfive\n"
    val exp = writer(root)
    exp.useBranch("exp")
    String(exp.readFile("docs", "a.md", exp.catalog.head)._2, StandardCharsets.UTF_8) shouldBe
      "edit\n"
    exp
      .catalog
      .at(exp.catalog.head)
      .entry(exp.workspaceIdAt("docs", exp.catalog.head).get, "later.md") shouldBe None
    WorkingCopy.open(dir).branch shouldBe "exp"
    intercept[WvletLangException](wc.startBranch("exp")).getMessage shouldContain "exp"
  }

  test("should merge a branch into the folder's branch and pull the result") {
    val root = database()
    val w    = writer(root)
    w.catalog.createBranch("exp")
    w.useBranch("exp")
    w.putFiles("docs", Seq(upload("exp.md", "exp\n"), upload("a.md", "one\ntwo\nthree\nfour\n5\n")))
    val dir = folder()
    val wc  = WorkingCopy.clone(root, "docs", dir)
    write(dir, "a.md", "1\ntwo\nthree\nfour\nfive\n")
    val (o, pulled) = wc.merge("exp", Some("take exp"))
    o shouldMatch { case _: StagedMerges.Outcome.Merged =>
    }
    pulled.get.merged shouldBe Seq("a.md")
    read(dir, "exp.md") shouldBe "exp\n"
    read(dir, "a.md") shouldBe "1\ntwo\nthree\nfour\n5\n"
    headText(root, "exp.md") shouldBe "exp\n"
    wc.merge("exp", None)._1 shouldBe StagedMerges.Outcome.UpToDate
    wc.commit(Some("mine")).version.isDefined shouldBe true
    headText(root, "a.md") shouldBe "1\ntwo\nthree\nfour\n5\n"
  }

  test("should list the commits of the folder's branch, or of one path") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    write(dir, "notes/b.md", "# B2\n")
    wc.commit(Some("b"))
    write(dir, "a.md", "a\n")
    wc.commit(Some("a"))
    rows(wc.log(None)) shouldBe 3
    rows(wc.log(Some("notes"))) shouldBe 2
    rows(wc.log(Some("notes/b.md"))) shouldBe 2
    rows(wc.log(Some("note"))) shouldBe 0
    rows(wc.log(Some("a.md"))) shouldBe 2
    rows(wc.log(Some("./notes/"))) shouldBe 2
    rows(wc.log(Some("."))) shouldBe 3
  }

  test("should commit a renamed or copied file by naming the object it already has") {
    val root   = database()
    val dir    = folder()
    val wc     = WorkingCopy.clone(root, "docs", dir)
    val w      = writer(root)
    val id     = w.workspaceIdAt("docs", w.catalog.head).get
    val before = w.catalog.at(w.catalog.head).entry(id, "notes/b.md").get
    write(dir, "c.md", "# B\n")
    write(dir, "d.md", "# B\n")
    FileSystem.delete(dir / "notes/b.md")
    write(dir, "e.md", "new\n")
    val v     = wc.commit(Some("rename")).version.get
    val after = writer(root).catalog.at(v)
    after.entry(id, "c.md").get.objectPath shouldBe before.objectPath
    after.entry(id, "d.md").get.objectPath shouldBe before.objectPath
    after.entry(id, "c.md").get.contentType shouldBe Some("text/markdown")
    (after.entry(id, "e.md").get.objectPath == before.objectPath) shouldBe false
    after.entry(id, "notes/b.md") shouldBe None
    headText(root, "c.md") shouldBe "# B\n"
    WorkingCopy.open(dir).status().changes shouldBe Nil
  }

  test("should upload a renamed file's bytes when another writer removed the original") {
    val root = database()
    val dir  = folder()
    val wc   = WorkingCopy.clone(root, "docs", dir)
    val w    = writer(root)
    val id   = w.workspaceIdAt("docs", w.catalog.head).get
    val old  = w.catalog.at(w.catalog.head).entry(id, "img.png").get.objectPath
    w.removeFiles("docs", Seq("img.png"))
    FileSystem.writeBytes(dir / "pic.png", Array[Byte](1, 2, 3))
    val v = wc.commit(None).version.get
    (writer(root).catalog.at(v).entry(id, "pic.png").get.objectPath == old) shouldBe false
  }

end WorkingCopyTest

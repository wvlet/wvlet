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
import wvlet.lang.engine.catalog.MemTable
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

class LogWorkspacesTest extends UniTest:
  private def warehouse(): LogWarehouse =
    val w = new LogWarehouse("memory", LogCatalog.create(MemoryLogStorage()))
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.refresh()
    w

  private def text(path: String, s: String): Upload = Upload(
    path,
    s.getBytes(StandardCharsets.UTF_8)
  )

  // The rows of a table
  private def rows(t: MemTable): Seq[Seq[Any]] = t
    .scan(ScanSpec())
    .toSeq
    .flatMap(b => (0 until b.size).map(r => b.row(r).toSeq))

  private def column(t: MemTable, name: String): Seq[Any] =
    val i = t.schema.names.indexOf(name)
    rows(t).map(_(i))

  test("should put, list, and read files") {
    val w = warehouse()
    val r = w.putFiles("docs", Seq(text("a.md", "# A"), text("notes/b.json", "{}")), Some("Add"))
    r.version shouldBe Some(w.catalog.head)
    r.written shouldBe Seq("a.md", "notes/b.json")
    w.refresh()
    val files = w.workspaceFiles("docs", w.pinnedSeq, None, "docs")
    column(files, "path") shouldBe Seq("a.md", "notes/b.json")
    column(files, "content_type") shouldBe Seq("text/markdown", "application/json")
    column(files, "version") shouldBe Seq(r.version.get, r.version.get)
    column(w.workspaceFiles("docs", w.pinnedSeq, Some("**/*.json"), "docs"), "path") shouldBe
      Seq("notes/b.json")
    val (e, bytes) = w.readFile("docs", "a.md", w.pinnedSeq)
    String(bytes, StandardCharsets.UTF_8) shouldBe "# A"
    e.sha256 shouldBe wvlet.lang.engine.expr.Encoding.sha256("# A")
    w.catalog.latest.entries(w.catalog.latest.tableId("docs").get).size shouldBe 2
  }

  test("should skip files whose content is unchanged") {
    val w     = warehouse()
    val first = w.putFiles("docs", Seq(text("a.md", "x"), text("b.md", "y")))
    val again = w.putFiles("docs", Seq(text("a.md", "x"), text("b.md", "z")))
    again.unchanged shouldBe Seq("a.md")
    again.written shouldBe Seq("b.md")
    val none = w.putFiles("docs", Seq(text("a.md", "x")))
    none.version shouldBe None
    w.catalog.head shouldBe again.version.get
    first.version.get < again.version.get shouldBe true
  }

  test("should remove paths and folders") {
    val w = warehouse()
    w.putFiles("docs", Seq(text("a.md", "a"), text("d/x", "x"), text("d/y", "y")))
    w.removeFiles("docs", Seq("d/"), Some("Clean up"))
    w.refresh()
    column(w.workspaceFiles("docs", w.pinnedSeq, None, "docs"), "path") shouldBe Seq("a.md")
    intercept[WvletLangException] {
      w.removeFiles("docs", Seq("missing.md"))
    }.getMessage shouldContain "no entry"
    intercept[WvletLangException] {
      w.removeFiles("docs", Seq("../x"))
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should give path changes per transaction and net") {
    val w    = warehouse()
    val base = w.catalog.head
    w.putFiles("docs", Seq(text("a.md", "1"), text("b.md", "2")))
    w.putFiles("docs", Seq(text("a.md", "3")))
    w.removeFiles("docs", Seq("b.md"))
    val head = w.catalog.head
    val tx   = w.workspaceChanges("docs", base, head, net = false, "c")
    rows(tx).map(r => (r(0), r(8))) shouldBe
      Seq(("a.md", "add"), ("b.md", "add"), ("a.md", "modify"), ("b.md", "delete"))
    column(tx, "_version") shouldBe Seq(base + 1, base + 1, base + 2, base + 3)
    val net = w.workspaceChanges("docs", base, head, net = true, "c")
    rows(net).map(r => (r(0), r(8))) shouldBe Seq(("a.md", "add"))
    column(net, "new_sha256") shouldBe Seq(wvlet.lang.engine.expr.Encoding.sha256("3"))
    rows(w.workspaceChanges("docs", base + 1, head, net = true, "c")).map(r =>
      (r(0), r(8))
    ) shouldBe Seq(("a.md", "modify"), ("b.md", "delete"))
  }

  test("should take each change against the earlier ones of its transaction") {
    val w    = warehouse()
    val base = w.catalog.head
    w.putFiles("docs", Seq(text("d/x", "1"), text("e", "2")))
    w.beginTransaction()
    w.putFiles("docs", Seq(text("d/y", "3"), text("e", "4")))
    w.removeFiles("docs", Seq("d/"))
    w.putFiles("docs", Seq(text("d/x", "1")))
    w.endTransaction(publish = true)
    val head = w.catalog.head
    rows(w.workspaceChanges("docs", base + 1, head, net = false, "c")).map(r =>
      (r(0), r(8))
    ) shouldBe Seq(("e", "modify"))
    w.putFiles("docs", Seq(text("e", "4")), Some("Nothing")).version shouldBe None
    w.catalog.head shouldBe head
  }

  test("should list the commits of a path from the batches that changed it") {
    val storage = MemoryLogStorage()
    val w       = new LogWarehouse("memory", LogCatalog.create(storage))
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.putFiles("docs", Seq(text("d/x.md", "1"), text("d-y.md", "2"), text("e.md", "3")), Some("c1"))
    w.putFiles("docs", Seq(text("e.md", "4")), Some("c2"))
    w.compactNow()
    w.removeFiles("docs", Seq("d/"), Some("c3"))
    w.putFiles("docs", Seq(text("d", "5")), Some("c4"))
    w.putFiles("docs", Seq(text("d", "5")), Some("same")).version shouldBe None
    // From a root and the batches after it, as from the whole log
    for r <- Seq(w, new LogWarehouse("memory", LogCatalog.open(storage))) do
      def messages(path: String) = column(r.workspaceLog("docs", "l", Some(path)), "message")
      messages("d") shouldBe Seq("c4", "c3", "c1")
      messages("d/x.md") shouldBe Seq("c3", "c1")
      messages("d-y.md") shouldBe Seq("c1")
      messages("e.md") shouldBe Seq("c2", "c1")
      messages("missing") shouldBe Nil
      messages("/") shouldBe Seq("c4", "c3", "c2", "c1")
  }

  test("should give the full diff and folder changes from the batches of a range") {
    val w    = warehouse()
    val rand = scala.util.Random(7)
    val docs = w.catalog.latest.tableId("docs").get
    val base = w.catalog.head
    val live = collection.mutable.Set.empty[String]
    for i <- 0 until 60 do
      val path = s"${"abc" (rand.nextInt(3))}/${rand.nextInt(4)}.md"
      rand.nextInt(6) match
        case 0 if live.exists(_.startsWith("a/")) =>
          w.removeFiles("docs", Seq("a/"))
          live.filterInPlace(!_.startsWith("a/"))
        case 1 if live.contains(path) =>
          w.removeFiles("docs", Seq(path))
          live -= path
        case 2 =>
          w.beginTransaction()
          w.putFiles("docs", Seq(text(path, s"${i}")))
          w.putFiles("docs", Seq(text("b/x.md", s"${i}")))
          w.endTransaction(publish = true)
          live ++= Seq(path, "b/x.md")
        case _ =>
          w.putFiles("docs", Seq(text(path, s"${i % 3}")))
          live += path
    val c    = w.catalog
    val head = c.head
    for
      from <- base to head
      to   <- from to head
    do
      LogWorkspaces.netChanges(c, docs, from, to) shouldBe
        LogWorkspaces.diff(c.at(from).entries(docs), c.at(to).entries(docs))
    val all = LogWorkspaces.txChanges(c.at(base), docs, LogChangesets.read(c, base, head))
    for folder <- Seq("a/", "b/", "c/") do
      LogWorkspaces.changesAt(c, docs, (base + 1 to head), folder) shouldBe
        all.filter(_.path.startsWith(folder))
  }

  test("should count workspace puts and deletes toward compaction") {
    val w = new LogWarehouse("memory", LogCatalog.create(MemoryLogStorage()), compactionBytes = 200)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.putFiles("docs", Seq(text("a.md", "1")))
    w.catalog.inlineBytes > 0 shouldBe true
    w.compactIfDue() shouldBe None
    w.putFiles("docs", (0 until 5).map(i => text(s"f${i}.md", s"${i}")))
    w.compactIfDue().map(_.seq) shouldBe Some(w.catalog.head)
    w.catalog.inlineBytes shouldBe 0L
    w.removeFiles("docs", Seq("a.md"))
    w.catalog.inlineBytes > 0 shouldBe true
  }

  test("should find a workspace whatever the case of its name") {
    val w = warehouse()
    w.isWorkspace("DOCS") shouldBe true
    intercept[WvletLangException] {
      w.createWorkspace("Docs", Map.empty, ifNotExists = false)
    }.statusCode shouldBe StatusCode.TABLE_ALREADY_EXISTS
  }

  test("should list workspace commits and files as system relations") {
    val w = warehouse()
    w.putFiles("docs", Seq(text("a.md", "1"), text("b.md", "2")), Some("First"))
    w.removeFiles("docs", Seq("b.md"), Some("Second"))
    w.refresh()
    val log = w.systemTable("workspace_log", w.pinnedSeq, "system.workspace_log").get
    column(log, "message") shouldBe Seq("Second", "First")
    column(log, "added") shouldBe Seq(0L, 2L)
    column(log, "deleted") shouldBe Seq(1L, 0L)
    val files = w.systemTable("workspace_files", w.pinnedSeq, "system.workspace_files").get
    rows(files).map(r => (r(0), r(1))) shouldBe Seq(("docs", "a.md"))
  }

  test("should share names with tables and drop workspaces") {
    val w = warehouse()
    intercept[WvletLangException] {
      w.createWorkspace("docs", Map.empty, ifNotExists = false)
    }.statusCode shouldBe StatusCode.TABLE_ALREADY_EXISTS
    w.createWorkspace("docs", Map.empty, ifNotExists = true)
    w.isWorkspace("docs") shouldBe true
    w.dropWorkspace("docs", ifExists = false)
    w.refresh()
    w.isWorkspace("docs") shouldBe false
    w.dropWorkspace("docs", ifExists = true)
    intercept[WvletLangException] {
      w.putFiles("docs", Seq(text("a.md", "1")))
    }.statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

  test("should find the files of a glob in the folder that it names") {
    val dir = FileSystem.createTempDirectory("wv-put")
    FileSystem.writeString(IOPath.parse(s"${dir.path}/a.txt"), "a")
    FileSystem.createDirectory(IOPath.parse(s"${dir.path}/sub"))
    FileSystem.writeString(IOPath.parse(s"${dir.path}/sub/b.txt"), "b")
    FileSystem.createDirectory(IOPath.parse(s"${dir.path}/sub/deep"))
    FileSystem.writeString(IOPath.parse(s"${dir.path}/sub/deep/b.txt"), "b")
    def uploads(source: String): (String, Seq[String]) =
      var asked = ""
      val files = LogWorkspaces.localUploads(
        source,
        "",
        d =>
          asked = d
          dir.path
      )
      (asked, files.map(_.path))
    // The root folder, not the working folder
    uploads("/*.txt") shouldBe ("/", Seq("a.txt"))
    uploads("/x/*.txt") shouldBe ("/x/", Seq("a.txt"))
    uploads("*.txt") shouldBe (".", Seq("a.txt"))
    uploads("C:/*.txt") shouldBe ("C:/", Seq("a.txt"))
    uploads("/x/**.txt") shouldBe ("/x/", Seq("a.txt", "sub/b.txt", "sub/deep/b.txt"))
    uploads("/x/s*/b.txt") shouldBe ("/x/", Seq("sub/b.txt"))
    uploads("/x/s*/") shouldBe ("/x/", Seq("sub/b.txt", "sub/deep/b.txt"))
  }

  test("should match globs by path segment") {
    val md = LogWorkspaces.glob("**/*.md")
    Seq("a.md", "x/a.md", "x/y/a.md").forall(md) shouldBe true
    md("a.txt") shouldBe false
    val top = LogWorkspaces.glob("*.md")
    top("a.md") shouldBe true
    top("x/a.md") shouldBe false
    val folder = LogWorkspaces.glob("runs/")
    folder("runs/1/out.json") shouldBe true
    folder("runsx") shouldBe false
    LogWorkspaces.glob("a?.md")("ab.md") shouldBe true
    LogWorkspaces.glob("a.md")("aXmd") shouldBe false
    val emoji = LogWorkspaces.glob("notes/😀*.md")
    emoji("notes/😀a.md") shouldBe true
    emoji("notes/😁a.md") shouldBe false
    LogWorkspaces.glob("notes/?.md")("notes/😀.md") shouldBe true
  }

end LogWorkspacesTest

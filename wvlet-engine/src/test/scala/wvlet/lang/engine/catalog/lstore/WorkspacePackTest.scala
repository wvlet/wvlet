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

import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import scala.collection.mutable.ArrayBuffer

class WorkspacePackTest extends UniTest:
  private val base = s"target/workspace-pack/${System.nanoTime()}"
  private var n    = 0

  private def database(): String =
    n += 1
    val root = s"${base}/db${n}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
    LogWarehouse(root).createWorkspace("docs", Map.empty, ifNotExists = false)
    root

  private def writer(root: String): LogWarehouse = new LogWarehouse(root, LogWarehouse.open(root))

  private def text(i: Int, v: Int = 0): String = s"file ${i} version ${v}\n"

  private def upload(path: String, s: String): Upload = Upload(
    path,
    s.getBytes(StandardCharsets.UTF_8)
  )

  // Every object under the database's workspaces/ folder
  private def objects(root: String): Seq[String] =
    val out                   = Seq.newBuilder[String]
    def walk(p: IOPath): Unit = FileSystem
      .list(p, ListOptions(includeHidden = true))
      .foreach { c =>
        if FileSystem.isDirectory(c) then
          walk(c)
        else
          out += c.path
      }
    val ws = IOPath.parse(s"${root}/workspaces")
    if FileSystem.isDirectory(ws) then
      walk(ws)
    out.result()

  private def headEntries(root: String): Map[String, WorkspaceEntry] =
    val w  = writer(root)
    val id = w.workspaceIdAt("docs", w.catalog.head).get
    w.catalog.latest.entries(id).toMap

  private def headText(root: String, path: String): String =
    val w = writer(root)
    String(w.readFile("docs", path, w.catalog.head)._2, StandardCharsets.UTF_8)

  test("should pack the small files of one commit into one object") {
    val root  = database()
    val big   = Array.fill[Byte](300 * 1024)(7)
    val files = (0 until 1000).map(i => upload(f"src/f${i}%04d.txt", text(i))) :+
      Upload("model.bin", big)
    writer(root).putFiles("docs", files, Some("import"))
    // One pack for the 1000 small files, and one object for the large one
    objects(root).size shouldBe 2
    val entries = headEntries(root)
    entries("src/f0042.txt").offset.isDefined shouldBe true
    entries("model.bin").offset shouldBe None
    headText(root, "src/f0042.txt") shouldBe text(42)
    writer(root).readFile("docs", "model.bin", writer(root).catalog.head)._2.toSeq shouldBe
      big.toSeq
    // A clone reads each object once and gets every file
    val dir = IOPath.parse(s"${base}/clone${n}")
    WorkingCopy.clone(root, "docs", dir)
    FileSystem.readString(dir / "src/f0999.txt") shouldBe text(999)
    writer(root).checkNow().ok shouldBe true
  }

  test("should give a lone small file an object of its own") {
    val root = database()
    writer(root).putFiles("docs", Seq(upload("a.md", "a\n")))
    headEntries(root)("a.md").offset shouldBe None
    headText(root, "a.md") shouldBe "a\n"
  }

  test("should repack mostly dead packs and keep every file's contents") {
    val root = database()
    val w    = writer(root)
    w.putFiles("docs", (0 until 100).map(i => upload(s"f${i}.txt", text(i))))
    // 80 of the 100 files change, so the first pack holds 20 live files
    w.putFiles("docs", (0 until 80).map(i => upload(s"f${i}.txt", text(i, 1))))
    val before = headEntries(root)
    val r      = writer(root).repack("docs")
    r.version.isDefined shouldBe true
    r.objects shouldBe 1
    r.entries shouldBe 20
    val after = headEntries(root)
    after.keySet shouldBe before.keySet
    after.foreach { (p, e) =>
      e.sha256 shouldBe before(p).sha256
    }
    (after("f90.txt").objectPath == before("f90.txt").objectPath) shouldBe false
    after("f10.txt") shouldBe before("f10.txt")
    headText(root, "f90.txt") shouldBe text(90)
    headText(root, "f10.txt") shouldBe text(10, 1)
    writer(root).checkNow().ok shouldBe true
    // Nothing is left to repack
    writer(root).repack("docs").version shouldBe None
  }

  test("should repack lone small objects into one pack") {
    val root = database()
    val w    = writer(root)
    (0 until 5).foreach(i => w.putFiles("docs", Seq(upload(s"f${i}.txt", text(i)))))
    objects(root).size shouldBe 5
    val r = writer(root).repack("docs")
    r.objects shouldBe 5
    headEntries(root).values.map(_.objectPath).toSet.size shouldBe 1
    (0 until 5).foreach(i => headText(root, s"f${i}.txt") shouldBe text(i))
  }

  test("should refuse to repack a workspace that keeps every version") {
    val root = database()
    val w    = writer(root)
    w.setRetention(Some(w.keyOfArg("docs")), Some(Double.PositiveInfinity), None, None)
    (0 until 2).foreach(i => w.putFiles("docs", Seq(upload(s"f${i}.txt", text(i)))))
    intercept[wvlet.lang.api.WvletLangException](writer(root).repack("docs"))
      .getMessage shouldContain "retention.days = inf"
  }

  test("should commit from a working copy after a repack moved its paths") {
    val root = database()
    val w    = writer(root)
    w.putFiles("docs", (0 until 10).map(i => upload(s"f${i}.txt", text(i))))
    val dir = IOPath.parse(s"${base}/wc-repack${n}")
    val wc  = WorkingCopy.clone(root, "docs", dir)
    w.putFiles("docs", (0 until 8).map(i => upload(s"f${i}.txt", text(i, 1))))
    writer(root).repack("docs").entries shouldBe 2
    // f9 moved to a new pack with the same contents; the local edit of it still commits
    FileSystem.writeString(dir / "f9.txt", "edited\n")
    val r = wc.commit(Some("edit"))
    r.version.isDefined shouldBe true
    headText(root, "f9.txt") shouldBe "edited\n"
    FileSystem.readString(dir / "f0.txt") shouldBe text(0, 1)
    wc.status().changes shouldBe Nil
  }

  test("should not take its own commit that landed before a crash for a conflict") {
    val root = database()
    writer(root).putFiles("docs", Seq(upload("a.md", "a\n"), upload("b.md", "b\n")))
    val dir   = IOPath.parse(s"${base}/wc-crash${n}")
    val wc    = WorkingCopy.clone(root, "docs", dir)
    val index = FileSystem.readString(dir / ".wvlet/index.json")
    FileSystem.writeString(dir / "a.md", "a2\n")
    wc.commit(Some("edit")).version.isDefined shouldBe true
    // The process died before index.json recorded the commit
    FileSystem.writeString(dir / ".wvlet/index.json", index)
    val reopened = WorkingCopy.open(dir)
    reopened.status().changes.map(_.path) shouldBe Seq("a.md")
    reopened.commit(None).version shouldBe None
    reopened.status().changes shouldBe Nil
    reopened.base shouldBe writer(root).catalog.head
  }

  test("should not take its own landed delete for a conflict") {
    val root = database()
    writer(root).putFiles("docs", Seq(upload("a.md", "a\n"), upload("b.md", "b\n")))
    val dir   = IOPath.parse(s"${base}/wc-del${n}")
    val wc    = WorkingCopy.clone(root, "docs", dir)
    val index = FileSystem.readString(dir / ".wvlet/index.json")
    FileSystem.delete(dir / "a.md")
    wc.commit(Some("rm")).version.isDefined shouldBe true
    FileSystem.writeString(dir / ".wvlet/index.json", index)
    val reopened = WorkingCopy.open(dir)
    reopened.commit(None).version shouldBe None
    reopened.status().changes shouldBe Nil
  }

  test("should read an empty packed file and a few files of a large pack") {
    val root                    = database()
    val w                       = writer(root)
    def content(i: Int): String = f"${i}%03d" * 400
    w.putFiles(
      "docs",
      Seq(upload("empty.txt", "")) ++ (0 until 200).map(i => upload(f"f${i}%03d.txt", content(i)))
    )
    headEntries(root)("empty.txt").offset.isDefined shouldBe true
    headText(root, "empty.txt") shouldBe ""
    val es      = headEntries(root)
    val pack    = es("f000.txt").objectPath
    val storage = RecordingStorage()
    storage.put(pack, w.catalog.database.read(pack).get)
    def lengths(files: Int*): Seq[Long] =
      storage.lengths.clear()
      val entries = files.map(i => i -> es(f"f${i}%03d.txt"))
      val found   = LogWorkspaces.readEntries(storage, entries.map(_._2))
      entries.foreach((i, e) => String(found(e), StandardCharsets.UTF_8) shouldBe content(i))
      storage.lengths.toSeq
    // Two files far apart in one pack are read as two ranges, not the whole pack
    lengths(0, 199) shouldBe Seq(1200L, 1200L)
    lengths(0, 1) shouldBe Seq(2400L)
  }

  // Keeps the length of each read
  private class RecordingStorage extends MemoryLogStorage:
    val lengths = ArrayBuffer.empty[Long]

    override def read(path: String): Option[Array[Byte]] =
      val found = super.read(path)
      found.foreach(b => lengths += b.length.toLong)
      found

    override def readRange(path: String, offset: Long, length: Long): Option[Array[Byte]] =
      lengths += length
      super.read(path).map(_.slice(offset.toInt, (offset + length).toInt))

  test("should leave large files out of a lazy clone until they are fetched or read") {
    val root = database()
    val w    = writer(root)
    val big  = Array.fill[Byte](300 * 1024)(1)
    w.putFiles("docs", Seq(upload("a.md", "a\n"), Upload("model.bin", big)))
    val dir = IOPath.parse(s"${base}/wc-lazy${n}")
    val wc  = WorkingCopy.clone(root, "docs", dir, lazyFiles = true)
    FileSystem.readString(dir / "a.md") shouldBe "a\n"
    FileSystem.exists(dir / "model.bin") shouldBe false
    val st = wc.status()
    st.changes shouldBe Nil
    st.unfetched shouldBe Seq("model.bin")
    // A commit of other edits leaves the lazy file alone
    FileSystem.writeString(dir / "a.md", "a2\n")
    wc.commit(Some("edit")).version.isDefined shouldBe true
    FileSystem.exists(dir / "model.bin") shouldBe false
    // A change on the branch keeps the path lazy, at the new version
    val big2 = Array.fill[Byte](300 * 1024)(2)
    writer(root).putFiles("docs", Seq(Upload("model.bin", big2)))
    wc.pull()
    FileSystem.exists(dir / "model.bin") shouldBe false
    wc.status().changes shouldBe Nil
    // Reading fetches it at the folder's version
    wc.read("model.bin").toSeq shouldBe big2.toSeq
    FileSystem.isFile(dir / "model.bin") shouldBe true
    WorkingCopy.open(dir).status().unfetched shouldBe Nil
    // A large file new on the branch stays out too, and so does a fetched one the branch replaced
    writer(root).putFiles("docs", Seq(Upload("new.bin", big), Upload("model.bin", big)))
    val pulled = WorkingCopy.open(dir)
    pulled.pull()
    FileSystem.exists(dir / "new.bin") shouldBe false
    FileSystem.exists(dir / "model.bin") shouldBe false
    pulled.status().unfetched shouldBe Seq("model.bin", "new.bin")
    pulled.status().changes shouldBe Nil
  }

  test("should fetch lazy files by glob and commit a lazy path written locally") {
    val root = database()
    val big  = Array.fill[Byte](300 * 1024)(3)
    writer(root).putFiles("docs", Seq(Upload("m/a.bin", big), Upload("m/b.bin", big)))
    val dir = IOPath.parse(s"${base}/wc-fetch${n}")
    val wc  = WorkingCopy.clone(root, "docs", dir, lazyFiles = true)
    wc.fetch(Seq("m/a.*")) shouldBe Seq("m/a.bin")
    FileSystem.isFile(dir / "m/a.bin") shouldBe true
    WorkingCopy.open(dir).status().unfetched shouldBe Seq("m/b.bin")
    // Writing a file at a lazy path is a local edit
    FileSystem.writeString(dir / "m/b.bin", "small now")
    val wc2 = WorkingCopy.open(dir)
    wc2.status().changes.map(_.path) shouldBe Seq("m/b.bin")
    wc2.commit(Some("replace")).version.isDefined shouldBe true
    headText(root, "m/b.bin") shouldBe "small now"
  }

end WorkspacePackTest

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
import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.catalog.lstore.LogWorkspaces.Upload
import wvlet.lang.engine.catalog.lstore.WorkingCopy.ConflictReason
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

class WorkspaceMountTest extends UniTest:
  private val base = s"target/workspace-mount/${System.nanoTime()}"
  private var n    = 0

  private val quiet = 1000L

  private def database(): String =
    n += 1
    val root = s"${base}/db${n}"
    FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
    val w = LogWarehouse(root)
    w.createWorkspace("docs", Map.empty, ifNotExists = false)
    w.putFiles("docs", Seq(upload("a.md", "a\n"), upload("b.md", "b\n")), Some("first"))
    root

  private def upload(path: String, s: String): Upload = Upload(
    path,
    s.getBytes(StandardCharsets.UTF_8)
  )

  private def writer(root: String, branch: String = "main"): LogWarehouse =
    val w = new LogWarehouse(root, LogWarehouse.open(root))
    if branch != "main" then
      w.useBranch(branch)
    w

  private def headText(root: String, path: String, branch: String = "main"): String =
    val w = writer(root, branch)
    String(w.readFile("docs", path, w.catalog.head)._2, StandardCharsets.UTF_8)

  private def copyFolder(from: Path, to: Path): Unit =
    val paths = Files.walk(from)
    try paths.forEach(p => Files.copy(p, to.resolve(from.relativize(p))))
    finally paths.close()

  private def folder(): IOPath = IOPath.parse(s"${base}/mnt${n}-${System.nanoTime()}")

  private def mount(
      root: String,
      dir: IOPath,
      spec: WorkspaceMount.Spec => WorkspaceMount.Spec = identity
  ) = WorkspaceMount.open(
    spec(WorkspaceMount.Spec(root, "docs", dir)),
    WorkspaceMount.Options().withCheckpointMillis(quiet)
  )

  test("should checkpoint edits without a message, and on stop") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir)
    m.start()
    FileSystem.writeString(dir / "a.md", "a2\n")
    // Nothing is due before the quiet time; the rescan finds the edit even with no event
    val now = System.currentTimeMillis()
    m.tick(now).isEmpty shouldBe true
    val c = m.tick(now + quiet * 5).get
    c.commit.version.isDefined shouldBe true
    headText(root, "a.md") shouldBe "a2\n"
    FileSystem.writeString(dir / "c.md", "c\n")
    m.stop().get.commit.version.isDefined shouldBe true
    headText(root, "c.md") shouldBe "c\n"
    FileSystem.exists(dir / ".wvlet/mount.json") shouldBe false
  }

  test("should commit the edits a killed mount left when it mounts again") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir)
    m.start()
    FileSystem.writeString(dir / "b.md", "edited before the kill\n")
    m.abandon()
    val again = mount(root, dir)
    again.start().get.commit.version.isDefined shouldBe true
    headText(root, "b.md") shouldBe "edited before the kill\n"
    again.stop()
  }

  test("should refuse a second mount of one folder") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir)
    intercept[WvletLangException](mount(root, dir)).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    m.stop()
  }

  test("should park a conflicting checkpoint on a conflict branch instead of merging") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir)
    m.start()
    writer(root).putFiles("docs", Seq(upload("a.md", "theirs\n")))
    FileSystem.writeString(dir / "a.md", "ours\n")
    FileSystem.writeString(dir / "b.md", "b2\n")
    val c = m.checkpointNow(None).get
    c.parked.map(p => (p.path, p.branch)) shouldBe Seq(("a.md", Some("main_conflict_1")))
    // The other paths committed; the parked file keeps the local version, with no markers
    headText(root, "b.md") shouldBe "b2\n"
    headText(root, "a.md") shouldBe "theirs\n"
    FileSystem.readString(dir / "a.md") shouldBe "ours\n"
    headText(root, "a.md", "main_conflict_1") shouldBe "ours\n"
    m.copy.status().conflicts.map(_.reason) shouldBe Seq(ConflictReason.Parked)
    // Parked paths don't block a merge into the folder's branch
    m.copy.merge("main_conflict_1", None)._1.isInstanceOf[StagedMerges.Outcome.Conflicts] shouldBe
      true
    // Later checkpoints leave it out until it is resolved
    FileSystem.writeString(dir / "a.md", "ours, more\n")
    m.checkpointNow(None).get.commit.version shouldBe None
    m.copy.resolve(Seq("a.md"))
    m.checkpointNow(None).get.commit.version.isDefined shouldBe true
    headText(root, "a.md") shouldBe "ours, more\n"
    m.stop()
  }

  test("should run the resolver on each conflict, also when it left an earlier one open") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir)
    m.start()
    def conflict(path: String, resolver: String): WorkingCopy.Checkpoint =
      writer(root).putFiles("docs", Seq(upload(path, "theirs\n")))
      FileSystem.writeString(dir / path, "ours\n")
      m.copy.checkpoint(resolver = Some(resolver))
    conflict("a.md", "cat > /dev/null").parked.map(_.path) shouldBe Seq("a.md")
    conflict("b.md", "cat > /dev/null").parked.map(_.path) shouldBe Seq("b.md")
    val line = """{"workspace":"docs","path":"c.md","using":"ours"}"""
    // The conflict branch is merged into main, so theirs is the parked file
    val c = conflict("c.md", s"cat > /dev/null; echo '${line.replace("ours", "theirs")}'")
    (c.parked, c.settled) shouldBe (Nil, Seq("c.md"))
    headText(root, "c.md") shouldBe "ours\n"
    m.copy.status().conflicts.map(_.path) shouldBe Seq("a.md", "b.md")
    m.stop()
  }

  test("should lock a folder after an attempt failed") {
    val lock = folder() / "lock"
    // A folder at the path of the lock file
    FileSystem.createDirectory(lock)
    intercept[Exception](WorkingCopy.acquire(lock, waitMillis = 0))
    FileSystem.delete(lock)
    WorkingCopy.acquire(lock, waitMillis = 0)()
  }

  test("should mount a snapshot read-only") {
    val root = database()
    writer(root).createSnapshot("s1")
    writer(root).putFiles("docs", Seq(upload("a.md", "later\n")))
    val dir = folder()
    val m   = mount(root, dir, _.copy(snapshot = Some("s1")))
    m.start()
    m.mode shouldBe "pinned"
    FileSystem.readString(dir / "a.md") shouldBe "a\n"
    FileSystem.info(dir / "a.md").permissions.foreach(_.ownerWrite shouldBe false)
    intercept[WvletLangException](m.copy.commit(None)).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](m.copy.pull()).statusCode shouldBe StatusCode.INVALID_ARGUMENT
    m.stop()
    FileSystem.info(dir / "a.md").permissions.foreach(_.ownerWrite shouldBe true)
  }

  test("should refuse to mount a folder in another mode than it was mounted in") {
    val root = database()
    writer(root).createSnapshot("s1")
    val dir = folder()
    mount(root, dir).stop()
    intercept[WvletLangException](mount(root, dir, _.copy(readOnly = true)))
      .getMessage shouldContain "a read-write working copy"
    intercept[WvletLangException](mount(root, dir, _.copy(at = Some(1L)))).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
    val pinned = folder()
    mount(root, pinned, _.copy(snapshot = Some("s1"))).stop()
    mount(root, pinned, _.copy(snapshot = Some("s1"))).stop()
    intercept[WvletLangException](mount(root, pinned)).getMessage shouldContain "read-only mount"
  }

  test("should refuse to mount a folder of another workspace or database") {
    val root = database()
    writer(root).createWorkspace("notes", Map.empty, ifNotExists = false)
    val dir = folder()
    mount(root, dir).stop()
    val e = intercept[WvletLangException](mount(root, dir, _.copy(workspace = "notes")))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "workspace docs, not notes"
    intercept[WvletLangException](mount(database(), dir)).getMessage shouldContain "of database"
    // A copy of the database has its id
    val copied = s"${root}-copy"
    copyFolder(Path.of(root), Path.of(copied))
    intercept[WvletLangException](mount(copied, dir)).getMessage shouldContain "of database"
    // Another spelling of the same path and name
    mount(s"./${root}/", dir, _.copy(workspace = "main.Docs")).stop()
    // The database is gone, and another one is named
    FileSystem.deleteRecursively(IOPath.parse(root))
    intercept[WvletLangException](mount(copied, dir)).getMessage shouldContain "of database"
  }

  test("should record the absolute path of the database that it mounts") {
    val root = database()
    val dir  = folder()
    mount(root, dir).stop()
    val recorded = WorkingCopy.open(dir).database
    SourceIO.isAbsolutePath(recorded) shouldBe true
    recorded shouldBe SourceIO.absolutePath(root)
  }

  test("should follow a branch read-only") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir, _.copy(readOnly = true))
    m.start()
    m.mode shouldBe "read-only"
    writer(root).putFiles("docs", Seq(upload("a.md", "new\n")))
    m.tick(System.currentTimeMillis() + quiet * 2)
    FileSystem.readString(dir / "a.md") shouldBe "new\n"
    m.stop()
  }

  test("should fork a branch and checkpoint to it, and mount it again after a restart") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir, _.copy(fork = Some("agent_1")))
    m.start()
    m.copy.branch shouldBe "agent_1"
    FileSystem.writeString(dir / "a.md", "agent\n")
    m.stop()
    headText(root, "a.md", "agent_1") shouldBe "agent\n"
    headText(root, "a.md") shouldBe "a\n"
    val again = mount(root, dir, _.copy(fork = Some("agent_1")))
    again.copy.branch shouldBe "agent_1"
    again.stop()
    // A fork name that exists, into a new folder, fails
    intercept[WvletLangException](mount(root, folder(), _.copy(fork = Some("agent_1"))))
  }

  test("should answer checkpoint and unmount requests from other commands") {
    val root = database()
    val dir  = folder()
    val m    = mount(root, dir)
    m.start()
    val loop = Thread(() =>
      while !m.stopRequested do
        m.tick()
        Thread.sleep(20)
      m.stop()
      ()
    )
    loop.start()
    FileSystem.writeString(dir / "a.md", "named\n")
    val answer = WorkspaceMount.request(dir, "checkpoint", Some("named commit")).get
    answer("ok") shouldBe JSONBoolean(true)
    answer.contains("version") shouldBe true
    headText(root, "a.md") shouldBe "named\n"
    // The unmount is answered after the last checkpoint, which committed b.md
    FileSystem.writeString(dir / "b.md", "at unmount\n")
    val bye = WorkspaceMount.request(dir, "unmount").get
    bye("ok") shouldBe JSONBoolean(true)
    bye.contains("version") shouldBe true
    headText(root, "b.md") shouldBe "at unmount\n"
    loop.join(10000)
    // No daemon: the caller acts itself
    WorkspaceMount.request(dir, "checkpoint") shouldBe None
  }

  test("should commit an edit made while the mount starts before answering a checkpoint request") {
    val root   = database()
    val dir    = folder()
    val m      = mount(root, dir)
    val status = dir / ".wvlet/mount.json"
    FileSystem.writeString(dir / "a.md", "while starting\n")
    // In a new folder, the status file appears once the first checkpoint is done
    FileSystem.exists(status) shouldBe false
    m.start().get.commit.version.isDefined shouldBe true
    FileSystem.exists(status) shouldBe true

    @volatile
    var answer  = Option.empty[Map[String, JSONValue]]
    val request = Thread(() =>
      answer = WorkspaceMount.request(dir, "checkpoint", Some("save"), waitMillis = 30000L)
    )
    request.start()
    while request.isAlive do
      m.tick()
      Thread.sleep(20)
    answer.get("ok") shouldBe JSONBoolean(true)
    // Nothing was left to commit, because the first checkpoint has the edit
    answer.get.contains("version") shouldBe false
    headText(root, "a.md") shouldBe "while starting\n"
    m.stop()
  }

  // Holds the mount lock of `dir` for a moment, as a command that looks for a running mount does
  private def holdLock(dir: IOPath, millis: Long): Thread =
    val release = WorkingCopy.acquire(dir / ".wvlet/mount.lock", waitMillis = 0L)
    val t       = Thread { () =>
      Thread.sleep(millis)
      release()
    }
    t.start()
    t

  test("should mount while a command looks for a running mount") {
    val root = database()
    val dir  = folder()
    mount(root, dir).stop()
    val probe = holdLock(dir, 200)
    val m     = mount(root, dir)
    probe.join()
    // A second mount of the folder still fails
    intercept[WvletLangException](mount(root, dir)).getMessage shouldContain "is busy"
    m.stop()
  }

  test("should not wait for an answer when another command, not a mount, held the lock") {
    val root = database()
    val dir  = folder()
    mount(root, dir).stop()
    val probe = holdLock(dir, 200)
    WorkspaceMount.request(dir, "checkpoint", waitMillis = 10000L) shouldBe None
    probe.join()
    // It takes its request back, so that a later mount doesn't answer it
    FileSystem.list(dir / ".wvlet/requests") shouldBe Nil
  }

end WorkspaceMountTest

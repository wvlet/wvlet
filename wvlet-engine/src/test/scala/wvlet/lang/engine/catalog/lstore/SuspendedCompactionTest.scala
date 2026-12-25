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
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

/**
  * A process that stops for days, between compactions or inside one, while others write roots and
  * remove the files of the roots before them, writes no root that names a file that is gone
  */
class SuspendedCompactionTest extends UniTest:
  private val fiveDays = 5L * 24 * 3600 * 1000
  private val policy   = Some(RetentionPolicy(days = 0, versions = 1, droppedDays = 0))

  private def commit(c: LogCatalog, ops: CatalogOp*): Unit =
    c.commit(ops) shouldMatch { case CommitResult.Committed(_) =>
    }

  private def addFile(storage: LogStorage, c: LogCatalog, name: String): Unit =
    val t    = c.latest.tableId("t").get
    val path = s"data/${t}/${name}.parquet"
    storage.put(path, Array[Byte](1))
    commit(c, AddFiles(t, 1, Seq(DataFile(path, 1, 1, Nil))))

  private def putFile(c: LogCatalog, name: String): Unit =
    val w     = c.latest.workspaces.next()._1
    val tx    = ULID.newULIDString
    val entry = WorkspaceEntry(s"workspaces/w/${tx}-0", 1, 1, "0" * 64)
    c.commitAll(Seq(c.transaction(Seq(PutFiles(w, Seq(name -> entry))), Nil, txId = tx)))
      .head
      .isInstanceOf[CommitResult.Committed] shouldBe true

  // A database with a root, on branch `b` too
  private def database(): MemoryLogStorage =
    val s = MemoryLogStorage()
    val c = LogCatalog.create(s)
    commit(c, CreateTable("t", Seq(ColumnDef("id", "long"))), CreateWorkspace("docs", Map.empty))
    addFile(s, c, "a0")
    putFile(c, "p0")
    putFile(c, "p5")
    c.rootChunkPaths = 1
    c.compact()
    c.createBranch("b")
    s

  // The files that roots in storage name and storage lacks
  private def missing(s: LogStorage): Seq[String] = s
    .list("", limit = Int.MaxValue)
    .filter(p => LogStorage.rootSeqOf(p.substring(p.indexOf("roots/").max(0))).isDefined)
    .flatMap { p =>
      val r = CatalogRoots.decode(s.read(p).get)
      (r.partitionSetPaths ++ r.segments.map(_.path)).filter(f => s.read(f).isEmpty).map(p -> _)
    }
    .map((p, f) => s"${p} names ${f}")

  private def reads(c: LogCatalog) =
    val v = c.latest
    (
      v.files(v.tableId("t").get).map(_._2.file.path).sorted,
      v.entries(v.workspaces.next()._1).map(_._1).toSeq
    )

  private def open(s: LogStorage, branch: String): LogCatalog =
    val c = LogCatalog.open(s, branch = branch)
    // So that a chunk may stay as it is while others change
    c.rootChunkPaths = 1
    c

  // Another process writes a root and removes what no root names since then. The log stays, since
  // commits and opens go by the real clock
  private def rootsMoveOn(s: LogStorage, other: LogCatalog, now: Long): Unit =
    addFile(s, other, s"late-${now}")
    putFile(other, s"q-late-${now}")
    other.compact(clock = () => now)
    other.expire(policy, System.currentTimeMillis() + 3600 * 1000)
    other.removeOrphans(now)

  for branch <- Seq(LogBranches.Main, "b") do
    test(s"should name no removed file in the root of a process that was idle, on ${branch}") {
      val s     = database()
      val idle  = open(s, branch)
      val other = open(s, branch)
      // Both start from one root, and each writes the paths and the file since then to its own
      addFile(s, idle, "a1")
      putFile(idle, "p1")
      idle.compact()
      other.head
      // Soon after, so that it doesn't look for the root of the other one
      putFile(other, "q1")
      other.compact()
      val named = idle.root.get.filePaths
      other.expire(policy, System.currentTimeMillis() + 3600 * 1000)
      other.removeOrphans(System.currentTimeMillis() + fiveDays)
      named.exists(p => s.read(p).isEmpty) shouldBe true
      // Leaves its own chunk and partition set as they are, for the next root to name
      putFile(idle, "q2")
      val later = System.currentTimeMillis() + fiveDays + 1000
      idle.compact(clock = () => later)
      missing(s) shouldBe Nil
      // It goes on from the other process's root
      idle.root.map(_.seq) shouldBe Some(idle.head)
      reads(LogCatalog.open(s, branch = branch)) shouldBe reads(idle)
      LogCatalogCheck.run(s).issues.filter(_.kind == "root") shouldBe Nil
    }

  /** The storage of a process that `stop` interrupts before its `at`th call, once counting */
  private class Interrupted(inner: LogStorage, at: Int, stop: () => Unit) extends LogStorage:
    var calls = -1

    def step(): Unit = synchronized {
      if calls >= 0 then
        calls += 1
        if calls == at then
          stop()
    }

    override def read(path: String): Option[Array[Byte]] =
      step()
      inner.read(path)

    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
      step()
      inner.putIfAbsent(path, bytes)

    override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = inner.list(
      prefix,
      after,
      limit
    )

    override def put(path: String, bytes: Array[Byte]): Unit =
      step()
      inner.put(path, bytes)

    override def delete(path: String): Unit              = inner.delete(path)
    override def info(path: String): Option[LogFileInfo] =
      step()
      inner.info(path)

  end Interrupted

  // Compacts, stopped for days before call `at`; whether it got there
  private def compactSuspended(branch: String, at: Int, prevAge: Long): Boolean =
    val s         = database()
    var offset    = prevAge
    def now()     = System.currentTimeMillis() + offset
    val other     = open(s, branch)
    val suspended = Interrupted(
      s,
      at,
      () =>
        offset += fiveDays
        rootsMoveOn(s, other, now())
    )
    val c = open(suspended, branch)
    addFile(s, c, "a1")
    putFile(c, "p1")
    suspended.calls = 0
    def clock(): Long =
      suspended.step()
      now()
    try
      c.compact(clock = () => clock())
    catch
      // It may find a file gone while it still builds the root
      case e: WvletLangException =>
        debug(s"Stopped at call ${at}: ${e.getMessage}")
    val stopped = suspended.calls >= at
    suspended.calls = -1
    (branch, prevAge, at, missing(s)) shouldBe (branch, prevAge, at, Nil)
    reads(LogCatalog.open(s, branch = branch)) shouldBe reads(other)
    stopped

  end compactSuspended

  for branch <- Seq(LogBranches.Main, "b") do
    test(
      s"should leave no root that names a removed file, wherever it was suspended, on ${branch}"
    ) {
      for prevAge <- Seq(0L, 2L * 24 * 3600 * 1000) do
        val n = Iterator.from(1).takeWhile(compactSuspended(branch, _, prevAge)).size
        n > 8 shouldBe true
    }

  test("should drop a root whose compaction took days, though every file is still there") {
    for calls <- 1 to 3 do
      val s = database()
      val c = LogCatalog.open(s)
      addFile(s, c, "a1")
      val before  = (c.root.map(_.seq), s.list("roots/"))
      var n       = 0
      def clock() =
        n += 1
        System.currentTimeMillis() + (
          if n >= calls && calls > 1 then
            fiveDays
          else
            0L
        )
      val compacted = c.compact(clock = () => clock()).map(_.seq)
      n shouldBe (
        if calls == 2 then
          2
        else
          3
      )
      if calls == 1 then
        compacted shouldBe Some(c.head)
      else
        (compacted, s.list("roots/")) shouldBe before
  }

  test("should compact as before when nothing was removed while it was idle") {
    val s = database()
    val c = LogCatalog.open(s)
    addFile(s, c, "a1")
    val later = System.currentTimeMillis() + fiveDays
    c.compact(clock = () => later).map(_.seq) shouldBe Some(c.head)
    missing(s) shouldBe Nil
  }

end SuspendedCompactionTest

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
import wvlet.lang.lstore.CommitBackoff
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * Log truncation: expiry commits a horizon, writes a root pruned under it, and deletes the batches
  * below it. Every read at a retained version stays what the whole log gave
  * (`FullRoots.read_root_tail_later_floor`), and commit validation decides the same on a node that
  * opened from the pruned root as on one that replayed everything (`Horizon.validate_root`)
  */
class CatalogTruncationTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private val day = 24L * 3600 * 1000

  // Past the grace period, so every batch below the horizon may go
  private def later: Long = System.currentTimeMillis() + 4 * day

  private def keepLast(n: Int): Option[RetentionPolicy] = Some(
    RetentionPolicy(days = 0, versions = n, droppedDays = 0)
  )

  // A data file stored in `storage`, so `check` finds it with its size and checksum
  private def file(storage: LogStorage, name: String, lo: Long): DataFile =
    val path  = s"data/${name}.parquet"
    val bytes = path.getBytes("UTF-8")
    storage.putIfAbsent(path, bytes)
    DataFile(
      path,
      10,
      bytes.length,
      Seq(ColumnStats(0, LongValue(lo), LongValue(lo + 9), 0)),
      Some(LogFiles.checksum(bytes))
    )

  // A random operation on the catalog's latest state, which may be rejected; clones and snapshots
  // reach back far enough to cross the horizon
  private def randomOps(c: LogCatalog, r: Random, n: Int): Seq[CatalogOp] =
    val v                                     = c.latest
    val tables                                = v.tables.toIndexedSeq
    def pick[A](xs: IndexedSeq[A]): Option[A] = Option.when(xs.nonEmpty)(xs(r.nextInt(xs.size)))
    val table                                 = pick(tables)
    def back: Long                            = (c.head - r.nextInt(12)).max(1L)
    r.nextInt(12) match
      case 0 | 1 =>
        Seq(CreateTable(s"t${n}", Seq(ColumnDef("id", "long"))))
      case 2 | 3 | 4 =>
        table
          .map((id, t) =>
            AddFiles(
              id,
              t.schemaVersion,
              (0 to r.nextInt(3)).map(k => file(c.database, s"f${n}-${k}", n * 10))
            )
          )
          .toSeq
      case 5 =>
        table
          .flatMap((id, _) =>
            pick(v.files(id).map(_._1).toIndexedSeq).map(f => RetireFiles(id, Seq(f)))
          )
          .toSeq
      case 6 =>
        table.map((id, _) => RetireAll(id)).toSeq
      case 7 =>
        table.map((id, _) => DropTable(id)).toSeq
      case 8 =>
        table.map((id, _) => RenameTable(id, s"r${n}")).toSeq
      case 9 =>
        table.map((id, _) => CloneTable(s"c${n}", id, back.max(id.seq))).toSeq
      case 10 =>
        Seq(CreateSnapshot(s"s${n}", table.map(_._1), back))
      case _ =>
        table.map((id, _) => SetProperties(id, Map("k" -> n.toString))).toSeq
    end match

  end randomOps

  // What a read at `s` sees; commits only at or above the horizon, which roots keep
  private def read(c: LogCatalog, s: Long, horizon: Long) =
    val v = c.at(s)
    (
      CatalogStateHash.of(v),
      v.commits.filter(_._2.seq >= horizon).toSeq,
      v.snapshots.toSeq,
      v.sets.toSeq,
      v.partitions.toSeq.map((k, p) => (k, p.file.path, p.file.rows, p.schemaVersion)),
      v.tables.toSeq
    )

  // The versions a read may start at: at or above the horizon, and the snapshots'
  private def retained(c: LogCatalog): Seq[Long] =
    val v = c.latest
    ((v.horizon to c.head) ++ v.snapshots.map(_._2.seq)).distinct.sorted

  private def logSeqs(storage: LogStorage): Seq[Long] = storage
    .list("log/", limit = Int.MaxValue)
    .map(LogStorage.seqOf)

  test("should read every retained version after truncation as from the whole log") {
    for seed <- 1 to 6 do
      val storage = newStorage()
      LogCatalog.create(storage)
      // The writers take turns in one thread, so the wait of contended committers has no use
      def open() = LogCatalog.open(storage, backoff = CommitBackoff.none)
      // Replays everything and never prunes in memory: the reference
      val c = open()
      // Another node, reopened after each truncation from the pruned root
      var other = c
      val r     = Random(seed)
      for n <- 1 to 80 do
        // Writers alternate, so a decision that differs between them fails the other's replay
        val w =
          if n % 2 == 0 then
            other
          else
            c
        w.commit(randomOps(w, r, n))
        if r.nextInt(6) == 0 then
          c.compact()
        if n % 20 == 0 then
          val e = c.expire(keepLast(r.nextInt(8) + 3), later)
          val h = c.latest.horizon
          h > 0 shouldBe true
          logSeqs(storage).head shouldBe h
          other = open()
          other.root.exists(_.seq >= h) shouldBe true
          for s <- retained(c) do
            read(other, s, h) shouldBe read(c, s, h)
          // A read below the horizon that no snapshot pins is refused by commits
          val below = (1L until h).find(s => !c.latest.pinned(s))
          below.foreach { s =>
            val res = other.commit(Seq(CreateSnapshot(s"x${n}", None, s)))
            res.isInstanceOf[CommitResult.Conflict] shouldBe true
          }
      c.head shouldBe other.head
      for s <- retained(c) do
        read(other, s, c.latest.horizon) shouldBe read(c, s, c.latest.horizon)
  }

  test("should keep the batches younger than the grace period, the horizon's batch, and the log") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 10 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    // Batch times run ahead of the wall clock by a millisecond per commit
    val young = c.expire(keepLast(3), System.currentTimeMillis() + 60 * 1000)
    // Within the grace period nothing could go, so no horizon is committed
    young.logBatches shouldBe 0
    c.latest.horizon shouldBe 0
    c.head shouldBe 11
    logSeqs(storage).head shouldBe 1
    // Past it
    val old = c.expire(keepLast(4), later)
    old.logBatches shouldBe 8
    c.latest.horizon shouldBe 9
    c.latest.commits.toSeq.map(_._2.kind) shouldContain "horizon"
    logSeqs(storage).head shouldBe 9
    old.toJSON shouldContain "\"log_batches_deleted\":8"
    // The mark tells readers the horizon without listing; the pass that deleted nothing left none
    storage.read(LogTruncationMarks.path(1)).map(String(_, "US-ASCII")) shouldBe Some("9")
    storage.read(LogTruncationMarks.path(2)) shouldBe None
    // The truncated log opens from the root and takes new commits at the next seq
    val opened = LogCatalog.open(storage)
    opened.commit(Seq(AddFiles(a, 1, Seq(file(storage, "g", 99))))) shouldBe
      CommitResult.Committed(13)
    opened.at(10).files(a).size shouldBe c.at(10).files(a).size
  }

  test("should keep builds that don't know root format 3 out of a truncated log only") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 6 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    val older = LogProtocol.Support()
    c.compact()
    // With the whole log, an older build replays past the root it doesn't know
    LogCatalog.open(storage, support = older).latest.files(a).size shouldBe 6
    c.expire(keepLast(2), later).logBatches > 0 shouldBe true
    val e = intercept[WvletLangException](LogCatalog.open(storage, support = older))
    e.statusCode shouldBe StatusCode.UNSUPPORTED_LOG_FORMAT
    e.getMessage shouldContain "columnar_roots"
    LogCatalog.open(storage).latest.files(a).size shouldBe 6
  }

  test("should add the feature for a root another process wrote") {
    val storage = newStorage()
    val a       = LogCatalog.create(storage)
    a.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val t = a.latest.tableId("a").get
    for n <- 1 to 6 do
      a.commit(Seq(AddFiles(t, 1, Seq(file(storage, s"f${n}", n)))))
    val b = LogCatalog.open(storage)
    b.root shouldBe None
    a.compact()
    b.expire(keepLast(2), later).logBatches > 0 shouldBe true
    LogProtocol.read(storage).readerFeatures.keySet shouldBe Set("columnar_roots")
  }

  test("should not truncate behind a root whose partition set or index is damaged") {
    for damage <- Seq((s: RootSet) => s.set.path, (s: RootSet) => s.index.get.segment.path) do
      val storage = newStorage()
      val c       = LogCatalog.create(storage)
      c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
      val a = c.latest.tableId("a").get
      for n <- 1 to 6 do
        c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
      c.compact()
      storage.put(damage(c.root.get.sets.head), Array[Byte](1))
      try
        c.expire(keepLast(2), later)
      catch
        case _: WvletLangException =>
          ()
      logSeqs(storage).head shouldBe 1
      LogCatalog.open(storage, maxRootSeq = 0).latest.files(a).size shouldBe 6
  }

  test("should refuse a horizon that moves back") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    for n <- 1 to 5 do
      c.commit(Seq(CreateTable(s"t${n}", Seq(ColumnDef("id", "long")))))
    c.commit(Seq(SetHorizon(4))) shouldBe CommitResult.Committed(6)
    c.commit(Seq(SetHorizon(3))).isInstanceOf[CommitResult.Conflict] shouldBe true
    c.commit(Seq(SetHorizon(8))).isInstanceOf[CommitResult.Conflict] shouldBe true
    // A snapshot's version stays readable below the horizon; another version doesn't
    c.commit(Seq(CreateSnapshot("x", None, 3))).isInstanceOf[CommitResult.Conflict] shouldBe true
    c.commit(Seq(CreateSnapshot("y", None, 4))) shouldBe CommitResult.Committed(7)
  }

  test("should refuse to open a truncated log without a root after the gap") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    for n <- 1 to 6 do
      c.commit(Seq(SetProperties(c.latest.tableId("a").get, Map("k" -> n.toString))))
    c.expire(keepLast(2), later).logBatches shouldBe 5
    LogRootCodec.seqs(storage).foreach(s => storage.delete(LogStorage.rootPath(s)))
    val e = intercept[WvletLangException](LogCatalog.open(storage))
    e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    e.getMessage shouldContain "truncated"
    LogCatalogCheck.run(storage).issues.map(_.detail).mkString shouldContain "no root"
  }

  test("should keep a branch's fork, floor, and snapshots above its parent's horizon") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 6 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.createBranch("dev", Some(4))
    val dev = c.onBranch("dev")
    dev.commit(Seq(AddFiles(a, 1, Seq(file(storage, "d1", 50)))))
    for n <- 7 to 12 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.expire(keepLast(2), later)
    // Main's horizon stops at the fork; the branch keeps reading its parent's prefix
    c.latest.horizon shouldBe 4
    logSeqs(storage).head shouldBe 4
    val reopened = LogCatalog.open(storage, branch = "dev")
    reopened.head shouldBe dev.head
    for s <- 4L to reopened.head do
      reopened.at(s).files(a).map(_._2.file.path) shouldBe dev.at(s).files(a).map(_._2.file.path)
    LogCatalogCheck.run(storage).issues shouldBe Nil
  }

  test("should refuse to open a branch without a root after its parent's truncated batches") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 8 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.createBranch("before")
    c.expire(keepLast(2), later)
    c.latest.horizon > 1 shouldBe true
    // A branch created after the truncation has no mark of its own
    c.createBranch("after")
    for b <- Seq("before", "after") do
      LogCatalog.open(storage, branch = b).latest.files(a).size shouldBe 8
    val branches = Seq("before", "after").map(LogBranches.storage(storage, _))
    (storage +: branches).foreach { s =>
      LogRootCodec.seqs(s).foreach(n => s.delete(LogStorage.rootPath(n)))
    }
    for b <- Seq("before", "after") do
      intercept[WvletLangException](LogCatalog.open(storage, branch = b)).statusCode shouldBe
        StatusCode.CORRUPTED_LOG_RECORD
  }

  test("should refuse a branch of a branch below the root that stands in for the first one's log") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 9 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    val p = c.createBranch("p")
    val b = c.onBranch("p")
    for n <- 1 to 10 do
      b.commit(Seq(SetProperties(a, Map("k" -> n.toString))))
    b.compact()
    for n <- 11 to 20 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    // Keeps every version of `p`
    c.expire(keepLast(11), later).logBatches > 0 shouldBe true
    val e = intercept[WvletLangException](b.createBranch("r", Some(p.forkSeq + 5)))
    e.statusCode shouldBe StatusCode.VERSION_EXPIRED
    c.expire(keepLast(11), later)
    b.createBranch("s")
    LogCatalog.open(storage, branch = "s").head shouldBe b.head
  }

  test("should list a branch's changesets after its parent truncated the batches it forked from") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 6 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.createBranch("dev", Some(4))
    c.onBranch("dev").commit(Seq(AddFiles(a, 1, Seq(file(storage, "d1", 50)))))
    for n <- 7 to 12 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.expire(keepLast(2), later)
    logSeqs(storage).head shouldBe 4
    val dev  = LogCatalog.open(storage, branch = "dev")
    val rows =
      LogChangesets
        .table(dev, dev.latest, "changesets", "main")
        .scan(wvlet.lang.engine.catalog.ScanSpec())
        .flatMap(b => (0 until b.size).map(i => (b.column(0).get(i), b.column(1).get(i))))
        .toSeq
    rows.map(_._1) shouldBe (dev.head to 1L by -1).toSeq
    rows.filter(_._2 != null).map(_._1.asInstanceOf[Long]).min shouldBe 4L
  }

  test("should keep a branch's truncation marks with its own log") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    c.createBranch("dev")
    val dev = c.onBranch("dev")
    for n <- 1 to 8 do
      dev.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"d${n}", n)))))
    c.expire(keepLast(2), later)
    dev.latest.horizon > 0 shouldBe true
    storage.list("branches/").filter(_.contains("/truncations/")).size shouldBe 1
    storage.list("truncations/") shouldBe Nil
    val reopened = LogCatalog.open(storage, branch = "dev")
    reopened.head shouldBe dev.head
    reopened.latest.files(a).size shouldBe dev.latest.files(a).size
  }

  test("should let a parent's horizon pass a dropped clone a branch made of its past") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 4 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.createBranch("dev")
    val dev = c.onBranch("dev")
    dev.commit(Seq(CloneTable("old", a, 2)))
    dev.commit(Seq(DropTable(dev.latest.tableId("old").get)))
    for n <- 5 to 10 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.expire(keepLast(2), later)
    // Capped by the fork at 5, not by the dropped clone's fork at 2
    c.latest.horizon shouldBe 5
  }

  test("should report a root a truncated log could open from that doesn't open") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    for n <- 1 to 8 do
      c.commit(Seq(AddFiles(a, 1, Seq(file(storage, s"f${n}", n)))))
    c.expire(keepLast(2), later).logBatches > 0 shouldBe true
    val first = LogRootCodec.seqs(storage).max
    c.commit(Seq(AddFiles(a, 1, Seq(file(storage, "g", 99)))))
    c.compact()
    storage.delete(LogStorage.rootPath(first))
    storage.put(LogStorage.rootPath(first), Array[Byte](1, 2, 3))
    val issues = LogCatalogCheck.run(storage).issues
    issues.map(i => (i.kind, i.path)) shouldContain ("root", LogStorage.rootPath(first))
  }

  test("should check a truncated database") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    val r       = Random(3)
    for n <- 1 to 40 do
      c.commit(randomOps(c, r, n))
    c.expire(keepLast(5), later).logBatches > 0 shouldBe true
    for n <- 41 to 50 do
      c.commit(randomOps(c, r, n))
    c.compact()
    val check = LogCatalogCheck.run(storage)
    check.issues shouldBe Nil
    check.branches.head.version shouldBe c.head
  }

end CatalogTruncationTest

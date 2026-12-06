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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * A full root holds every relation at its seq, so a catalog that adopts it and replays only the
  * later batches reads, at every version, what full replay reads (`FullRoots.read_root_tail`), even
  * with the batches up to the root deleted (`read_truncated`)
  */
class CatalogFullRootsTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  private def file(name: String, lo: Long): DataFile = DataFile(
    s"data/${name}.parquet",
    10,
    100,
    Seq(ColumnStats(0, LongValue(lo), LongValue(lo + 9), 0)),
    Some(lo)
  )

  // One random operation on the catalog's latest state, which may be rejected
  private def randomOps(c: LogCatalog, r: Random, n: Int): Seq[CatalogOp] =
    val v                                     = c.latest
    val tables                                = v.tables.toIndexedSeq
    def pick[A](xs: IndexedSeq[A]): Option[A] = Option.when(xs.nonEmpty)(xs(r.nextInt(xs.size)))
    val table                                 = pick(tables)
    r.nextInt(12) match
      case 0 | 1 =>
        Seq(CreateTable(s"t${n}", Seq(ColumnDef("id", "long"), ColumnDef("name", "string"))))
      case 2 | 3 | 4 =>
        table
          .map((id, t) =>
            AddFiles(id, t.schemaVersion, (0 to r.nextInt(3)).map(k => file(s"f${n}-${k}", n * 10)))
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
        table.map((id, _) => CloneTable(s"c${n}", id, (c.head - r.nextInt(3)).max(id.seq))).toSeq
      case 10 =>
        Seq(CreateSnapshot(s"s${n}", table.map(_._1), (c.head - r.nextInt(3)).max(1L)))
      case _ =>
        table
          .map((id, t) =>
            val cols = v
              .schema(id)
              .map((cid, col) => SchemaColumn(Some(cid), col.name, col.dataType))
            SetSchema(id, t.schemaVersion, cols :+ SchemaColumn(None, s"x${n}", "long"))
          )
          .toSeq ++ table.map((id, _) => SetProperties(id, Map("k" -> n.toString))).toSeq
    end match

  end randomOps

  // Everything a read at each version sees: the state hash and the system relations
  private def reads(c: LogCatalog, from: Long = 0L) = (from to c.head).map { s =>
    val v = c.at(s)
    (
      s,
      CatalogStateHash.of(v),
      v.commits.toSeq,
      v.snapshots.toSeq,
      v.sets.toSeq,
      v.partitions.toSeq.map((k, p) => (k, p.file.path, p.file.rows, p.schemaVersion))
    )
  }

  // A copy of `storage` without its log batches up to `seq`
  private def truncated(storage: LogStorage, seq: Long): LogStorage =
    val copy = newStorage()
    storage
      .list("", limit = Int.MaxValue)
      .filterNot(p => LogStorage.isLogPath(p) && LogStorage.seqOf(p) <= seq)
      .foreach(p => copy.putIfAbsent(p, storage.read(p).get))
    copy

  test("should read every version from a full root and the tail as from full replay") {
    for seed <- 1 to 8 do
      val storage = newStorage()
      val c       = LogCatalog.create(storage)
      val r       = Random(seed)
      val roots   = Seq.newBuilder[Long]
      for n <- 1 to 40 do
        c.commit(randomOps(c, r, n))
        if r.nextInt(5) == 0 then
          c.compact(stateHash = r.nextBoolean()).foreach(root => roots += root.seq)
      c.head > 25 shouldBe true
      val expected = reads(LogCatalog.open(storage, maxRootSeq = 0))
      for s <- roots.result().distinct do
        val opened = LogCatalog.open(storage, maxRootSeq = s)
        opened.root.flatMap(_.full).isDefined shouldBe true
        opened.root.map(_.seq) shouldBe Some(s)
        reads(opened) shouldBe expected
        // The batches up to the root are never read
        val alone = LogCatalog.open(truncated(storage, s), maxRootSeq = s)
        reads(alone, from = 0L) shouldBe expected
  }

  test("should commit on a catalog opened from a full root as on a replayed one") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    val r       = Random(42)
    for n <- 1 to 30 do
      c.commit(randomOps(c, r, n))
    c.compact()
    val opened = LogCatalog.open(storage)
    opened.root.flatMap(_.full).isDefined shouldBe true
    // New commits validate against the root's state
    for n <- 31 to 50 do
      opened.commit(randomOps(opened, r, n))
    reads(opened) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0))
    // A retried transaction of a commit the root holds stays idempotent
    val (txId, row) = opened.latest.commits.toSeq.head
    opened.latest.committed(txId) shouldBe true
    row.seq <= opened.root.get.seq shouldBe true
  }

  test("should reuse unchanged file segments and commit chunks") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    c.commit(Seq(CreateTable("b", Seq(ColumnDef("id", "long")))))
    val a = c.latest.tableId("a").get
    val b = c.latest.tableId("b").get
    c.commit(Seq(AddFiles(a, 1, Seq(file("a1", 0)))))
    c.commit(Seq(AddFiles(b, 1, Seq(file("b1", 0)))))
    val first = c.compact().flatMap(_.full).get
    c.commit(Seq(AddFiles(b, 1, Seq(file("b2", 10)))))
    val second = c.compact().flatMap(_.full).get
    second.files(a) shouldBe first.files(a)
    (second.files(b) == first.files(b)) shouldBe false
    second.commits.take(first.commits.size) shouldBe first.commits
    second.commits.size shouldBe first.commits.size + 1
  }

  test("should fall back to replay when a segment of a full root is missing") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    val r       = Random(7)
    for n <- 1 to 10 do
      c.commit(randomOps(c, r, n))
    val root = c.compact().get
    storage.delete(root.full.get.relations.path)
    val opened = LogCatalog.open(storage)
    opened.root shouldBe None
    reads(opened) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0))
  }

  test("should open a branch from its parent's full root up to the fork") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    val r       = Random(11)
    for n <- 1 to 15 do
      c.commit(randomOps(c, r, n))
    val root = c.compact().get
    c.commit(randomOps(c, r, 16))
    c.createBranch("dev")
    val dev = LogCatalog.open(storage, branch = "dev")
    dev.root.map(_.seq) shouldBe Some(root.seq)
    for n <- 17 to 25 do
      dev.commit(randomOps(dev, r, n))
    reads(dev) shouldBe reads(LogCatalog.open(storage, branch = "dev", maxRootSeq = 0))
  }

end CatalogFullRootsTest

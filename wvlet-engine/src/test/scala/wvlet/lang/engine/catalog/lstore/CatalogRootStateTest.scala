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
  * A root holds every relation at its seq, so a catalog that adopts it and replays only the later
  * batches reads, at every version, what full replay reads (`FullRoots.read_root_tail`), even with
  * the batches up to the root deleted (`read_truncated`)
  */
class CatalogRootStateTest extends UniTest:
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
    val workspace                             = pick(v.workspaces.map(_._1).toIndexedSeq)
    r.nextInt(16) match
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
      case 12 =>
        Seq(CreateWorkspace(s"w${n}", Map.empty))
      case 13 | 14 =>
        // Paths of a few chunks, so roots reuse some chunks and cut others again
        workspace
          .map(w =>
            PutFiles(
              w,
              (0 to r.nextInt(6))
                .map(_ => f"p${r.nextInt(40)}%02d")
                .distinct
                .map(p => p -> WorkspaceEntry(s"workspaces/w/tx${n}-${p}", n, n, "0" * 64))
            )
          )
          .toSeq
      case 15 =>
        workspace
          .flatMap(w => pick(v.entries(w).map(_._1).toIndexedSeq).map(p => DeleteFiles(w, Seq(p))))
          .toSeq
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

  // Commits `randomOps` as transaction `tx<n>`, whose workspace objects it names
  private def step(c: LogCatalog, r: Random, n: Int): Unit = c.commitAll(
    Seq(c.transaction(randomOps(c, r, n), Nil, txId = s"tx${n}"))
  )

  // A catalog that writes workspace chunks of 3 paths
  private def create(storage: LogStorage): LogCatalog =
    val c = LogCatalog.create(storage)
    c.rootChunkPaths = 3
    c

  // Everything a read at each version sees: the state hash and the system relations
  private def reads(c: LogCatalog, from: Long = 0L) = (from to c.head).map { s =>
    val v = c.at(s)
    (
      s,
      CatalogStateHash.of(v),
      v.commits.toSeq,
      v.snapshots.toSeq,
      v.sets.toSeq,
      v.partitions.toSeq.map((k, p) => (k, p.file.path, p.file.rows, p.schemaVersion)),
      v.workspaces.toSeq.map((w, _) => (w, v.entries(w).toSeq, v.pathChanges(w, "").toSeq))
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

  test("should read every version from a root and the tail as from full replay") {
    for seed <- 1 to 8 do
      val storage = newStorage()
      val c       = create(storage)
      val r       = Random(seed)
      val roots   = Seq.newBuilder[Long]
      for n <- 1 to 40 do
        step(c, r, n)
        if r.nextInt(5) == 0 then
          c.compact(stateHash = r.nextBoolean()).foreach(root => roots += root.seq)
      c.head > 25 shouldBe true
      val expected = reads(LogCatalog.open(storage, maxRootSeq = 0))
      for s <- roots.result().distinct do
        val opened = LogCatalog.open(storage, maxRootSeq = s)
        opened.root.isDefined shouldBe true
        opened.root.map(_.seq) shouldBe Some(s)
        reads(opened) shouldBe expected
        // The batches up to the root are never read
        val alone = LogCatalog.open(truncated(storage, s), maxRootSeq = s)
        reads(alone, from = 0L) shouldBe expected
  }

  test("should commit on a catalog opened from a root as on a replayed one") {
    val storage = newStorage()
    val c       = create(storage)
    val r       = Random(42)
    for n <- 1 to 30 do
      step(c, r, n)
    c.compact()
    val opened = LogCatalog.open(storage)
    opened.root.isDefined shouldBe true
    // New commits validate against the root's state
    for n <- 31 to 50 do
      step(opened, r, n)
    reads(opened) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0))
    // A retried transaction of a commit the root holds stays idempotent
    val (txId, row) = opened.latest.commits.toSeq.head
    opened.latest.committed(txId) shouldBe true
    row.seq <= opened.root.get.seq shouldBe true
  }

  test("should find commits in the root's chunks, whatever their ids") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.rootSetFiles = 8
    def commit(cat: LogCatalog, txId: String): CommitResult =
      cat
        .commitAll(
          Seq(cat.transaction(Seq(CreateSnapshot(s"s-${txId}", None, cat.head)), Nil, txId = txId))
        )
        .head
    val r = Random(5)
    // Ids in no order, so every chunk's range holds most of them
    val ids = r.shuffle((100 until 160).toList).map(i => s"tx${i}")
    ids
      .zipWithIndex
      .foreach { (id, i) =>
        commit(c, id) shouldBe CommitResult.Committed(i + 1L)
        if i % 7 == 6 then
          c.compact()
      }
    val root   = c.compact().get
    val chunks = root.state.commits
    // Small chunks are merged, and no chunk grows past one and a half of the target
    chunks.size < 12 shouldBe true
    chunks.forall(_.segment.keys <= 12) shouldBe true
    chunks.map(_.segment.keys).sum shouldBe ids.size
    // The root's chunks are the only copy
    val opened = LogCatalog.open(storage)
    Seq(c, opened).foreach(x => x.relations.commits.entries.toSeq shouldBe Nil)
    val replay = LogCatalog.open(storage, maxRootSeq = 0)
    for x <- Seq(c, opened) do
      for s <- 0L to x.head do
        x.at(s).commits.toSeq shouldBe replay.at(s).commits.toSeq
        x.at(s).commitsAt(s).toSet shouldBe replay.at(s).commitsAt(s).toSet
      for (id, i) <- ids.zipWithIndex do
        x.latest.commit(id).map(_.seq) shouldBe Some(i + 1L)
        x.at(i.toLong).commit(id) shouldBe None
        commit(x, id).isInstanceOf[CommitResult.Conflict] shouldBe true
      x.latest.commit("tx1000") shouldBe None
    // A chunk that can't be read rejects the ids it may hold, and never takes them as new
    val path  = chunks.last.segment.path
    val saved = storage.read(path).get
    storage.delete(path)
    val other = LogCatalog.open(storage)
    commit(other, ids.last) match
      case CommitResult.Conflict(reason) =>
        // Without lazy chunks, the open falls back to an earlier root and replays the commit
        reason shouldContain (
          if other.root.exists(_.seq == root.seq) then
            "missing"
          else
            "already committed"
        )
      case x =>
        fail(s"Expected a rejection: ${x}")
    // An id after every chunk's range reads none
    commit(other, "tz") shouldBe CommitResult.Committed(ids.size + 1L)
    storage.put(path, saved)
    commit(other, ids.last).isInstanceOf[CommitResult.Conflict] shouldBe true
  }

  // Every answer about when tables and workspaces changed, at the versions `at`
  private def changes(c: LogCatalog, at: Seq[Long]) =
    val ids = c.relations.changes.entries.map(_._1).toSeq
    (
      at.map(s => c.at(s).changes(ids)),
      at.map(s => c.relations.firstChanges(ids, s)),
      (1 to 6).map(k => c.relations.kthLastChanges(ids.map(_ -> k).toMap)),
      at.map(s => c.relations.changeCounts(_ => s, _ => s + 7)),
      ids.map(c.relations.changeSeqs)
    )

  test("should find table changes in the root's chunks as full replay does") {
    for seed <- 1 to 6 do
      val storage = newStorage()
      val c       = create(storage)
      c.rootSetFiles = 4
      val r = Random(seed)
      for n <- 1 to 50 do
        step(c, r, n)
        if r.nextInt(6) == 0 then
          c.compact()
      val root = c.compact().get
      root.state.commits.size > 2 shouldBe true
      for n <- 51 to 55 do
        step(c, r, n)
      val replay = LogCatalog.open(storage, maxRootSeq = 0)
      val opened = LogCatalog.open(storage)
      for x <- Seq(c, opened) do
        // Memory holds one change per table, and those replaced after the root
        x.relations
          .changes
          .entries
          .forall((_, vs) => vs.forall(v => v.isOpen || v.removedSeq > root.seq)) shouldBe true
        changes(x, 0L to x.head) shouldBe changes(replay, 0L to x.head)
  }

  test("should read each chunk at most once to ask about many tables or versions") {
    var reads   = 0
    val storage =
      new MemoryLogStorage():
        override def read(path: String): Option[Array[Byte]] =
          reads += 1
          super.read(path)
    val c = LogCatalog.create(storage)
    c.rootSetFiles = 10
    def create(i: Int) = c.commit(Seq(CreateTable(s"t${i}", Seq(ColumnDef("id", "long")))))
    (1 to 20).foreach(create)
    val ids = c.latest.tables.map(_._1).toSeq
    // Every table changes early and late, and rests in the chunks between
    def touch() = ids.foreach(t => c.commit(Seq(AddFiles(t, 1, Seq(file("f", 1))))))
    touch()
    (21 to 80).foreach(create)
    touch()
    val chunks = c.compact().get.state.commits.size
    chunks > 8 shouldBe true
    val replay                             = LogCatalog.open(storage, maxRootSeq = 0)
    def check[A](f: LogCatalog => A): Unit =
      val opened = LogCatalog.open(storage)
      val want   = f(replay)
      reads = 0
      f(opened) shouldBe want
      reads > 0 shouldBe true
      reads <= chunks shouldBe true
    check(_.relations.firstChanges(ids, 25))
    check(_.relations.kthLastChanges(ids.map(_ -> 10).toMap))
    check(_.relations.kthLastChanges(ids.map(_ -> 3).toMap))
    check(_.relations.changesAt(ids, 45))
    check(_.relations.changeSeqs(ids.head))
    check(_.relations.changeCounts(_ => 0, _ => 100))
  }

  test("should keep the table changes a snapshot reads when the horizon moves") {
    val storage = newStorage()
    val c       = LogCatalog.create(storage)
    c.rootSetFiles = 4
    c.commit(Seq(CreateTable("a", Seq(ColumnDef("id", "long")))))
    val t = c.latest.tableId("a").get
    for n <- 2 to 40 do
      c.commit(Seq(AddFiles(t, 1, Seq(file(s"f${n}", n * 10)))))
      if n == 10 then
        c.commit(Seq(CreateSnapshot("s", None, 10)))
      if n % 9 == 0 then
        c.compact()
    c.commit(Seq(SetHorizon(30))) shouldBe CommitResult.Committed(c.head)
    c.compact()
    c.commit(Seq(SetHorizon(35))) shouldBe CommitResult.Committed(c.head)
    val root   = c.compact().get
    val replay = LogCatalog.open(storage, maxRootSeq = 0)
    val at     = 10L +: (35L to c.head)
    for x <- Seq(c, LogCatalog.open(storage)) do
      at.map(x.at(_).change(t)) shouldBe at.map(replay.at(_).change(t))
      (1 to 5).map(k => x.relations.kthLastChanges(Map(t -> k))) shouldBe
        (1 to 5).map(k => replay.relations.kthLastChanges(Map(t -> k)))
    // The chunks hold no change that only expired versions read
    val held = root.state.commits.flatMap(k => c.relations.setSource.chunkRows(k).changes.map(_._2))
    held.forall(v => v.removedSeq > 35 || v.visibleAt(10)) shouldBe true
    held.count(_.removedSeq <= 35) shouldBe 1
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
    val first = c.compact().map(_.state).get
    c.commit(Seq(AddFiles(b, 1, Seq(file("b2", 10)))))
    val second = c.compact().map(_.state).get
    // The root's partition sets hold data files: only delete files need a segment
    second.files.keySet shouldBe Set(a, b).filter(first.files.contains)
    second.commits.take(first.commits.size) shouldBe first.commits
    second.commits.size shouldBe first.commits.size + 1
  }

  test("should reuse the chunks of workspace paths no change touched") {
    val storage = newStorage()
    val c       = create(storage)
    c.commit(Seq(CreateWorkspace("docs", Map.empty)))
    val w                                 = c.latest.tableId("docs").get
    def put(n: Int, paths: String*): Unit = c.commitAll(
      Seq(
        c.transaction(
          Seq(
            PutFiles(
              w,
              paths.map(p => p -> WorkspaceEntry(s"workspaces/w/t${n}-${p}", 1, 1, "0" * 64))
            )
          ),
          Nil,
          txId = s"t${n}"
        )
      )
    )
    put(1, (0 until 12).map(i => f"p${i}%02d")*)
    val first = c.compact().get.state.workspaces(w)
    first.map(ch => (ch.first, ch.last)) shouldBe
      Seq(("p00", "p02"), ("p03", "p05"), ("p06", "p08"), ("p09", "p11"))
    // A change in the second chunk's range, and one after the last chunk
    put(2, "p04", "p07a")
    c.commit(Seq(DeleteFiles(w, Seq("p10"))))
    put(4, "q")
    val second = c.compact().get.state.workspaces(w)
    second(0) shouldBe first(0)
    second.map(ch => (ch.first, ch.last)) shouldBe
      Seq(("p00", "p02"), ("p03", "p05"), ("p06", "p07a"), ("p08", "p10"), ("p11", "q"))
    // The changed chunks in a row are cut again together
    second.drop(1).map(_.segment).intersect(first.map(_.segment)) shouldBe Nil
    // A path before the first chunk touches it
    put(5, "a")
    val third = c.compact().get.state.workspaces(w)
    third.drop(1) shouldBe second.drop(1)
    third.head.first shouldBe "a"
    reads(LogCatalog.open(storage)) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0))
  }

  test("should fall back to replay when a segment of a root is missing") {
    val storage = newStorage()
    val c       = create(storage)
    val r       = Random(7)
    for n <- 1 to 10 do
      step(c, r, n)
    val root = c.compact().get
    storage.delete(root.state.relations.path)
    val opened = LogCatalog.open(storage)
    opened.root shouldBe None
    reads(opened) shouldBe reads(LogCatalog.open(storage, maxRootSeq = 0))
  }

  test("should open a branch from its parent's root up to the fork") {
    val storage = newStorage()
    val c       = create(storage)
    val r       = Random(11)
    for n <- 1 to 15 do
      step(c, r, n)
    val root = c.compact().get
    step(c, r, 16)
    c.createBranch("dev")
    val dev = LogCatalog.open(storage, branch = "dev")
    dev.root.map(_.seq) shouldBe Some(root.seq)
    for n <- 17 to 25 do
      step(dev, r, n)
    reads(dev) shouldBe reads(LogCatalog.open(storage, branch = "dev", maxRootSeq = 0))
  }

end CatalogRootStateTest

/** [[CatalogRootStateTest]] with every root's workspace chunks read at open */
class CatalogRootStateEagerChunksTest extends CatalogRootStateTest:
  override protected def beforeAll: Unit =
    sys.props(wvlet.lang.engine.plan.OptimizerOptions.PropertyName) = "lstore_lazy_workspace_chunks"

  override protected def afterAll: Unit = sys
    .props
    .remove(wvlet.lang.engine.plan.OptimizerOptions.PropertyName)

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
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.CommitBackoff
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.util.Random

/**
  * Expiry deletes the same data files and partition sets as [[FullExpiry]] over random histories:
  * appends inline and in partition sets of both sizes, deletes, overwrites, drops, restores,
  * clones, branches, snapshots, roots, subscriptions, Iceberg exports, and commits during a pass
  */
class LogExpiryModelTest extends UniTest:
  private val cols  = Seq(ColumnDef("id", "long"))
  private val types = Seq(0 -> PType.Int64)

  // Runs `onRecord` once, right after the next pass recorded its floors, and counts the reads of
  // each partition set
  private class PassStorage extends MemoryLogStorage:
    var onRecord: Option[() => Unit]    = None
    val reads: mutable.Map[String, Int] = mutable.Map.empty
    // How far this storage's clock is ahead, and was when each file was written
    var ahead: Long   = 0L
    var rootsPut: Int = 0
    private var times = Map.empty[String, Long]

    override def info(path: String): Option[LogFileInfo] = super
      .info(path)
      .map(i => i.copy(modifiedMillis = i.modifiedMillis + times.getOrElse(path, 0L)))

    override def put(path: String, bytes: Array[Byte]): Unit =
      synchronized(times += path -> ahead)
      super.put(path, bytes)

    override def read(path: String): Option[Array[Byte]] =
      if path.startsWith("partition_sets/") then
        synchronized(reads(path) = reads.getOrElse(path, 0) + 1)
      super.read(path)

    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
      val put = super.putIfAbsent(path, bytes)
      if put then
        synchronized(times += path -> ahead)
      if put && path.contains("roots/") then
        synchronized(rootsPut += 1)
      if put && path.startsWith(RetentionRecord.folder) then
        val f = onRecord
        onRecord = None
        // The reads of another process don't count
        val before = synchronized(reads.toMap)
        f.foreach(_())
        synchronized {
          reads.clear()
          reads ++= before
        }
      put

    def copy(): PassStorage =
      val s = PassStorage()
      list("", limit = Int.MaxValue).foreach(p => s.put(p, super.read(p).get))
      s.ahead = ahead
      s.times = times
      s

  end PassStorage

  // A random change: `stage` prepares it on a copy of the database and returns what commits it, and
  // `names` is the version it names, of one table or of all
  private class Change(
      val stage: LogCatalog => () => Boolean,
      val names: Option[(Option[LogId], Long)] = None
  )

  // Random commits, staged as commands stage theirs
  private class History(seed: Int):
    val rnd           = Random(seed)
    private var paths = 0
    private var names = 0

    private def nextName(): String =
      names += 1
      s"t${names}"

    private def pick[A](xs: Seq[A]): Option[A] = Option.when(xs.nonEmpty)(xs(rnd.nextInt(xs.size)))

    // An operation that adds `files`, putting its partition set if it has one
    private def adding(t: LogId, version: Int, files: Seq[DataFile]): LogStorage => CatalogOp =
      if files.isEmpty || rnd.nextBoolean() then
        _ => AddFiles(t, version, files)
      else
        paths += 1
        val path = s"partition_sets/${t}/${paths}.parquet"
        val set  = PartitionSets.encode(t.toString, version, types, files)
        storage =>
          storage.put(path, set)
          AttachPartitionSet(t, version, PartitionSets.pointer(path, set, types.map(_._1), files))

    private def newFiles(t: LogId): Seq[DataFile] =
      val n =
        if rnd.nextInt(8) == 0 then
          CatalogRoots.maxAbsorbedFiles
        else
          1 + rnd.nextInt(3)
      (1 to n).map { _ =>
        paths += 1
        DataFile(s"data/${t}/${paths}.parquet", 1, 1, Nil)
      }

    /** A random commit on the state of `c`, to run on any copy of its database */
    def next(c: LogCatalog): Change =
      val v      = c.latest
      val tables = v.tables.toSeq
      def commit(
          ops: Seq[LogStorage => CatalogOp],
          names: Option[(Option[LogId], Long)] = None
      ): Change = Change(
        x =>
          val tx = x.begin()
          tx.stage(ops.map(_(x.database)))
          () => tx.commit().isInstanceOf[CommitResult.Committed]
        ,
        names
      )
      def append(t: LogId, version: Int): Seq[LogStorage => CatalogOp] =
        val files = newFiles(t)
        val op    = adding(t, version, files)
        Seq { s =>
          files.foreach(f => s.put(f.path, Array[Byte](1)))
          op(s)
        }
      rnd.nextInt(12) match
        case 0 | 1 if tables.size < 6 =>
          val name = nextName()
          commit(Seq(_ => CreateTable(name, cols)))
        case 2 | 3 | 4 if tables.nonEmpty =>
          val (t, row) = pick(tables).get
          commit(append(t, row.schemaVersion))
        case 5 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val gone   = rnd.shuffle(v.files(t).map(_._1)).take(1 + rnd.nextInt(3))
          commit(Seq(_ => RetireFiles(t, gone)))
        case 6 if tables.nonEmpty =>
          val (t, row) = pick(tables).get
          commit((_ => RetireAll(t)) +: append(t, row.schemaVersion))
        case 7 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          commit(Seq(_ => DropTable(t)))
        case 8 =>
          // Restores a live or dropped table as `restore table` does
          val floor   = c.floor
          val choices =
            for
              (id, versions) <- c.relations.tables.entries.toSeq
              seq <- versions.map(_.addedSeq) ++ versions.map(_.removedSeq - 1) :+ v.seq - 1
              if seq >= floor.of(id).max(1L) && seq < v.seq && v.readable(seq) &&
                c.at(seq).table(id).isDefined
            yield (id, seq)
          pick(choices).fold(commit(Nil)) { (id, seq) =>
            val name  = nextName()
            val want  = c.at(seq).files(id)
            val last  = c.relations.tables.versions(id).last
            val now   = c.at(last.removedSeq.min(v.seq + 1) - 1).files(id)
            val files = want.map(_._2.file)
            val again =
              if want.map(_._1) == now.map(_._1) then
                Nil
              else
                Seq((_: LogStorage) => RetireAll(id), adding(id, 1, files))
            commit((_ => RestoreTable(id, name, seq, None)) +: again, Some((Some(id), seq)))
          }
        case 9 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val name   = nextName()
          val at     = v.seq - rnd.nextInt(3)
          if at >= c.floor.of(t) && c.at(at).table(t).isDefined then
            commit(Seq(_ => CloneTable(name, t, at)), Some((Some(t), at)))
          else
            commit(Nil)
        case 10 if rnd.nextInt(4) == 0 =>
          val name = nextName()
          val of   = pick(tables).filter(_ => rnd.nextBoolean()).map(_._1)
          commit(Seq(_ => CreateSnapshot(name, of, v.seq)), Some((of, v.seq)))
        case 10 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val name   = nextName()
          Change(x =>
            () =>
              x.database
                .put(
                  s"${IcebergExport.folderOf(IcebergExport.scopeOf(c), name)}export.json",
                  IcebergExport
                    .Exported(t.toString, name, v.seq, false, 1, v.files(t).map(_._2.file.path))
                    .encode
                )
              true
          )
        case 11 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val days   = rnd.nextInt(3)
          commit(
            Seq(_ => SetProperties(t, Map(RetentionPolicy.VersionsProperty -> (days + 1).toString)))
          )
        case _ =>
          commit(Nil)
      end match

    end next

    /**
      * Clones a table, adds its files to the clone again by a restore, and drops the clone, which
      * the roots forget before the files
      */
    def dropRestoredClone(c: LogCatalog, draws: Random): Unit =
      val v = c.latest
      draws
        .shuffle(v.tables.toSeq)
        .find((t, _) => v.files(t).nonEmpty)
        .foreach { (t, row) =>
          val name = nextName()
          c.commit(Seq(CloneTable(name, t, v.seq)))
          val at    = c.head
          val id    = c.latest.tableId(name).get
          val files = c.latest.files(id).map(_._2.file)
          c.commit(Seq(RetireAll(id)))
          c.commit(
            Seq(
              RestoreTable(id, name, at, None),
              RetireAll(id),
              AddFiles(id, row.schemaVersion, files)
            )
          )
          c.commit(Seq(DropTable(id)))
        }

  end History

  private def onEach(main: LogCatalog, h: History): LogCatalog =
    val branches = main.branches.map(_.name) :+ LogBranches.Main
    main.onBranch(branches(h.rnd.nextInt(branches.size)))

  // Changes of the database that aren't commits
  private def administer(main: LogCatalog, h: History, step: Int): Unit =
    val branches = main.branches
    h.rnd.nextInt(7) match
      case 0 if branches.size < 3 =>
        onEach(main, h).createBranch(s"b${step}")
      case 1 =>
        branches
          .find(b => !branches.exists(_.parent == b.name))
          .foreach(b => main.dropBranch(b.name))
      case 2 =>
        val c = onEach(main, h)
        LogSubscriptions.create(c, s"s${step}", c.latest.tables.map(_._1).take(1).toSeq)
      case 3 =>
        LogSubscriptions
          .byBranch(main.database)
          .getOrElse(LogSubscriptions.folderOf(main.branchId), Nil)
          .headOption
          .foreach((_, s) =>
            if s.isLive then
              LogSubscriptions.drop(main, s.name)
          )
      case 4 =>
        val e = main.database.list(IcebergExport.Folder).headOption
        e.foreach(main.database.delete)
      case 5 =>
        // A write that failed before its commit
        main.database.put(s"data/failed/${step}.parquet", Array[Byte](1))
      case _ =>
        onEach(main, h).compact()

  end administer

  test("should delete the files that expiry by its definition deletes") {
    val expired     = AtomicInteger()
    val expiredSets = AtomicInteger()
    val seeds       = LogExpiryModelTest.seeds
    TaskRunner.inParallel(TaskRunner.default, seeds.size) { i =>
      val seed    = seeds(i)
      val h       = History(seed)
      val storage = PassStorage()
      LogCatalog.create(storage)
      // The writers take turns in one thread, so the wait of contended committers has no use
      var main  = LogCatalog.open(storage, backoff = CommitBackoff.none)
      val draws = Random(seed)
      (1 to 60).foreach { step =>
        if h.rnd.nextInt(5) == 0 then
          administer(main, h, step)
        else
          val c = onEach(main, h)
          h.next(c).stage(c)()
        if draws.nextInt(20) == 0 then
          h.dropRestoredClone(onEach(main, h), draws)
        if h.rnd.nextInt(8) == 0 then
          val policy = RetentionPolicy(
            0,
            1 + h.rnd.nextInt(4),
            if h.rnd.nextBoolean() then
              0
            else
              30
          )
          // Past the grace period of every file and batch, or of none
          val aged = h.rnd.nextBoolean()
          if aged then
            storage.ahead += 2 * LogStorage.GraceMillis
          val now    = System.currentTimeMillis() + storage.ahead + 1000L
          val oracle = storage.copy()
          // A command that staged its change before the pass commits during it, or after it
          val during =
            Option.when(h.rnd.nextInt(3) == 0) {
              val b = onEach(main, h)
              (b.branch, h.next(b))
            }
          val late                                 = h.rnd.nextBoolean()
          def staged(s: LogStorage): () => Boolean =
            during.fold(() => true)((b, f) =>
              f.stage(LogCatalog.open(s, branch = b, backoff = CommitBackoff.none))
            )
          val (commitHere, commitOracle) = (staged(storage), staged(oracle))
          if !late then
            storage.onRecord = Some(() => commitHere())
            oracle.onRecord = Some(() => commitOracle())
          val expected = FullExpiry.expire(
            LogCatalog.open(oracle),
            policy,
            now,
            during.filter(_ => late).flatMap((b, f) => f.names.map((table, seq) => (b, table, seq)))
          )
          storage.reads.clear()
          val roots = storage.rootsPut
          val pass  = main.expire(Some(policy), now)
          expired.addAndGet(pass.files)
          expiredSets.addAndGet(pass.partitionSets)
          val at = s"seed ${seed}, step ${step}"
          // A file that was pinned when its versions expired counts as expired or as garbage, by
          // whether the root that the process started from still lists it
          val (gone, garbage, refused) = expected
          val counted                  = pass.files + pass.partitionSets
          (at, counted, counted >= gone && counted <= gone + garbage) shouldBe (at, counted, true)
          // The files of a change that can't commit any more stay for another pass when that root
          // still lists them
          (
            at,
            FullExpiry.files(storage).diff(FullExpiry.files(oracle)).filterNot(refused.contains)
          ) shouldBe (at, Nil)
          (at, FullExpiry.files(oracle).diff(FullExpiry.files(storage))) shouldBe (at, Nil)
          // Truncating the log may read the sets a new root merges, or those of a newer root
          if storage.rootsPut == roots && pass.logBatches == 0 then
            (at, storage.reads.filter(_._2 > 1).toSeq) shouldBe (at, Nil)
          if late then
            // Truncation may have passed the version the change names, whose files are gone then
            val below = during.exists((b, f) =>
              f.names.exists((_, seq) => !main.onBranch(b).latest.readable(seq))
            )
            val committed = commitHere()
            (at, below && committed) shouldBe (at, false)
          (at, FullExpiry.missing(storage)) shouldBe (at, Nil)
          // Another process knows only what the latest root and the log after it hold
          if draws.nextBoolean() then
            main = LogCatalog.open(storage, backoff = CommitBackoff.none)
        end if
      }
    }
    info(s"Expired ${expired} files and ${expiredSets} partition sets")
    (expired.get > 60 * seeds.size && expiredSets.get > seeds.size / 2) shouldBe true
  }

end LogExpiryModelTest

object LogExpiryModelTest:
  /** The histories a run replays: 16, or those of `LSTORE_EXPIRY_SEEDS`, such as `0-4999` */
  def seeds: IndexedSeq[Int] =
    sys.env.get("LSTORE_EXPIRY_SEEDS").map(_.split("-").map(_.toInt)) match
      case Some(bounds) =>
        bounds.head to bounds.last
      case None =>
        0 until 16

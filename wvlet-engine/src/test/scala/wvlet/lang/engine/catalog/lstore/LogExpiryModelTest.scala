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
import wvlet.lang.lstore.CommitBackoff
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.util.Random

/**
  * Expiry deletes the same data files and partition sets as [[FullExpiry]] over random histories:
  * appends inline and in partition sets of both sizes, deletes, overwrites, drops, restores,
  * clones, branches, snapshots, roots, subscriptions, Iceberg exports, and commits during a pass
  */
class LogExpiryModelTest extends UniTest:
  private val cols = Seq(ColumnDef("id", "long"))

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
        f.foreach(_())
      put

    def copy(): PassStorage =
      val s = PassStorage()
      list("", limit = Int.MaxValue).foreach(p => s.put(p, super.read(p).get))
      s.ahead = ahead
      s.times = times
      s

  end PassStorage

  // Random commits. A clone or restore checks the floor when it commits, so none reads a version
  // that the pass it lands in expires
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
        val set  = PartitionSets.encode(t.toString, version, Nil, files)
        storage =>
          storage.put(path, set)
          AttachPartitionSet(t, version, PartitionSets.pointer(path, set, Nil, files))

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
    def next(c: LogCatalog): LogCatalog => Unit =
      val v                                                             = c.latest
      val tables                                                        = v.tables.toSeq
      def commit(ops: Seq[LogStorage => CatalogOp]): LogCatalog => Unit =
        x => x.commit(ops.map(_(x.database)))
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
          pick(choices).fold((_: LogCatalog) => ()) { (id, seq) =>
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
            val restore = commit((_ => RestoreTable(id, name, seq, None)) +: again)
            x =>
              if seq >= x.floor.of(id) then
                restore(x)
          }
        case 9 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val name   = nextName()
          val at     = v.seq - rnd.nextInt(3)
          x =>
            if at >= x.floor.of(t) then
              x.commit(Seq(CloneTable(name, t, at)))
        case 10 if rnd.nextInt(4) == 0 =>
          val name = nextName()
          val of   = pick(tables).filter(_ => rnd.nextBoolean()).map(_._1)
          commit(Seq(_ => CreateSnapshot(name, of, v.seq)))
        case 10 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val name   = nextName()
          _.database
            .put(
              s"${IcebergExport.folderOf(IcebergExport.scopeOf(c), name)}export.json",
              IcebergExport
                .Exported(t.toString, name, v.seq, false, 1, v.files(t).map(_._2.file.path))
                .encode
            )
        case 11 if tables.nonEmpty =>
          val (t, _) = pick(tables).get
          val days   = rnd.nextInt(3)
          commit(
            Seq(_ => SetProperties(t, Map(RetentionPolicy.VersionsProperty -> (days + 1).toString)))
          )
        case _ =>
          _ => ()
      end match

    end next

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
    var expired     = 0
    var expiredSets = 0
    (0 until LogExpiryModelTest.histories).foreach { seed =>
      val h       = History(seed)
      val storage = PassStorage()
      LogCatalog.create(storage)
      // The writers take turns in one thread, so the wait of contended committers has no use
      val main = LogCatalog.open(storage, backoff = CommitBackoff.none)
      (1 to 60).foreach { step =>
        if h.rnd.nextInt(5) == 0 then
          administer(main, h, step)
        else
          val c = onEach(main, h)
          h.next(c)(c)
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
          val during =
            Option.when(h.rnd.nextInt(3) == 0) {
              val b = onEach(main, h)
              val f = h.next(b)
              (s: LogStorage) =>
                f(LogCatalog.open(s, branch = b.branch, backoff = CommitBackoff.none))
            }
          storage.onRecord = during.map(f => () => f(storage))
          oracle.onRecord = during.map(f => () => f(oracle))
          val expected = FullExpiry.expire(LogCatalog.open(oracle), policy, now)
          storage.reads.clear()
          val roots = storage.rootsPut
          val pass  = main.expire(Some(policy), now)
          expired += pass.files
          expiredSets += pass.partitionSets
          val at = s"seed ${seed}, step ${step}"
          (at, pass.files, pass.partitionSets) shouldBe (at, expected._1, expected._2)
          (at, FullExpiry.files(storage).diff(FullExpiry.files(oracle))) shouldBe (at, Nil)
          (at, FullExpiry.files(oracle).diff(FullExpiry.files(storage))) shouldBe (at, Nil)
          // Truncating the log may read the sets a new root merges, or those of a newer root
          if storage.rootsPut == roots && pass.logBatches == 0 then
            (at, storage.reads.filter(_._2 > 1).toSeq) shouldBe (at, Nil)
        end if
      }
    }
    info(s"Expired ${expired} files and ${expiredSets} partition sets")
    (expired > 1000 && expiredSets > 10) shouldBe true
  }

end LogExpiryModelTest

object LogExpiryModelTest:
  /** Histories one test run replays */
  val histories: Int = 16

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
import wvlet.lang.lstore.LogRoot
import wvlet.lang.lstore.LogRootCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogTruncationMarks
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.util.control.NonFatal

/**
  * A partition set of a root: the statistics of data files a table added up to the root's seq, with
  * each row's file id. `live` sets hold the files live at the root's seq, the others the files
  * removed by then, which only reads of earlier versions open
  */
case class RootSet(set: PartitionSet, live: Boolean)

/**
  * A table's part of a root: its root partition sets, and the table's own partition sets (by
  * pointer id) whose rows the root sets hold too, so reads don't open them
  */
case class TableRoot(sets: Seq[RootSet], absorbed: Seq[LogId])

/**
  * A root of the catalog at `seq` (`root/<seq>`): the statistics of every data file added at or
  * before `seq`, by table. Replay keeps each file's id, path, and liveness, but not the statistics
  * of a file the root covers, which reads take from the root. The root is only an access path: the
  * statistics and files a read sees are those of full replay (`WvletFormal/LogCatalog/Roots.lean`).
  * `stateHash` is the [[CatalogStateHash]] at `seq` when it was written (None in format 1 roots),
  * which `wvlet catalog check` compares with full replay. A full root (format 3) also holds the
  * state of every relation at `seq` in `full`, so a catalog that adopts it replays only the batches
  * after `seq`
  */
case class CatalogRoot(
    seq: Long,
    tables: Map[LogId, TableRoot],
    stateHash: Option[String] = None,
    full: Option[RootState] = None
):
  /** Whether the root holds the statistics of file `f` */
  def covers(f: FileId): Boolean = f.seq <= seq

  /** Whether the root holds the rows of table `t`'s partition set `pointer` */
  def absorbs(t: LogId, pointer: LogId): Boolean =
    pointer.seq <= seq && tables.get(t).exists(_.absorbed.contains(pointer))

/** Writes, reads, and builds roots of the catalog */
object CatalogRoots extends LogSupport:
  /** The format of the root payload this build writes; it reads formats 1 to this one */
  val formatVersion = 3

  /** A table's partition sets under this many files are rewritten into its root sets */
  val maxAbsorbedFiles = 1024

  /** A table keeps at most this many history sets; more are merged into one */
  val maxHistorySets = 8

  // Root sets are read by row group, so their groups are kept small
  private val rowGroupBytes = 64L * 1024

  def encode(root: CatalogRoot): Array[Byte] =
    val tables = root
      .tables
      .toSeq
      .sortBy(_._1)
      .map { (t, tr) =>
        ArrayValue(
          Seq(
            CatalogCodec.id(t),
            ArrayValue(
              tr.sets
                .map(s =>
                  ArrayValue(
                    Seq(
                      StringValue(s.set.path),
                      LongValue(s.set.count),
                      LongValue(s.set.rows),
                      LongValue(s.set.checksum),
                      CatalogCodec.stats(s.set.stats),
                      BoolValue(s.live)
                    )
                  )
                )
            ),
            ArrayValue(tr.absorbed.map(CatalogCodec.id))
          )
        )
      }
    // Format 2: the tables, then the state hash (format 1 was the tables alone); format 3 adds the
    // state of every relation
    val hash = root.stateHash.map(StringValue(_)).getOrElse(NullValue)
    root.full match
      case Some(f) =>
        LogRootCodec.encode(
          LogRoot(root.seq, 3, ArrayValue(Seq(ArrayValue(tables), hash, CatalogSegments.encode(f))))
        )
      case None =>
        LogRootCodec.encode(LogRoot(root.seq, 2, ArrayValue(Seq(ArrayValue(tables), hash))))

  end encode

  def decode(bytes: Array[Byte]): CatalogRoot =
    val r                         = LogRootCodec.decode(bytes)
    def bad(v: LogValue): Nothing =
      throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid root entry: ${v}")
    def hashOf(h: LogValue): Option[String] =
      h match
        case StringValue(x) =>
          Some(x)
        case NullValue =>
          None
        case other =>
          bad(other)
    val (tablesValue, stateHash, full) =
      (r.version, r.payload) match
        case (1, p) =>
          (p, None, None)
        case (2, ArrayValue(Seq(ts, h))) =>
          (ts, hashOf(h), None)
        case (3, ArrayValue(Seq(ts, h, f))) =>
          (ts, hashOf(h), Some(CatalogSegments.decode(f)))
        case (2 | 3, other) =>
          bad(other)
        case (v, _) =>
          throw StatusCode
            .UNSUPPORTED_LOG_FORMAT
            .newException(s"Root format ${v} isn't supported (expected 1 to ${formatVersion})")
    val tables =
      tablesValue match
        case ArrayValue(ts) =>
          ts.map {
            case ArrayValue(Seq(t, ArrayValue(sets), ArrayValue(absorbed))) =>
              CatalogCodec.toId(t) ->
                TableRoot(
                  sets.map {
                    case ArrayValue(
                          Seq(
                            StringValue(path),
                            LongValue(count),
                            LongValue(rows),
                            LongValue(checksum),
                            ArrayValue(stats),
                            BoolValue(live)
                          )
                        ) =>
                      RootSet(
                        PartitionSet(
                          path,
                          count.toInt,
                          rows,
                          checksum,
                          CatalogCodec.toStats(stats)
                        ),
                        live
                      )
                    case other =>
                      bad(other)
                  },
                  absorbed.map(CatalogCodec.toId)
                )
            case other =>
              bad(other)
          }
        case other =>
          bad(other)
    CatalogRoot(r.seq, tables.toMap, stateHash, full)

  end decode

  /**
    * The latest root of `storage` at or before `maxSeq` whose file and partition sets (in
    * `database`) are intact. A root that can't be read is skipped with a warning, so a catalog
    * falls back to an earlier root or to full replay
    */
  def read(storage: LogStorage, database: LogStorage, maxSeq: Long): Option[CatalogRoot] = readWith(
    storage,
    database,
    maxSeq,
    segments = false
  )((_, _) => ()).map(_._1)

  /**
    * The first `size` batches after the root [[readFull]] adopts, read together with its files:
    * `found` holds the root's seq and the batches after it, as an opener's first replay window
    */
  private[lstore] class TailWindow(val size: Int):
    @volatile
    var found: Option[(Long, IndexedSeq[Option[Array[Byte]]])] = None

  /** `root/latest` and the bytes of the root it names, read before [[readFull]] needs them */
  private[lstore] case class RootHint(seq: Option[Long], bytes: Option[Array[Byte]])

  /** Reads `root/latest`, then the root it names, so opening can overlap them with other reads */
  private[lstore] def readHint(storage: LogStorage): RootHint =
    val seq = LogRootCodec.hint(storage)
    // A failed read leaves the root to readFull, which skips a root it can't read
    val bytes =
      try
        seq.filter(_ > 0).flatMap(s => storage.read(LogStorage.rootPath(s)))
      catch
        case NonFatal(_) =>
          None
    RootHint(seq, bytes)

  /**
    * [[read]], also loading the segments of a full root: a full root whose segments are missing or
    * fail their checksum is skipped like one whose partition sets are. For opening, so it starts
    * from the root `root/latest` names (`0`: none yet; `hint` when already read), when the log
    * still follows it, and lists `root/` only without a usable hint
    */
  private[lstore] def readFull(
      storage: LogStorage,
      database: LogStorage,
      maxSeq: Long,
      unmarked: Boolean = true,
      readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None,
      hint: Option[RootHint] = None,
      tail: Option[TailWindow] = None
  ): Option[(CatalogRoot, Option[LoadedState])] =
    val load =
      (r: CatalogRoot, read: String => Option[Array[Byte]]) =>
        r.full.map(CatalogSegments.load(_, read))
    // Only for the latest root: below a bound, the hint may name an older root than the bound's
    val h = Option.when(maxSeq == Long.MaxValue)(hint.getOrElse(readHint(storage)))
    h.flatMap(_.seq) match
      // No root yet: replay from the start, while the log still starts at 1
      case Some(0L) if storage.read(LogStorage.logPath(1)).isDefined =>
        None
      case Some(seq) if seq > 0 =>
        readAt(storage, database, seq, segments = true, h.flatMap(_.bytes), tail)(load)
          .filter((r, _) => followed(storage, r, unmarked, readAll))
          .orElse(readWith(storage, database, maxSeq, segments = true, tail)(load))
      case _ =>
        readWith(storage, database, maxSeq, segments = true, tail)(load)

  /**
    * Whether the log still holds every batch after root `r`, so a reader can start from it without
    * listing: truncation deletes only batches older than the grace period, so it holds them when
    * the root's batch is young, and else when no truncation mark is above `r.seq + 1`. A log that
    * may have been truncated without marks (`unmarked`) and has none holds them when the batch
    * after `r` is there
    */
  private def followed(
      storage: LogStorage,
      r: CatalogRoot,
      unmarked: Boolean,
      readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]]
  ): Boolean =
    r.full.exists(f => System.currentTimeMillis() - f.timeMillis < LogStorage.GraceMillis / 2) || {
      val marks = LogTruncationMarks.readAfter(storage, LogTruncationMarks.Empty, readAll)
      if marks.count > 0 || !unmarked then
        !marks.deleted(r.seq + 1)
      else
        storage.read(LogStorage.logPath(r.seq + 1)).isDefined
    }

  private def readWith[A](
      storage: LogStorage,
      database: LogStorage,
      maxSeq: Long,
      segments: Boolean,
      tail: Option[TailWindow] = None
  )(load: (CatalogRoot, String => Option[Array[Byte]]) => A): Option[(CatalogRoot, A)] =
    LogRootCodec
      .seqs(storage)
      .iterator
      .filter(_ <= maxSeq)
      .flatMap(seq => readAt(storage, database, seq, segments, tail = tail)(load))
      .nextOption()

  // Root `seq` with what `load` reads of it, or None when it is missing or fails a check
  private def readAt[A](
      storage: LogStorage,
      database: LogStorage,
      seq: Long,
      segments: Boolean,
      known: Option[Array[Byte]] = None,
      tail: Option[TailWindow] = None
  )(load: (CatalogRoot, String => Option[Array[Byte]]) => A): Option[(CatalogRoot, A)] =
    try
      val path  = LogStorage.rootPath(seq)
      val bytes = known
        .orElse(storage.read(path))
        .getOrElse(throw StatusCode.UNEXPECTED_STATE.newException(s"${path} is missing"))
      val root = decode(bytes)
      if root.seq != seq then
        throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${path} is of seq ${root.seq}")
      val sets  = root.tables.values.flatMap(_.sets).toIndexedSeq
      val paths = (
        sets.map(_.set.path) ++
          root.full.toSeq.filter(_ => segments).flatMap(_.segments.map(_.path))
      ).distinct
      // The batches after the root, which the opener replays next, in the same round
      val logs =
        tail.fold(IndexedSeq.empty[String])(t =>
          (1 to t.size).map(i => LogStorage.logPath(seq + i))
        )
      // A batch that fails to read leaves the window to the opener's replay: None
      val found =
        LogCatalog.parallelCalls(paths.size + logs.size) { i =>
          if i < paths.size then
            Some(database.read(paths(i)))
          else
            try
              Some(storage.read(logs(i - paths.size)))
            catch
              case NonFatal(_) =>
                None
        }
      val read = paths.zip(found.map(_.flatten)).toMap
      sets.foreach { s =>
        val set = read(s.set.path).getOrElse(
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"Root partition set ${s.set.path} is missing")
        )
        if PartitionSets.checksum(set) != s.set.checksum then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"Root partition set ${s.set.path} fails its checksum")
      }
      val loaded  = load(root, p => read.getOrElse(p, None))
      val batches = found.drop(paths.size)
      tail.foreach(_.found = Option.when(batches.forall(_.isDefined))(seq -> batches.map(_.get)))
      Some(root -> loaded)
    catch
      case NonFatal(e) =>
        warn(s"Ignoring root ${seq} of the catalog: ${e.getMessage}")
        None

  /**
    * The root at `seq`: tables whose files didn't change since `prev` keep its sets; another
    * table's live files and newly removed ones are written as new root partition sets to
    * `database`. `seq` must be applied
    */
  def build(
      relations: CatalogRelations,
      prev: Option[CatalogRoot],
      seq: Long,
      database: LogStorage,
      pruning: RootPruning = RootPruning.none
  ): CatalogRoot =
    val prevSeq = prev.fold(0L)(_.seq)
    // A horizon that moved since `prev` prunes the history sets of every table
    val moved  = pruning.horizon > 0 && CatalogView(relations, prevSeq).horizon != pruning.horizon
    val tables =
      (relations.partitions.entries.map(_._1._1) ++ relations.partitionSets.entries.map(_._1._1))
        .toSeq
        .distinct
    val parts = tables.flatMap { t =>
      val previous = prev.flatMap(_.tables.get(t))
      val changed  =
        previous.isEmpty || moved ||
          relations.changes.at(seq).lookup(t).exists(_.lastFileChangeSeq > prevSeq)
      if !changed then
        previous.map(t -> _)
      else
        val tr = buildTable(relations, t, previous, prevSeq, seq, database, pruning, moved)
        Option.when(tr.sets.nonEmpty || tr.absorbed.nonEmpty)(t -> tr)
    }
    CatalogRoot(seq, parts.toMap)

  end build

  private def buildTable(
      relations: CatalogRelations,
      t: LogId,
      previous: Option[TableRoot],
      prevSeq: Long,
      seq: Long,
      database: LogStorage,
      pruning: RootPruning,
      moved: Boolean
  ): TableRoot =
    val source = relations.setSource
    // Earlier live rows, which may have been removed since
    val prevLive = previous
      .toSeq
      .flatMap(_.sets)
      .filter(_.live)
      .flatMap(s => source.rootRows(s.set, Nil))
    // Inline rows added since the previous root; their statistics are still in memory
    val inline =
      relations
        .partitions
        .entriesFrom((t, FileId.after(prevSeq)))
        .takeWhile(_._1._1 == t)
        .collect {
          case ((_, f), vs) if f.seq <= seq && vs.nonEmpty && !vs.head.row.isDelete =>
            f -> vs.head.row
        }
        .toSeq
    // The table's small partition sets not absorbed yet
    val absorbedBefore = previous.toSeq.flatMap(_.absorbed).toSet
    val absorbed       =
      relations
        .partitionSets
        .entriesFrom((t, LogId.min))
        .takeWhile(_._1._1 == t)
        .collect {
          case ((_, ptr), vs)
              if ptr.seq <= seq && vs.nonEmpty && !absorbedBefore.contains(ptr) &&
                vs.head.row.set.count < maxAbsorbedFiles =>
            ptr -> vs.head.row
        }
        .toSeq
    val absorbedRows = absorbed.flatMap((ptr, e) =>
      source.rows(e, Nil).map((n, p) => FileId(ptr.seq, ptr.tx, ptr.ord, n) -> p)
    )
    val view              = CatalogView(relations, seq)
    def liveAt(f: FileId) =
      if relations.partitions.versions((t, f)).nonEmpty then
        view.ownFiles(t, f).nextOption().exists(_._1 == f)
      else
        view.ownSets(t, f.opId).nextOption().exists(_._1 == f.opId) && !view.tombstoned(t, f)
    val (live, removed) = (prevLive ++ inline ++ absorbedRows).partition((f, _) => liveAt(f))

    def write(rows: Seq[(FileId, PartitionRow)], n: Int): PartitionSet =
      val path  = s"partition_sets/${t}/root-${seq}-${ULID.newULIDString}-${n}.parquet"
      val bytes = PartitionSets.encodeRoot(t.toString, rows, Some(rowGroupBytes))
      if !database.putOwnIfAbsent(path, bytes) then
        throw StatusCode.UNEXPECTED_STATE.newException(s"${path} exists already")
      val columns = rows.flatMap(_._2.file.stats.map(_.columnId)).distinct.sorted
      PartitionSets.pointer(path, bytes, columns, rows.map(_._2.file))

    val liveSets = Option.when(live.nonEmpty)(RootSet(write(clustered(live), 0), true)).toSeq
    val prevHist = previous.toSeq.flatMap(_.sets).filterNot(_.live)
    val histSets =
      if removed.isEmpty && !moved then
        prevHist
      else if prevHist.size + 1 > maxHistorySets || moved then
        // Merging drops the statistics of files no read at or above the horizon sees
        def kept[R](vs: Seq[wvlet.lang.lstore.RowVersion[R]]) = vs.exists(v =>
          v.addedSeq <= seq && pruning.keep(RootPruning.asOf(v, seq))
        )
        def retained(f: FileId): Boolean =
          pruning == RootPruning.none || kept(relations.partitions.versions((t, f))) ||
            kept(relations.partitionSets.versions((t, f.opId)))
        val all = (prevHist.flatMap(s => source.rootRows(s.set, Nil)) ++ removed).filter((f, _) =>
          retained(f)
        )
        Option.when(all.nonEmpty)(RootSet(write(all.sortBy(_._1), 1), false)).toSeq
      else
        prevHist :+ RootSet(write(removed.sortBy(_._1), 1), false)
    TableRoot(liveSets ++ histSets, previous.toSeq.flatMap(_.absorbed) ++ absorbed.map(_._1))

  end buildTable

  /**
    * Rows sorted by the min of the lowest column id with statistics, then by file id, so row groups
    * of a root partition set cluster that column's values
    */
  private def clustered(rows: Seq[(FileId, PartitionRow)]): Seq[(FileId, PartitionRow)] =
    val key = rows.flatMap(_._2.file.stats.map(_.columnId)).minOption
    key match
      case None =>
        rows.sortBy(_._1)
      case Some(c) =>
        def min(p: PartitionRow): LogValue = p
          .file
          .stats
          .find(_.columnId == c)
          .map(_.min)
          .getOrElse(NullValue)
        // Ranks types first, so values of mixed types still sort in a total order
        def rank(v: LogValue): Int =
          v match
            case NullValue =>
              0
            case LongValue(_) | DoubleValue(_) =>
              1
            case StringValue(_) =>
              2
            case BoolValue(_) =>
              3
            case _ =>
              4
        given Ordering[LogValue] =
          (a, b) =>
            val r = rank(a).compare(rank(b))
            if r != 0 then
              r
            else if CatalogSemantics.below(a, b) then
              -1
            else if CatalogSemantics.below(b, a) then
              1
            else
              0
        rows.sortBy((f, p) => (min(p), f))
    end match

  end clustered

end CatalogRoots

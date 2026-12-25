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
import wvlet.lang.lstore.RowVersion
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.util.control.NonFatal

/**
  * What a root records of the files of one of its partition sets: the segment with their
  * [[FileIndex]], the least and greatest id, their bytes, the oldest seq their rows date from, how
  * many a rewrite would merge (under 32 MiB, and in none of the table's own partition sets), and in
  * a history set the least and greatest seq that removed one
  */
case class RootSetIndex(
    segment: SegmentRef,
    first: FileId,
    last: FileId,
    bytes: Long,
    oldest: Long,
    small: Long,
    removedFrom: Option[Long] = None,
    removedTo: Option[Long] = None
):
  /** Whether the set may hold file `f` */
  def mayHold(f: FileId): Boolean =
    val ord = summon[Ordering[FileId]]
    ord.lteq(first, f) && ord.lteq(f, last)

/**
  * A partition set of a root: data files a table added up to the root's seq, with each row's file
  * id. `live` sets hold the files live at the root's seq, the others the files removed by then,
  * which only reads of earlier versions open. `index` is None in root formats before 3
  */
case class RootSet(set: PartitionSet, live: Boolean, index: Option[RootSetIndex] = None)

/**
  * A table's part of a root: its root partition sets, and the table's own partition sets (by
  * pointer id) whose rows the root sets hold too, so reads don't open them. The live sets hold
  * disjoint ranges of file ids, in order, and the history sets are in the order of their removals
  */
case class TableRoot(sets: Seq[RootSet], absorbed: Seq[LogId]):
  private val absorbedIds: Set[LogId] = absorbed.toSet

  def absorbs(pointer: LogId): Boolean = absorbedIds.contains(pointer)

/**
  * A root of the catalog at `seq` (`roots/<seq>`): every data file added at or before `seq`, by
  * table, in partition sets, which are the only copy a catalog that adopts the root has of them.
  * The root is only an access path: the files a read sees are those of full replay
  * (`WvletFormal/LogCatalog/Roots.lean` and `ColumnarRoots.lean`). `state` holds the other
  * relations at `seq`, so the catalog replays only the batches after it. `stateHash` is the
  * [[CatalogStateHash]] at `seq` when the root was written with one, which `wvlet catalog check`
  * compares with full replay. A root of a `format` before 3 has the files in `state` too, and its
  * partition sets only for their statistics
  */
case class CatalogRoot(
    seq: Long,
    tables: Map[LogId, TableRoot],
    state: RootState,
    stateHash: Option[String] = None,
    format: Int = CatalogRoots.formatVersion
):
  /** Whether the root's partition sets are the only copy of the files it covers */
  def columnar: Boolean = format >= 3

  /** Whether only the root's partition sets hold data file `f`, if it exists */
  def covers(f: FileId): Boolean = columnar && f.seq <= seq

  /** Whether the root holds the rows of table `t`'s partition set `pointer` */
  def absorbs(t: LogId, pointer: LogId): Boolean =
    columnar && pointer.seq <= seq && tables.get(t).exists(_.absorbs(pointer))

  def sets: Seq[RootSet] = tables.values.flatMap(_.sets).toSeq

  /** The paths of the root's partition sets */
  def partitionSetPaths: Set[String] = sets.map(_.set.path).toSet

  /** The file indexes of the root's partition sets */
  def indexes: Seq[SegmentRef] = sets.flatMap(_.index).map(_.segment)

  /** Every segment the root names */
  def segments: Seq[SegmentRef] = state.segments ++ indexes

  /** Every file the root names: its partition sets and segments */
  def filePaths: Set[String] = partitionSetPaths ++ segments.map(_.path)

end CatalogRoot

/** Writes, reads, and builds roots of the catalog */
object CatalogRoots extends LogSupport:
  /** The format of the root payload this build writes; it reads roots of formats 1 and 2 too */
  val formatVersion = 3

  /** A table's partition sets under this many files are rewritten into its root sets */
  val maxAbsorbedFiles = 1024

  /** The number of files a writer puts in one root partition set */
  val setFiles = 32 * 1024

  // Root sets are read by row group, so their groups are kept small
  private val rowGroupBytes = 64L * 1024

  private def opt[A](a: Option[A])(f: A => LogValue): LogValue = a.map(f).getOrElse(NullValue)

  private def indexValue(i: RootSetIndex): LogValue = ArrayValue(
    Seq(
      StringValue(i.segment.path),
      LongValue(i.segment.checksum),
      LongValue(i.segment.keys),
      CatalogCodec.fileId(i.first),
      CatalogCodec.fileId(i.last),
      LongValue(i.bytes),
      LongValue(i.oldest),
      LongValue(i.small),
      opt(i.removedFrom)(LongValue(_)),
      opt(i.removedTo)(LongValue(_))
    )
  )

  /** Encodes a root of format 3 */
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
                      BoolValue(s.live),
                      opt(s.index)(indexValue)
                    )
                  )
                )
            ),
            ArrayValue(tr.absorbed.map(CatalogCodec.id))
          )
        )
      }
    val hash = root.stateHash.map(StringValue(_)).getOrElse(NullValue)
    LogRootCodec.encode(
      LogRoot(
        root.seq,
        formatVersion,
        ArrayValue(Seq(ArrayValue(tables), hash, CatalogSegments.encode(root.state)))
      )
    )

  end encode

  def decode(bytes: Array[Byte]): CatalogRoot =
    val r                         = LogRootCodec.decode(bytes)
    def bad(v: LogValue): Nothing =
      throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid root entry: ${v}")
    if r.version < 1 || r.version > formatVersion then
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"Root format ${r.version} isn't supported (expected ${formatVersion})")
    def toOpt(v: LogValue): Option[Long] =
      v match
        case NullValue =>
          None
        case LongValue(x) =>
          Some(x)
        case other =>
          bad(other)
    def toIndex(v: LogValue): RootSetIndex =
      v match
        case ArrayValue(
              Seq(
                StringValue(path),
                LongValue(checksum),
                LongValue(keys),
                first,
                last,
                LongValue(bytes),
                LongValue(oldest),
                LongValue(small),
                from,
                to
              )
            ) =>
          RootSetIndex(
            SegmentRef(path, checksum, keys),
            CatalogCodec.toFileId(first),
            CatalogCodec.toFileId(last),
            bytes,
            oldest,
            small,
            toOpt(from),
            toOpt(to)
          )
        case other =>
          bad(other)
    val (tablesValue, stateHash, state) =
      r.payload match
        case ArrayValue(Seq(ts, StringValue(h), s)) =>
          (ts, Some(h), CatalogSegments.decode(s, r.version))
        case ArrayValue(Seq(ts, NullValue, s)) =>
          (ts, None, CatalogSegments.decode(s, r.version))
        case other =>
          bad(other)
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
                            BoolValue(live),
                            index*
                          )
                        )
                        if index.size == (
                          if r.version >= 3 then
                            1
                          else
                            0
                        ) =>
                      RootSet(
                        PartitionSet(
                          path,
                          count.toInt,
                          rows,
                          checksum,
                          CatalogCodec.toStats(stats)
                        ),
                        live,
                        index.headOption.map(toIndex)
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
    CatalogRoot(r.seq, tables.toMap, state, stateHash, r.version)

  end decode

  /**
    * The latest root of `storage` at or before `maxSeq` that can be decoded and whose partition
    * sets and file indexes (in `database`) are intact. A root that can't be read is skipped with a
    * warning, so a catalog falls back to an earlier root or to full replay
    */
  def read(storage: LogStorage, database: LogStorage, maxSeq: Long): Option[CatalogRoot] = readWith(
    storage,
    database,
    maxSeq,
    segments = false
  )((_, _) => ()).map(_._1)

  /**
    * The root at `seq` for a catalog that already holds the state at it, or None when it can't be
    * read. Its files are read and checked on first use
    */
  private[lstore] def readOnly(
      storage: LogStorage,
      database: LogStorage,
      seq: Long
  ): Option[CatalogRoot] = readAt(storage, database, seq, segments = false, lazyFiles = true)(
    (_, _) => ()
  ).map(_._1)

  /**
    * The first `size` batches after the root [[load]] adopts, read together with its files: `found`
    * holds the root's seq and the batches after it, as an opener's first replay window
    */
  private[lstore] class TailWindow(val size: Int):
    @volatile
    var found: Option[(Long, IndexedSeq[Option[Array[Byte]]])] = None

  /** `roots/latest` and the bytes of the root it names, read before [[load]] needs them */
  private[lstore] case class RootHint(seq: Option[Long], bytes: Option[Array[Byte]])

  /** Reads `roots/latest`, then the root it names, so opening can overlap them with other reads */
  private[lstore] def readHint(storage: LogStorage): RootHint =
    val seq = LogRootCodec.hint(storage)
    // A failed read leaves the root to load, which skips a root it can't read
    val bytes =
      try
        seq.filter(_ > 0).flatMap(s => storage.read(LogStorage.rootPath(s)))
      catch
        case NonFatal(_) =>
          None
    RootHint(seq, bytes)

  /**
    * [[read]], also loading the root's segments: a root whose segments are missing or fail their
    * checksum is skipped like one whose partition sets are. For opening, so it starts from the root
    * `roots/latest` names (`0`: none yet; `hint` when already read), when the log still follows it,
    * and lists `roots/` only without a usable hint. With `lazyFiles`, what a reader reads on first
    * use isn't read or checked here: the workspace chunks, and the partition sets, file indexes,
    * and commit chunks of a root of format 3. Without it, the root returned is intact as a whole,
    * which truncation relies on. `intact` names the root partition sets the caller read and checked
    * already, which aren't read again
    */
  private[lstore] def load(
      storage: LogStorage,
      database: LogStorage,
      maxSeq: Long,
      readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]] = None,
      hint: Option[RootHint] = None,
      tail: Option[TailWindow] = None,
      lazyFiles: Boolean = false,
      intact: String => Boolean = _ => false
  ): Option[(CatalogRoot, LoadedState)] =
    def segmentsOf(r: CatalogRoot, read: String => Option[Array[Byte]]): LoadedState =
      CatalogSegments
        .load(r.state, read, Option.when(lazyFiles)(database.read))
        .withStatistics(
          if r.columnar then
            Map.empty
          else
            r.sets
              .flatMap(s => PartitionSets.decodeRoot(read(s.set.path).get))
              .map(f => f.id -> f.row.file.stats)
              .toMap
        )
    // Only for the latest root: below a bound, the hint may name an older root than the bound's
    val h = Option.when(maxSeq == Long.MaxValue)(hint.getOrElse(readHint(storage)))
    h.flatMap(_.seq) match
      // No root yet: replay from the start, while the log still starts at 1
      case Some(0L) if storage.read(LogStorage.logPath(1)).isDefined =>
        None
      case Some(seq) if seq > 0 =>
        readAt(
          storage,
          database,
          seq,
          segments = true,
          h.flatMap(_.bytes),
          tail,
          lazyFiles,
          intact
        )(segmentsOf)
          .filter((r, _) => followed(storage, r, readAll))
          .orElse(
            readWith(storage, database, maxSeq, segments = true, tail, lazyFiles, intact)(
              segmentsOf
            )
          )
      case _ =>
        readWith(storage, database, maxSeq, segments = true, tail, lazyFiles, intact)(segmentsOf)

  end load

  /**
    * Whether the log still holds every batch after root `r`, so a reader can start from it without
    * listing: truncation deletes only batches older than the grace period, so it holds them when
    * the root's batch is young, and else when no truncation mark is above `r.seq + 1`
    */
  private def followed(
      storage: LogStorage,
      r: CatalogRoot,
      readAll: Option[Seq[String] => Seq[Option[Array[Byte]]]]
  ): Boolean =
    System.currentTimeMillis() - r.state.timeMillis < LogStorage.GraceMillis / 2 ||
      !LogTruncationMarks.readAfter(storage, LogTruncationMarks.Empty, readAll).deleted(r.seq + 1)

  private def readWith[A](
      storage: LogStorage,
      database: LogStorage,
      maxSeq: Long,
      segments: Boolean,
      tail: Option[TailWindow] = None,
      lazyFiles: Boolean = false,
      intact: String => Boolean = _ => false
  )(load: (CatalogRoot, String => Option[Array[Byte]]) => A): Option[(CatalogRoot, A)] =
    LogRootCodec
      .seqs(storage)
      .iterator
      .filter(_ <= maxSeq)
      .flatMap(seq =>
        readAt(
          storage,
          database,
          seq,
          segments,
          tail = tail,
          lazyFiles = lazyFiles,
          intact = intact
        )(load)
      )
      .nextOption()

  // Root `seq` with what `load` reads of it, or None when it is missing or fails a check
  private def readAt[A](
      storage: LogStorage,
      database: LogStorage,
      seq: Long,
      segments: Boolean,
      known: Option[Array[Byte]] = None,
      tail: Option[TailWindow] = None,
      lazyFiles: Boolean = false,
      intact: String => Boolean = _ => false
  )(load: (CatalogRoot, String => Option[Array[Byte]]) => A): Option[(CatalogRoot, A)] =
    try
      val path  = LogStorage.rootPath(seq)
      val bytes = known
        .orElse(storage.read(path))
        .getOrElse(throw StatusCode.UNEXPECTED_STATE.newException(s"${path} is missing"))
      val root = decode(bytes)
      if root.seq != seq then
        throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"${path} is of seq ${root.seq}")
      // Before format 3, opening reads the statistics from the sets
      val sets =
        if !root.columnar then
          root.sets.toIndexedSeq
        else if lazyFiles then
          IndexedSeq.empty
        else
          root.sets.filterNot(s => intact(s.set.path)).toIndexedSeq
      val indexes =
        if lazyFiles then
          Nil
        else
          root.indexes
      val named =
        if !segments then
          Nil
        else if lazyFiles then
          root.state.openSegments
        else
          root.state.segments
      val paths = (sets.map(_.set.path) ++ (named ++ indexes).map(_.path)).distinct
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
      indexes.foreach { i =>
        val index = read(i.path).getOrElse(
          throw StatusCode.UNEXPECTED_STATE.newException(s"File index ${i.path} is missing")
        )
        if PartitionSets.checksum(index) != i.checksum then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"File index ${i.path} fails its checksum")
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
    * The root at `seq` with `state`: tables whose files didn't change since `prev` keep its sets,
    * and another table keeps those none of whose files changed. New root partition sets, of about
    * `setFiles` files each, are written to `database`. `seq` must be applied. `floor` gives the
    * branch's recorded floors: a table's partition set that expiry deleted stays out of the root
    */
  def build(
      relations: CatalogRelations,
      prev: Option[CatalogRoot],
      seq: Long,
      state: RootState,
      database: LogStorage,
      pruning: RootPruning = RootPruning.none,
      setFiles: Int = setFiles,
      floor: () => BranchFloor = () => BranchFloor()
  ): CatalogRoot =
    // An older format's files are all in memory, so its sets are written again
    val previous = prev.filter(_.columnar)
    val prevSeq  = previous.fold(0L)(_.seq)
    // A horizon that moved since `prev` prunes the history sets of every table
    val moved  = pruning.horizon > 0 && CatalogView(relations, prevSeq).horizon != pruning.horizon
    val tables = (
      previous.toSeq.flatMap(_.tables.keys) ++ relations.partitions.entries.map(_._1._1) ++
        relations.partitionSets.entries.map(_._1._1)
    ).distinct.toIndexedSeq
    val expired                      = expiredSets(relations, previous, seq, database, floor)
    def isChanged(t: LogId): Boolean =
      !previous.exists(_.tables.contains(t)) ||
        relations.changes.at(seq).lookup(t).exists(_.lastFileChangeSeq > prevSeq)
    val (toWrite, kept) = tables.partition(t => moved || isChanged(t))
    // On an object store, each table to write waits for a few requests
    val written =
      LogCatalog.parallelCalls(toWrite.size) { i =>
        val t = toWrite(i)
        t ->
          TableRootWriter(
            relations,
            t,
            previous.flatMap(_.tables.get(t)),
            prevSeq,
            seq,
            database,
            pruning,
            moved,
            setFiles,
            expired
          ).write()
      }
    val parts = (kept.map(t => t -> previous.get.tables(t)) ++ written).filter((_, r) =>
      r.sets.nonEmpty || r.absorbed.nonEmpty
    )
    CatalogRoot(seq, parts.toMap, state)

  end build

  // The small partition sets not in the root `previous` that expiry deleted: storage lacks them, and
  // no version at or above their table's floor reads them
  private def expiredSets(
      relations: CatalogRelations,
      previous: Option[CatalogRoot],
      seq: Long,
      database: LogStorage,
      floor: () => BranchFloor
  ): Set[String] =
    lazy val floors = floor()
    val unread      =
      relations
        .partitionSets
        .entries
        .collect {
          case ((t, ptr), vs)
              if ptr.seq <= seq && vs.last.row.set.count < maxAbsorbedFiles &&
                !previous.exists(_.absorbs(t, ptr)) =>
            (t, vs.last)
        }
        .filterNot { (t, v) =>
          val from = v.addedSeq.max(floors.of(t).min(seq))
          relations
            .tables
            .versions(t)
            .exists(tv => tv.addedSeq.max(from) < tv.removedSeq.min(v.removedSeq))
        }
        .map(_._2.row.set.path)
        .toIndexedSeq
    LogCatalog
      .parallelCalls(unread.size)(i => Option.when(database.info(unread(i)).isEmpty)(unread(i)))
      .flatten
      .toSet

  end expiredSets

  // Writes the part of table `t` in the root at `seq`
  private class TableRootWriter(
      relations: CatalogRelations,
      t: LogId,
      previous: Option[TableRoot],
      prevSeq: Long,
      seq: Long,
      database: LogStorage,
      pruning: RootPruning,
      moved: Boolean,
      setFiles: Int,
      expired: Set[String]
  ):
    private val source  = relations.setSource
    private val opOrder = summon[Ordering[LogId]]
    // The seqs at which the table's own files were removed after the previous root
    private val alone: Map[FileId, Long] =
      relations
        .tombstones
        .entriesFrom((t, FileId.min))
        .takeWhile(_._1._1 == t)
        .collect {
          case ((_, f), vs)
              if vs.head.addedSeq <= seq && relations.isOwn(t, f) && !relations.inLargeSet(t, f) =>
            f -> vs.head.addedSeq
        }
        .toMap

    private val all: Seq[(LogId, Long)] = relations
      .retiredAll
      .versions(t)
      .filter(v => v.addedSeq <= seq)
      .map(v => v.row -> v.addedSeq)

    private var written = 0

    // The table's partition sets whose files the root holds
    private var absorbedIds = Set.empty[LogId]

    // The seq that removed file `f` of a partition set or of the previous root's live sets
    private def removalOf(f: FileId): Long =
      (alone.get(f) ++ all.find((op, _) => opOrder.lt(f.opId, op)).map(_._2))
        .minOption
        .getOrElse(Long.MaxValue)

    def write(): TableRoot =
      // Files added since the previous root, whose rows are in memory
      val inMemory =
        relations
          .partitions
          .entriesFrom((t, FileId.after(prevSeq)))
          .takeWhile(_._1._1 == t)
          .collect {
            case ((_, f), vs) if f.seq <= seq && !vs.last.row.isDelete =>
              RootFile(f, vs.last.row, RootPruning.asOf(vs.last, seq).removedSeq)
          }
          .toSeq
      // The table's small partition sets not absorbed yet
      val absorbed =
        relations
          .partitionSets
          .entriesFrom((t, LogId.min))
          .takeWhile(_._1._1 == t)
          .collect {
            case ((_, ptr), vs)
                if ptr.seq <= seq && !previous.exists(_.absorbs(ptr)) &&
                  vs.last.row.set.count < maxAbsorbedFiles =>
              ptr -> RootPruning.asOf(vs.last, seq)
          }
          .filterNot((_, v) => expired.contains(v.row.set.path))
          .toSeq
      val absorbedFiles = absorbed.flatMap { (ptr, v) =>
        val e = v.row
        source
          .rows(e, Nil)
          .map { (n, p) =>
            val f = FileId(ptr.seq, ptr.tx, ptr.ord, n)
            // Older builds retired a whole set by its pointer alone
            RootFile(f, p.copy(since = e.since), removalOf(f).min(v.removedSeq))
          }
      }
      absorbedIds = (previous.toSeq.flatMap(_.absorbed) ++ absorbed.map(_._1)).toSet
      val prevLive = previous.toSeq.flatMap(_.sets).filter(_.live)
      val prevHist = previous.toSeq.flatMap(_.sets).filterNot(_.live)
      // The previous live sets, read only when a file of theirs was removed
      val parts = prevLive.map { s =>
        val i       = s.index.get
        val removed =
          alone.keysIterator.exists(i.mayHold) ||
            all.exists((op, _) => opOrder.lt(i.first.opId, op))
        if removed then
          Right(source.scanRoot(s.set).map(f => f.copy(removed = removalOf(f.id))))
        else
          Left(s)
      }
      val added = (inMemory ++ absorbedFiles).sortBy(_.id)
      val gone  = (parts.flatMap(_.getOrElse(Nil)) ++ added).filter(_.removed != Long.MaxValue)
      val live  =
        pack(
          parts.map(_.map(_.filter(_.removed == Long.MaxValue))) :+
            Right(added.filter(_.removed == Long.MaxValue)),
          live = true
        )(_.sortBy(_.id))
      val history =
        pack(prevHist.map(pruned) :+ Right(gone.filter(retained)), live = false)(
          _.sortBy(f => (f.removed, f.id))
        )
      TableRoot(live ++ history, absorbedIds.toSeq.sorted)

    end write

    // Whether a read at or above the horizon, or at a pin, sees the removed file
    private def retained(f: RootFile): Boolean =
      pruning == RootPruning.none || pruning.keep(RowVersion(f.id.seq, f.removed, ()))

    // A history set under the moved horizon, without the files no read sees any more
    private def pruned(s: RootSet): Either[RootSet, Seq[RootFile]] =
      if !moved || s.index.flatMap(_.removedFrom).exists(_ > pruning.horizon) then
        Left(s)
      else
        val files = source.scanRoot(s.set)
        val kept  = files.filter(retained)
        if kept.size == files.size then
          Left(s)
        else
          Right(kept)

    /**
      * The sets that hold `parts`, in order: a set to keep, or files to write. Files to write take
      * in the neighbouring sets under half of `setFiles`, so no two neighbours stay that small, and
      * are cut at `setFiles` in the order of `sorted`
      */
    private def pack(parts: Seq[Either[RootSet, Seq[RootFile]]], live: Boolean)(
        sorted: Seq[RootFile] => Seq[RootFile]
    ): Seq[RootSet] =
      def small(s: RootSet) = s.set.count * 2 < setFiles
      val out               = Seq.newBuilder[RootSet]
      // Small sets not known yet to be next to files to write, and the files to write
      var held          = Vector.empty[RootSet]
      var files         = Vector.empty[RootFile]
      def flush(): Unit =
        out ++= held
        held = Vector.empty
        if files.nonEmpty then
          val groups = sorted(files).grouped(setFiles).toVector
          val cut    =
            if groups.size > 1 && groups.last.size * 2 < setFiles then
              groups.dropRight(2) :+ (groups(groups.size - 2) ++ groups.last)
            else
              groups
          out ++= cut.map(writeSet(_, live))
          files = Vector.empty
      parts.foreach {
        case Left(s) if small(s) && files.nonEmpty =>
          files ++= source.scanRoot(s.set)
        case Left(s) if small(s) =>
          held :+= s
        case Left(s) =>
          flush()
          out += s
        case Right(fs) if fs.nonEmpty =>
          files ++= held.flatMap(s => source.scanRoot(s.set)) ++ fs
          held = Vector.empty
        case Right(_) =>
      }
      flush()
      out.result()

    end pack

    private def writeSet(files: Seq[RootFile], live: Boolean): RootSet =
      val path = s"partition_sets/${t}/root-${seq}-${ULID.newULIDString}-${written}.parquet"
      written += 1
      val bytes = PartitionSets.encodeRoot(t.toString, clustered(files), Some(rowGroupBytes))
      if !database.putOwnIfAbsent(path, bytes) then
        throw StatusCode.UNEXPECTED_STATE.newException(s"${path} exists already")
      val columns = files.flatMap(_.row.file.stats.map(_.columnId)).distinct.sorted
      val set     = PartitionSets.pointer(path, bytes, columns, files.map(_.row.file))
      val byId    = files.sortBy(_.id)
      val index   = FileIndex.encode(
        FileIndex.of(byId.map(f => IndexedFile(f.id, f.row.since, f.removed)))
      )
      val segment = s"segments/${seq}-${ULID.newULIDString}"
      if !database.putOwnIfAbsent(segment, index) then
        throw StatusCode.UNEXPECTED_STATE.newException(s"${segment} exists already")
      RootSet(
        set,
        live,
        Some(
          RootSetIndex(
            SegmentRef(segment, PartitionSets.checksum(index), files.size),
            byId.head.id,
            byId.last.id,
            files.map(_.row.file.bytes).sum,
            files.map(f => f.row.sinceOf(f.id)).min,
            files.count(f =>
              !f.row.file.isExternal && f.row.file.bytes < RewriteOptions.DefaultSmallBytes &&
                !absorbedIds.contains(f.id.opId)
            ),
            Option.when(!live)(files.map(_.removed).min),
            Option.when(!live)(files.map(_.removed).max)
          )
        )
      )

    end writeSet

  end TableRootWriter

  /**
    * Rows sorted by the min of the lowest column id with statistics, then by file id, so row groups
    * of a root partition set cluster that column's values
    */
  private def clustered(rows: Seq[RootFile]): Seq[RootFile] =
    val key = rows.flatMap(_.row.file.stats.map(_.columnId)).minOption
    key match
      case None =>
        rows.sortBy(_.id)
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
        rows.sortBy(f => (min(f.row), f.id))
    end match

  end clustered

end CatalogRoots

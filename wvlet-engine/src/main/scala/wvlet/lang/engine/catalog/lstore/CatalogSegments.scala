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
import wvlet.lang.lstore.LogRelation
import wvlet.lang.lstore.LogSegmentCodec
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.RowVersion
import wvlet.lang.lstore.Unloaded
import wvlet.uni.util.ULID

/** A segment file of a root: its path, the CRC32 of its bytes, and how many keys it holds */
case class SegmentRef(path: String, checksum: Long, keys: Long)

/**
  * The commits of seqs `from + 1` to `to` that a segment holds, and the table changes later ones
  * replaced there; `segment` counts the transactions. `txIds` is the least and greatest transaction
  * id among them, None in root formats before 3, whose chunks are read at open
  */
case class CommitChunk(
    from: Long,
    to: Long,
    segment: SegmentRef,
    txIds: Option[(String, String)] = None
):
  /** Whether the chunk may hold transaction `txId` */
  def mayHold(txId: String): Boolean = txIds.exists((lo, hi) => lo <= txId && txId <= hi)

/**
  * What a commit chunk holds: commits by transaction id, several versions of one id oldest first,
  * and changes of tables and workspaces, those of one table oldest first
  */
case class ChunkRows(
    commits: IndexedSeq[(String, CommitRow)],
    changes: IndexedSeq[(LogId, RowVersion[TableChange])]
):
  def size: Int = commits.size + changes.size

  def ++(o: ChunkRows): ChunkRows = ChunkRows(commits ++ o.commits, changes ++ o.changes)

/**
  * The `workspace_files` and `path_changes` rows of one workspace's paths from `first` to `last`,
  * which a segment holds keyed by path
  */
case class WorkspaceChunk(first: String, last: String, segment: SegmentRef)

/**
  * The part of a root beyond statistics: the state of every relation at the root's seq, in
  * segments. `files` holds each table's delete files and the removal rows its root partition sets
  * don't hold (in root formats before 3, every data file entry and removal row), `workspaces` each
  * workspace's entries and path changes in chunks by path, `relations` the other relations but
  * commits, and `commits` the commits in chunks by seq, the only copy a reader has of them; later
  * roots reuse what didn't change. `timeMillis`, `revision`, `retiredBytes`, and `retiredFiles` are
  * what replay would have at the root's seq: the batch time, the newest protocol revision
  * committed, and the bytes and files retired
  */
case class RootState(
    timeMillis: Long,
    revision: Long,
    retiredBytes: Long,
    retiredFiles: Long,
    relations: SegmentRef,
    files: Map[LogId, SegmentRef],
    commits: Seq[CommitChunk],
    workspaces: Map[LogId, Seq[WorkspaceChunk]] = Map.empty
):
  /** The segments opening the root reads: the others are read on first use */
  def openSegments: Seq[SegmentRef] =
    Seq(relations) ++ files.values ++ commits.filter(_.txIds.isEmpty).map(_.segment)

  /** Every segment the root names */
  def segments: Seq[SegmentRef] =
    Seq(relations) ++ files.values ++ commits.map(_.segment) ++
      workspaces.values.flatten.map(_.segment)

/**
  * Relation rows decoded from the segments of a root, which replace the relations' rows. With
  * `chunks`, the workspace chunks are left to read with it when a read or write touches them
  */
private[lstore] class LoadedState(
    val state: RootState,
    val relations: Map[String, Seq[(LogValue, Seq[RowVersion[LogValue]])]],
    val chunks: Option[String => Option[Array[Byte]]] = None,
    val statistics: Map[FileId, Seq[ColumnStats]] = Map.empty
):
  /** With the statistics of data files, which root formats before 3 hold apart from their rows */
  def withStatistics(s: Map[FileId, Seq[ColumnStats]]): LoadedState = LoadedState(
    state,
    relations,
    chunks,
    s
  )

/**
  * Writes and reads the segments of roots. A segment is a [[LogSegmentCodec]] file whose payload is
  * `[[relation name, [[key, [[added_seq, removed_seq or nil, row]...]]...]]...]`
  */
object CatalogSegments:
  /** The format of segment payloads this build writes and reads */
  val formatVersion = 1

  /** More small commit chunks than this are merged into one */
  val maxCommitChunks = 8

  /** The number of paths a writer puts in one workspace chunk */
  val chunkPaths = 4096

  // ---- Row encodings, per relation ----

  private case class Codec[K, R](
      relation: CatalogRelations => LogRelation[K, R],
      key: K => LogValue,
      toKey: LogValue => K,
      row: R => LogValue,
      toRow: LogValue => R
  )

  private def bad(what: String, v: LogValue): Nothing =
    throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Invalid root segment ${what}: ${v}")

  private def opt[A](a: Option[A])(f: A => LogValue): LogValue = a.map(f).getOrElse(NullValue)

  private def toOpt[A](v: LogValue)(f: LogValue => A): Option[A] = Option.when(v != NullValue)(f(v))

  private def long(v: LogValue): Long =
    v match
      case LongValue(x) =>
        x
      case other =>
        bad("number", other)

  private def str(v: LogValue): String =
    v match
      case StringValue(x) =>
        x
      case other =>
        bad("string", other)

  private def fields(v: LogValue, n: Int, what: String): Seq[LogValue] =
    v match
      case ArrayValue(xs) if xs.size == n =>
        xs
      case other =>
        bad(what, other)

  private def setValue(s: PartitionSet): LogValue = ArrayValue(
    Seq(
      StringValue(s.path),
      LongValue(s.count),
      LongValue(s.rows),
      LongValue(s.checksum),
      CatalogCodec.stats(s.stats)
    )
  )

  private def toSet(v: LogValue): PartitionSet =
    fields(v, 5, "partition set") match
      case Seq(StringValue(p), LongValue(c), LongValue(r), LongValue(k), ArrayValue(st)) =>
        PartitionSet(p, c.toInt, r, k, CatalogCodec.toStats(st))
      case _ =>
        bad("partition set", v)

  // `[schema id or nil, name]`
  private val names = Codec[(Option[LogId], String), LogId](
    _.names,
    (s, n) => ArrayValue(Seq(opt(s)(CatalogCodec.id), StringValue(n))),
    v =>
      fields(v, 2, "name key") match
        case Seq(s, n) =>
          (toOpt(s)(CatalogCodec.toId), str(n))
    ,
    CatalogCodec.id,
    CatalogCodec.toId
  )

  private val schemas = Codec[LogId, String](
    _.schemas,
    CatalogCodec.id,
    CatalogCodec.toId,
    StringValue(_),
    str
  )

  private val tables = Codec[LogId, TableRow](
    _.tables,
    CatalogCodec.id,
    CatalogCodec.toId,
    t =>
      ArrayValue(
        Seq(
          StringValue(t.name),
          LongValue(t.schemaVersion),
          LongValue(t.nextColumnId),
          opt(t.parent)(CatalogCodec.id),
          opt(t.forkSeq)(LongValue(_)),
          LongValue(t.depth),
          CatalogCodec.pairs(t.properties.toSeq),
          opt(t.schema)(CatalogCodec.id)
        )
      ),
    v =>
      fields(v, 8, "table") match
        case Seq(n, sv, nc, parent, fork, depth, ArrayValue(props), schema) =>
          TableRow(
            str(n),
            long(sv).toInt,
            long(nc).toInt,
            toOpt(parent)(CatalogCodec.toId),
            toOpt(fork)(long),
            long(depth).toInt,
            CatalogCodec.toPairs(props).toMap,
            toOpt(schema)(CatalogCodec.toId)
          )
        case _ =>
          bad("table", v)
  )

  private val columns = Codec[(LogId, Int, Int), ColumnRow](
    _.columns,
    (t, v, c) => ArrayValue(Seq(CatalogCodec.id(t), LongValue(v), LongValue(c))),
    v =>
      fields(v, 3, "column key") match
        case Seq(t, sv, c) =>
          (CatalogCodec.toId(t), long(sv).toInt, long(c).toInt)
    ,
    c => ArrayValue(Seq(StringValue(c.name), StringValue(c.dataType))),
    v =>
      fields(v, 2, "column") match
        case Seq(n, t) =>
          ColumnRow(str(n), str(t))
  )

  private val partitions = Codec[(LogId, FileId), PartitionRow](
    _.partitions,
    (t, f) => ArrayValue(Seq(CatalogCodec.id(t), CatalogCodec.fileId(f))),
    v =>
      fields(v, 2, "file key") match
        case Seq(t, f) =>
          (CatalogCodec.toId(t), CatalogCodec.toFileId(f))
    ,
    // Only delete files are written, with their statistics and key column ids; the data files of
    // older formats have their statistics in the root's partition sets
    p =>
      val file =
        if p.isDelete then
          p.file
        else
          p.file.copy(stats = Nil)
      ArrayValue(
        Seq(
          CatalogCodec.dataFile(file),
          LongValue(p.schemaVersion),
          opt(p.since)(LongValue(_)),
          ArrayValue(p.keys.map(k => LongValue(k)))
        )
      )
    ,
    v =>
      fields(v, 4, "file") match
        case Seq(f, sv, since, ArrayValue(keys)) =>
          PartitionRow(
            CatalogCodec.toDataFile(f),
            long(sv).toInt,
            toOpt(since)(long),
            keys.map(k => long(k).toInt)
          )
        case _ =>
          bad("file", v)
  )

  private val partitionSets = Codec[(LogId, LogId), PartitionSetRow](
    _.partitionSets,
    (t, p) => ArrayValue(Seq(CatalogCodec.id(t), CatalogCodec.id(p))),
    v =>
      fields(v, 2, "partition set key") match
        case Seq(t, p) =>
          (CatalogCodec.toId(t), CatalogCodec.toId(p))
    ,
    p => ArrayValue(Seq(setValue(p.set), LongValue(p.schemaVersion), opt(p.since)(LongValue(_)))),
    v =>
      fields(v, 3, "partition set row") match
        case Seq(s, sv, since) =>
          PartitionSetRow(toSet(s), long(sv).toInt, toOpt(since)(long))
  )

  private def flag(v: LogValue): Boolean =
    v match
      case BoolValue(b) =>
        b
      case other =>
        bad("flag", other)

  private val tombstones = Codec[(LogId, FileId), Boolean](
    _.tombstones,
    partitions.key,
    partitions.toKey,
    BoolValue(_),
    flag
  )

  private val setTombstones = Codec[(LogId, LogId), Boolean](
    _.setTombstones,
    partitionSets.key,
    partitionSets.toKey,
    BoolValue(_),
    flag
  )

  private val retiredAll = Codec[LogId, LogId](
    _.retiredAll,
    CatalogCodec.id,
    CatalogCodec.toId,
    CatalogCodec.id,
    CatalogCodec.toId
  )

  private val changes = Codec[LogId, TableChange](
    _.changes,
    CatalogCodec.id,
    CatalogCodec.toId,
    c => ArrayValue(Seq(LongValue(c.lastChangeSeq), LongValue(c.lastFileChangeSeq))),
    v =>
      fields(v, 2, "change") match
        case Seq(a, b) =>
          TableChange(long(a), long(b))
  )

  private val snapshots = Codec[String, SnapshotRow](
    _.snapshots,
    StringValue(_),
    str,
    s => ArrayValue(Seq(opt(s.table)(CatalogCodec.id), LongValue(s.seq))),
    v =>
      fields(v, 2, "snapshot") match
        case Seq(t, s) =>
          SnapshotRow(toOpt(t)(CatalogCodec.toId), long(s))
  )

  private val commits = Codec[String, CommitRow](
    _.commits,
    StringValue(_),
    str,
    c =>
      ArrayValue(
        Seq(LongValue(c.seq), StringValue(c.author), StringValue(c.kind), LongValue(c.timeMillis))
      ),
    v =>
      fields(v, 4, "commit") match
        case Seq(s, a, k, t) =>
          CommitRow(long(s), str(a), str(k), long(t))
  )

  private val horizons = Codec[String, Long](_.horizons, StringValue(_), str, LongValue(_), long)

  private val workspaces = Codec[LogId, WorkspaceRow](
    _.workspaces,
    CatalogCodec.id,
    CatalogCodec.toId,
    w =>
      ArrayValue(
        Seq(
          StringValue(w.name),
          CatalogCodec.pairs(w.properties.toSeq),
          opt(w.schema)(CatalogCodec.id)
        )
      ),
    v =>
      fields(v, 3, "workspace") match
        case Seq(StringValue(n), ArrayValue(props), s) =>
          WorkspaceRow(n, CatalogCodec.toPairs(props).toMap, toOpt(s)(CatalogCodec.toId))
        case _ =>
          bad("workspace", v)
  )

  // A workspace path key: `[workspace id, logical path]`
  private def pathKey(k: (LogId, String)): LogValue = ArrayValue(
    Seq(CatalogCodec.id(k._1), StringValue(k._2))
  )

  private def toPathKey(v: LogValue): (LogId, String) =
    fields(v, 2, "workspace path") match
      case Seq(w, p) =>
        (CatalogCodec.toId(w), str(p))

  private val workspaceFiles = Codec[(LogId, String), WorkspaceEntry](
    _.workspaceFiles,
    pathKey,
    toPathKey,
    CatalogCodec.entry,
    CatalogCodec.toEntry
  )

  private val pathChanges = Codec[(LogId, String), Long](
    _.pathChanges,
    pathKey,
    toPathKey,
    LongValue(_),
    long
  )

  private val merges = Codec[LogId, MergeRow](
    _.merges,
    CatalogCodec.id,
    CatalogCodec.toId,
    m => ArrayValue(CatalogCodec.mergeFields(m)),
    v => CatalogCodec.toMerge(fields(v, 6, "merge"))
  )

  // Every relation by its segment name; the order is the order of a segment's payload
  private val codecs: Seq[(String, Codec[?, ?])] = Seq(
    "names"           -> names,
    "tables"          -> tables,
    "columns"         -> columns,
    "partitions"      -> partitions,
    "partition_sets"  -> partitionSets,
    "tombstones"      -> tombstones,
    "set_tombstones"  -> setTombstones,
    "retired_all"     -> retiredAll,
    "changes"         -> changes,
    "snapshots"       -> snapshots,
    "commits"         -> commits,
    "horizon"         -> horizons,
    "schemas"         -> schemas,
    "workspaces"      -> workspaces,
    "workspace_files" -> workspaceFiles,
    "path_changes"    -> pathChanges,
    "merges"          -> merges
  )

  // The relations of the `relations` segment; `files` segments hold the per-table ones
  private val shared = Seq(
    "names",
    "tables",
    "columns",
    "partition_sets",
    "set_tombstones",
    "retired_all",
    "changes",
    "snapshots",
    "horizon",
    "schemas",
    "workspaces",
    "merges"
  )

  // The relations of a workspace chunk, keyed by path
  private val chunked = Seq("workspace_files" -> workspaceFiles, "path_changes" -> pathChanges)

  // ---- Versions as of a seq ----

  /**
    * The versions of `vs` a read at or before `seq` sees, with removals after `seq` undone, that
    * `keep` keeps
    */
  private def asOf[R](
      vs: Seq[RowVersion[R]],
      seq: Long,
      keep: RowVersion[R] => Boolean
  ): Seq[RowVersion[R]] = vs.filter(_.addedSeq <= seq).map(RootPruning.asOf(_, seq)).filter(keep)

  private def versionsValue[R](vs: Seq[RowVersion[R]], row: R => LogValue): LogValue = ArrayValue(
    vs.map(v =>
      ArrayValue(
        Seq(
          LongValue(v.addedSeq),
          if v.isOpen then
            NullValue
          else
            LongValue(v.removedSeq)
          ,
          row(v.row)
        )
      )
    )
  )

  // The entries `rows` of `codec`'s relation as of `seq`, encoded
  private def entries[K, R](
      codec: Codec[K, R],
      rows: Iterator[(K, Seq[RowVersion[R]])],
      seq: Long,
      keep: RowVersion[R] => Boolean
  ): Seq[LogValue] =
    rows
      .flatMap { (k, vs) =>
        val kept = asOf(vs, seq, keep)
        Option.when(kept.nonEmpty)(ArrayValue(Seq(codec.key(k), versionsValue(kept, codec.row))))
      }
      .toSeq

  private def codecOf(name: String): Codec[?, ?] =
    codecs
      .collectFirst {
        case (n, c) if n == name =>
          c
      }
      .get

  private def write(
      database: LogStorage,
      seq: Long,
      parts: Seq[(String, Seq[LogValue])]
  ): SegmentRef =
    val payload = ArrayValue(
      parts.map((name, es) => ArrayValue(Seq(StringValue(name), ArrayValue(es))))
    )
    val bytes = LogSegmentCodec.encode(formatVersion, payload)
    val path  = s"segments/${seq}-${ULID.newULIDString}"
    if !database.putOwnIfAbsent(path, bytes) then
      throw StatusCode.UNEXPECTED_STATE.newException(s"${path} exists already")
    SegmentRef(path, PartitionSets.checksum(bytes), parts.map(_._2.size.toLong).sum)

  // Whether any version of `rows` was added or removed in (`from`, `to`]
  private def changedIn[K, R](rows: Iterator[(K, Seq[RowVersion[R]])], from: Long, to: Long) = rows
    .exists((_, vs) =>
      vs.exists(v =>
        (v.addedSeq > from && v.addedSeq <= to) || (v.removedSeq > from && v.removedSeq <= to)
      )
    )

  // The entries of table `t` in a relation keyed by (table, file id)
  private def ofTable[R](
      relation: LogRelation[(LogId, FileId), R],
      t: LogId
  ): Iterator[((LogId, FileId), Seq[RowVersion[R]])] = relation
    .entriesFrom((t, FileId.min))
    .takeWhile(_._1._1 == t)

  // The rows of table `t`'s files segment: its delete files, and the removals its root partition
  // sets don't hold. Those hold every other data file and removal
  private def deletesOf(relations: CatalogRelations, t: LogId) = ofTable(relations.partitions, t)
    .filter(_._2.last.row.isDelete)

  private def removalsOf(relations: CatalogRelations, t: LogId) = ofTable(relations.tombstones, t)
    .filter { case ((_, f), _) =>
      !relations.isOwn(t, f) || relations.inLargeSet(t, f)
    }

  /**
    * Writes the segments of the state of `relations` at `seq` (applied) to `database`, without the
    * row versions and commits `pruning` drops. A table's file segment and the commit chunks of
    * `prev`, when it is under the same horizon, are reused when nothing changed them since `prev`'s
    * seq: the commit rule adds no pin below an unchanged horizon (`Horizon.lean`,
    * `pins_below_stable`)
    */
  def build(
      relations: CatalogRelations,
      seq: Long,
      prev: Option[CatalogRoot],
      timeMillis: Long,
      revision: Long,
      retiredBytes: Long,
      retiredFiles: Long,
      database: LogStorage,
      pruning: RootPruning = RootPruning.none,
      chunkPaths: Int = chunkPaths,
      chunkCommits: Int = CatalogRoots.setFiles
  ): RootState =
    val shared_ = write(
      database,
      seq,
      shared.map(n =>
        val codec = codecOf(n).asInstanceOf[Codec[Any, Any]]
        // The commit chunks hold the changes later ones replaced
        val keep: RowVersion[Any] => Boolean =
          if n == "changes" then
            _.isOpen
          else
            pruning.keep
        n -> entries(codec, codec.relation(relations).entries, seq, keep)
      )
    )
    val prevFull = prev
      .map(r => r.seq -> r.state)
      .filter((s, _) => CatalogView(relations, s).horizon == pruning.horizon)
    val tableIds =
      (relations.partitions.entries.map(_._1._1) ++ relations.tombstones.entries.map(_._1._1))
        .toSeq
        .distinct
    val files = tableIds.flatMap { t =>
      // An older format's files segment holds the files the sets now do
      val reused = prevFull
        .filter(_ => prev.exists(_.columnar))
        .flatMap { (prevSeq, s) =>
          s.files
            .get(t)
            .filterNot(_ =>
              changedIn(deletesOf(relations, t), prevSeq, seq) ||
                changedIn(removalsOf(relations, t), prevSeq, seq)
            )
        }
      reused
        .orElse {
          val parts = Seq(
            "partitions" -> entries(partitions, deletesOf(relations, t), seq, pruning.keep),
            "tombstones" -> entries(tombstones, removalsOf(relations, t), seq, pruning.keep)
          )
          // A table whose every file version is pruned needs no segment
          Option.when(parts.exists(_._2.nonEmpty))(write(database, seq, parts))
        }
        .map(t -> _)
    }
    val chunks = commitChunks(
      relations,
      prev.filter(_.columnar),
      seq,
      database,
      pruning,
      moved = prevFull.isEmpty,
      chunkCommits
    )
    // What a horizon that moved since the previous root takes from its workspace chunks
    val expired: Option[RowVersion[?] => Boolean] = prev
      .filter(_ => prevFull.isEmpty)
      .map { r =>
        val before = RootPruning.of(relations, r.seq)
        v => before.keep(v) && !pruning.keep(v)
      }
    val workspaces = workspaceIds(relations).flatMap { w =>
      val prevChunks = prev.flatMap(_.state.workspaces.get(w)).getOrElse(Nil)
      val written    = workspaceChunks(
        relations,
        w,
        prevChunks,
        prev.fold(-1L)(_.seq),
        seq,
        database,
        pruning,
        expired,
        chunkPaths
      )
      Option.when(written.nonEmpty)(w -> written)
    }
    RootState(
      timeMillis,
      revision,
      retiredBytes,
      retiredFiles,
      shared_,
      files.toMap,
      chunks,
      workspaces.toMap
    )

  end build

  /**
    * The commit chunks of a root at `seq`, in seq order: those of `prev`, the previous root of
    * format 3, and the commits after it, which are all the relation holds. When the horizon
    * `moved`, the chunks below it are read again for the commits still retained. Small chunks at
    * the end are merged with the new commits once they are many or make up half a chunk
    */
  private def commitChunks(
      relations: CatalogRelations,
      prev: Option[CatalogRoot],
      seq: Long,
      database: LogStorage,
      pruning: RootPruning,
      moved: Boolean,
      chunkCommits: Int
  ): Seq[CommitChunk] =
    val prevSeq                           = prev.fold(0L)(_.seq)
    def rowsOf(c: CommitChunk): ChunkRows = relations.setSource.chunkRows(c)

    def writeChunk(chunk: ChunkRows): CommitChunk =
      val rows = chunk.commits
      val byId = rows.groupBy(_._1).toSeq.sortBy(_._1)
      val ref  = write(
        database,
        seq,
        Seq(
          "commits" ->
            byId.map { (tx, vs) =>
              // A transaction committed again below the horizon has several versions
              val rs       = vs.map(_._2).sortBy(_.seq)
              val removals = rs.drop(1).map(_.seq) :+ Long.MaxValue
              val versions = rs.zip(removals).map((r, end) => RowVersion(r.seq, end, r))
              ArrayValue(Seq(StringValue(tx), versionsValue(versions, commits.row)))
            },
          "changes" ->
            chunk
              .changes
              .groupMap(_._1)(_._2)
              .toSeq
              .sortBy(_._1)
              .map((t, vs) => ArrayValue(Seq(changes.key(t), versionsValue(vs, changes.row))))
        )
      )
      val seqs = rows.map(_._2.seq) ++ chunk.changes.map(_._2.removedSeq)
      CommitChunk(
        seqs.min - 1,
        seqs.max,
        ref.copy(keys = byId.size),
        Some((byId.head._1, byId.last._1))
      )
    end writeChunk

    // Cut into chunks of `chunkCommits`, the commits of one seq kept together, each with the changes
    // replaced up to its last seq, and the last chunk with the rest
    def cut(all: ChunkRows): Seq[CommitChunk] =
      val rows   = all.commits
      val groups = Vector.newBuilder[Seq[(String, CommitRow)]]
      var rest   = rows.sortBy(_._2.seq).toVector
      while rest.nonEmpty do
        // A rest of up to one and a half chunks stays whole
        if rest.size * 2 <= chunkCommits.toLong * 3 then
          groups += rest
          rest = Vector.empty
        else
          val last      = rest(chunkCommits - 1)._2.seq
          val (now, up) = rest.span(_._2.seq <= last)
          groups += now
          rest = up
      var left = all.changes.sortBy(_._2.removedSeq).toVector
      val cuts = groups.result()
      cuts
        .zipWithIndex
        .map { (g, i) =>
          val (now, later) =
            if i == cuts.size - 1 then
              (left, Vector.empty)
            else
              left.span(_._2.removedSeq <= g.last._2.seq)
          left = later
          writeChunk(ChunkRows(g.toIndexedSeq, now))
        }

    val addedCommits =
      relations
        .commits
        .entriesFrom("")
        .flatMap((tx, vs) => vs.map(v => tx -> v.row))
        .filter((_, r) => r.seq > prevSeq && r.seq <= seq && pruning.keepCommit(r.seq))
        .toVector
    val addedChanges =
      relations
        .changes
        .entries
        .flatMap((t, vs) => vs.map(t -> _))
        .filter((_, v) => v.removedSeq > prevSeq && v.removedSeq <= seq && pruning.keep(v))
        .toVector
    // Changes a named version still reads, whose chunk has no commit left: the next one takes them
    var carried = Vector.empty[(LogId, RowVersion[TableChange])]
    val all     = prev
      .toSeq
      .flatMap(_.state.commits)
      .flatMap { c =>
        if carried.isEmpty && !(moved && c.from + 1 < pruning.horizon) then
          Seq(c)
        else
          val rows = rowsOf(c)
          val kept = ChunkRows(
            rows.commits.filter((_, r) => pruning.keepCommit(r.seq)),
            carried ++ rows.changes.filter((_, v) => pruning.keep(v))
          )
          if carried.isEmpty && kept.size == rows.size then
            Seq(c)
          else if kept.commits.isEmpty then
            carried = kept.changes.toVector
            Nil
          else
            carried = Vector.empty
            cut(kept)
      }
    val added    = ChunkRows(addedCommits, carried ++ addedChanges)
    val small    = all.reverse.takeWhile(_.segment.keys * 2 < chunkCommits).reverse
    val smallAll = small.map(_.segment.keys).sum + addedCommits.size
    if addedCommits.isEmpty then
      all
    else if small.nonEmpty && (small.size + 1 > maxCommitChunks || smallAll * 2 >= chunkCommits)
    then
      all.dropRight(small.size) ++ cut((small.map(rowsOf) :+ added).reduce(_ ++ _))
    else
      all ++ cut(added)

  end commitChunks

  // ---- Workspace chunks ----

  // Every workspace id with rows in `workspace_files` or `path_changes`, found by seeking past each
  private def workspaceIds(relations: CatalogRelations): Seq[LogId] =
    def after(w: LogId): LogId =
      if w.ord < Int.MaxValue then
        w.copy(ord = w.ord + 1)
      else if w.tx < Int.MaxValue then
        LogId(w.seq, w.tx + 1, Int.MinValue)
      else
        LogId(w.seq + 1, Int.MinValue, Int.MinValue)
    def ids[R](relation: LogRelation[(LogId, String), R]): Iterator[LogId] =
      Iterator.unfold(LogId.min)(from =>
        relation
          .loadedEntriesWhile((from, ""))(_ => true)
          .nextOption()
          .map((k, _) => k._1 -> after(k._1))
      ) ++ relation.unloadedRanges.map(_.first._1)
    (ids(relations.workspaceFiles) ++ ids(relations.pathChanges)).toSeq.distinct.sorted

  // The rows of workspace `w` with a path in [`lo`, `hi`), None for no bound, keyed by path
  private def range[R](
      relation: LogRelation[(LogId, String), R],
      w: LogId,
      lo: Option[String],
      hi: Option[String]
  ): Iterator[(String, Seq[RowVersion[R]])] = relation
    .entriesWhile((w, lo.getOrElse("")))((v, p) => v == w && hi.forall(p < _))
    .map((k, vs) => k._2 -> vs)

  // [[range]] over the loaded rows only: an unloaded range is unchanged since the adopted root
  private def loadedRange[R](
      relation: LogRelation[(LogId, String), R],
      w: LogId,
      lo: Option[String],
      hi: Option[String]
  ): Iterator[(String, Seq[RowVersion[R]])] = relation
    .loadedEntriesWhile((w, lo.getOrElse("")))((v, p) => v == w && hi.forall(p < _))
    .map((k, vs) => k._2 -> vs)

  /**
    * The chunks of workspace `w` in a root at `seq`. Chunk `i` of `prev` (the previous root's, at
    * `prevSeq`) owns the paths from its first path to the next chunk's, the first chunk also those
    * before it and the last those after it. A chunk none of whose paths changed after `prevSeq` and
    * that has no version `expired` takes is reused, so that a process that follows the roots
    * needn't read it; each run of changed ones is written again, cut into chunks of `chunkPaths`
    * paths, the last merged into the one before when under half of that
    */
  private def workspaceChunks(
      relations: CatalogRelations,
      w: LogId,
      prev: Seq[WorkspaceChunk],
      prevSeq: Long,
      seq: Long,
      database: LogStorage,
      pruning: RootPruning,
      expired: Option[RowVersion[?] => Boolean],
      chunkPaths: Int
  ): Seq[WorkspaceChunk] =
    def rewrite(lo: Option[String], hi: Option[String]): Seq[WorkspaceChunk] =
      val files   = range(relations.workspaceFiles, w, lo, hi).buffered
      val changes = range(relations.pathChanges, w, lo, hi).buffered
      val paths   =
        Iterator
          .continually {
            val f = files.headOption.map(_._1)
            val c = changes.headOption.map(_._1)
            (f, c) match
              case (None, None) =>
                None
              case _ =>
                val p  = (f ++ c).min
                val fv =
                  if f.contains(p) then
                    files.next()._2
                  else
                    Nil
                val cv =
                  if c.contains(p) then
                    changes.next()._2
                  else
                    Nil
                Some((p, asOf(fv, seq, pruning.keep), asOf(cv, seq, pruning.keep)))
          }
          .takeWhile(_.isDefined)
          .flatten
          .filter((_, fv, cv) => fv.nonEmpty || cv.nonEmpty)
          .toVector
      val groups = paths.grouped(chunkPaths).toVector
      val cut    =
        if groups.size > 1 && groups.last.size * 2 < chunkPaths then
          groups.dropRight(2) :+ (groups(groups.size - 2) ++ groups.last)
        else
          groups
      cut.map { g =>
        val ref = write(
          database,
          seq,
          Seq(
            "workspace_files" ->
              g.collect {
                case (p, fv, _) if fv.nonEmpty =>
                  ArrayValue(Seq(StringValue(p), versionsValue(fv, workspaceFiles.row)))
              },
            "path_changes" ->
              g.collect {
                case (p, _, cv) if cv.nonEmpty =>
                  ArrayValue(Seq(StringValue(p), versionsValue(cv, pathChanges.row)))
              }
          )
        )
        WorkspaceChunk(g.head._1, g.last._1, ref)
      }
    end rewrite

    if prev.isEmpty then
      rewrite(None, None)
    else
      val los                      = None +: prev.tail.map(c => Some(c.first))
      val his                      = prev.tail.map(c => Some(c.first)) :+ None
      def touched(i: Int): Boolean =
        changedIn(loadedRange(relations.workspaceFiles, w, los(i), his(i)), prevSeq, seq) ||
          changedIn(loadedRange(relations.pathChanges, w, los(i), his(i)), prevSeq, seq)
      // An unread chunk stays unread; both of its relations are in the one segment read here
      def expires(i: Int, gone: RowVersion[?] => Boolean): Boolean =
        loadedRange(relations.workspaceFiles, w, los(i), his(i)).exists(_._2.exists(gone)) ||
          loadedRange(relations.pathChanges, w, los(i), his(i)).exists(_._2.exists(gone)) || (
            relations.workspaceFiles.isUnloaded((w, prev(i).first)) &&
              chunkParts(w, prev(i), database.read).exists(_._2.exists(_._2.exists(gone)))
          )
      val changed = prev.indices.map(touched)
      val marks   =
        expired.fold(changed)(gone =>
          LogCatalog.parallelCalls(prev.size)(i => changed(i) || expires(i, gone))
        )
      val out = Seq.newBuilder[WorkspaceChunk]
      var i   = 0
      while i < prev.size do
        if !marks(i) then
          out += prev(i)
          i += 1
        else
          var j = i
          while j + 1 < prev.size && marks(j + 1) do
            j += 1
          out ++= rewrite(los(i), his(j))
          i = j + 1
      out.result()
    end if

  end workspaceChunks

  /**
    * Decodes the segments of `state`, read by `read`; fails on a missing or bad one. With
    * `lazyChunks`, the workspace chunks are read with it when a read or write first touches their
    * paths
    */
  private[lstore] def load(
      state: RootState,
      read: String => Option[Array[Byte]],
      lazyChunks: Option[String => Option[Array[Byte]]] = None
  ): LoadedState =
    val plain = state.openSegments.flatMap(ref => parts(ref, read, codecs.map(_._1)))
    // Reads take the commits from the chunks: without `lazyChunks`, they are only checked
    if lazyChunks.isEmpty then
      state.commits.filter(_.txIds.isDefined).foreach(c => chunkRows(c.segment, read))
    state
      .workspaces
      .foreach { (w, cs) =>
        if cs.exists(c => c.first > c.last) ||
          cs.zip(cs.drop(1)).exists((a, b) => a.last >= b.first)
        then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"The chunks of workspace ${w} overlap or are out of order")
      }
    val chunks =
      if lazyChunks.isDefined then
        Nil
      else
        state.workspaces.toSeq.flatMap((w, cs) => cs.flatMap(chunkParts(w, _, read)))
    LoadedState(
      state,
      (plain ++ chunks).groupMap(_._1)(_._2).view.mapValues(_.flatten).toMap,
      lazyChunks
    )

  end load

  /** What a commit chunk's segment holds */
  private[lstore] def chunkRows(ref: SegmentRef, read: String => Option[Array[Byte]]): ChunkRows =
    val ps = parts(ref, read, Seq("commits", "changes"))
    def rowsOf[K, R](codec: Codec[K, R], name: String): IndexedSeq[(K, RowVersion[R])] =
      ps.filter(_._1 == name)
        .flatMap(_._2)
        .flatMap((k, vs) => vs.map(v => codec.toKey(k) -> v.copy(row = codec.toRow(v.row))))
        .toIndexedSeq
    ChunkRows(rowsOf(commits, "commits").map((tx, v) => tx -> v.row), rowsOf(changes, "changes"))

  // The relations of chunk `c` of workspace `w`, keyed by (workspace, path)
  private def chunkParts(
      w: LogId,
      c: WorkspaceChunk,
      read: String => Option[Array[Byte]]
  ): Seq[(String, Seq[(LogValue, Seq[RowVersion[LogValue]])])] = parts(
    c.segment,
    read,
    chunked.map(_._1)
  ).map { (name, es) =>
    name ->
      es.map { (k, vs) =>
        val path = str(k)
        if path < c.first || path > c.last then
          throw StatusCode
            .CORRUPTED_LOG_RECORD
            .newException(s"Root segment ${c.segment.path} holds ${path}, outside its chunk")
        pathKey((w, path)) -> vs
      }
  }

  // The relations of segment `ref`, each a name in `names` with its keys and their versions
  private def parts(
      ref: SegmentRef,
      read: String => Option[Array[Byte]],
      names: Seq[String]
  ): Seq[(String, Seq[(LogValue, Seq[RowVersion[LogValue]])])] =
    val bytes = read(ref.path).getOrElse(
      throw StatusCode.UNEXPECTED_STATE.newException(s"Root segment ${ref.path} is missing")
    )
    if PartitionSets.checksum(bytes) != ref.checksum then
      throw StatusCode
        .CORRUPTED_LOG_RECORD
        .newException(s"Root segment ${ref.path} fails its checksum")
    val (version, payload) = LogSegmentCodec.decode(bytes)
    if version != formatVersion then
      throw StatusCode
        .UNSUPPORTED_LOG_FORMAT
        .newException(s"Root segment format ${version} isn't supported")
    payload match
      case ArrayValue(ps) =>
        ps.map { p =>
          fields(p, 2, "relation") match
            case Seq(StringValue(name), ArrayValue(es)) if names.contains(name) =>
              name ->
                es.map(e =>
                  fields(e, 2, "entry") match
                    case Seq(k, ArrayValue(vs)) =>
                      k ->
                        vs.map(v =>
                          fields(v, 3, "version") match
                            case Seq(a, r, row) =>
                              RowVersion(
                                long(a),
                                if r == NullValue then
                                  Long.MaxValue
                                else
                                  long(r)
                                ,
                                row
                              )
                        )
                    case _ =>
                      bad("entry", e)
                )
            case _ =>
              bad("relation", p)
        }
      case other =>
        bad("payload", other)
    end match

  end parts

  /**
    * Replaces the rows of every relation with `loaded`'s, leaving its unread chunks to load on
    * first touch; only before any batch is applied
    */
  private[lstore] def restore(loaded: LoadedState, relations: CatalogRelations): Unit =
    codecs.foreach((name, codec) =>
      restoreOne(codec, loaded.relations.getOrElse(name, Nil), relations)
    )
    if loaded.statistics.nonEmpty then
      relations
        .partitions
        .replaceRows((k, p) =>
          loaded
            .statistics
            .get(k._2)
            .filterNot(_ => p.isDelete)
            .map(s => p.copy(file = p.file.copy(stats = s)))
        )
    loaded
      .chunks
      .foreach { read =>
        val chunks = loaded.state.workspaces.toSeq.flatMap((w, cs) => cs.map(w -> _))
        relations
          .workspaceFiles
          .defer(chunks.map((w, c) => unloaded(workspaceFiles, w, c, read, relations)))
        relations
          .pathChanges
          .defer(chunks.map((w, c) => unloaded(pathChanges, w, c, read, relations)))
      }

  // The rows of `name`'s relation in decoded chunk `parts`
  private def chunkRows[R](
      name: String,
      codec: Codec[(LogId, String), R],
      parts: Map[String, Seq[(LogValue, Seq[RowVersion[LogValue]])]]
  ): Seq[((LogId, String), Seq[RowVersion[R]])] = parts
    .getOrElse(name, Nil)
    .map((k, vs) => codec.toKey(k) -> vs.map(v => v.copy(row = codec.toRow(v.row))))

  // Chunk `c` of workspace `w` as an unloaded range of `codec`'s relation; loading it reads the
  // chunk into both workspace relations, once
  private def unloaded[R](
      codec: Codec[(LogId, String), R],
      w: LogId,
      c: WorkspaceChunk,
      read: String => Option[Array[Byte]],
      relations: CatalogRelations
  ): Unloaded[(LogId, String), R] =
    val first = (w, c.first)
    val name  = chunked.find(_._2 == codec).get._1
    Unloaded(
      first,
      (w, c.last),
      c.segment.path,
      () =>
        // Read outside the lock, which writes take too; a concurrent load of the same chunk
        // fills it once
        if relations.workspaceFiles.isUnloaded(first) then
          val ps    = chunkParts(w, c, read).toMap
          val files = chunkRows("workspace_files", workspaceFiles, ps)
          val paths = chunkRows("path_changes", pathChanges, ps)
          relations
            .workspaceLock
            .synchronized {
              relations.workspaceFiles.fill(first, files)
              relations.pathChanges.fill(first, paths)
            },
      () => chunkRows(name, codec, chunkParts(w, c, read).toMap)
    )

  private def restoreOne[K, R](
      codec: Codec[K, R],
      rows: Seq[(LogValue, Seq[RowVersion[LogValue]])],
      relations: CatalogRelations
  ): Unit = codec
    .relation(relations)
    .load(rows.map((k, vs) => codec.toKey(k) -> vs.map(v => v.copy(row = codec.toRow(v.row)))))

  // ---- Root payload ----

  private def refValue(r: SegmentRef): LogValue = ArrayValue(
    Seq(StringValue(r.path), LongValue(r.checksum), LongValue(r.keys))
  )

  private def toRef(v: LogValue): SegmentRef =
    fields(v, 3, "segment") match
      case Seq(p, c, k) =>
        SegmentRef(str(p), long(c), long(k))

  private def chunkValue(c: WorkspaceChunk): LogValue = ArrayValue(
    Seq(
      StringValue(c.first),
      StringValue(c.last),
      StringValue(c.segment.path),
      LongValue(c.segment.checksum),
      LongValue(c.segment.keys)
    )
  )

  private def toChunk(v: LogValue): WorkspaceChunk =
    fields(v, 5, "workspace chunk") match
      case Seq(first, last, p, c, k) =>
        WorkspaceChunk(str(first), str(last), SegmentRef(str(p), long(c), long(k)))

  /** The root payload's value of `s`, in root formats 2 and 3 */
  def encode(s: RootState): LogValue = ArrayValue(
    Seq(
      LongValue(s.timeMillis),
      LongValue(s.revision),
      LongValue(s.retiredBytes),
      LongValue(s.retiredFiles),
      refValue(s.relations),
      ArrayValue(
        s.files.toSeq.sortBy(_._1).map((t, r) => ArrayValue(Seq(CatalogCodec.id(t), refValue(r))))
      ),
      ArrayValue(
        s.commits
          .map(c =>
            ArrayValue(
              Seq(LongValue(c.from), LongValue(c.to), refValue(c.segment)) ++
                c.txIds.toSeq.flatMap((lo, hi) => Seq(StringValue(lo), StringValue(hi)))
            )
          )
      ),
      ArrayValue(
        s.workspaces
          .toSeq
          .sortBy(_._1)
          .map((w, cs) => ArrayValue(Seq(CatalogCodec.id(w), ArrayValue(cs.map(chunkValue)))))
      )
    )
  )

  /**
    * The state of a root of `rootFormat`: format 1 has no workspace chunks, its `relations` segment
    * holding every workspace's rows; later formats name them last
    */
  def decode(v: LogValue, rootFormat: Int): RootState =
    def state(
        time: LogValue,
        rev: LogValue,
        bytes: LogValue,
        retired: LogValue,
        rels: LogValue,
        files: Seq[LogValue],
        chunks: Seq[LogValue],
        workspaces: Seq[LogValue]
    ) = RootState(
      long(time),
      long(rev),
      long(bytes),
      long(retired),
      toRef(rels),
      files
        .map(f =>
          fields(f, 2, "file segment") match
            case Seq(t, r) =>
              CatalogCodec.toId(t) -> toRef(r)
        )
        .toMap,
      chunks.map(c =>
        c match
          case ArrayValue(Seq(a, b, r)) if rootFormat < 3 =>
            CommitChunk(long(a), long(b), toRef(r))
          case ArrayValue(Seq(a, b, r, lo, hi)) if rootFormat >= 3 =>
            CommitChunk(long(a), long(b), toRef(r), Some((str(lo), str(hi))))
          case _ =>
            bad("commit chunk", c)
      ),
      workspaces
        .map(w =>
          fields(w, 2, "workspace chunks") match
            case Seq(id, ArrayValue(cs)) =>
              CatalogCodec.toId(id) -> cs.map(toChunk)
            case _ =>
              bad("workspace chunks", w)
        )
        .groupMapReduce(_._1)(_._2)((_, _) => bad("root state", ArrayValue(workspaces)))
    )
    (rootFormat, v) match
      case (
            1,
            ArrayValue(Seq(time, rev, bytes, retired, rels, ArrayValue(files), ArrayValue(cs)))
          ) =>
        state(time, rev, bytes, retired, rels, files, cs, Nil)
      case (
            2 | 3,
            ArrayValue(
              Seq(
                time,
                rev,
                bytes,
                retired,
                rels,
                ArrayValue(files),
                ArrayValue(cs),
                ArrayValue(ws)
              )
            )
          ) =>
        state(time, rev, bytes, retired, rels, files, cs, ws)
      case _ =>
        bad("root state", v)

  end decode

end CatalogSegments

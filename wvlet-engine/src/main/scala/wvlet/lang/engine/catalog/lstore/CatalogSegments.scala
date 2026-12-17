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
import wvlet.uni.util.ULID

/** A segment file of a root: its path, the CRC32 of its bytes, and how many keys it holds */
case class SegmentRef(path: String, checksum: Long, keys: Long)

/** The commits of seqs `from + 1` to `to` that a segment holds */
case class CommitChunk(from: Long, to: Long, segment: SegmentRef)

/**
  * The part of a full root (format 3) beyond statistics: the state of every relation at the root's
  * seq, in segments. `files` holds each table's data file entries and removal rows, `relations` the
  * other relations but commits, and `commits` the commits in chunks by seq that later roots reuse.
  * `timeMillis`, `revision`, `retired`, and `retiredFiles` are what replay would have at the root's
  * seq: the batch time, the newest protocol revision committed, and the bytes and files retired (a
  * root written before `retiredFiles` counts none)
  */
case class RootState(
    timeMillis: Long,
    revision: Long,
    retired: Long,
    relations: SegmentRef,
    files: Map[LogId, SegmentRef],
    commits: Seq[CommitChunk],
    retiredFiles: Long = 0L
):
  /** Every segment the root names */
  def segments: Seq[SegmentRef] = Seq(relations) ++ files.values ++ commits.map(_.segment)

/** Relation rows decoded from the segments of a full root, which replace the relations' rows */
private[lstore] class LoadedState(
    val state: RootState,
    val relations: Map[String, Seq[(LogValue, Seq[RowVersion[LogValue]])]]
)

/**
  * Writes and reads the segments of full roots. A segment is a [[LogSegmentCodec]] file whose
  * payload is `[[relation name, [[key, [[added_seq, removed_seq or nil, row]...]]...]]...]`
  */
object CatalogSegments:
  /** The format of segment payloads this build writes and reads */
  val formatVersion = 1

  /** More commit chunks than this are merged into one */
  val maxCommitChunks = 8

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

  // A file or partition set row, with the seq its rows date from when a RewriteFiles added it
  private def sinceFields(v: LogValue, what: String): (Seq[LogValue], Option[Long]) =
    v match
      case ArrayValue(xs) if xs.size == 3 =>
        (xs.take(2), Some(long(xs(2))))
      case _ =>
        (fields(v, 2, what), None)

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

  // A name of `main` is its string, as before schemas; a name of schema `s` is `[s, name]`
  private val names = Codec[(Option[LogId], String), LogId](
    _.names,
    {
      case (None, n) =>
        StringValue(n)
      case (Some(s), n) =>
        ArrayValue(Seq(CatalogCodec.id(s), StringValue(n)))
    },
    {
      case StringValue(n) =>
        (None, n)
      case v =>
        fields(v, 2, "name key") match
          case Seq(s, n) =>
            (Some(CatalogCodec.toId(s)), str(n))
    },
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
          ArrayValue(
            t.properties.toSeq.sorted.map((k, v) => ArrayValue(Seq(StringValue(k), StringValue(v))))
          )
        ) ++ t.schema.map(CatalogCodec.id)
      ),
    v =>
      val fs =
        v match
          case ArrayValue(xs) if xs.size == 8 =>
            xs
          case _ =>
            fields(v, 7, "table")
      fs match
        case Seq(n, sv, nc, parent, fork, depth, ArrayValue(props), schema*) =>
          TableRow(
            str(n),
            long(sv).toInt,
            long(nc).toInt,
            Option.when(parent != NullValue)(CatalogCodec.toId(parent)),
            Option.when(fork != NullValue)(long(fork)),
            long(depth).toInt,
            props
              .map(p =>
                fields(p, 2, "property") match
                  case Seq(k, x) =>
                    str(k) -> str(x)
              )
              .toMap,
            schema.headOption.map(CatalogCodec.toId)
          )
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
    // The root's partition sets hold the statistics of data files; a delete file keeps its own
    // and its key column ids (reader feature `delete_files`)
    p =>
      if p.isDelete then
        ArrayValue(
          Seq(
            CatalogCodec.dataFile(p.file),
            LongValue(p.schemaVersion),
            p.since.map(LongValue(_)).getOrElse(NullValue),
            ArrayValue(p.keys.map(k => LongValue(k)))
          )
        )
      else
        ArrayValue(
          Seq(CatalogCodec.dataFile(p.file.copy(stats = Nil)), LongValue(p.schemaVersion)) ++
            p.since.map(LongValue(_))
        )
    ,
    v =>
      v match
        case ArrayValue(Seq(f, sv, since, ArrayValue(keys))) =>
          PartitionRow(
            CatalogCodec.toDataFile(f),
            long(sv).toInt,
            since match
              case NullValue =>
                None
              case other =>
                Some(long(other))
            ,
            keys.map(k => long(k).toInt)
          )
        case _ =>
          val (xs, since) = sinceFields(v, "file")
          xs match
            case Seq(f, sv) =>
              PartitionRow(CatalogCodec.toDataFile(f), long(sv).toInt, since)
  )

  private val partitionSets = Codec[(LogId, LogId), PartitionSetRow](
    _.partitionSets,
    (t, p) => ArrayValue(Seq(CatalogCodec.id(t), CatalogCodec.id(p))),
    v =>
      fields(v, 2, "partition set key") match
        case Seq(t, p) =>
          (CatalogCodec.toId(t), CatalogCodec.toId(p))
    ,
    p => ArrayValue(Seq(setValue(p.set), LongValue(p.schemaVersion)) ++ p.since.map(LongValue(_))),
    v =>
      val (xs, since) = sinceFields(v, "partition set row")
      xs match
        case Seq(s, sv) =>
          PartitionSetRow(toSet(s), long(sv).toInt, since)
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
          SnapshotRow(Option.when(t != NullValue)(CatalogCodec.toId(t)), long(s))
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
          WorkspaceRow(
            n,
            CatalogCodec.toPairs(props).toMap,
            Option.when(s != NullValue)(CatalogCodec.toId(s))
          )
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

  // Relations of features builds before them don't know: left out of a segment while empty
  private val optionalRelations = Set(
    "schemas",
    "workspaces",
    "workspace_files",
    "path_changes",
    "merges"
  )

  // The relations of the `relations` segment; `files` segments hold the per-table ones
  private val shared = Seq(
    "names",
    "tables",
    "columns",
    "partition_sets",
    "set_tombstones",
    "changes",
    "snapshots",
    "horizon",
    "schemas",
    "workspaces",
    "workspace_files",
    "path_changes",
    "merges"
  )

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
    val path  = s"segments/${seq}-${ULID.newULIDString}.seg"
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

  /**
    * Writes the segments of the state of `relations` at `seq` (applied) to `database`, without the
    * row versions and commits `pruning` drops. A table's file segment and the commit chunks of
    * `prev`, when it is a full root under the same horizon, are reused when nothing changed them
    * since `prev`'s seq: the commit rule adds no pin below an unchanged horizon (`Horizon.lean`,
    * `pins_below_stable`)
    */
  def build(
      relations: CatalogRelations,
      seq: Long,
      prev: Option[CatalogRoot],
      timeMillis: Long,
      revision: Long,
      retired: Long,
      retiredFiles: Long,
      database: LogStorage,
      pruning: RootPruning = RootPruning.none
  ): RootState =
    val shared_ = write(
      database,
      seq,
      shared
        .map(n =>
          val codec = codecOf(n).asInstanceOf[Codec[Any, Any]]
          n -> entries(codec, codec.relation(relations).entries, seq, pruning.keep)
        )
        // Builds before schemas don't know the relation: leave it out while it has no rows
        .filter((n, es) => !optionalRelations.contains(n) || es.nonEmpty)
    )
    val prevFull = prev
      .flatMap(r => r.full.map(r.seq -> _))
      .filter((s, _) => CatalogView(relations, s).horizon == pruning.horizon)
    val tableIds =
      (relations.partitions.entries.map(_._1._1) ++ relations.tombstones.entries.map(_._1._1))
        .toSeq
        .distinct
    val files = tableIds.flatMap { t =>
      val reused = prevFull.flatMap { (prevSeq, s) =>
        s.files
          .get(t)
          .filterNot(_ =>
            changedIn(ofTable(relations.partitions, t), prevSeq, seq) ||
              changedIn(ofTable(relations.tombstones, t), prevSeq, seq)
          )
      }
      reused
        .orElse {
          val parts = Seq(
            "partitions" ->
              entries(partitions, ofTable(relations.partitions, t), seq, pruning.keep),
            "tombstones" -> entries(tombstones, ofTable(relations.tombstones, t), seq, pruning.keep)
          )
          // A table whose every file version is pruned needs no segment
          Option.when(parts.exists(_._2.nonEmpty))(write(database, seq, parts))
        }
        .map(t -> _)
    }
    // Commits are never removed, and pruned only by a horizon: chunks before `prev`'s seq stay
    val (fromSeq, kept) = prevFull.fold((0L, Seq.empty[CommitChunk]))((s, st) => (s, st.commits))
    def chunk(from: Long): CommitChunk = CommitChunk(
      from,
      seq,
      write(
        database,
        seq,
        Seq(
          "commits" ->
            entries(
              commits,
              relations.commits.entries.filter(_._2.headOption.exists(_.addedSeq > from)),
              seq,
              v => pruning.keepCommit(v.row.seq)
            )
        )
      )
    )
    val chunks =
      if fromSeq >= seq then
        kept
      else if kept.size + 1 > maxCommitChunks then
        Seq(chunk(0L))
      else
        kept :+ chunk(fromSeq)
    RootState(timeMillis, revision, retired, shared_, files.toMap, chunks, retiredFiles)

  end build

  /** Decodes every segment of `state`, read by `read`; fails on a missing or bad one */
  private[lstore] def load(state: RootState, read: String => Option[Array[Byte]]): LoadedState =
    val all = state
      .segments
      .flatMap { ref =>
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
          case ArrayValue(parts) =>
            parts.map { p =>
              fields(p, 2, "relation") match
                case Seq(StringValue(name), ArrayValue(es)) if codecs.exists(_._1 == name) =>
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
      }
    LoadedState(state, all.groupMapReduce(_._1)(_._2)(_ ++ _))

  end load

  /** Replaces the rows of every relation with `loaded`'s; only before any batch is applied */
  private[lstore] def restore(loaded: LoadedState, relations: CatalogRelations): Unit = codecs
    .foreach((name, codec) => restoreOne(codec, loaded.relations.getOrElse(name, Nil), relations))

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

  /** The root payload's value of `s` */
  def encode(s: RootState): LogValue = ArrayValue(
    Seq(
      LongValue(s.timeMillis),
      LongValue(s.revision),
      LongValue(s.retired),
      refValue(s.relations),
      ArrayValue(
        s.files.toSeq.sortBy(_._1).map((t, r) => ArrayValue(Seq(CatalogCodec.id(t), refValue(r))))
      ),
      ArrayValue(
        s.commits.map(c => ArrayValue(Seq(LongValue(c.from), LongValue(c.to), refValue(c.segment))))
      ),
      LongValue(s.retiredFiles)
    )
  )

  def decode(v: LogValue): RootState =
    val state =
      v match
        case ArrayValue(xs) if xs.size == 6 =>
          ArrayValue(xs :+ LongValue(0L))
        case other =>
          other
    fields(state, 7, "root state") match
      case Seq(time, rev, retired, rels, ArrayValue(files), ArrayValue(chunks), retiredFiles) =>
        RootState(
          long(time),
          long(rev),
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
            fields(c, 3, "commit chunk") match
              case Seq(a, b, r) =>
                CommitChunk(long(a), long(b), toRef(r))
          ),
          long(retiredFiles)
        )
      case _ =>
        bad("root state", v)

  end decode

end CatalogSegments

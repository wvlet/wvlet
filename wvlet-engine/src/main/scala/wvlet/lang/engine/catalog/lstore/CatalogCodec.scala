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
import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.catalog.lstore.CatalogCondition.*
import wvlet.lang.lstore.LogCondition
import wvlet.lang.lstore.LogOperation
import wvlet.lang.lstore.LogTransaction
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*

/**
  * The log encoding of catalog operations and conditions. Tags are never reused, and a field list
  * only grows at its end
  */
object CatalogCodec:
  private object OpTag:
    val CreateTable        = 1
    val DropTable          = 2
    val RenameTable        = 3
    val SetSchema          = 4
    val AddFiles           = 5
    val RetireFiles        = 6
    val RetireAll          = 7
    val CreateSnapshot     = 8
    val CloneTable         = 9
    val AttachPartitionSet = 10
    val SetProperties      = 11
    val RestoreTable       = 12
    val RewriteFiles       = 13
    val SetHorizon         = 14
    val CreateSchema       = 15
    val DropSchema         = 16
    val RenameSchema       = 17
    val AddDeletes         = 18
    val CreateWorkspace    = 19
    val PutFiles           = 20
    val DeleteFiles        = 21
    val CommitMessage      = 22
    val MergeFrom          = 23

  private object CondTag:
    val NoFileChangeSince   = 1
    val NoMatchingFileSince = 2
    val NoPathChangeSince   = 3
    val ReusesObjects       = 4

  /** The format feature a commit of `op` needs, if any */
  def featureOf(op: LogOperation): Option[LogFeature] =
    op.tag match
      case OpTag.RestoreTable =>
        Some(LogFeature.RestoreTable)
      case OpTag.RewriteFiles if op.fields.size > 3 =>
        Some(LogFeature.DeleteFiles)
      case OpTag.RewriteFiles =>
        Some(LogFeature.RewriteFiles)
      case OpTag.AddDeletes =>
        Some(LogFeature.DeleteFiles)
      case OpTag.SetHorizon =>
        Some(LogFeature.LogTruncation)
      case OpTag.CreateSchema | OpTag.DropSchema | OpTag.RenameSchema =>
        Some(LogFeature.Schemas)
      case OpTag.CreateWorkspace | OpTag.PutFiles | OpTag.DeleteFiles | OpTag.CommitMessage =>
        Some(LogFeature.Workspaces)
      case OpTag.MergeFrom =>
        Some(LogFeature.MergeFrom)
      case _ =>
        None

  private def withSchema(fields: Seq[LogValue], schema: Option[LogId]): Seq[LogValue] =
    fields ++ schema.map(id)

  /**
    * The format features a transaction needs: `column_ids` when it changes a table's schema without
    * retiring all its files (a metadata-only schema change), so files of older schema versions stay
    */
  def requiredFeatures(tx: LogTransaction): Set[LogFeature] =
    val ops = tx
      .operations
      .filter(o => o.tag == OpTag.SetSchema || o.tag == OpTag.RetireAll)
      .map(decode)
    // A schema change keeps files of the older version unless all the table's files retire after it
    val keepsFiles = ops
      .zipWithIndex
      .exists {
        case (SetSchema(t, _, _), i) =>
          !ops.drop(i + 1).contains(RetireAll(t))
        case _ =>
          false
      }
    val workspaceConditions = tx
      .conditions
      .exists(c => c.tag == CondTag.NoPathChangeSince || c.tag == CondTag.ReusesObjects)
    val mainCommits = tx
      .operations
      .filter(setsProperties)
      .map(decode)
      .exists {
        case SetProperties(_, props) =>
          props.contains(LogMerges.MainCommitsProperty)
        case CreateWorkspace(_, props, _) =>
          props.contains(LogMerges.MainCommitsProperty)
        case _ =>
          false
      }
    Set(LogFeature.ColumnIds).filter(_ => keepsFiles) ++
      Set(LogFeature.Workspaces).filter(_ => workspaceConditions) ++
      Set(LogFeature.MergeFrom).filter(_ => mainCommits)

  end requiredFeatures

  /** Whether `op` adds data or delete files: `AddFiles`, `AttachPartitionSet`, or `AddDeletes` */
  def addsFiles(op: LogOperation): Boolean =
    op.tag == OpTag.AddFiles || op.tag == OpTag.AttachPartitionSet || op.tag == OpTag.AddDeletes

  /** The tables `tx` adds delete files to */
  def deleteTables(tx: LogTransaction): Set[LogId] =
    tx.operations
      .filter(_.tag == OpTag.AddDeletes)
      .map(decode)
      .collect {
        case AddDeletes(t, _, _, _) if !t.isRelative =>
          t
      }
      .toSet

  /** The tables `tx` adds data files to */
  def dataTables(tx: LogTransaction): Set[LogId] =
    tx.operations
      .filter(o => o.tag == OpTag.AddFiles || o.tag == OpTag.AttachPartitionSet)
      .map(decode)
      .collect {
        case AddFiles(t, _, _) if !t.isRelative =>
          t
        case AttachPartitionSet(t, _, _) if !t.isRelative =>
          t
      }
      .toSet

  /** Whether `op` is a `PutFiles` or a `CommitMessage`, which the transaction-wide rules check */
  def isWorkspaceOp(op: LogOperation): Boolean =
    op.tag == OpTag.PutFiles || op.tag == OpTag.CommitMessage

  /** Whether `op` changes a workspace's entries */
  def changesPaths(op: LogOperation): Boolean =
    op.tag == OpTag.PutFiles || op.tag == OpTag.DeleteFiles

  /** Whether `op` sets a table's or workspace's properties */
  def setsProperties(op: LogOperation): Boolean =
    op.tag == OpTag.SetProperties || op.tag == OpTag.CreateWorkspace

  /** Whether `op` is a `MergeFrom` */
  def isMergeFrom(op: LogOperation): Boolean = op.tag == OpTag.MergeFrom

  /** Whether `op` is an `AddFiles`, whose inline rows a root compacts */
  def isAddFiles(op: LogOperation): Boolean = op.tag == OpTag.AddFiles

  /** Whether `op` retires files: `RetireFiles`, `RewriteFiles`, `RetireAll`, or `DropTable` */
  def isRetire(op: LogOperation): Boolean =
    op.tag == OpTag.RetireFiles || op.tag == OpTag.RewriteFiles || op.tag == OpTag.RetireAll ||
      op.tag == OpTag.DropTable

  def encode(op: CatalogOp): LogOperation =
    op match
      case CreateTable(name, columns, schema) =>
        LogOperation(
          OpTag.CreateTable,
          withSchema(
            Seq(
              StringValue(name),
              ArrayValue(
                columns.map(c => ArrayValue(Seq(StringValue(c.name), StringValue(c.dataType))))
              )
            ),
            schema
          )
        )
      case DropTable(t) =>
        LogOperation(OpTag.DropTable, Seq(id(t)))
      case RenameTable(t, name, schema) =>
        LogOperation(OpTag.RenameTable, withSchema(Seq(id(t), StringValue(name)), schema))
      case SetSchema(t, baseVersion, columns) =>
        LogOperation(
          OpTag.SetSchema,
          Seq(
            id(t),
            LongValue(baseVersion),
            ArrayValue(
              columns.map(c =>
                ArrayValue(
                  Seq(
                    c.id.map(i => LongValue(i)).getOrElse(NullValue),
                    StringValue(c.name),
                    StringValue(c.dataType)
                  )
                )
              )
            )
          )
        )
      case AddFiles(t, schemaVersion, files) =>
        LogOperation(
          OpTag.AddFiles,
          Seq(id(t), LongValue(schemaVersion), ArrayValue(files.map(dataFile)))
        )
      case AttachPartitionSet(t, schemaVersion, e) =>
        LogOperation(
          OpTag.AttachPartitionSet,
          Seq(
            id(t),
            LongValue(schemaVersion),
            StringValue(e.path),
            LongValue(e.count),
            LongValue(e.rows),
            LongValue(e.checksum),
            stats(e.stats)
          )
        )
      case RetireFiles(t, files) =>
        LogOperation(OpTag.RetireFiles, Seq(id(t), ArrayValue(files.map(fileId))))
      case RewriteFiles(t, files, added, since) =>
        LogOperation(
          OpTag.RewriteFiles,
          Seq(id(t), ArrayValue(files.map(fileId)), LongValue(added)) ++ since.map(LongValue(_))
        )
      case AddDeletes(t, schemaVersion, keys, file) =>
        LogOperation(
          OpTag.AddDeletes,
          Seq(
            id(t),
            LongValue(schemaVersion),
            ArrayValue(keys.map(k => LongValue(k))),
            dataFile(file)
          )
        )
      case RetireAll(t) =>
        LogOperation(OpTag.RetireAll, Seq(id(t)))
      case CreateSnapshot(name, t, seq) =>
        LogOperation(
          OpTag.CreateSnapshot,
          Seq(StringValue(name), t.map(id).getOrElse(NullValue), LongValue(seq))
        )
      case CloneTable(name, parent, forkSeq, schema) =>
        LogOperation(
          OpTag.CloneTable,
          withSchema(Seq(StringValue(name), id(parent), LongValue(forkSeq)), schema)
        )
      case RestoreTable(t, name, seq, schema) =>
        LogOperation(
          OpTag.RestoreTable,
          withSchema(Seq(id(t), StringValue(name), LongValue(seq)), schema)
        )
      case CreateSchema(name) =>
        LogOperation(OpTag.CreateSchema, Seq(StringValue(name)))
      case DropSchema(schema) =>
        LogOperation(OpTag.DropSchema, Seq(id(schema)))
      case RenameSchema(schema, name) =>
        LogOperation(OpTag.RenameSchema, Seq(id(schema), StringValue(name)))
      case SetHorizon(h) =>
        LogOperation(OpTag.SetHorizon, Seq(LongValue(h)))
      case CreateWorkspace(name, props, schema) =>
        LogOperation(
          OpTag.CreateWorkspace,
          withSchema(Seq(StringValue(name), pairs(props.toSeq)), schema)
        )
      case PutFiles(ws, files) =>
        LogOperation(
          OpTag.PutFiles,
          Seq(id(ws), ArrayValue(files.map((p, e) => workspaceEntry(p, e))))
        )
      case DeleteFiles(ws, paths) =>
        LogOperation(OpTag.DeleteFiles, Seq(id(ws), ArrayValue(paths.map(StringValue(_)))))
      case CommitMessage(message) =>
        LogOperation(OpTag.CommitMessage, Seq(StringValue(message)))
      case MergeFrom(name, branch, seq, base, relations, ancestors, targetSeq) =>
        LogOperation(
          OpTag.MergeFrom,
          mergeFields(MergeRow(name, branch, seq, base, relations, ancestors)) :+
            LongValue(targetSeq)
        )
      case SetProperties(t, props) =>
        LogOperation(
          OpTag.SetProperties,
          Seq(
            id(t),
            ArrayValue(
              props
                .toSeq
                .sortBy(_._1)
                .map((k, v) => ArrayValue(Seq(StringValue(k), StringValue(v))))
            )
          )
        )

  def decode(op: LogOperation): CatalogOp =
    def bad = unsupported(s"catalog operation ${op}")
    (op.tag, op.fields) match
      case (OpTag.CreateTable, Seq(StringValue(name), ArrayValue(cols), schema*))
          if schema.size <= 1 =>
        CreateTable(
          name,
          cols.map {
            case ArrayValue(Seq(StringValue(n), StringValue(t))) =>
              ColumnDef(n, t)
            case _ =>
              bad
          },
          toSchema(schema)
        )
      case (OpTag.DropTable, Seq(t)) =>
        DropTable(toId(t))
      case (OpTag.RenameTable, Seq(t, StringValue(name), schema*)) if schema.size <= 1 =>
        RenameTable(toId(t), name, toSchema(schema))
      case (OpTag.SetSchema, Seq(t, LongValue(base), ArrayValue(cols))) =>
        SetSchema(
          toId(t),
          base.toInt,
          cols.map {
            case ArrayValue(Seq(i, StringValue(n), StringValue(tp))) =>
              SchemaColumn(
                i match
                  case NullValue =>
                    None
                  case LongValue(v) =>
                    Some(v.toInt)
                  case _ =>
                    bad
                ,
                n,
                tp
              )
            case _ =>
              bad
          }
        )
      case (OpTag.AddFiles, Seq(t, LongValue(v), ArrayValue(files))) =>
        AddFiles(toId(t), v.toInt, files.map(toDataFile))
      case (
            OpTag.AttachPartitionSet,
            Seq(
              t,
              LongValue(v),
              StringValue(path),
              LongValue(count),
              LongValue(rows),
              LongValue(checksum),
              ArrayValue(s)
            )
          ) =>
        AttachPartitionSet(
          toId(t),
          v.toInt,
          PartitionSet(path, count.toInt, rows, checksum, toStats(s))
        )
      case (OpTag.RetireFiles, Seq(t, ArrayValue(files))) =>
        RetireFiles(toId(t), files.map(toFileId))
      case (OpTag.RewriteFiles, Seq(t, ArrayValue(files), LongValue(added))) =>
        RewriteFiles(toId(t), files.map(toFileId), added.toInt)
      case (OpTag.RewriteFiles, Seq(t, ArrayValue(files), LongValue(added), LongValue(since))) =>
        RewriteFiles(toId(t), files.map(toFileId), added.toInt, Some(since))
      case (OpTag.AddDeletes, Seq(t, LongValue(v), ArrayValue(keys), file))
          if keys.forall(_.isInstanceOf[LongValue]) =>
        AddDeletes(
          toId(t),
          v.toInt,
          keys.collect { case LongValue(k) =>
            k.toInt
          },
          toDataFile(file)
        )
      case (OpTag.RetireAll, Seq(t)) =>
        RetireAll(toId(t))
      case (OpTag.CreateSnapshot, Seq(StringValue(name), t, LongValue(seq))) =>
        CreateSnapshot(
          name,
          t match
            case NullValue =>
              None
            case other =>
              Some(toId(other))
          ,
          seq
        )
      case (OpTag.CloneTable, Seq(StringValue(name), parent, LongValue(forkSeq), schema*))
          if schema.size <= 1 =>
        CloneTable(name, toId(parent), forkSeq, toSchema(schema))
      case (OpTag.RestoreTable, Seq(t, StringValue(name), LongValue(seq), schema*))
          if schema.size <= 1 =>
        RestoreTable(toId(t), name, seq, toSchema(schema))
      case (OpTag.CreateSchema, Seq(StringValue(name))) =>
        CreateSchema(name)
      case (OpTag.DropSchema, Seq(s)) =>
        DropSchema(toId(s))
      case (OpTag.RenameSchema, Seq(s, StringValue(name))) =>
        RenameSchema(toId(s), name)
      case (OpTag.SetHorizon, Seq(LongValue(h))) =>
        SetHorizon(h)
      case (OpTag.CreateWorkspace, Seq(StringValue(name), ArrayValue(props), schema*))
          if schema.size <= 1 =>
        CreateWorkspace(name, toPairs(props).toMap, toSchema(schema))
      case (OpTag.PutFiles, Seq(ws, ArrayValue(files))) =>
        PutFiles(toId(ws), files.map(toWorkspaceEntry))
      case (OpTag.DeleteFiles, Seq(ws, ArrayValue(paths))) =>
        DeleteFiles(toId(ws), strings(paths))
      case (OpTag.CommitMessage, Seq(StringValue(message))) =>
        CommitMessage(message)
      case (OpTag.MergeFrom, fields :+ LongValue(targetSeq)) =>
        val m = toMerge(fields)
        MergeFrom(m.name, m.branch, m.seq, m.base, m.relations, m.ancestors, targetSeq)
      case (OpTag.SetProperties, Seq(t, ArrayValue(props))) =>
        SetProperties(
          toId(t),
          props
            .map {
              case ArrayValue(Seq(StringValue(k), StringValue(v))) =>
                k -> v
              case _ =>
                bad
            }
            .toMap
        )
      case _ =>
        bad
    end match

  end decode

  def encode(c: CatalogCondition): LogCondition =
    c match
      case NoFileChangeSince(t, base) =>
        LogCondition(CondTag.NoFileChangeSince, Seq(id(t), LongValue(base)))
      case NoMatchingFileSince(t, base, predicate) =>
        LogCondition(
          CondTag.NoMatchingFileSince,
          Seq(
            id(t),
            LongValue(base),
            ArrayValue(predicate.map(r => ArrayValue(Seq(LongValue(r.columnId), r.lo, r.hi))))
          )
        )
      case NoPathChangeSince(ws, base, paths) =>
        LogCondition(
          CondTag.NoPathChangeSince,
          Seq(id(ws), LongValue(base), ArrayValue(paths.map(StringValue(_))))
        )
      case ReusesObjects(branch, seq, time, objects) =>
        LogCondition(
          CondTag.ReusesObjects,
          Seq(
            StringValue(branch),
            LongValue(seq),
            LongValue(time),
            ArrayValue(objects.map(StringValue(_)))
          )
        )

  def decode(c: LogCondition): CatalogCondition =
    (c.tag, c.fields) match
      case (CondTag.NoFileChangeSince, Seq(t, LongValue(base))) =>
        NoFileChangeSince(toId(t), base)
      case (CondTag.NoMatchingFileSince, Seq(t, LongValue(base), ArrayValue(ranges))) =>
        NoMatchingFileSince(
          toId(t),
          base,
          ranges.map {
            case ArrayValue(Seq(LongValue(col), lo, hi)) =>
              ColumnRange(col.toInt, lo, hi)
            case _ =>
              unsupported(s"catalog condition ${c}")
          }
        )
      case (CondTag.NoPathChangeSince, Seq(ws, LongValue(base), ArrayValue(paths))) =>
        NoPathChangeSince(toId(ws), base, strings(paths))
      case (
            CondTag.ReusesObjects,
            Seq(StringValue(branch), LongValue(seq), LongValue(time), ArrayValue(objects))
          ) =>
        ReusesObjects(branch, seq, time, strings(objects))
      case _ =>
        unsupported(s"catalog condition ${c}")

  private def version(v: (String, Long)): LogValue = ArrayValue(
    Seq(StringValue(v._1), LongValue(v._2))
  )

  private def toVersion(v: LogValue): (String, Long) =
    v match
      case ArrayValue(Seq(StringValue(b), LongValue(s))) =>
        b -> s
      case other =>
        unsupported(s"branch version ${other}")

  /** The fields of a merge, in a `MergeFrom` (before its target version) and in a segment row */
  private[lstore] def mergeFields(m: MergeRow): Seq[LogValue] = Seq(
    StringValue(m.name),
    StringValue(m.branch),
    LongValue(m.seq),
    m.base.map(version).getOrElse(NullValue),
    ArrayValue(
      m.relations.map(r => ArrayValue(Seq(StringValue(r.originBranch), id(r.origin), id(r.id))))
    ),
    ArrayValue(m.ancestors.map(version))
  )

  private[lstore] def toMerge(fields: Seq[LogValue]): MergeRow =
    fields match
      case Seq(
            StringValue(name),
            StringValue(branch),
            LongValue(seq),
            base,
            ArrayValue(relations),
            ArrayValue(ancestors)
          ) =>
        MergeRow(
          name,
          branch,
          seq,
          Option.when(base != NullValue)(toVersion(base)),
          relations.map {
            case ArrayValue(Seq(StringValue(b), origin, target)) =>
              MergedRelation(b, toId(origin), toId(target))
            case other =>
              unsupported(s"merged relation ${other}")
          },
          ancestors.map(toVersion)
        )
      case other =>
        unsupported(s"merge ${other}")

  private[lstore] def pairs(kvs: Seq[(String, String)]): LogValue = ArrayValue(
    kvs.sortBy(_._1).map((k, v) => ArrayValue(Seq(StringValue(k), StringValue(v))))
  )

  private[lstore] def toPairs(vs: Seq[LogValue]): Seq[(String, String)] = vs.map {
    case ArrayValue(Seq(StringValue(k), StringValue(v))) =>
      k -> v
    case other =>
      unsupported(s"key-value pair ${other}")
  }

  private def strings(vs: Seq[LogValue]): Seq[String] = vs.map {
    case StringValue(v) =>
      v
    case other =>
      unsupported(s"string ${other}")
  }

  private def optString(v: Option[String]): LogValue = v.map(StringValue(_)).getOrElse(NullValue)

  /**
    * `[logical path, object path, bytes, crc32, sha256, content type or nil, mode, [[key,
    * value]...], offset or nil]`
    */
  private[lstore] def workspaceEntry(path: String, e: WorkspaceEntry): LogValue = ArrayValue(
    StringValue(path) +: entryFields(e)
  )

  private[lstore] def toWorkspaceEntry(v: LogValue): (String, WorkspaceEntry) =
    v match
      case ArrayValue(StringValue(path) +: rest) =>
        path -> toEntry(ArrayValue(rest))
      case other =>
        unsupported(s"workspace entry ${other}")

  /** An entry without its logical path, as full roots key it */
  private[lstore] def entry(e: WorkspaceEntry): LogValue = ArrayValue(entryFields(e))

  private def entryFields(e: WorkspaceEntry): Seq[LogValue] = Seq(
    StringValue(e.objectPath),
    LongValue(e.bytes),
    LongValue(e.crc32),
    StringValue(e.sha256),
    optString(e.contentType),
    StringValue(e.mode),
    pairs(e.metadata),
    e.offset.map(LongValue(_)).getOrElse(NullValue)
  )

  private[lstore] def toEntry(v: LogValue): WorkspaceEntry =
    v match
      case ArrayValue(
            Seq(
              StringValue(obj),
              LongValue(bytes),
              LongValue(crc),
              StringValue(sha),
              contentType,
              StringValue(mode),
              ArrayValue(meta),
              offset
            )
          ) =>
        WorkspaceEntry(
          obj,
          bytes,
          crc,
          sha,
          contentType match
            case StringValue(t) =>
              Some(t)
            case NullValue =>
              None
            case other =>
              unsupported(s"content type ${other}")
          ,
          mode,
          toPairs(meta),
          offset match
            case LongValue(o) =>
              Some(o)
            case NullValue =>
              None
            case other =>
              unsupported(s"offset ${other}")
        )
      case other =>
        unsupported(s"workspace entry ${other}")

  private def unsupported(what: String): Nothing =
    throw StatusCode.UNSUPPORTED_LOG_FORMAT.newException(s"Unknown ${what}")

  private[lstore] def id(i: LogId): LogValue = ArrayValue(
    Seq(LongValue(i.seq), LongValue(i.tx), LongValue(i.ord))
  )

  private def toSchema(fields: Seq[LogValue]): Option[LogId] = fields
    .headOption
    .filter(_ != NullValue)
    .map(toId)

  private[lstore] def toId(v: LogValue): LogId =
    v match
      case ArrayValue(Seq(LongValue(s), LongValue(t), LongValue(o))) =>
        LogId(s, t.toInt, o.toInt)
      case other =>
        unsupported(s"table id ${other}")

  private[lstore] def fileId(f: FileId): LogValue = ArrayValue(
    Seq(LongValue(f.seq), LongValue(f.tx), LongValue(f.op), LongValue(f.n))
  )

  private[lstore] def toFileId(v: LogValue): FileId =
    v match
      case ArrayValue(Seq(LongValue(s), LongValue(t), LongValue(o), LongValue(n))) =>
        FileId(s, t.toInt, o.toInt, n.toInt)
      case other =>
        unsupported(s"file id ${other}")

  // The checksum is the last field and only written when known, so entries without one keep their
  // bytes
  private[lstore] def dataFile(f: DataFile): LogValue = ArrayValue(
    Seq(StringValue(f.path), LongValue(f.rows), LongValue(f.bytes), stats(f.stats)) ++
      f.checksum.map(LongValue(_))
  )

  private[lstore] def stats(s: Seq[ColumnStats]): LogValue = ArrayValue(
    s.map(c => ArrayValue(Seq(LongValue(c.columnId), c.min, c.max, LongValue(c.nulls))))
  )

  private[lstore] def toStats(s: Seq[LogValue]): Seq[ColumnStats] = s.map {
    case ArrayValue(Seq(LongValue(col), min, max, LongValue(nulls))) =>
      ColumnStats(col.toInt, min, max, nulls)
    case other =>
      unsupported(s"column statistics ${other}")
  }

  private[lstore] def toDataFile(v: LogValue): DataFile =
    v match
      case ArrayValue(
            Seq(StringValue(path), LongValue(rows), LongValue(bytes), ArrayValue(stats))
          ) =>
        DataFile(path, rows, bytes, toStats(stats))
      case ArrayValue(
            Seq(
              StringValue(path),
              LongValue(rows),
              LongValue(bytes),
              ArrayValue(stats),
              LongValue(checksum)
            )
          ) =>
        DataFile(path, rows, bytes, toStats(stats), Some(checksum))
      case other =>
        unsupported(s"data file ${other}")

end CatalogCodec

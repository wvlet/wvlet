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

  private object CondTag:
    val NoFileChangeSince   = 1
    val NoMatchingFileSince = 2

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
    if keepsFiles then
      Set(LogFeature.ColumnIds)
    else
      Set.empty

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
      case _ =>
        unsupported(s"catalog condition ${c}")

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

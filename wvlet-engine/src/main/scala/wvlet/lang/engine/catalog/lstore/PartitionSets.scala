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
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.RowVersion
import wvlet.uni.cloud.parquet.ColumnBatch
import wvlet.uni.cloud.parquet.ColumnVector
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetField
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetReadOptions
import wvlet.uni.io.CRC32

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Partition sets: Parquet files of data file entries of one table (the accepted plan's "entry
  * files", "Partition entries: inline rows or a pointer to Parquet"). Row `n` is data file `n` of
  * the `AttachPartitionSet` pointer, with `path, rows, bytes, schema_version, checksum` (the data
  * file's CRC32, null when unknown) and `c<id>_min, c<id>_max, c<id>_nulls` per column of the
  * table, in the encoding of [[ColumnStatistics]]: a long, a double, a string, or a boolean. A null
  * `c<id>_nulls` means the file has no statistics for the column. The footer names the table and
  * the schema version the statistics columns follow.
  */
object PartitionSets:
  val TableKey   = "wvlet.lstore.table"
  val VersionKey = "wvlet.lstore.schema_version"

  /** The column of each data file's CRC32, null when unknown */
  val ChecksumColumn = "checksum"

  /** The column of each data file's format, null for Parquet; absent when every file is Parquet */
  val FormatColumn = "format"

  // The format column of a set of `files`, with each one's value for it
  private def formatOf(files: Seq[DataFile]): (Seq[Field], DataFile => Seq[Any]) =
    if files.exists(_.format.isDefined) then
      (Seq(Field(FormatColumn, PType.Str)), f => Seq(f.format.orNull))
    else
      (Nil, _ => Nil)

  /** The type of the statistics of a column of type `t`; None for a type without statistics */
  def statsType(t: PType): Option[PType] =
    t match
      case PType.Int32 | PType.Int64 | PType.Date | PType.Timestamp | PType.TimestampTz =>
        Some(PType.Int64)
      case d: PType.Decimal if d.precision <= 18 =>
        Some(PType.Int64)
      case PType.Float64 =>
        Some(PType.Float64)
      case PType.Str =>
        Some(PType.Str)
      case PType.Bool =>
        Some(PType.Bool)
      case _ =>
        None

  /** The columns of a partition set for a table's columns `(column id, type)` */
  def schema(columns: Seq[(Int, PType)]): Schema = Schema(
    (
      Seq(
        Field("path", PType.Str),
        Field("rows", PType.Int64),
        Field("bytes", PType.Int64),
        Field("schema_version", PType.Int64),
        Field(ChecksumColumn, PType.Int64)
      ) ++
        columns.flatMap((id, t) =>
          statsType(t)
            .toSeq
            .flatMap(st =>
              Seq(
                Field(s"c${id}_min", st),
                Field(s"c${id}_max", st),
                Field(s"c${id}_nulls", PType.Int64)
              )
            )
        )
    ).toIndexedSeq
  )

  /**
    * The partition set of `files`, written with schema version `schemaVersion` of the table that
    * `table` names (its id, or `<tx_id>.<op>` for a table created by the same transaction)
    */
  def encode(
      table: String,
      schemaVersion: Int,
      columns: Seq[(Int, PType)],
      files: Seq[DataFile],
      rowGroupSize: Option[Long] = None
  ): Array[Byte] =
    val (formatField, format) = formatOf(files)
    val s                     = Schema(schema(columns).fields ++ formatField)
    val rows                  = files.map { f =>
      val stats = columns.flatMap { (id, t) =>
        statsType(t)
          .toSeq
          .flatMap { st =>
            f.stats.find(_.columnId == id) match
              case Some(c) =>
                Seq(valueOf(c.min, st), valueOf(c.max, st), c.nulls)
              case None =>
                Seq(null, null, null)
          }
      }
      Seq(f.path, f.rows, f.bytes, schemaVersion.toLong, f.checksum.getOrElse(null)) ++ stats ++
        format(f)
    }
    write(s, Map(TableKey -> table, VersionKey -> schemaVersion.toString), rows, rowGroupSize)
  end encode

  // Writes `rows` of schema `s` as one Parquet file with footer metadata `kv`
  private def write(
      s: Schema,
      kv: Map[String, String],
      rows: Seq[Seq[Any]],
      rowGroupSize: Option[Long]
  ): Array[Byte] =
    val pschema = DataFileWriter.parquetSchemaOf(s)
    val options = DataFileWriter.writeOptionsOf(Map.empty).withKeyValueMetadata(kv)
    val out     = java.io.ByteArrayOutputStream()
    val writer  = Parquet.newBatchWriter(
      out,
      pschema,
      rowGroupSize.fold(options)(options.withRowGroupSize)
    )
    if rows.nonEmpty then
      writer.write(DataFileWriter.columnBatchOf(pschema, s, LogSystemTables.batchOf(s, rows)))
    writer.close()
    out.toByteArray

  /** The footer's schema version of a root partition set, whose rows each name their own */
  val RootVersion = "root"

  /** The columns a root partition set adds: the id of each row's data file */
  val IdColumns = Seq("file_seq", "file_tx", "file_op", "file_n")

  /** The seq a row's data dates from, when a rewrite added its file */
  val SinceColumn = "since"

  /** The seq that removed a file of a history set */
  val RemovedColumn = "removed_seq"

  /**
    * A root partition set of table `table`: one row per data file with its file id and its schema
    * version, and the statistics columns of every column the files have statistics for, typed by
    * their values (a statistic of another type is written as unknown)
    */
  def encodeRoot(
      table: String,
      files: Seq[RootFile],
      rowGroupSize: Option[Long] = None
  ): Array[Byte] =
    val columns = files
      .flatMap(_.row.file.stats)
      .groupBy(_.columnId)
      .toSeq
      .sortBy(_._1)
      .map { (id, ss) =>
        val t = ss
          .flatMap(c => Seq(c.min, c.max))
          .collectFirst {
            case _: LongValue =>
              PType.Int64
            case _: DoubleValue =>
              PType.Float64
            case _: StringValue =>
              PType.Str
            case _: BoolValue =>
              PType.Bool
          }
          .getOrElse(PType.Int64)
        id -> t
      }
    val added = (IdColumns :+ SinceColumn :+ RemovedColumn).map(Field(_, PType.Int64))
    val (formatField, format) = formatOf(files.map(_.row.file))
    val s    = Schema((schema(columns).fields ++ added ++ formatField).toIndexedSeq)
    val rows = files.map { case RootFile(f, p, removed) =>
      val stats = columns.flatMap { (id, st) =>
        p.file.stats.find(_.columnId == id) match
          case Some(c) =>
            Seq(valueOf(c.min, st), valueOf(c.max, st), c.nulls)
          case None =>
            Seq(null, null, null)
      }
      Seq(
        p.file.path,
        p.file.rows,
        p.file.bytes,
        p.schemaVersion.toLong,
        p.file.checksum.getOrElse(null)
      ) ++ stats ++
        Seq(
          f.seq,
          f.tx.toLong,
          f.op.toLong,
          f.n.toLong,
          p.since.getOrElse(null),
          if removed == Long.MaxValue then
            null
          else
            removed
        ) ++ format(p.file)
    }
    write(s, Map(TableKey -> table, VersionKey -> RootVersion), rows, rowGroupSize)

  end encodeRoot

  // A statistic as a value of the column type `st`; unknown when it doesn't fit
  private def valueOf(v: LogValue, st: PType): Any =
    (v, st) match
      case (LongValue(x), PType.Int64) =>
        x
      case (DoubleValue(x), PType.Float64) =>
        x
      case (StringValue(x), PType.Str) =>
        x
      case (BoolValue(x), PType.Bool) =>
        x
      case _ =>
        null

  /** The CRC32 of a partition set, which its pointer records */
  def checksum(bytes: Array[Byte]): Long = Integer.toUnsignedLong(
    CRC32.compute(bytes, 0, bytes.length)
  )

  /** The pointer to partition set `bytes` at `path`, holding `files` */
  def pointer(
      path: String,
      bytes: Array[Byte],
      columns: Seq[Int],
      files: Seq[DataFile]
  ): PartitionSet = PartitionSet(
    path,
    files.size,
    files.map(_.rows).sum,
    checksum(bytes),
    merge(columns, files)
  )

  /**
    * The statistics of each column over `files`: the least min, the greatest max, and the sum of
    * nulls; none when a file has none or there are no files, and an unknown bound when a file's is
    */
  def merge(columns: Seq[Int], files: Seq[DataFile]): Seq[ColumnStats] = columns.flatMap { id =>
    val stats = files.map(_.stats.find(_.columnId == id))
    Option
      .when(stats.nonEmpty && stats.forall(_.isDefined))(stats.flatten)
      .map(ss =>
        ColumnStats(
          id,
          ss.map(_.min).reduce(lower),
          ss.map(_.max).reduce(upper),
          ss.map(_.nulls).sum
        )
      )
  }

  private def lower(a: LogValue, b: LogValue): LogValue =
    if a == NullValue || b == NullValue then
      NullValue
    else if CatalogSemantics.below(b, a) then
      b
    else
      a

  private def upper(a: LogValue, b: LogValue): LogValue =
    if a == NullValue || b == NullValue then
      NullValue
    else if CatalogSemantics.below(a, b) then
      b
    else
      a

  /**
    * Why partition set `bytes` doesn't match its pointer `e` for schema version `schemaVersion` of
    * the table `table` names: the checksum, then the footer's table, schema version, row count, and
    * statistics column types
    */
  def check(
      bytes: Array[Byte],
      e: PartitionSet,
      table: String,
      schemaVersion: Int,
      columns: Seq[(Int, PType)]
  ): Option[String] =
    def bad(why: String) = Some(s"partition set ${e.path} ${why}")
    if checksum(bytes) != e.checksum then
      bad("doesn't match the checksum of its pointer")
    else
      try
        val f        = Parquet.open(bytes)
        val kv       = f.keyValueMetadata
        val expected = DataFileWriter.parquetSchemaOf(schema(columns))
        if !kv.get(TableKey).contains(table) then
          bad(s"is of table ${kv.getOrElse(TableKey, "(none)")}, not ${table}")
        else if !kv.get(VersionKey).contains(schemaVersion.toString) then
          bad(s"has schema version ${kv.getOrElse(VersionKey, "(none)")}, not ${schemaVersion}")
        else if f.numRows != e.count then
          bad(s"has ${f.numRows} rows, but its pointer lists ${e.count} files")
        else
          expected
            .fields
            .find(x => f.schema.field(x.name).forall(y => typeOf(y) != typeOf(x)))
            .flatMap(x => bad(s"has no column ${x.name} of the type its schema version needs"))
      catch
        case NonFatal(ex) =>
          bad(s"can't be read: ${ex.getMessage}")

  end check

  private def typeOf(f: ParquetField): Any =
    f match
      case p: ParquetField.Primitive =>
        (p.physicalType, p.logicalType)
      case other =>
        other.getClass.getName

  /**
    * The rows of partition set `bytes` that can hold a row in `predicate`, with their row numbers;
    * row groups whose `c<id>_min` / `c<id>_max` statistics can't match are not read
    */
  def decode(
      bytes: Array[Byte],
      schemaVersion: Int,
      predicate: Seq[ColumnRange] = Nil
  ): IndexedSeq[(Int, PartitionRow)] = decode(Parquet.open(bytes), schemaVersion, predicate)

  /** [[decode]] of an opened partition set */
  def decode(
      file: ParquetFile,
      schemaVersion: Int,
      predicate: Seq[ColumnRange]
  ): IndexedSeq[(Int, PartitionRow)] =
    scan(file, predicate)((b, i, n, columns) => n -> rowOf(b, i, columns, schemaVersion))

  /**
    * The rows of root partition set `bytes` that can hold a row in `predicate`, by file id, read as
    * [[decode]] reads a partition set
    */
  def decodeRoot(bytes: Array[Byte], predicate: Seq[ColumnRange] = Nil): IndexedSeq[RootFile] =
    decodeRoot(Parquet.open(bytes), predicate, stats = true)

  /** The rows of partition set `bytes` without their statistics, whose columns aren't decoded */
  def list(bytes: Array[Byte], schemaVersion: Int): IndexedSeq[(Int, PartitionRow)] =
    scan(Parquet.open(bytes), Nil, stats = false)((b, i, n, columns) =>
      n -> rowOf(b, i, columns, schemaVersion)
    )

  /** The rows of root partition set `bytes` without their statistics, as [[list]] */
  def listRoot(bytes: Array[Byte]): IndexedSeq[RootFile] = decodeRoot(
    Parquet.open(bytes),
    Nil,
    stats = false
  )

  /**
    * [[decodeRoot]] of an opened root partition set, without the statistics when `stats` is false
    */
  def decodeRoot(
      file: ParquetFile,
      predicate: Seq[ColumnRange],
      stats: Boolean
  ): IndexedSeq[RootFile] =
    val names = file.schema.fields.map(_.name).toSet
    scan(file, predicate, stats) { (b, i, _, columns) =>
      def long(name: String): Long =
        b.column(name).getValue(i) match
          case x: Long =>
            x
          case x: Int =>
            x.toLong
          case other =>
            throw StatusCode
              .UNEXPECTED_STATE
              .newException(s"A root partition set has no ${name} in a row: ${other}")
      // Sets of root formats before 3 have neither column
      def optional(name: String): Option[Long] =
        Option.when(names.contains(name) && !b.column(name).isNull(i))(long(name))
      val id = FileId(
        long("file_seq"),
        long("file_tx").toInt,
        long("file_op").toInt,
        long("file_n").toInt
      )
      val removed = optional(RemovedColumn).getOrElse(Long.MaxValue)
      (id, removed) -> rowOf(b, i, columns, 0).copy(since = optional(SinceColumn))
    }.map { case ((id, removed), row) =>
      RootFile(id, row, removed)
    }

  end decodeRoot

  // Rows of `bytes` that can hold a row in `predicate`: `f` makes each from its batch, its index
  // there, its row number in the file, and the ids of the columns with statistics columns
  private def scan[K](pf: ParquetFile, predicate: Seq[ColumnRange], stats: Boolean = true)(
      f: (ColumnBatch, Int, Int, Seq[Int]) => (K, PartitionRow)
  ): IndexedSeq[(K, PartitionRow)] =
    try
      scanRows(pf, predicate, stats)(f)
    catch
      case e @ (_: NoSuchElementException | _: IndexOutOfBoundsException | _: ClassCastException) =>
        throw StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(s"A partition set can't be read: ${e.getMessage}", e)

  private def scanRows[K](pf: ParquetFile, predicate: Seq[ColumnRange], stats: Boolean)(
      f: (ColumnBatch, Int, Int, Seq[Int]) => (K, PartitionRow)
  ): IndexedSeq[(K, PartitionRow)] = pf.synchronized:
    val names     = pf.schema.fields.map(_.name).toSet
    val hasFormat = names.contains(FormatColumn)
    val ids       =
      names
        .toSeq
        .flatMap(n =>
          if n.startsWith("c") && n.endsWith("_nulls") then
            n.stripPrefix("c").stripSuffix("_nulls").toIntOption
          else
            None
        )
        .sorted
    val columns =
      if stats then
        ids
      else
        Nil
    val all  = ParquetReadOptions.default.withBinaryAsString(true)
    val base =
      if stats then
        all
      else
        val skipped = ids.flatMap(id => Seq(s"c${id}_min", s"c${id}_max", s"c${id}_nulls")).toSet
        all.withColumns(pf.schema.fields.map(_.name).filterNot(skipped)*)
    val options = rowGroupFilter(predicate, names).fold(base)(base.withRowGroupFilter)
    val offsets = pf.rowGroups.scanLeft(0L)(_ + _.numRows)
    pf.selectRowGroups(options)
      .flatMap { g =>
        val b = pf.readRowGroup(g, options)
        (0 until b.numRows).map { i =>
          val r = f(b, i, (offsets(g) + i).toInt, columns)
          if hasFormat && !b.column(FormatColumn).isNull(i) then
            val name = CatalogCodec.dataFileFormat(
              String.valueOf(b.column(FormatColumn).getValue(i))
            )
            r.copy(_2 = r._2.copy(file = r._2.file.copy(format = Some(name))))
          else
            r
        }
      }
      .filter((_, p) => CatalogSemantics.mayMatch(p.file, predicate))

  private def rowOf(b: ColumnBatch, i: Int, columns: Seq[Int], schemaVersion: Int): PartitionRow =
    def get(name: String): Any =
      val c = b.column(name)
      if c.isNull(i) then
        null
      else
        c.getValue(i)
    def long(name: String): Long =
      get(name) match
        case x: Long =>
          x
        case x: Int =>
          x.toLong
        case _ =>
          0L
    val stats = columns.flatMap { id =>
      get(s"c${id}_nulls") match
        case null =>
          None
        case _ =>
          Some(
            ColumnStats(
              id,
              stat(b, s"c${id}_min", i),
              stat(b, s"c${id}_max", i),
              long(s"c${id}_nulls")
            )
          )
    }
    val version =
      get("schema_version") match
        case null =>
          schemaVersion
        case _ =>
          long("schema_version").toInt
    val checksum = Option.when(get(ChecksumColumn) != null)(long(ChecksumColumn))
    PartitionRow(
      DataFile(String.valueOf(get("path")), long("rows"), long("bytes"), stats, checksum),
      version
    )

  end rowOf

  // A statistic by its column's type, not the value's runtime class: on Scala.js an integral
  // double is also an Int
  private def stat(b: ColumnBatch, name: String, i: Int): LogValue =
    val c = b.column(name)
    if c.isNull(i) then
      NullValue
    else
      c match
        case v: ColumnVector.LongColumn =>
          LongValue(v.getLong(i))
        case v: ColumnVector.IntColumn =>
          LongValue(v.getInt(i).toLong)
        case v: ColumnVector.DoubleColumn =>
          DoubleValue(v.getDouble(i))
        case v: ColumnVector.BooleanColumn =>
          BoolValue(v.getBoolean(i))
        case v =>
          v.getValue(i) match
            case x: String =>
              StringValue(x)
            case _ =>
              NullValue

  /**
    * The row groups that can hold an entry in `predicate`: `x >= a` keeps a group whose `x_max` can
    * be null or at least `a`, as [[CatalogSemantics.mayMatch]] keeps an entry
    */
  private def rowGroupFilter(
      predicate: Seq[ColumnRange],
      names: Set[String]
  ): Option[ParquetFilter] =
    def bound(column: String, op: ParquetFilter.Op, v: LogValue): Option[ParquetFilter] = Option
      .when(names.contains(column))(v)
      .collect {
        case LongValue(x) =>
          x
        case DoubleValue(x) =>
          x
        case StringValue(x) =>
          x
        case BoolValue(x) =>
          x
      }
      .map(x =>
        ParquetFilter.Or(ParquetFilter.IsNull(column), ParquetFilter.Compare(column, op, x))
      )
    predicate
      .flatMap(r =>
        bound(s"c${r.columnId}_max", ParquetFilter.Op.GtEq, r.lo).toSeq ++
          bound(s"c${r.columnId}_min", ParquetFilter.Op.LtEq, r.hi).toSeq
      )
      .reduceOption(ParquetFilter.And(_, _))

end PartitionSets

/**
  * Reads partition sets from the database's storage, keeping the rows of recently read ones:
  * partition sets never change, so a path always holds the same rows
  */
class StoredPartitionSets(storage: LogStorage, maxCached: Int = 64) extends PartitionSetSource:
  private val sets    = RowCache[(Int, PartitionRow)](maxCached, _._2.file)
  private val roots   = RowCache[RootFile](maxCached, _.row.file, StoredPartitionSets.maxRootRows)
  private val indexes = FileIndexes(storage)
  private val chunks  = CommitChunks(storage)
  // Opened files, so a filtered read parses no footer and decodes only the row groups it needs
  private val opened = mutable.LinkedHashMap.empty[String, ParquetFile]

  private def open(path: String)(read: => Array[Byte]): ParquetFile =
    opened.synchronized(opened.remove(path)) match
      case Some(f) =>
        opened.synchronized(opened(path) = f)
        f
      case None =>
        val f = Parquet.open(read)
        opened.synchronized {
          if opened.size >= maxCached then
            opened.remove(opened.head._1)
          opened(path) = f
        }
        f

  override def rows(
      e: PartitionSetRow,
      predicate: Seq[ColumnRange]
  ): IndexedSeq[(Int, PartitionRow)] =
    sets.rows(e.set.path, predicate)(p =>
      PartitionSets.decode(open(e.set.path)(bytesOf(e.set)), e.schemaVersion, p)
    )

  private def bytesOf(set: PartitionSet): Array[Byte] =
    val bytes = storage
      .read(set.path)
      .getOrElse(
        throw StatusCode.UNEXPECTED_STATE.newException(s"Partition set ${set.path} is missing")
      )
    RootFiles.checked(bytes, set.path, set.checksum, "Partition set")

  private def rootBytes(set: PartitionSet): Array[Byte] = RootFiles.read(
    storage,
    set.path,
    set.checksum,
    "Root partition set"
  )

  override def rootRows(set: PartitionSet, predicate: Seq[ColumnRange]): IndexedSeq[RootFile] =
    roots.rows(set.path, predicate)(p =>
      PartitionSets.decodeRoot(open(set.path)(rootBytes(set)), p, stats = true)
    )

  override def scanRoot(set: PartitionSet): IndexedSeq[RootFile] = PartitionSets.decodeRoot(
    rootBytes(set)
  )

  override def listRows(e: PartitionSetRow): IndexedSeq[(Int, PartitionRow)] = PartitionSets.list(
    bytesOf(e.set),
    e.schemaVersion
  )

  override def listRoot(set: PartitionSet): IndexedSeq[RootFile] = PartitionSets.listRoot(
    rootBytes(set)
  )

  override def index(ref: SegmentRef): FileIndex = indexes.of(ref)

  override def chunkRows(chunk: CommitChunk): ChunkRows = chunks.rows(chunk)

  override def changeRows(chunk: CommitChunk): Map[LogId, Seq[RowVersion[TableChange]]] = chunks
    .changes(chunk)

  override def commitRow(chunk: CommitChunk, txId: String, seq: Long): Option[CommitRow] = chunks
    .lookup(chunk, txId, seq)

end StoredPartitionSets

object StoredPartitionSets:
  /** The rows of root partition sets kept decoded: a table's live files may be many */
  val maxRootRows: Int = 256 * 1024

// The decoded rows of recently read partition sets by path, most recently read last
private class RowCache[R](maxCached: Int, fileOf: R => DataFile, maxRows: Int = Int.MaxValue):
  private val cache = mutable.LinkedHashMap.empty[String, IndexedSeq[R]]
  private var held  = 0L

  /** The rows of `path` that can hold a row in `predicate`; `decode` reads them with a predicate */
  def rows(path: String, predicate: Seq[ColumnRange])(
      decode: Seq[ColumnRange] => IndexedSeq[R]
  ): IndexedSeq[R] =
    // Re-inserting a hit keeps the most recently read files
    cache.synchronized(
      cache
        .remove(path)
        .map { all =>
          cache(path) = all
          all
        }
    ) match
      case Some(all) =>
        all.filter(r => CatalogSemantics.mayMatch(fileOf(r), predicate))
      case None if predicate.nonEmpty =>
        decode(predicate)
      case None =>
        val all = decode(Nil)
        cache.synchronized {
          cache.remove(path).foreach(held -= _.size)
          while cache.nonEmpty && (cache.size >= maxCached || held + all.size > maxRows) do
            cache.remove(cache.head._1).foreach(held -= _.size)
          if all.size <= maxRows then
            cache(path) = all
            held += all.size
        }
        all

end RowCache

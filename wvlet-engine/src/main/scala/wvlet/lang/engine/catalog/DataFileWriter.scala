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
package wvlet.lang.engine.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.io.CopyOptions
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport
import wvlet.uni.cloud.parquet.ColumnBatch
import wvlet.uni.cloud.parquet.ColumnVector
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetBatchWriter
import wvlet.uni.cloud.parquet.ParquetColumn
import wvlet.uni.cloud.parquet.ParquetField
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.parquet.ParquetType
import wvlet.uni.cloud.parquet.ParquetWriteOptions
import wvlet.uni.cloud.parquet.format.ColumnChunkMeta
import wvlet.uni.cloud.parquet.format.CompressionCodec
import wvlet.uni.cloud.parquet.format.LogicalType
import wvlet.uni.cloud.parquet.format.PhysicalType
import wvlet.uni.cloud.parquet.format.TimeUnit
import wvlet.uni.util.ULID

import java.math.BigDecimal as JBigDecimal
import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal

/** The file formats the engine writes */
enum DataFileFormat:
  case Parquet,
    Csv,
    Tsv,
    JsonLines,
    Iceberg

object DataFileFormat:
  /** The format of a path by its extension, or by an explicit `format` option */
  def of(path: String, format: Option[String] = None): DataFileFormat =
    format.map(_.toLowerCase) match
      case Some("parquet") =>
        Parquet
      case Some("csv") =>
        Csv
      case Some("tsv") =>
        Tsv
      case Some("json" | "jsonl" | "ndjson") =>
        JsonLines
      case Some("iceberg") =>
        Iceberg
      case Some(other) =>
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Unsupported file format: ${other}")
      case None =>
        val lower = path.toLowerCase
        if lower.endsWith(".parquet") then
          Parquet
        else if lower.endsWith(".csv") then
          Csv
        else if lower.endsWith(".tsv") then
          Tsv
        else if lower.endsWith(".json") || lower.endsWith(".jsonl") || lower.endsWith(".ndjson")
        then
          JsonLines
        else
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Unsupported file to write: ${path} (supported: .parquet, .csv, .tsv, .json, .jsonl, a folder of Parquet files: save to '<dir>/' with format: 'parquet', or an Iceberg table folder: save to '<dir>' with format: 'iceberg')"
            )

end DataFileFormat

/**
  * Writes engine batches to a local data file: Parquet through uni's pure-Scala columnar writer,
  * CSV / TSV with a header row, or newline-delimited JSON. Works on JVM, Scala.js (Node.js), and
  * Native
  */
object DataFileWriter extends LogSupport:

  /**
    * Write `batches` to `path`, replacing the file. `options` are the `save to ... with` options:
    * `format`, `compression` (Parquet), and `header` / `delimiter` (CSV). Parquet and text files
    * consume `batches` one at a time, so an iterator streams a large result A remote path is
    * written only with `s3`, the settings that [[wvlet.lang.engine.WvletEngine.s3ForWriting]] gave
    * for it after checking the user's rights
    */
  def write(
      path: String,
      schema: Schema,
      batches: IterableOnce[Batch],
      options: Map[String, Any] = Map.empty,
      reads: Seq[TableRead] = Nil,
      s3: Option[S3Settings] = None
  ): Unit =
    val opts   = options.map((k, v) => k.toLowerCase -> v)
    val format = DataFileFormat.of(path, opts.get("format").map(_.toString))
    if RemoteAccess.isRemote(path) then
      val settings = s3.getOrElse(
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Cannot write ${RemoteFiles.display(path)}: only save to of the wvlet engine writes " +
              "remote files"
          )
      )
      writeRemote(path, format, schema, batches, opts, settings)
    else
      writeLocal(path, format, schema, batches, opts, reads)

  /** Fails unless [[write]] can write a file of `format` at the remote `path` */
  private[engine] def checkRemoteTarget(path: String, format: DataFileFormat): RemoteLocation =
    def refuse(why: String): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"Cannot write ${RemoteFiles.display(path)}: ${why}")
    val l = RemoteLocation.parse(path)
    if l.scheme != "s3" then
      refuse("remote files are written only to s3://")
    if format == DataFileFormat.Iceberg then
      refuse("an Iceberg table can't be saved to a remote folder. Use a catalog, or a database")
    if l.path.endsWith("/") then
      refuse("name one file, such as s3://bucket/dir/x.parquet, as folders can't be written there")
    if l.path.exists(c => c == '*' || c == '?' || c == '{' || c == '[') then
      refuse("a file to write has no glob characters")
    l

  // Streams the file, which appears only when it is complete
  private def writeRemote(
      path: String,
      format: DataFileFormat,
      schema: Schema,
      batches: IterableOnce[Batch],
      opts: Map[String, Any],
      s3: S3Settings
  ): Unit =
    val l = checkRemoteTarget(path, format)
    format match
      case DataFileFormat.Parquet =>
        RemoteS3.write(l, s3, "application/vnd.apache.parquet") { out =>
          writeParquet(Parquet.newBatchWriter(out, _, _), schema, batches, opts)
        }
      case text =>
        val contentType =
          text match
            case DataFileFormat.Csv =>
              "text/csv; charset=utf-8"
            case DataFileFormat.Tsv =>
              "text/tab-separated-values; charset=utf-8"
            case _ =>
              "application/x-ndjson"
        RemoteS3.write(l, s3, contentType) { out =>
          textChunks(text, schema, batches, opts, withHeader = true).foreach(t =>
            out.write(t.getBytes("UTF-8"))
          )
        }

  private def writeLocal(
      path: String,
      format: DataFileFormat,
      schema: Schema,
      batches: IterableOnce[Batch],
      opts: Map[String, Any],
      reads: Seq[TableRead]
  ): Unit =
    parentOf(path).foreach(IO.createDirectoryIfNotExists)
    format match
      case DataFileFormat.Parquet =>
        replacing(path) { p =>
          writeParquet(Parquet.newBatchWriter(p, _, _), schema, batches, opts)
        }
      case DataFileFormat.Iceberg =>
        val all =
          batches match
            case s: Seq[Batch] @unchecked =>
              s
            case other =>
              other.iterator.toIndexedSeq
        IcebergWriter.create(path, schema, all, opts, reads)
      case text =>
        // Checks the options before it writes
        val chunks = textChunks(text, schema, batches, opts, withHeader = true)
        replacing(path) { p =>
          IO.writeString(p, "")
          chunks.foreach(IO.appendString(p, _))
        }

  end writeLocal

  // Runs `write` on a new file next to `path`, which takes its place once it is complete, so that a
  // failed write leaves the old file as it is. Streams, devices, and a file in a folder that takes
  // no other file are written in place
  private def replacing(path: String)(write: String => Unit): Unit =
    // Replacing a link itself would leave the file that it points to as it was
    val target = FileVersion.withoutLinks(IOPath.parse(path)).filter(t => !isStream(path, t))
    target.flatMap(t => fileBeside(t).map(t -> _)) match
      case Some((t, tmp)) =>
        try
          // Before any row is written, as the old file may be private
          if FileSystem.exists(t) then
            FileSystem.info(t).permissions.foreach(FileSystem.setPermissions(tmp, _))
          write(tmp.path)
          if FileSystem.isBrowser then
            FileSystem.copy(tmp, t, CopyOptions().withOverwrite(true))
          else
            FileSystem.atomicReplace(tmp, t)
        finally
          FileSystem.deleteIfExists(tmp)
      case None =>
        write(path)

  // `/dev/stdout` and the like may be links to a regular file that a shell writes to
  private def isStream(path: String, target: IOPath): Boolean =
    Seq("/dev/stdout", "/dev/stderr", "/dev/fd/", "/proc/").exists(p =>
      path.startsWith(p) || target.path.startsWith(p)
    ) || (FileSystem.exists(target) && !FileSystem.isFile(target))

  // A new empty file in the folder of `target`, or None if only `target` itself can be written
  private def fileBeside(target: IOPath): Option[IOPath] =
    val name = s".${target.fileName}.tmp-${ULID.newULIDString}"
    val tmp  = target.parent.fold(IOPath.parse(name))(_.resolve(name))
    try
      FileSystem.writeString(tmp, "")
      Some(tmp)
    catch
      case _: java.io.IOException if FileSystem.exists(target) =>
        None

  /**
    * Add rows to the end of an existing CSV / TSV / JSON lines file without rewriting its rows, so
    * the existing text stays as is. `schema` names the file's columns (rows map to them by
    * position). A row starts a new line, also when the file's last one has no line break
    */
  def appendText(path: String, schema: Schema, batches: Seq[Batch]): Unit =
    val format = DataFileFormat.of(path)
    if format == DataFileFormat.Parquet || format == DataFileFormat.Iceberg then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not a text file: ${path}")
    if format == DataFileFormat.JsonLines && !hasJsonLines(path) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Cannot append to ${path}: its rows aren't one JSON object per line. Use save to to " +
            "write all rows again"
        )
    val chunks = textChunks(format, schema, batches, Map.empty, withHeader = false)
    if !endsWithLineBreak(path, format) then
      IO.appendString(path, "\n")
    chunks.foreach(IO.appendString(path, _))

  end appendText

  private def reading[A](path: String)(body: FileHandle => A): A =
    val f = FileSystem.openFile(path, OpenOptions.readOnly)
    try body(f)
    finally f.close()

  // Whether a row at the end of `path` starts its own line
  private def endsWithLineBreak(path: String, format: DataFileFormat): Boolean =
    reading(path) { f =>
      val size = f.size
      size == 0 ||
      f.read(size - 1, 1)
        .forall(b => b == '\n' || (b == '\r' && format != DataFileFormat.JsonLines))
    }

  // Whether the first line of `path` that isn't blank holds a whole object. The reader takes an
  // array, or an object over several lines, as the whole file, so it would miss rows after it
  private def hasJsonLines(path: String): Boolean =
    val line =
      reading(path) { f =>
        Iterator
          .from(0)
          .map(i => f.read(i * 8192L, 8192))
          .takeWhile(_.nonEmpty)
          .flatMap(_.iterator)
          .dropWhile(b => b >= 0 && b <= ' ')
          .takeWhile(_ != '\n')
          .toArray
      }
    line.isEmpty || {
      try
        JSON.parse(String(line, StandardCharsets.UTF_8)).isInstanceOf[JSON.JSONObject]
      catch
        case NonFatal(_) =>
          false
    }

  // Text output, one chunk per batch, so large results are never held as one string
  private def textChunks(
      format: DataFileFormat,
      schema: Schema,
      batches: IterableOnce[Batch],
      opts: Map[String, Any],
      withHeader: Boolean
  ): Iterator[String] =
    format match
      case DataFileFormat.Csv =>
        delimitedChunks(schema, batches, opts, ",", withHeader)
      case DataFileFormat.Tsv =>
        delimitedChunks(schema, batches, opts, "\t", withHeader)
      case _ =>
        opts
          .keys
          .filterNot(_ == "format")
          .foreach { k =>
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"Unsupported JSON write option for the wvlet engine: ${k}")
          }
        batches.iterator.map(b => jsonLines(schema, b))

  private def parentOf(path: String): Option[String] =
    val i = path.lastIndexWhere(c => c == '/' || c == '\\')
    Option.when(i > 0)(path.substring(0, i))

  // --- Parquet ------------------------------------------------------------------------------

  private val ignoredParquetOptions = Set("format", "row_group_size", "row_group_size_bytes")

  private def writeParquet(
      open: (ParquetSchema, ParquetWriteOptions) => ParquetBatchWriter,
      schema: Schema,
      batches: IterableOnce[Batch],
      opts: Map[String, Any]
  ): Unit =
    opts
      .keys
      .filterNot(k => ignoredParquetOptions.contains(k) || k == "compression")
      .foreach { k =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Unsupported Parquet write option for the wvlet engine: ${k}")
      }
    if opts.contains("row_group_size") || opts.contains("row_group_size_bytes") then
      debug("row_group_size is not applied by the wvlet engine; using the default row group size")
    val pschema = parquetSchemaOf(schema)
    writeBatches(open(pschema, writeOptionsOf(opts)), pschema, schema, batches)

  end writeParquet

  // Whether the non-null lists of a column have LongListValues values on average, as embeddings do
  private def hasLongLists(schema: Schema, head: Seq[Batch]): Boolean = schema
    .fields
    .indices
    .filter(schema(_).ptype.isInstanceOf[PType.ListT])
    .exists { c =>
      var lists  = 0L
      var values = 0L
      head.foreach { b =>
        val v    = b.column(c)
        val rows = math.min(b.size, 1000)
        var i    = 0
        while i < rows do
          v.get(i) match
            case l: Seq[?] =>
              lists += 1
              values += l.size
            case _ =>
          i += 1
      }
      lists > 0 && values >= lists * LongListValues
    }

  // Writes the non-empty batches and closes the writer, aborting it on an error
  private[catalog] def writeBatches(
      writer: ParquetBatchWriter,
      pschema: ParquetSchema,
      schema: Schema,
      batches: IterableOnce[Batch]
  ): ParquetBatchWriter =
    try
      batches
        .iterator
        .foreach { b =>
          if b.size > 0 then
            writer.write(columnBatchOf(pschema, schema, b))
        }
      writer.close()
      writer
    catch
      case e: Throwable =>
        writer.abort()
        throw e

  /**
    * The bytes of one Parquet file of `batches`, written as [[write]] writes a `.parquet` path, for
    * a caller that stores the file itself (L-Store writes data files through its durable storage)
    */
  def parquetBytes(schema: Schema, batches: Seq[Batch]): Array[Byte] = parquetBytes(
    schema,
    batches,
    Nil
  )

  /**
    * The bytes of one Parquet file of `batches` whose fields carry the Parquet `field_id`s
    * `fieldIds`, in the order of [[fieldIdsOf]] (none when empty)
    */
  def parquetBytes(schema: Schema, batches: Seq[Batch], fieldIds: Seq[Int]): Array[Byte] =
    val out = java.io.ByteArrayOutputStream()
    writeParquet(out, schema, batches, fieldIds)
    out.toByteArray

  /**
    * Writes one Parquet file of `batches` to `out`, encoding each batch as the iterator yields it,
    * with the Parquet `field_id`s as [[parquetBytes]] takes them. A row group ends at about
    * `rowGroupRows` rows, if not at [[MaxRowGroupBytes]] before, or at [[LongListRowGroupBytes]]
    * with long lists: scans read row groups in parallel, so a file of one large row group is read
    * by one thread. Returns the closed writer, which knows the file's statistics
    */
  def writeParquet(
      out: java.io.OutputStream,
      schema: Schema,
      batches: IterableOnce[Batch],
      fieldIds: Seq[Int],
      rowGroupRows: Int = defaultRowGroupRows(onObjectStore = false)
  ): ParquetBatchWriter =
    val pschema = withFieldIds(parquetSchemaOf(schema), fieldIds)
    val options = writeOptionsOf(Map.empty)
    val rest    = batches.iterator.filter(_.size > 0)
    val first   = List.newBuilder[Batch]
    var sampled = 0
    var bytes   = 0L
    if rowGroupRows < Int.MaxValue then
      while sampled < SampleRows && bytes < options.rowGroupSize && rest.hasNext do
        val b = rest.next()
        first += b
        sampled += b.size
        bytes += MemoryContext.estimatedBytes(b) * SampleRows.min(b.size) / b.size
    val head = first.result()
    // Rows this large fill a row group by its bytes long before its rows.
    // Asking `rest` for more here would take rows of the next file, which starts by bytes written
    val bounded =
      if rowGroupRows < Int.MaxValue && hasLongLists(schema, head) then
        options.withRowGroupSize(options.rowGroupSize.min(LongListRowGroupBytes))
      else if sampled >= SampleRows && bytes < options.rowGroupSize then
        options.withRowGroupSize(rowGroupBytes(pschema, schema, options, head, rowGroupRows))
      else
        options
    writeBatches(
      Parquet.newBatchWriter(out, pschema, bounded),
      pschema,
      schema,
      head.iterator ++ rest
    )

  end writeParquet

  // The most bytes that uni counts until row `rows` of a row group whose rows are like the first of
  // `head`: it ends row groups by bytes only, which are those of the pages written and, before
  // encoding, of each column's open page
  private def rowGroupBytes(
      pschema: ParquetSchema,
      schema: Schema,
      options: ParquetWriteOptions,
      head: Seq[Batch],
      rows: Int
  ): Long =
    var left   = SampleRows
    val sample = head.flatMap { b =>
      val n = math.min(left, b.size)
      left -= n
      Option.when(n > 0)(b.slice(0, n))
    }
    val out = java.io.ByteArrayOutputStream()
    writeBatches(Parquet.newBatchWriter(out, pschema, options), pschema, schema, sample)
    val file    = Parquet.open(out.toByteArray)
    val columns =
      try file.rowGroups.flatMap(g => g.columns.map(SampledColumn(_, g.numRows, options.pageSize)))
      finally file.close()
    val bytes = Iterator
      .range(SampleRows, rows.max(SampleRows) + 1, SampleRows)
      .map(n => columns.map(_.bytesAt(n)).sum)
    bytes.max.toLong.max(MinRowGroupBytes).min(options.rowGroupSize)

  // What a leaf column adds to the bytes of a row group, from its chunk of `rows` sampled rows
  private class SampledColumn(c: ColumnChunkMeta, rows: Long, pageSize: Long):
    private val values      = c.numValues.toDouble / rows
    private val writtenSize = c.totalCompressedSize.toDouble / c.numValues.max(1L)
    // Of a value in the open page: a dictionary index or the plain value, and half a byte of levels
    private val openSize =
      0.5 + (
        if c.dictionaryPageOffset.isDefined then
          4.0
        else
          c.totalUncompressedSize.toDouble / c.numValues.max(1L)
      )

    private val pageValues = pageSize / openSize

    def bytesAt(row: Long): Double =
      val n    = row * values
      val open = n % pageValues
      (n - open) * writtenSize + open * openSize

  /**
    * The most bytes of a row group. uni's own default is smaller, which would cut the row groups
    * for object stores far below [[ObjectStoreRowGroupRows]]
    */
  val MaxRowGroupBytes: Long = 128L << 20

  /** The rows of a full row group in the data files of warehouses (`warehouse_row_group_rows`) */
  val RowGroupRows: Int = 1 << 17

  /** [[RowGroupRows]] on an object store, where a scan sends requests for each row group */
  val ObjectStoreRowGroupRows: Int = 1 << 20

  /**
    * The bytes of a row group with long lists. To return one of its rows, as an indexed vector
    * search does for each candidate, a Parquet reader goes through the pages before it, or decodes
    * the lists of the whole row group
    */
  val LongListRowGroupBytes: Long = 8L << 20

  private val LongListValues = 128

  private val SampleRows = 16 * 1024
  // The first rows of a file may take far fewer bytes than later ones
  private val MinRowGroupBytes = 4L << 20

  private[engine] def defaultRowGroupRows(onObjectStore: Boolean): Int =
    if OptimizerOptions.fromSystem().isEnabled(Optimization.WarehouseRowGroupRows) then
      if onObjectStore then
        ObjectStoreRowGroupRows
      else
        RowGroupRows
    else
      Int.MaxValue

  /** Parquet write options from the `compression` option */
  private[catalog] def writeOptionsOf(opts: Map[String, Any]): ParquetWriteOptions =
    val options = ParquetWriteOptions.default.withRowGroupSize(MaxRowGroupBytes)
    opts.get("compression").map(_.toString.toLowerCase) match
      case None =>
        options
      case Some(c) =>
        options.withCompression(compressionOf(c))

  /** The Parquet schema of a data file: every column, and every level inside it, optional */
  private[engine] def parquetSchemaOf(schema: Schema): ParquetSchema = schema
    .fields
    .foldLeft(ParquetSchema.builder("schema")) { (b, f) =>
      b.optional(f.name, parquetTypeOf(f))
    }
    .build()

  /**
    * The `field_id`s of the fields of `pschema`: each column's, followed by those of the fields
    * inside it. The repeated groups of lists and maps have none
    */
  private[engine] def fieldIdsOf(pschema: ParquetSchema): IndexedSeq[Int] =
    def of(f: ParquetField): Seq[Int] =
      f match
        case g: ParquetField.Group if g.isRepeated =>
          g.children.flatMap(of)
        case g: ParquetField.Group =>
          g.fieldId.get +: g.children.flatMap(of)
        case p =>
          Seq(p.fieldId.get)
    pschema.fields.flatMap(of).toIndexedSeq

  /**
    * `pschema` with `ids`, in the order of [[fieldIdsOf]], as its `field_id`s (unchanged if empty)
    */
  private[engine] def withFieldIds(pschema: ParquetSchema, ids: Seq[Int]): ParquetSchema =
    if ids.isEmpty then
      pschema
    else
      val left          = ids.iterator
      def nextId(): Int =
        require(left.hasNext, s"${ids.size} field ids are too few")
        left.next()
      def withId(f: ParquetField): ParquetField =
        f match
          case g: ParquetField.Group if g.isRepeated =>
            g.copy(children = g.children.map(withId))
          case g: ParquetField.Group =>
            val id = nextId()
            g.copy(fieldId = Some(id), children = g.children.map(withId))
          case p: ParquetField.Primitive =>
            p.copy(fieldId = Some(nextId()))
      val out = ParquetSchema(pschema.root.copy(children = pschema.fields.map(withId)))
      require(!left.hasNext, s"${ids.size} field ids are too many")
      out

  /** An engine batch as a uni column batch of `pschema` (from [[parquetSchemaOf]]) */
  private[catalog] def columnBatchOf(
      pschema: ParquetSchema,
      schema: Schema,
      b: Batch
  ): ColumnBatch =
    val fields = pschema.fields
    ColumnBatch(
      b.size,
      schema.fields.indices.map(i => columnOf(fields(i), schema(i).ptype, b.column(i))).toIndexedSeq
    )

  private def compressionOf(c: String): CompressionCodec =
    c match
      case "uncompressed" | "none" =>
        CompressionCodec.UNCOMPRESSED
      case "snappy" =>
        CompressionCodec.SNAPPY
      case "gzip" =>
        CompressionCodec.GZIP
      case "zstd" =>
        CompressionCodec.ZSTD
      case "brotli" =>
        CompressionCodec.BROTLI
      case "lz4" =>
        CompressionCodec.LZ4_RAW
      case other =>
        throw StatusCode.NOT_IMPLEMENTED.newException(s"Unsupported Parquet compression: ${other}")

  private[catalog] def parquetTypeOf(f: Field): ParquetType = parquetTypeOf(f, f.ptype)

  // The Parquet type of `t`, the type of column `f` or of a value inside it
  private def parquetTypeOf(f: Field, t: PType): ParquetType =
    t match
      case PType.ListT(e) =>
        ParquetType.list(parquetTypeOf(f, e), optionalElements = true)
      case PType.StructT(fields) if fields.nonEmpty =>
        ParquetType.struct(fields.map((n, ft) => ParquetColumn.optional(n, parquetTypeOf(f, ft)))*)
      case PType.MapT(k, v) if !k.isNested =>
        ParquetType.map(parquetTypeOf(f, k), parquetTypeOf(f, v), optionalValues = true)
      case PType.Bool =>
        ParquetType.BOOLEAN
      case PType.Int32 =>
        ParquetType.INT32
      case PType.Int64 =>
        ParquetType.INT64
      case PType.Float64 =>
        ParquetType.DOUBLE
      case PType.Str | PType.Null =>
        ParquetType.STRING
      case PType.BinaryT =>
        ParquetType.Primitive(PhysicalType.BYTE_ARRAY, None, 0)
      case PType.Date =>
        ParquetType.DATE
      case PType.Timestamp =>
        // Engine timestamps have no time zone: not adjusted to UTC, as DuckDB writes TIMESTAMP
        ParquetType.Primitive(
          PhysicalType.INT64,
          Some(LogicalType.Timestamp(false, TimeUnit.MICROS)),
          0
        )
      case PType.TimestampTz =>
        // An instant: adjusted to UTC, as DuckDB writes TIMESTAMPTZ
        ParquetType.Primitive(
          PhysicalType.INT64,
          Some(LogicalType.Timestamp(true, TimeUnit.MICROS)),
          0
        )
      case PType.TimeT =>
        ParquetType.Primitive(PhysicalType.INT64, Some(LogicalType.Time(false, TimeUnit.MICROS)), 0)
      case PType.Decimal(p, s) =>
        ParquetType.decimal(p, s)
      case _ =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"Column ${f.name} of type ${f
                .ptype} can't be written to Parquet by the wvlet engine yet"
          )

  private def nullsOf(v: Vec, n: Int): Array[Boolean] = Array.tabulate(n)(v.isNull)

  // An engine vector as a uni column vector of the Parquet field
  private def columnOf(field: ParquetField, ptype: PType, v: Vec): ColumnVector =
    val n     = v.size
    val nulls = nullsOf(v, n)
    // Read once: the vector may drop its bytes while another reader builds its Strings
    val ascii =
      if ptype == PType.Str then
        StrVec.asciiBytes(v)
      else
        null
    (ptype, v) match
      case (PType.Bool, b: BoolVec) =>
        ColumnVector.BooleanColumn(field, b.values, nulls)
      case (PType.Int32 | PType.Date, i: IntVec) =>
        ColumnVector.IntColumn(field, i.values, nulls)
      case (PType.Int64 | PType.Timestamp | PType.TimestampTz | PType.TimeT, l: LongVec) =>
        ColumnVector.LongColumn(field, l.values, nulls)
      case (PType.Float64, d: DoubleVec) =>
        ColumnVector.DoubleColumn(field, d.values, nulls)
      case (d: PType.Decimal, _) =>
        decimalColumn(field, d, v, nulls)
      case (PType.ListT(element), _) =>
        listColumn(field, element, v, nulls)
      case (PType.StructT(fields), _) =>
        structColumn(field, fields, v, nulls)
      case (m: PType.MapT, _) =>
        mapColumn(field, m, v, nulls)
      case (PType.Bool, _) =>
        ColumnVector.BooleanColumn(
          field,
          Array.tabulate(n)(i => !nulls(i) && ValueOps.toBoolean(v.get(i))),
          nulls
        )
      case (PType.Int32 | PType.Date, _) =>
        ColumnVector.IntColumn(
          field,
          Array.tabulate(n)(i =>
            if nulls(i) then
              0
            else
              ValueOps.toInt(v.get(i))
          ),
          nulls
        )
      case (PType.Int64 | PType.Timestamp | PType.TimestampTz | PType.TimeT, _) =>
        ColumnVector.LongColumn(
          field,
          Array.tabulate(n)(i =>
            if nulls(i) then
              0L
            else
              ValueOps.toLong(v.get(i))
          ),
          nulls
        )
      case (PType.Float64, _) =>
        ColumnVector.DoubleColumn(
          field,
          Array.tabulate(n)(i =>
            if nulls(i) then
              0.0
            else
              ValueOps.toDouble(v.get(i))
          ),
          nulls
        )
      case (PType.Str, _) if ascii != null =>
        asciiColumn(field, ascii, nulls, n)
      case (PType.BinaryT, _) =>
        binaryColumn(
          field,
          Array.tabulate(n)(i =>
            v.get(i) match
              case b: Blob =>
                b.array
              case null =>
                null
              case other =>
                throw IllegalStateException(s"Not a binary value: ${other.getClass.getName}")
          ),
          nulls,
          asString = false
        )
      case _ =>
        binaryColumn(
          field,
          Array.tabulate(n)(i =>
            if nulls(i) then
              null
            else
              ValueOps.toStr(v.get(i)).getBytes(StandardCharsets.UTF_8)
          ),
          nulls,
          asString = true
        )
    end match

  end columnOf

  private def childrenOf(f: ParquetField): Seq[ParquetField] =
    f match
      case g: ParquetField.Group =>
        g.children
      case p =>
        throw IllegalStateException(s"Not a nested field: ${p.name}")

  // The fields inside a LIST or MAP group, which holds one repeated group
  private def entryFields(f: ParquetField): Seq[ParquetField] = childrenOf(childrenOf(f).head)

  // An append casts no value that lacks a field of the file, or that is no list, struct, or map
  private def notOfType(field: ParquetField, t: PType, v: Any): Nothing =
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"A value of column ${field.path.head} doesn't fit its type ${t
            .name} in the Parquet file: ${ValueOps.toStr(v)}"
      )

  private def listColumn(
      field: ParquetField,
      element: PType,
      v: Vec,
      nulls: Array[Boolean]
  ): ColumnVector =
    val n        = v.size
    val offsets  = new Array[Int](n + 1)
    val elements = VecBuilder(element, n)
    var i        = 0
    while i < n do
      if !nulls(i) then
        v.get(i) match
          case xs: Seq[?] =>
            xs.foreach(elements.add)
          case other =>
            notOfType(field, v.ptype, other)
      offsets(i + 1) = elements.size
      i += 1
    val values = columnOf(entryFields(field).head, element, elements.result())
    ColumnVector.ListColumn(field, offsets, values, nulls)

  private def mapColumn(
      field: ParquetField,
      m: PType.MapT,
      v: Vec,
      nulls: Array[Boolean]
  ): ColumnVector =
    val n       = v.size
    val offsets = new Array[Int](n + 1)
    val keys    = VecBuilder(m.key, n)
    val values  = VecBuilder(m.value, n)
    var i       = 0
    while i < n do
      if !nulls(i) then
        v.get(i) match
          case kvs: Map[?, ?] =>
            kvs.foreach { (k, x) =>
              if k == null then
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(s"Column ${field.path.head} has a map with a NULL key")
              keys.add(k)
              values.add(x)
            }
          case other =>
            notOfType(field, v.ptype, other)
      offsets(i + 1) = keys.size
      i += 1
    val Seq(keyField, valueField) = entryFields(field): @unchecked
    ColumnVector.MapColumn(
      field,
      offsets,
      columnOf(keyField, m.key, keys.result()),
      columnOf(valueField, m.value, values.result()),
      nulls
    )

  end mapColumn

  private def structColumn(
      field: ParquetField,
      fields: List[(String, PType)],
      v: Vec,
      nulls: Array[Boolean]
  ): ColumnVector =
    val n        = v.size
    val builders = fields.map((name, t) => name -> VecBuilder(t, n))
    val names    = fields.map(_._1).toSet
    var i        = 0
    while i < n do
      if nulls(i) then
        builders.foreach((_, b) => b.addNull())
      else
        v.get(i) match
          case row: Map[String, Any] @unchecked if row.keysIterator.forall(names.contains) =>
            builders.foreach((name, b) => b.add(row.getOrElse(name, null)))
          case other =>
            notOfType(field, v.ptype, other)
      i += 1
    val children = childrenOf(field)
      .lazyZip(fields)
      .lazyZip(builders)
      .map { case (f, (_, t), (_, b)) =>
        columnOf(f, t, b.result())
      }
    ColumnVector.StructColumn(field, n, children.toIndexedSeq, nulls)

  private def decimalColumn(
      field: ParquetField,
      d: PType.Decimal,
      v: Vec,
      nulls: Array[Boolean]
  ): ColumnVector =
    val n     = v.size
    val bound = java.math.BigInteger.TEN.pow(d.precision)
    // Unscaled values; a value wider than the declared precision is an error, not a truncation
    def unscaled(i: Int): java.math.BigInteger =
      val u =
        v match
          case l: LongVec if l.ptype == d =>
            java.math.BigInteger.valueOf(l.values(i))
          case _ =>
            ValueOps.rescale(ValueOps.toBigDecimal(v.get(i)), d.scale).unscaledValue()
      if u.abs().compareTo(bound) >= 0 then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Value ${JBigDecimal(u, d.scale).toPlainString} doesn't fit ${d.name} of column ${field
                .name}"
          )
      u
    val (physical, typeLength) =
      field match
        case p: ParquetField.Primitive =>
          (p.physicalType, p.typeLength)
        case _ =>
          (PhysicalType.FIXED_LEN_BYTE_ARRAY, 16)
    physical match
      case PhysicalType.INT32 =>
        ColumnVector.IntColumn(
          field,
          Array.tabulate(n)(i =>
            if nulls(i) then
              0
            else
              unscaled(i).intValue()
          ),
          nulls
        )
      case PhysicalType.INT64 =>
        ColumnVector.LongColumn(
          field,
          Array.tabulate(n)(i =>
            if nulls(i) then
              0L
            else
              unscaled(i).longValue()
          ),
          nulls
        )
      case _ =>
        // Big-endian two's complement, sign-extended to the fixed length of the field
        val len = typeLength
        binaryColumn(
          field,
          Array.tabulate(n) { i =>
            if nulls(i) then
              null
            else
              val b   = unscaled(i).toByteArray
              val out =
                Array.fill[Byte](len)(
                  if b(0) < 0 then
                    -1
                  else
                    0
                )
              System.arraycopy(b, 0, out, len - b.length, b.length)
              out
          },
          nulls,
          asString = false
        )
    end match

  end decimalColumn

  /**
    * A string column from rows held as ASCII bytes ([[StrVec.asciiBytes]]), which are their own
    * UTF-8: no row builds a String. The bytes are shared when they are exactly the rows, in order
    */
  private def asciiColumn(
      field: ParquetField,
      hb: StrVec.Bytes,
      nulls: Array[Boolean],
      n: Int
  ): ColumnVector =
    val src    = hb.offsets
    var shared = hb.index == null && src.length == n + 1 && src(0) == 0 && hb.data.length == src(n)
    var i      = 0
    while shared && i < n do
      shared = !nulls(i) || src(i) == src(i + 1)
      i += 1
    if shared then
      ColumnVector.BinaryColumn(field, src, hb.data, nulls, true)
    else
      val offsets = new Array[Int](n + 1)
      var total   = 0
      i = 0
      while i < n do
        offsets(i) = total
        val r = hb.rowOf(i)
        if r >= 0 && !nulls(i) then
          total += src(r + 1) - src(r)
        i += 1
      offsets(n) = total
      val data = new Array[Byte](total)
      i = 0
      while i < n do
        val r = hb.rowOf(i)
        if r >= 0 && !nulls(i) then
          System.arraycopy(hb.data, src(r), data, offsets(i), src(r + 1) - src(r))
        i += 1
      ColumnVector.BinaryColumn(field, offsets, data, nulls, true)

  end asciiColumn

  private def binaryColumn(
      field: ParquetField,
      values: Array[Array[Byte]],
      nulls: Array[Boolean],
      asString: Boolean
  ): ColumnVector =
    val offsets = new Array[Int](values.length + 1)
    var total   = 0
    var i       = 0
    while i < values.length do
      offsets(i) = total
      if values(i) != null then
        total += values(i).length
      i += 1
    offsets(values.length) = total
    val data = new Array[Byte](total)
    i = 0
    while i < values.length do
      if values(i) != null then
        System.arraycopy(values(i), 0, data, offsets(i), values(i).length)
      i += 1
    ColumnVector.BinaryColumn(field, offsets, data, nulls, asString)

  // --- CSV / TSV ----------------------------------------------------------------------------

  private def delimitedChunks(
      schema: Schema,
      batches: IterableOnce[Batch],
      opts: Map[String, Any],
      defaultDelimiter: String,
      withHeader: Boolean
  ): Iterator[String] =
    opts
      .keys
      .filterNot(Set("format", "header", "delimiter", "delim", "sep").contains)
      .foreach { k =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"Unsupported CSV write option for the wvlet engine: ${k}")
      }
    val delimiter = opts
      .get("delimiter")
      .orElse(opts.get("delim"))
      .orElse(opts.get("sep"))
      .map(_.toString)
      .getOrElse(defaultDelimiter)
    val header = withHeader && opts.get("header").forall(h => ValueOps.toBoolean(h))
    // Empty strings are quoted to stay distinct from NULL, which is written as nothing
    def quote(s: String): String =
      if s.isEmpty || s.contains(delimiter) || s.exists(c => c == '"' || c == '\n' || c == '\r')
      then
        "\"" + s.replace("\"", "\"\"") + "\""
      else
        s
    val types      = schema.types
    val headerLine = Option.when(header)(schema.names.map(quote).mkString(delimiter) + "\n")
    headerLine.iterator ++
      batches
        .iterator
        .map { b =>
          val sb = StringBuilder()
          var r  = 0
          while r < b.size do
            var c = 0
            while c < b.numColumns do
              if c > 0 then
                sb.append(delimiter)
              val v = b.column(c).get(r)
              if v != null then
                sb.append(quote(textOf(v, types(c))))
              c += 1
            sb.append('\n')
            r += 1
          sb.result()
        }

  end delimitedChunks

  // A CSV cell: arrays and maps as JSON, other values as their SQL text
  private def textOf(v: Any, ptype: PType): String =
    v match
      case _: Seq[?] | _: Map[?, ?] =>
        val sb = StringBuilder()
        appendJson(sb, v, ptype)
        sb.result()
      case _ if ptype == PType.AnyT =>
        ValueOps.untypedText(v)
      case _ =>
        ValueOps.toStr(v, ptype)

  // --- JSON lines ---------------------------------------------------------------------------

  private def jsonLines(schema: Schema, b: Batch): String =
    val sb    = StringBuilder()
    val names = schema.names.map(jsonString)
    val types = schema.types
    locally {
      var r = 0
      while r < b.size do
        sb.append('{')
        var c = 0
        while c < b.numColumns do
          if c > 0 then
            sb.append(',')
          sb.append(names(c)).append(':')
          appendJson(sb, b.column(c).get(r), types(c))
          c += 1
        sb.append("}\n")
        r += 1
    }
    sb.result()

  private def appendJson(sb: StringBuilder, v: Any, ptype: PType): Unit =
    v match
      case null =>
        sb.append("null")
      case _ if ptype == PType.Date || ptype == PType.TimeT || ptype.isTimestamp =>
        sb.append(jsonString(ValueOps.toStr(v, ptype)))
      // Before Double: on Scala.js an integer also matches it
      case n: (Int | Long) if ptype != PType.Float64 =>
        sb.append(n.toString)
      case b: Boolean =>
        sb.append(b)
      case d: Double =>
        if d.isNaN || d.isInfinite then
          sb.append("null")
        else
          sb.append(ValueOps.formatDouble(d))
      case n: (Int | Long | Short | Byte) =>
        sb.append(n.toString)
      case d: JBigDecimal =>
        sb.append(d.toPlainString)
      case s: Seq[?] =>
        val element =
          ptype match
            case PType.ListT(e) =>
              e
            case _ =>
              PType.AnyT
        sb.append('[')
        s.zipWithIndex
          .foreach { (x, i) =>
            if i > 0 then
              sb.append(',')
            appendJson(sb, x, element)
          }
        sb.append(']')
      case m: Map[?, ?] =>
        sb.append('{')
        m.zipWithIndex
          .foreach { case ((k, x), i) =>
            if i > 0 then
              sb.append(',')
            val t =
              ptype match
                case st: PType.StructT =>
                  st.field(k.toString).map(_._2).getOrElse(PType.AnyT)
                case PType.MapT(_, vt) =>
                  vt
                case _ =>
                  PType.AnyT
            val key =
              ptype match
                case PType.MapT(PType.Int32 | PType.Int64, _) =>
                  ValueOps.untypedText(k)
                case PType.MapT(kt, _) =>
                  ValueOps.toStr(k, kt)
                case _ =>
                  k.toString
            sb.append(jsonString(key)).append(':')
            appendJson(sb, x, t)
          }
        sb.append('}')
      case other =>
        sb.append(jsonString(ValueOps.toStr(other)))

  private def jsonString(s: String): String =
    val sb = StringBuilder("\"")
    s.foreach {
      case '"' =>
        sb.append("\\\"")
      case '\\' =>
        sb.append("\\\\")
      case '\n' =>
        sb.append("\\n")
      case '\r' =>
        sb.append("\\r")
      case '\t' =>
        sb.append("\\t")
      case c if c < ' ' =>
        sb.append(f"\\u${c.toInt}%04x")
      case c =>
        sb.append(c)
    }
    sb.append('"').result()

end DataFileWriter

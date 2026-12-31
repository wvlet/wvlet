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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.lstore.ColumnStatistics
import wvlet.lang.engine.catalog.lstore.FooterIndex
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.LogFileFormat
import wvlet.lang.engine.catalog.lstore.LogFiles
import wvlet.lang.engine.catalog.lstore.LogProtocol
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogStorage
import wvlet.uni.cloud.CloudErrorCode
import wvlet.uni.cloud.CloudException
import wvlet.uni.cloud.iceberg.IcebergDataFile
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.io.OutputStream

/**
  * How each task of a write turns its rows into data files: Parquet files in the folder `dir`, with
  * the columns of `schema`, each read from the query's column at `sources` and cast to its type.
  * With `database`, `dir` is a folder in that L-Store database, and with `iceberg`, in the folder
  * of that Iceberg table
  */
final case class WriteSink(
    dir: String,
    schema: Schema,
    sources: IndexedSeq[Int],
    compression: Option[String] = None,
    database: Option[DatabaseSink] = None,
    iceberg: Option[IcebergSink] = None
):
  /** Fail unless this process sees the folder, which only the coordinator creates */
  def check(): Unit =
    val (folder, visible) =
      (database, iceberg) match
        case (Some(d), _) =>
          (d.root, d.isVisible)
        case (_, Some(t)) =>
          (t.root, t.isVisible)
        case _ =>
          (dir, FileSystem.isDirectory(dir))
    if !visible then
      throw WriteFolderMissing(s"The folder of the write isn't visible: ${folder}")

  /** Write `batches`, with the columns of `from`, to files named by `prefix`: none without rows */
  def write(prefix: String, from: Schema, batches: Iterator[Batch]): Seq[WrittenFile] =
    val rows = batches.filter(_.size > 0)
    if !rows.hasNext then
      Nil
    else
      // Writing a file would create a folder that the coordinator already deleted
      check()
      val order      = sources.toArray
      val noDefaults = IndexedSeq.fill[Any](schema.size)(null)
      val cast       = rows.map(b => TableWriter.castBatch(b, from, schema, order, noDefaults))
      (database, iceberg) match
        case (Some(d), _) =>
          d.write(s"${dir}/${prefix}", schema, cast)
        case (_, Some(t)) =>
          t.write(s"${dir}/${prefix}", schema, cast)
        case _ =>
          val path  = s"${dir}/${prefix}0.parquet"
          var count = 0L
          try
            writeFile(
              path,
              cast.map { b =>
                count += b.size
                b
              }
            )
            Seq(WrittenFile(path, count, FileSystem.info(path).size))
          catch
            case e: Throwable =>
              WriteSink.suppressing(e)(FileSystem.deleteIfExists(path))
              throw e

  end write

  /** Write one file, also without rows */
  def writeFile(path: String, batches: Iterator[Batch]): Unit = DataFileWriter.write(
    path,
    schema,
    batches,
    Map("format" -> "parquet") ++ compression.map("compression" -> _)
  )

end WriteSink

object WriteSink:
  /** A sink of a query's own columns */
  def of(dir: String, schema: Schema, compression: Option[String]): WriteSink = WriteSink(
    dir,
    schema.mapFields(_.noQualifier),
    schema.fields.indices,
    compression
  )

  /**
    * Write `rows`, which aren't empty, to files named `<prefix><n><suffix>`. `writeOne` writes the
    * first rows left to a file at a path; an error takes every file back with `delete`
    */
  private[engine] def writeParts(
      prefix: String,
      suffix: String,
      rows: Iterator[Batch],
      delete: Seq[String] => Unit
  )(writeOne: String => WrittenFile): Seq[WrittenFile] =
    val files = Vector.newBuilder[WrittenFile]
    var paths = List.empty[String]
    try
      while rows.hasNext do
        val path = s"${prefix}${paths.size}${suffix}"
        paths ::= path
        files += writeOne(path)
      files.result()
    catch
      case e: Throwable =>
        suppressing(e)(delete(paths))
        throw e

  /**
    * Run `write` for a file that is held in memory until it is put. It is given whether the file
    * may grow past a size: up to `fileBytes`, while the task's memory lasts
    */
  private[distributed] def whileInMemory[A](fileBytes: Long)(write: (Long => Boolean) => A): A =
    val memory = MemoryContext.current.child()
    // The buffer's spare room, and its copy when it is put
    try write(size => size < fileBytes && memory.tryReserve(3 * size - memory.reservedBytes))
    finally memory.release()

  // Clean up after `e`, which the caller throws whether this works or not
  private[distributed] def suppressing(e: Throwable)(cleanup: => Unit): Unit =
    try
      cleanup
    catch
      case d: Exception =>
        e.addSuppressed(d)

end WriteSink

/**
  * The L-Store database at `root` that a [[WriteSink]] writes table files to, on the object store
  * `store` unless it is a folder. `columnIds` are the table's ids of the sink's columns. A task
  * starts another file once one has `fileBytes`. A file for an object store is held in memory until
  * it is put, so it also ends early when the task's memory runs short
  */
final case class DatabaseSink(
    root: String,
    store: Option[ObjectDatabase],
    columnIds: IndexedSeq[Int],
    fileBytes: Long = DatabaseSink.DefaultFileBytes
):
  private[distributed] def isVisible: Boolean =
    store.isDefined || FileSystem.exists(s"${root}/${LogProtocol.path(1)}")

  /** Write `rows`, which aren't empty, to files whose paths in the database start with `prefix` */
  private[distributed] def write(
      prefix: String,
      schema: Schema,
      rows: Iterator[Batch]
  ): Seq[WrittenFile] =
    val storage = store.fold[LogStorage](LocalLogStorage(root))(LogDatabases.storage)
    WriteSink.writeParts(prefix, LogFileFormat.default.suffix, rows, storage.deleteAll)(
      writeOne(storage, _, schema, rows)
    )

  private def writeOne(
      storage: LogStorage,
      path: String,
      schema: Schema,
      rows: Iterator[Batch]
  ): WrittenFile =
    val groupRows                       = DataFileWriter.defaultRowGroupRows(store.isDefined)
    def write(hasRoom: Long => Boolean) =
      DatabaseSink.writeFile(
        storage,
        path,
        schema,
        columnIds,
        rows,
        Some(groupRows),
        keepFooter = FooterIndex.minBytes(onObjectStore = store.isDefined).isDefined
      )(hasRoom)
    if store.isEmpty then
      write(_ < fileBytes)
    else
      WriteSink.whileInMemory(fileBytes)(write)

  end writeOne

end DatabaseSink

object DatabaseSink:
  val DefaultFileBytes: Long = 128L << 20

  /**
    * Write one data file at `path` of `storage`, a name that nothing else ever uses, from the first
    * of `rows`, which aren't empty: at least one batch, then more while `hasRoom` of the bytes
    * written so far. `columnIds` are the table's ids of the columns, and `rowGroupRows` is as
    * [[LogFileFormat.write]] takes it. The result has the footer of the file with `keepFooter`
    */
  private[engine] def writeFile(
      storage: LogStorage,
      path: String,
      schema: Schema,
      columnIds: IndexedSeq[Int],
      rows: Iterator[Batch],
      rowGroupRows: Option[Int] = None,
      keepFooter: Boolean = false
  )(hasRoom: Long => Boolean): WrittenFile =
    val stats                          = ColumnStatistics.Collector(schema, columnIds.map(Some(_)))
    var written                        = 0L
    var bytes: LogFiles.ChecksumStream = null
    storage.putNewStream(path) { out =>
      bytes = LogFiles.ChecksumStream(out)
      val part =
        new Iterator[Batch]:
          def hasNext: Boolean = (written == 0 || hasRoom(bytes.size)) && rows.hasNext
          def next(): Batch    =
            val b = rows.next()
            stats.add(b)
            written += b.size
            b
      // The writer closes `bytes`, which closes `out`
      LogFileFormat.default.write(bytes, schema, columnIds, part, rowGroupRows)
    }
    val footer =
      if keepFooter then
        bytes
          .footer
          .flatMap(FooterIndex.footerOf(path, bytes.size, _))
          .map(f => FooterIndex.encode(Seq(f)))
      else
        None
    WrittenFile(path, written, bytes.size, stats.result, Some(bytes.checksum), footer = footer)

  end writeFile

end DatabaseSink

/**
  * The Iceberg table in the folder `root` that a [[WriteSink]] writes files to, on the object store
  * `store` unless it is a local folder. Only the coordinator creates the file `marker` in it, so
  * that a worker with another folder at that path, or without access to it, writes nothing.
  * `fieldIds` are the table's ids of the sink's columns and of the fields inside them, in the order
  * of [[DataFileWriter.fieldIdsOf]]. A task starts another file once one has `fileBytes`
  */
final case class IcebergSink(
    root: String,
    marker: String,
    fieldIds: IndexedSeq[Int],
    fileBytes: Long = IcebergSink.DefaultFileBytes,
    store: Option[ObjectDatabase] = None
):
  private def at(path: String): IOPath = IOPath.parse(s"${root}/${path}")

  private[distributed] def isVisible: Boolean =
    store match
      case Some(d) =>
        try
          LogDatabases.unregistered(d).read(marker).isDefined
        catch
          case e: Exception if IcebergSink.isDenied(e) =>
            false
      case None =>
        FileSystem.exists(at(marker))

  /** Write `rows`, which aren't empty, to files whose paths in the table start with `prefix` */
  private[distributed] def write(
      prefix: String,
      schema: Schema,
      rows: Iterator[Batch]
  ): Seq[WrittenFile] =
    store match
      case Some(d) =>
        val storage = LogDatabases.unregistered(d)
        WriteSink.writeParts(prefix, IcebergSink.Suffix, rows, storage.deleteAll) { path =>
          WriteSink.whileInMemory(fileBytes) { hasRoom =>
            var file: WrittenFile = null
            storage.putNewStream(path)(out =>
              file = writeOne(out, path, schema, rows, true)(hasRoom)
            )
            file
          }
        }
      case None =>
        WriteSink.writeParts(
          prefix,
          IcebergSink.Suffix,
          rows,
          _.foreach(p => FileSystem.deleteIfExists(at(p)))
        ) { path =>
          writeOne(FileSystem.writeStream(at(path)), path, schema, rows, false)(_ < fileBytes)
        }

  // Writes at least one batch to `to`, then more while `hasRoom` of the bytes written so far
  private def writeOne(
      to: OutputStream,
      path: String,
      schema: Schema,
      rows: Iterator[Batch],
      onObjectStore: Boolean
  )(hasRoom: Long => Boolean): WrittenFile =
    val out   = LogFiles.ChecksumStream(to)
    var first = true
    val part  =
      new Iterator[Batch]:
        def hasNext: Boolean = (first || hasRoom(out.size)) && rows.hasNext
        def next(): Batch    =
          first = false
          rows.next()
    val writer = DataFileWriter.writeParquet(
      out,
      schema,
      part,
      fieldIds,
      DataFileWriter.defaultRowGroupRows(onObjectStore)
    )
    val file = IcebergDataFile.of(path, writer)
    WrittenFile(path, file.numRows, file.sizeInBytes, iceberg = Some(file))

end IcebergSink

object IcebergSink:
  private val Suffix = ".parquet"

  // Whether this process has no valid credentials, or they don't allow the request
  private def isDenied(e: Throwable): Boolean =
    e match
      case w: WvletLangException if w.statusCode == StatusCode.PERMISSION_DENIED =>
        true
      case c: CloudException =>
        noAccess.contains(c.code)
      case _ =>
        Option(e.getCause).exists(c => (c ne e) && isDenied(c))

  private val noAccess = Set(CloudErrorCode.NoCredentials, "ExpiredToken", "InvalidToken")

  /** Iceberg's default target size of a data file */
  val DefaultFileBytes: Long = 512L << 20

/**
  * A process doesn't see the folder that a write's files go to, or with `readsHere`, one that the
  * query of the write reads
  */
final class WriteFolderMissing(message: String, val readsHere: Boolean = false)
    extends Exception(message)

/** An operator whose rows several tasks can write, instead of returning them */
trait WritingOperator extends Operator:
  /**
    * Run the query, each task writing its rows to `sink`, until every task's files are committed to
    * `commit`. Throws [[WriteFolderMissing]] when a worker doesn't see the sink's folder
    */
  def writeRows(sink: WriteSink, commit: WriteCommit): Unit

  /**
    * Call `f` with the id of the durable query that computes the rows, before its tasks start. It
    * returns whether another process goes on with the query when this one stops
    */
  def onDurableStart(f: String => Boolean): Unit = ()

  /** Where [[writeRows]] runs, if not where the query's rows would be computed */
  def writePlacement: Option[String] = None

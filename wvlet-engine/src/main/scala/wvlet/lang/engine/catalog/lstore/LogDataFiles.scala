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

import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.catalog.FooterLru
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ObjectVersion
import wvlet.lang.engine.catalog.ParquetFooterCache
import wvlet.lang.engine.catalog.RemoteFile
import wvlet.lang.engine.catalog.RemoteHttp
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * The data files of databases on object stores that this process can open with no request for
  * their size or footer (`log_footer_index_reads`): their catalog entries tell the size, and a
  * footer index the footer. A small file is read whole, once, with its footer. [[know]] adds the
  * files of a table before they are opened, and
  * [[wvlet.lang.engine.catalog.RemoteFiles RemoteFiles]] opens them from here. A file that isn't
  * known, or no more, opens with a HEAD and a read of its footer
  */
object LogDataFiles extends LogSupport:
  // `open` gives a new file each time unless `index` has its footer, so that the footers read from
  // files are kept only in the cache of RemoteFiles, which bounds them
  private case class Known(
      bytes: Long,
      open: () => RemoteFile,
      index: Option[FooterIndex],
      chunks: Long
  )

  // By path. Bounded by the column chunks of the footers, as those that are read from files
  private val files       = FooterLru[String, Known](_.chunks)
  private val MaxFiles    = 65536
  private lazy val chunks = ParquetFooterCache.MaxChunks

  // The bytes of small files, by path
  private val contents        = FooterLru[String, Array[Byte]](_.length.toLong)
  private val MaxContentBytes = 64L << 20

  // Indexes that a database lacks, so that each table of older files asks once
  private val missing    = FooterLru[String, Unit](_ => 0)
  private val MaxMissing = 65536

  private lazy val enabled = OptimizerOptions
    .fromSystem()
    .isEnabled(Optimization.LogFooterIndexReads)

  /** The file at `path`, if it is known here */
  private[catalog] def find(path: String): Option[RemoteFile] = files.get(path).map(_.open())

  private[catalog] def forget(path: String): Unit =
    files.remove(path)
    contents.remove(path)

  private[catalog] def clear(): Unit =
    files.clear()
    contents.clear()
    missing.clear()

  /**
    * Learn how to open the data files `entries` (absolute paths) of a table, with one or a few
    * requests per transaction that wrote them. Returns those that it can't open
    */
  private[lstore] def know(entries: Seq[DataFile]): Seq[DataFile] =
    if !enabled then
      entries
    else
      // Without its size in the entry, a file needs a HEAD
      val (sized, unsized) = entries.partition(_.bytes > 0)
      val unknown          = sized.filterNot(f => files.get(f.path).exists(_.bytes == f.bytes))
      val (small, large)   = unknown.partition(_.bytes < FooterIndex.MinFileBytes)
      val smallLeft        = small.filterNot(f =>
        ObjectDatabases
          .storeOf(f.path)
          .map((store, uri) => keep(f, Known(f.bytes, () => wholeFile(f, store, uri), None, 1)))
          .isDefined
      )
      unsized ++ smallLeft ++ knowIndexed(large)

  /** The size of the files `entries` was checked: they open with no further HEAD */
  private[lstore] def knowSizes(entries: Seq[DataFile]): Unit =
    if enabled then
      for
        f <- entries
        if f.bytes > 0
        (store, uri) <- ObjectDatabases.storeOf(f.path)
      do
        keep(f, Known(f.bytes, () => rangesOf(f, store, uri), None, 1))

  private def keep(f: DataFile, k: Known): Unit = files.put(f.path, k, MaxFiles, chunks)

  // The files of `entries` without a footer in an index
  private def knowIndexed(entries: Seq[DataFile]): Seq[DataFile] =
    // By database and index
    val groups =
      entries
        .groupBy(f =>
          ObjectDatabases
            .databaseOf(f.path)
            .flatMap(d => FooterIndex.pathOf(f.path.stripPrefix(s"${d.root}/")).map(d.root -> _))
        )
        .toIndexedSeq
    LogCatalog
      .parallelCalls(groups.size) { i =>
        groups(i) match
          case (Some((root, path)), fs) =>
            readIndex(root, path).fold(fs) { index =>
              fs.filterNot(f => knowFrom(index, root, f))
            }
          case (None, fs) =>
            fs
      }
      .flatten

  private def readIndex(root: String, path: String): Option[FooterIndex] =
    val name = s"${root}/${path}"
    if missing.contains(name) then
      None
    else
      try
        val index = ObjectDatabases
          .storeOf(name)
          .flatMap((store, _) =>
            FooterIndex.read(
              new ObjectLogStorage(store, ObjectUri.parse(root), LogCatalog.parallelCalls),
              path
            )
          )
        if index.isEmpty then
          missing.put(name, (), MaxMissing, Long.MaxValue)
        index
      catch
        case NonFatal(e) =>
          warn(s"Reading the footers of data files, not ${name}: ${e.getMessage}")
          None

  // Whether `index` has the footer of `f`
  private def knowFrom(index: FooterIndex, root: String, f: DataFile): Boolean =
    val found =
      for
        (store, uri) <- ObjectDatabases.storeOf(f.path)
        file = rangesOf(f, store, uri)
        metadata <- index.footer(
          f.path.stripPrefix(s"${root}/"),
          f.bytes,
          Some { () =>
            val own = file.open(cached = true).file
            try own.metadata
            finally own.close()
          }
        )
      yield
        val opened = file.withMetadata(metadata)
        Known(
          f.bytes,
          () => opened,
          Some(index),
          metadata.rowGroups.iterator.map(_.columns.size.toLong).sum
        )
    found.foreach(keep(f, _))
    found.isDefined

  private def versionOf(f: DataFile) = ObjectVersion(f.bytes, None, None)

  // Reads ranges of `f`
  private def rangesOf(f: DataFile, store: ObjectStore, uri: ObjectUri): RemoteFile =
    remoteFile(f)((offset, length) =>
      checked(f, length)(store.getRange(uri, offset, length.toLong))
    )

  // Reads all of `f` at its first read
  private def wholeFile(f: DataFile, store: ObjectStore, uri: ObjectUri): RemoteFile =
    val lock = Object()
    remoteFile(f) { (offset, length) =>
      val bytes = lock.synchronized {
        contents
          .get(f.path)
          .getOrElse {
            val b = checked(f, f.bytes)(store.get(uri))
            contents.put(f.path, b, Int.MaxValue, MaxContentBytes)
            b
          }
      }
      java.util.Arrays.copyOfRange(bytes, offset.toInt, offset.toInt + length)
    }

  private def remoteFile(f: DataFile)(read: (Long, Int) => Array[Byte]): RemoteFile = RemoteFile(
    RemoteLocation.parse(f.path),
    versionOf(f),
    RemoteFile.Key(f.path, None),
    read,
    immutable = true
  )

  // What `read` gives, which must be `length` bytes. When it fails, tells whether the file isn't as
  // its entry says: its size wasn't checked before
  private def checked(f: DataFile, length: Long)(read: => Array[Byte]): Array[Byte] =
    def damage: Option[Throwable] =
      try
        LogFiles.sizeMismatch(f.path, f).map(LogFiles.corrupted)
      catch
        case NonFatal(_) =>
          None
    val bytes =
      try
        read
      catch
        case NonFatal(e) =>
          throw damage.getOrElse(e)
    if bytes.length != length then
      throw damage.getOrElse(RemoteHttp.changed(RemoteLocation.parse(f.path)))
    bytes

  /**
    * Read what the indexes of the files `paths` keep of the columns with these Parquet field ids
    * now, in one round of requests, instead of column by column when a scan gets to them
    */
  private[lstore] def prefetch(paths: Seq[String], fieldIds: Set[Int]): Unit =
    val indexes = paths.flatMap(files.get(_).flatMap(_.index)).distinct
    def wanted(s: ParquetSchema): Iterable[Int] =
      val names = s.fields.filter(_.fieldId.exists(fieldIds.contains)).map(_.name).toSet
      s.columns.filter(c => names.contains(c.path.head)).map(_.columnIndex)
    LogCatalog.parallelCalls(indexes.size) { i =>
      try
        indexes(i).load(wanted)
      catch
        case NonFatal(e) =>
          // The scan reads the footers of the files then
          debug(e.getMessage)
    }: Unit

end LogDataFiles

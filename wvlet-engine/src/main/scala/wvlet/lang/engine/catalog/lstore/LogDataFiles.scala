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
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.catalog.FooterLru
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.lang.engine.catalog.ObjectVersion
import wvlet.lang.engine.catalog.ParquetFooterCache
import wvlet.lang.engine.catalog.RemoteFile
import wvlet.lang.engine.catalog.RemoteHttp
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.cloud.parquet.ParquetSchema
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.log.LogSupport

import java.util.concurrent.atomic.AtomicBoolean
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
  private[lstore] case class Known(
      entry: DataFile,
      open: () => RemoteFile,
      index: Option[FooterIndex],
      chunks: Long,
      // The index that has its footer, but couldn't be read or wasn't there
      lacks: Option[String] = None,
      // Whether a read failed, so that the next open compares the file's size with its entry's
      isSuspect: Boolean = false
  )

  // By path. Bounded by the column chunks of the footers, as those that are read from files
  private[lstore] val files = FooterLru[String, Known](_.chunks)
  private val MaxFiles      = 65536
  private lazy val chunks   = ParquetFooterCache.MaxChunks

  // The entries of more files than `files` holds, whose sizes let the others open without a HEAD
  private val entriesOf  = FooterLru[String, DataFile](_ => 0)
  private val MaxEntries = 1 << 20

  // The bytes of small files, by path
  private val contents             = FooterLru[String, Array[Byte]](_.length.toLong)
  private val WholeFileBytes       = 128L << 10
  private lazy val maxContentBytes = (SpillCompat.maxHeapBytes / 32).min(256L << 20)

  // Indexes that a database lacks, so that each table of older files asks once
  private val missing    = FooterLru[String, Unit](_ => 0)
  private val MaxMissing = 65536

  /** Whether `log_footer_index_reads` is on in this process */
  private[catalog] lazy val enabled: Boolean = OptimizerOptions
    .fromSystem()
    .isEnabled(Optimization.LogFooterIndexReads)

  /** The file at `path`, if it is known here */
  private[catalog] def find(path: String): Option[RemoteFile] = lookup(path).map { k =>
    if k.isSuspect then
      val why =
        try
          RemoteCall.run(LogFiles.sizeMismatch(path, k.entry))
        catch
          case e: Throwable =>
            throw RemoteHttp.error(RemoteLocation.parse(path), e)
      why.foreach(w => throw LogFiles.corrupted(w))
      keep(k.copy(isSuspect = false))
    k.open()
  }

  private def lookup(path: String): Option[Known] = files
    .get(path)
    .orElse(entriesOf.get(path).map(f => Known(f, () => rangesOf(f), None, 1)))

  /** A read of the file at `path` failed: its next open compares its size with its entry's again */
  private[catalog] def forget(path: String): Unit =
    contents.remove(path)
    lookup(path).filterNot(_.isSuspect).foreach(k => keep(k.copy(isSuspect = true)))

  private[catalog] def clear(): Unit =
    files.clear()
    entriesOf.clear()
    contents.clear()
    missing.clear()

  /** The index `name` was put, which a read of a transaction's own files may have missed before */
  private[lstore] def indexed(name: String): Unit = missing.remove(name)

  /**
    * Learn how to open the data files `entries` (absolute paths) of a table, with one or a few
    * requests per transaction that wrote them. Returns those that need a HEAD, as their entries
    * don't tell their size
    */
  private[lstore] def know(entries: Seq[DataFile]): Seq[DataFile] =
    if !enabled then
      entries
    else
      val (sized, unsized) = entries.partition(_.bytes > 0)
      sized.foreach(f => entriesOf.put(f.path, f, MaxEntries, Long.MaxValue))
      // The files of each transaction, with their index if they are enough for one
      val groups = sized
        .filterNot(isKnown)
        .groupBy(indexOf)
        .toIndexedSeq
        .map((at, fs) => (at.filter(_ => fs.iterator.map(_.bytes).sum >= FooterIndex.MinBytes), fs))
      // Files to read whole: tiny ones, and those of transactions too small for an index
      val (tiny, rest) =
        groups
          .map { (index, fs) =>
            val (t, r) = fs.partition(f =>
              f.bytes < WholeFileBytes || index.isEmpty && f.bytes < FooterIndex.MinBytes
            )
            (index -> t, index -> r)
          }
          .unzip
      // Files that don't fit together would be read again for their columns
      if tiny.iterator.flatMap(_._2).map(_.bytes).sum <= maxContentBytes then
        tiny
          .iterator
          .flatMap(_._2)
          .foreach { f =>
            val wasRead = AtomicBoolean(false)
            keep(Known(f, () => smallFile(f, wasRead), None, 1))
          }
        knowIndexed(rest)
      else
        knowIndexed(groups)
      unsized

  private def isKnown(f: DataFile): Boolean = files
    .get(f.path)
    .exists(k => k.entry.bytes == f.bytes && k.lacks.forall(missing.contains))

  // The database of `f` and the path of the index that has its footer
  private def indexOf(f: DataFile): Option[(String, String)] = ObjectDatabases
    .databaseOf(f.path)
    .flatMap(d => FooterIndex.pathOf(f.path.stripPrefix(s"${d.root}/")).map(d.root -> _))

  private def keep(k: Known): Unit = files.put(k.entry.path, k, MaxFiles, chunks)

  // Files without a footer in their index are read by ranges, their footers first
  private def knowIndexed(groups: IndexedSeq[(Option[(String, String)], Seq[DataFile])]): Unit =
    LogCatalog.parallelCalls(groups.size) { i =>
      val (at, fs) = groups(i)
      val index    = at.map((root, path) => (root, s"${root}/${path}", readIndex(root, path)))
      fs.foreach { f =>
        if !index.exists((root, _, x) => x.exists(knowFrom(_, root, f))) then
          val lacks = index.collect { case (_, name, None) =>
            name
          }
          keep(Known(f, () => rangesOf(f), None, 1, lacks))
      }
    }: Unit

  private def readIndex(root: String, path: String): Option[FooterIndex] =
    val name = s"${root}/${path}"
    if missing.contains(name) then
      None
    else
      try
        // The store of each request is the one that the database is open with then
        val index =
          FooterIndex.open(name)((offset, length) =>
            val (store, _) = storeOf(name)
            ObjectLogStorage(store, root).readRange(path, offset, length)
          )
        // Read now, as only its column chunks fall back to the files' footers later
        index.foreach(_.files)
        if index.isEmpty then
          missing.put(name, (), MaxMissing, Long.MaxValue)
        index
      catch
        case NonFatal(e) =>
          warn(s"Reading the footers of data files, not ${name}: ${e.getMessage}")
          None

  // Whether `index` has the footer of `f`
  private def knowFrom(index: FooterIndex, root: String, f: DataFile): Boolean =
    val file     = rangesOf(f)
    val metadata = index.footer(
      f.path.stripPrefix(s"${root}/"),
      f.bytes,
      Some { () =>
        val own = file.open(cached = true).file
        try own.metadata
        finally own.close()
      }
    )
    metadata.foreach { m =>
      val opened = file.withMetadata(m)
      keep(Known(f, () => opened, Some(index), m.rowGroups.iterator.map(_.columns.size.toLong).sum))
    }
    metadata.isDefined

  private def storeOf(path: String): (ObjectStore, ObjectUri) = ObjectDatabases
    .storeOf(path)
    .getOrElse(
      throw StatusCode.UNEXPECTED_STATE.newException(s"The database of ${path} isn't open")
    )

  // Reads ranges of `f`
  private def rangesOf(f: DataFile): RemoteFile =
    remoteFile(f)((offset, length) =>
      checked(f, length) {
        val (store, uri) = storeOf(f.path)
        store.getRange(uri, offset, length.toLong)
      }
    )

  // Reads all of `f` at its first read, and ranges once `wasRead` and its bytes aren't kept
  private def smallFile(f: DataFile, wasRead: AtomicBoolean): RemoteFile =
    remoteFile(f)((offset, length) =>
      val bytes = wasRead.synchronized {
        contents
          .get(f.path)
          .orElse(
            Option.when(!wasRead.getAndSet(true)) {
              val (store, uri) = storeOf(f.path)
              val all          = checked(f, f.bytes)(store.get(uri))
              contents.put(f.path, all, Int.MaxValue, maxContentBytes)
              all
            }
          )
      }
      bytes match
        case Some(b) =>
          java.util.Arrays.copyOfRange(b, offset.toInt, offset.toInt + length)
        case None =>
          checked(f, length) {
            val (store, uri) = storeOf(f.path)
            store.getRange(uri, offset, length.toLong)
          }
    )

  private def remoteFile(f: DataFile)(read: (Long, Int) => Array[Byte]): RemoteFile = RemoteFile(
    RemoteLocation.parse(f.path),
    ObjectVersion(f.bytes, None, None),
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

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
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.TaskRunner
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.DatasetFile
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetDatasetOptions
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.rx.Rx

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/**
  * One version of a file on a file system: its size and last-modified time in epoch milliseconds. A
  * file rewritten within the file system's clock tick at the same size, or given its old time back,
  * can't be told from the version before
  */
case class FileVersion(size: Long, lastModified: Long)

object FileVersion:
  // As many links as Linux follows
  private val MaxLinks = 40

  /**
    * The current version of the file at `path`, following symbolic links; None when no file is
    * there
    */
  def of(path: String): Option[FileVersion] =
    def loop(p: IOPath, links: Int): Option[FileVersion] =
      val info = FileSystem.info(p)
      if info.isSymbolicLink then
        if links >= MaxLinks then
          None
        else
          val target = FileSystem.readSymlink(p)
          loop(
            if target.isAbsolute then
              target
            else
              p.parent.fold(target)(_.resolve(target))
            ,
            links + 1
          )
      else if info.isFile then
        info
          .lastModified
          .map(t => FileVersion(info.size, t.toEpochMilli))
          .orElse(
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"${path} has no modification time to tell its versions by")
          )
      else
        None
    try
      loop(IOPath.parse(path), 0)
    catch
      case e: WvletLangException =>
        throw e
      case _: Exception =>
        None

  end of

end FileVersion

/**
  * The files on a local or shared file system that a query planned to read, by their absolute
  * paths, each with its version. For an Iceberg table, `metadata` is the metadata file it was
  * opened from, and `files` holds that file, the manifests, the delete files, and the data files
  */
case class LocalVersions(files: IndexedSeq[(String, FileVersion)], metadata: Option[String] = None)

/**
  * A local Parquet file, folder, glob, file list, or table as one query reads it
  * (`distributed_local_versions`). Each file has the version it was listed at, taken before
  * anything is read of it. A read returns only after the file is seen to still have that version,
  * so the query reads the version it planned with or fails, whichever process reads.
  *
  * uni reads datasets through this snapshot as an object store, whose URIs stand for the local
  * paths, so that its opens and listings are checked too. With `known` versions of another process,
  * nothing is listed, and a file that isn't among them fails the query
  *
  * @param path
  *   an absolute path
  */
private[catalog] final class LocalSnapshot private (
    val path: String,
    files: Option[IndexedSeq[String]],
    known: Option[LocalVersions],
    // A listing taken just before
    seed: Map[String, IndexedSeq[(String, FileVersion)]]
):
  import LocalSnapshot.*

  private val versions = ConcurrentHashMap[String, FileVersion]()
  // Each folder's files, listed once
  private val listed = ConcurrentHashMap[String, IndexedSeq[(String, FileVersion)]]()
  // The files that uni read whole: logs, metadata, manifests, and delete files
  private val whole = ConcurrentHashMap.newKeySet[String]()

  (known.map(_.files) ++ seed.values).foreach(_.foreach((p, v) => versions.put(p, v)))
  seed.foreach((dir, fs) => listed.put(dir, fs))

  private def isParquetFile: Boolean = files.isEmpty && ParquetSource.isFilePath(path)

  // The version of file `p`: as listed, or as first seen, before it is read
  private def versionOf(p: String): Option[FileVersion] = Option(versions.get(p)).orElse {
    if known.isDefined then
      throw changed(p)
    FileVersion.of(p).map(v => Option(versions.putIfAbsent(p, v)).getOrElse(v))
  }

  /** The version of the single file `p` that this query reads, None when there is no such file */
  def version(p: String): Option[FileVersion] = versionOf(p)

  /** What `body` reads of file `p`, after checking that `p` still has the version of this query */
  def checked[A](p: String)(body: => A): A =
    val v             = versionOf(p)
    def check(): Unit =
      if v.exists(x => !FileVersion.of(p).contains(x)) then
        throw changed(p)
    val a =
      try
        body
      catch
        case e: Exception =>
          // A file replaced under the read may fail in any way
          check()
          throw e
    check()
    a

  /** `it`, reading file `p`, each element [[checked]] */
  def checkedIterator[A](p: String, it: => Iterator[A]): Iterator[A] =
    val inner = checked(p)(it)
    new Iterator[A]:
      def hasNext: Boolean = checked(p)(inner.hasNext)
      def next(): A        = checked(p)(inner.next())

  private def list(dir: String): IndexedSeq[(String, FileVersion)] =
    known match
      case Some(k) =>
        k.files.filter(_._1.startsWith(dir))
      case None =>
        Option(listed.get(dir)).getOrElse {
          val fs = listFiles(dir)
          fs.foreach((p, v) => versions.putIfAbsent(p, v))
          listed.putIfAbsent(dir, fs.map((p, _) => (p, versions.get(p))))
          listed.get(dir)
        }

  /** Take the versions of the files now, before planning reads any of them */
  private def take(): Unit =
    if isParquetFile then
      versionOf(path)
    else if files.isDefined then
      stats(files.get)
    else
      dataset

  private def stats(ps: IndexedSeq[String]): Unit =
    TaskRunner.inParallel(TaskRunner.default, ps.size)(i => versionOf(ps(i)))

  /**
    * Whether every file read so far, and every listing, is still as this snapshot has it. Not when
    * a file was written so recently that a later write might keep its time
    */
  private def isCurrent(fresh: Map[String, IndexedSeq[(String, FileVersion)]]): Boolean =
    val all = versions.asScala.toIndexedSeq
    all.nonEmpty && !all.exists(f => ParquetFooterCache.isRecentWrite(f._2.lastModified)) &&
    listed.asScala.forall((d, fs) => fresh.get(d).contains(fs)) && {
      val seen = fresh.valuesIterator.flatten.map(_._1).toSet
      val rest = all.filterNot(f => seen(f._1))
      TaskRunner
        .inParallel(TaskRunner.default, rest.size)(i =>
          FileVersion.of(rest(i)._1).contains(rest(i)._2)
        )
        .forall(identity)
    }

  /** This snapshot when nothing changed since it was taken, or else a new one */
  def renewed(): LocalSnapshot =
    val fresh = listed.keySet().asScala.iterator.map(d => d -> listFiles(d)).toMap
    if isCurrent(fresh) then
      this
    else
      taken(LocalSnapshot(path, files, None, fresh))

  /** A file that this snapshot and `other` read at different versions */
  def conflict(other: LocalSnapshot): Option[String] = versions
    .asScala
    .collectFirst {
      case (p, v) if Option(other.versions.get(p)).exists(_ != v) =>
        p
    }

  // The dataset, opened once. A folder's Hive partition keys are typed by their values
  private lazy val dataset: ParquetDataset = guarded {
    def open(o: ParquetDatasetOptions): ParquetDataset =
      val options = o.withFooterReader(footer)
      files match
        case Some(fs) =>
          Parquet.dataset(Store, fs.map(uriOf), options)
        case None
            if known.fold(FileSystem.isFile(path))(_.files.exists(_._1 == path)) &&
              !isMetadataFile(path) =>
          // One file whose name doesn't end with .parquet
          Parquet.dataset(Store, Seq(uriOf(path)), options)
        case None =>
          Parquet.dataset(Store, uriOf(known.flatMap(_.metadata).getOrElse(path)), options)
    val ds =
      if isIceberg then
        open(ParquetDatasetOptions.default.withTableFormat(ParquetTableFormat.Iceberg))
      else
        val untyped = open(ParquetDatasetOptions.default)
        val types   =
          if isDelta then
            Nil
          else
            ParquetSource.stringKeyTypes(untyped)
        if types.isEmpty then
          untyped
        else
          open(ParquetSource.partitionOptions(types))
    // A table's files aren't listed, and its workers may each read others of them
    if known.isEmpty then
      stats(ds.files.map(f => pathOf(f.path)))
    ds
  }

  private lazy val isDelta: Boolean =
    known match
      case Some(k) =>
        k.files.exists(_._1.startsWith(s"${folder}_delta_log/"))
      case None =>
        FileSystem.isDirectory(s"${folder}_delta_log")

  private lazy val isIceberg: Boolean =
    files.isEmpty && known.fold(ParquetSource.isIcebergPath(path) && !isDelta)(_.metadata.isDefined)

  // Ends with a slash
  private def folder: String = s"${path.stripSuffix("/")}/"

  private def footer(f: DatasetFile) =
    val p = pathOf(f.path)
    checked(p) {
      val file = ParquetFooterCache.open(p).file
      try file.metadata
      finally file.close()
    }

  /** The dataset of this snapshot, whose files are named by URIs ([[pathOf]]) */
  def open(): ParquetDataset =
    // A view of the one dataset: closing it closes only what was opened through it
    dataset.withFiles(dataset.files)

  /** The schema of the dataset, computed once across queries while its files stay the same */
  def datasetSchema = guarded {
    ParquetFooterCache.datasetSchemaAt(
      dataset,
      isTable = isIceberg || isDelta,
      f => versionOf(pathOf(f.path)).map(v => (v.size, v.lastModified))
    )(open().schema)
  }

  /**
    * The versions of the files that the query may read, for another process to read the same; None
    * when they can't be given
    */
  lazy val described: Option[LocalVersions] = known.orElse {
    def of(paths: Iterable[String]) = paths
      .toIndexedSeq
      .distinct
      .sorted
      .flatMap(p => versionOf(p).map(p -> _))
    if isParquetFile then
      Option.when(versionOf(path).isDefined)(LocalVersions(of(Seq(path))))
    else
      val all = of(dataset.files.map(f => pathOf(f.path)) ++ whole.asScala)
      if !isIceberg then
        Some(LocalVersions(all))
      else
        // uni reads one metadata file, that of the version it opens
        whole.asScala.filter(isMetadataFile).toSeq match
          case Seq(m) =>
            // Commits rewrite the hint, and it isn't read again once the metadata file is known
            Some(LocalVersions(all.filterNot(_._1.endsWith("/version-hint.text")), Some(m)))
          case _ =>
            None
  }

  // The files as uni reads them
  private object Store extends ReadOnlyStore:
    override def head(uri: ObjectUri): Option[ObjectInfo] = versionOf(pathOf(uri)).map(v =>
      ObjectInfo(uri, v.size)
    )

    override def get(uri: ObjectUri): Array[Byte] =
      val p = pathOf(uri)
      whole.add(p)
      checked(p)(FileSystem.readBytes(p))

    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] =
      val p = pathOf(uri)
      checked(p) {
        val s = ByteSource.ofFile(p)
        try s.read(offset, math.max(0L, math.min(length, s.size - offset)).toInt)
        finally s.close()
      }

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] = LocalSnapshot.this
      .list(pathOf(uri))
      .map((p, v) => ObjectInfo(ObjectUri.parse(uriOf(p)), v.size))

    private def sync[A](a: => A): Rx[A] = Rx.single(()).map(_ => a)

    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = sync(head(uri))
    override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = sync(get(uri))
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = sync(
      getRange(uri, offset, length)
    )

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = sync(
      list(uri, recursive)
    )

    override def close(): Unit = ()

  end Store

end LocalSnapshot

private[catalog] object LocalSnapshot:
  // Names a local path for uni's dataset reader. It never leaves the process
  private val Root = "wvlet-file://local/"

  /** The local path that a file of a snapshot's dataset stands for */
  def pathOf(uri: String): String =
    val p = uri.stripPrefix(Root)
    if IOPath.isWindows then
      p
    else
      s"/${p}"

  private def pathOf(uri: ObjectUri): String = pathOf(uri.toString)

  private def uriOf(path: String): String = s"${Root}${path.replace('\\', '/').stripPrefix("/")}"

  private def isMetadataFile(p: String): Boolean =
    p.endsWith(".metadata.json") || p.endsWith(".metadata.json.gz")

  /** What `path` (or the list `files`) holds now, for one query. The versions are taken here */
  def of(path: String, files: Option[IndexedSeq[String]]): LocalSnapshot = taken(
    LocalSnapshot(
      SourceDescriptor.absolute(path),
      files.map(_.map(SourceDescriptor.absolute)),
      None,
      Map.empty
    )
  )

  private def taken(s: LocalSnapshot): LocalSnapshot =
    s.take()
    s

  /** The versions that another process planned with */
  def at(path: String, files: Option[IndexedSeq[String]], known: LocalVersions): LocalSnapshot =
    LocalSnapshot(path, files, Some(known), Map.empty)

  /** The files under `dir`, which ends with a slash, hidden ones included, with their versions */
  private def listFiles(dir: String): IndexedSeq[(String, FileVersion)] =
    val root = IOPath.parse(dir)
    if !FileSystem.isDirectory(root) then
      IndexedSeq.empty
    else
      val ps =
        FileSystem
          .list(root, ListOptions.default.withRecursive(true).withIncludeHidden(true))
          .toIndexedSeq
      TaskRunner
        .inParallel(TaskRunner.default, ps.size) { i =>
          val p = ps(i).posixPath
          FileVersion.of(p).map(p -> _)
        }
        .flatten

  def changed(path: String): WvletLangException = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(
      s"Failed to read ${path}: it changed while the query was reading it. Run the query again"
    )

  /** `body` with the errors of a snapshot as they were raised, which uni may have wrapped */
  def guarded[A](body: => A): A =
    try
      body
    catch
      case e: Exception =>
        Iterator
          .iterate[Throwable](e)(_.getCause)
          .takeWhile(_ != null)
          .take(16)
          .collectFirst { case w: WvletLangException =>
            throw w
          }
        e match
          case p: ParquetException if Option(p.getMessage).exists(_.contains(Root)) =>
            throw ParquetException(
              p.getMessage
                .replace(
                  Root,
                  if IOPath.isWindows then
                    ""
                  else
                    "/"
                ),
              p
            )
          case _ =>
            throw e

  /** `batches`, opened and read with the errors of [[guarded]] */
  def guardedIterator[A](batches: => Iterator[A]): Iterator[A] =
    val it = guarded(batches)
    new Iterator[A]:
      def hasNext: Boolean = guarded(it.hasNext)
      def next(): A        = guarded(it.next())

end LocalSnapshot

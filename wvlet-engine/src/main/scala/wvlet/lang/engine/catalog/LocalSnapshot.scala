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
import wvlet.uni.io.FileType
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.rx.Rx

import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/**
  * One version of a file on a file system: its size and last-modified time in epoch milliseconds. A
  * file rewritten within the file system's clock tick at the same size, or given its old time back,
  * can't be told from the version before
  */
case class FileVersion(size: Long, lastModified: Long):
  /** The size and the time, to the millisecond that versions are compared by */
  private[catalog] def describe: String =
    s"${size} bytes, modified at ${Instant.ofEpochMilli(lastModified)}"

object FileVersion:
  // As many links as Linux follows
  private val MaxLinks = 40

  /**
    * Where `path` leads when it is a symbolic link, to a file that may not exist, or `path` itself;
    * None for links in a circle
    */
  private[catalog] def withoutLinks(path: IOPath): Option[IOPath] =
    def loop(p: IOPath, links: Int): Option[IOPath] =
      if !FileSystem.info(p).isSymbolicLink then
        Some(p)
      else if links >= MaxLinks then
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
    loop(path, 0)

  /**
    * The current version of the file at `path`, following symbolic links; None when no file is
    * there
    */
  private[catalog] def of(path: String): Option[FileVersion] =
    try
      withoutLinks(IOPath.parse(path))
        .map(FileSystem.info)
        .filter(_.isFile)
        .flatMap(info =>
          info
            .lastModified
            .map(t => FileVersion(info.size, t.toEpochMilli))
            .orElse(
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(s"${path} has no modification time to tell its versions by")
            )
        )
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
  * This process doesn't have the metadata file that a query reads an Iceberg table at. The process
  * that planned the query may still have it
  */
final class TableFolderMissing(message: String)
    extends WvletLangException(StatusCode.QUERY_EXECUTION_FAILURE, message)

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

  // Before any file was looked at
  private val takenAt = System.currentTimeMillis()

  private val isParquetFile: Boolean = files.isEmpty && ParquetSource.isLocalFile(path)

  // The version of file `p`: as listed, or as first seen, before it is read
  private def versionOf(p: String): Option[FileVersion] = Option(versions.get(p)).orElse {
    if known.isDefined then
      throw changed(p)
    FileVersion.of(p).map(v => Option(versions.putIfAbsent(p, v)).getOrElse(v))
  }

  /** The version of the single file `p` that this query reads, None when there is no such file */
  def version(p: String): Option[FileVersion] = versionOf(p)

  /**
    * What `body` reads of file `p`, after checking that `p` still has the version of this query. If
    * it doesn't, what `body` opened goes to `discard`
    */
  def checked[A](p: String, discard: A => Unit = (_: A) => ())(body: => A): A =
    LocalSnapshot.checked(p, versionOf(p), discard)(body)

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
          val fs = listNow(dir)
          fs.foreach((p, v) => versions.putIfAbsent(p, v))
          listed.putIfAbsent(dir, fs.map((p, _) => (p, versions.get(p))))
          listed.get(dir)
        }

  private def listNow(dir: String): IndexedSeq[(String, FileVersion)] = listFiles(
    dir,
    // Iceberg metadata names its files by path. A Delta table's log is found in the listing
    refuseLinkedFolders = !isIceberg
  )

  /** Take the versions of the files now, before planning reads any of them */
  private def take(): Unit =
    if isParquetFile then
      versionOf(path)
    else
      files.foreach { fs =>
        val vs = stats(fs)
        fs.indices
          .find(i => vs(i).isEmpty)
          .foreach(i => throw StatusCode.FILE_NOT_FOUND.newException(s"No such file: ${fs(i)}"))
      }
      dataset

  private def stats(ps: IndexedSeq[String]): IndexedSeq[Option[FileVersion]] =
    TaskRunner.inParallel(TaskRunner.default, ps.size)(i => versionOf(ps(i))).toIndexedSeq

  /** The files that the query may read, among all that share their folders */
  private def readFiles: Set[String] =
    if isParquetFile then
      Set(path)
    else
      (dataset.files.iterator.map(f => pathOf(f.path)) ++ whole.asScala).toSet

  /**
    * Whether the files the query may read are still as this snapshot has them, and no file came to
    * or left their folders. Never when one was written shortly before this snapshot was taken: a
    * later write may have kept its time
    */
  private def isCurrent(fresh: Map[String, IndexedSeq[(String, FileVersion)]]): Boolean =
    val mine                                         = readFiles.toIndexedSeq
    def names(fs: IndexedSeq[(String, FileVersion)]) = fs.map(_._1).toSet
    lazy val now                                     = fresh.valuesIterator.flatten.toMap
    mine.nonEmpty &&
    mine.forall(p =>
      Option(versions.get(p)).exists(v =>
        !ParquetFooterCache.isRecentWrite(v.lastModified, takenAt)
      )
    ) && listed.asScala.forall((d, fs) => fresh.get(d).exists(names(_) == names(fs))) &&
    TaskRunner
      .inParallel(TaskRunner.default, mine.size) { i =>
        val p = mine(i)
        now.get(p).orElse(FileVersion.of(p)).contains(versions.get(p))
      }
      .forall(identity)

  /** This snapshot when nothing changed since it was taken, or else a new one */
  def renewed(): LocalSnapshot =
    val fresh = listed.keySet().asScala.iterator.map(d => d -> listNow(d)).toMap
    if isCurrent(fresh) then
      this
    else
      taken(LocalSnapshot(path, files, None, fresh))

  /** A file that this snapshot and `other` read at different versions */
  def conflict(other: LocalSnapshot): Option[String] =
    val theirs = other.readFiles
    readFiles.find(p => theirs(p) && versions.get(p) != other.versions.get(p))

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
    if ds.files.exists(_.size < 0) then
      // A file list, whose sizes uni leaves unknown for objects
      withSizes(ds)
    else
      ds
  }

  private def withSizes(ds: ParquetDataset): ParquetDataset =
    val sized = ds.files.map(f => f.copy(size = versionOf(pathOf(f.path)).fold(f.size)(_.size)))
    ds.withFiles(sized)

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

  /** The properties of the table at its version here */
  def tableProperties: Map[String, String] = guarded(dataset.tableProperties)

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
        // Commits rewrite the hint, and it isn't read again once the metadata file is known
        metadataFile.map(m =>
          LocalVersions(all.filterNot(_._1.endsWith("/version-hint.text")), Some(m))
        )
  }

  /** The metadata file of the version of an Iceberg table that this snapshot opened */
  def metadataFile: Option[String] =
    // uni reads one
    whole.asScala.filter(isMetadataFile).toSeq match
      case Seq(m) if isIceberg =>
        Some(m)
      case _ =>
        None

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

private[engine] object LocalSnapshot:
  // Names a local path for uni's dataset reader. It never leaves the process
  private val Root = "wvlet-file://local/"

  /** The local path that a file of a snapshot's dataset stands for */
  private[catalog] def pathOf(uri: String): String =
    val p = uri.stripPrefix(Root)
    if IOPath.isWindows then
      p
    else
      s"/${p}"

  private def pathOf(uri: ObjectUri): String = pathOf(uri.toString)

  private def uriOf(path: String): String = s"${Root}${path.stripPrefix("/")}"

  private def isMetadataFile(p: String): Boolean =
    p.endsWith(".metadata.json") || p.endsWith(".metadata.json.gz")

  /** What `path` (or the list `files`) holds now, for one query. The versions are taken here */
  private[catalog] def of(path: String, files: Option[IndexedSeq[String]]): LocalSnapshot = taken(
    LocalSnapshot(absolute(path), files.map(_.map(absolute)), None, Map.empty)
  )

  private def taken(s: LocalSnapshot): LocalSnapshot =
    s.take()
    s

  /** The versions that another process planned with */
  private[catalog] def at(
      path: String,
      files: Option[IndexedSeq[String]],
      known: LocalVersions
  ): LocalSnapshot = LocalSnapshot(
    absolute(path),
    files.map(_.map(absolute)),
    Some(known),
    Map.empty
  )

  /**
    * `path` as listings name it: absolute, without empty and `.` segments. `..` stays, as it may
    * follow a symbolic link
    */
  def absolute(path: String): String =
    val p = IOPath.parse(SourceDescriptor.absolute(path))
    IOPath(p.segments.filter(_ != "."), p.isAbsolute).posixPath

  /**
    * The files under `dir`, which ends with a slash, hidden ones included, with their versions.
    * uni's own listing of a folder also has the files behind links to folders, which this one
    * doesn't enter: with `refuseLinkedFolders`, it fails at such a link rather than miss them
    */
  private def listFiles(
      dir: String,
      refuseLinkedFolders: Boolean
  ): IndexedSeq[(String, FileVersion)] =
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
          val v = FileVersion.of(p)
          if v.isEmpty && refuseLinkedFolders && isFolderLink(ps(i)) then
            throw UnsupportedOperationException(s"${p} is a link to a folder")
          v.map(p -> _)
        }
        .flatten

  // Windows junctions have the type Other
  private def isFolderLink(p: IOPath): Boolean =
    FileSystem.isDirectory(p) && FileSystem.info(p).fileType != FileType.Directory

  /**
    * What `body` reads of file `p`, after checking that `p` still has version `v`, if it has one.
    * If it doesn't, what `body` opened goes to `discard`
    */
  def checked[A](p: String, v: Option[FileVersion], discard: A => Unit = (_: A) => ())(
      body: => A
  ): A =
    def check(): Unit = v.foreach { planned =>
      val found = FileVersion.of(p)
      if !found.contains(planned) then
        throw differs(p, planned, found)
    }
    val a =
      try
        body
      catch
        case e: Exception =>
          // A file replaced under the read may fail in any way
          check()
          throw e
    try
      check()
    catch
      case e: Exception =>
        discard(a)
        throw e
    a

  def changed(path: String): WvletLangException = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(
      s"Failed to read ${path}: it changed while the query was reading it. Run the query again"
    )

  // A process that didn't plan the query can't tell a file changed since from another host's copy
  private def differs(
      path: String,
      planned: FileVersion,
      found: Option[FileVersion]
  ): WvletLangException = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(
      s"Failed to read ${path}: it isn't the version that the query planned with (planned: ${planned
          .describe}; found: ${found.fold("no file")(_.describe)}). " +
        "If it changed while the query was reading it, run the query again. " +
        "If each host has its own copy, copy the files with their modification times (rsync -a or cp -p)"
    )

  /** Fail unless this process has the metadata file of the table that `versions` are of, if any */
  private[catalog] def checkVisible(versions: LocalVersions): Unit =
    for
      m       <- versions.metadata
      planned <- versions.files.find(_._1 == m).map(_._2)
      if FileVersion.of(m).isEmpty
    do
      throw TableFolderMissing(differs(m, planned, None).getMessage)

  /** The metadata file that `source`, an Iceberg table on a file system, is read at */
  private[engine] def metadataFileOf(source: TableSource): Option[String] =
    source match
      case p: ParquetSource =>
        p.local.flatMap(_.metadataFile)
      case _ =>
        None

  /** Whether this process sees the file `path` */
  private[engine] def sees(path: String): Boolean = FileVersion.of(path).isDefined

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

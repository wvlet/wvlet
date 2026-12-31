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
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.cloud.parquet.DatasetFile
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetDatasetOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.storage.AzureConfig
import wvlet.uni.cloud.storage.GcsConfig
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.rx.Rx

import scala.collection.mutable

/**
  * One listing of an object store by a query: each object under `prefix` with its version, or None
  * for a folder
  */
case class RemoteListing(
    prefix: String,
    recursive: Boolean,
    entries: IndexedSeq[(String, Option[ObjectVersion])]
)

/**
  * One version of a remote Iceberg table as a query reads it: its metadata file, the SHA-256 of the
  * metadata, manifest, and delete files read whole, and the versions of the files pinned so far.
  * The manifests give the sizes of the other data files
  */
case class RemoteTableVersion(
    metadata: String,
    digests: Seq[(String, String)],
    files: Seq[(String, ObjectVersion)]
)

/**
  * A remote dataset as one query reads it: a glob of Parquet files on an object store, or an
  * Iceberg table on https or S3. The table's folder is resolved to one metadata file once, and what
  * its metadata names is read once, so that the schema and every scan of the query read one
  * snapshot. Data files are read lazily, by ranges.
  *
  * With `fileScans` (`remote_file_scans`), each data file of S3 is pinned once per query too
  * ([[file]]), as those of https always are: every reader of the query, uni's dataset and the
  * engine's row-group parts, reads that version, which must be the one the listing or the manifests
  * name. Requests that uni sends from its own threads run as part of the query that last called
  * into the table, so that a cancel stops them.
  *
  * Another process's snapshot is read with the `known` listings of a glob, or the `version` of a
  * table, and only `within` the policy of that process
  */
private[catalog] final class RemoteTable(
    path: String,
    s3: S3Settings,
    fileScans: Boolean = false,
    known: Seq[RemoteListing] = Nil,
    version: Option[RemoteTableVersion] = None,
    within: RemoteAccessPolicy = RemoteAccessPolicy.Open
):
  private val loc = RemoteFiles.validate(path)

  /** Whether the dataset is an Iceberg table, rather than a glob or folder of files */
  val isTable: Boolean =
    loc.isHttp || IcebergUrls.isS3Folder(path) || loc.path.toLowerCase.endsWith(".metadata.json")

  /** Whether the query may read the data files by row groups, each pinned by [[file]] */
  val readsFiles: Boolean = fileScans && (loc.isHttp || loc.scheme == "s3")

  private val scope = RemoteTable.QueryScope()
  private val pins  = RemoteTable.Pins()
  version.foreach(_.files.foreach(pins.expect))

  private val digests = RemoteTable.Digests(version.fold(Nil)(_.digests).toMap)

  // An S3 folder opens as an Iceberg table only, never as a Delta table or plain files
  private val options =
    if loc.isHttp || IcebergUrls.isS3Folder(path) then
      ParquetDatasetOptions.default.withTableFormat(ParquetTableFormat.Iceberg)
    else
      ParquetDatasetOptions.default

  // The store, and the root that uni opens: an https folder's metadata file
  private lazy val opened: (RemoteTable.PinningStore, String) = scope {
    if loc.isHttp then
      val web = RemoteTable.WebStore(loc, pins, digests, within)
      (web, version.fold(web.resolve(path))(v => web.open(v.metadata)))
    else
      val store = RemoteHttp.openStore(
        loc.scheme,
        RemoteS3.storeConfig(loc.host, s3),
        GcsConfig.default,
        AzureConfig.default
      )
      (
        RemoteTable.Snapshot(
          RemoteFiles.GuardedStore(store, within, s3),
          Option.when(readsFiles)(RemoteTable.S3Pins(pins, s3, within)),
          known,
          digests,
          within,
          isGlob = RemoteFiles.isGlob(path)
        ),
        version.fold(path)(_.metadata)
      )
  }

  /**
    * The dataset, read from this query's snapshot. Each data file must have the size that the
    * listing or the manifests give it
    */
  def open(): ParquetDataset =
    val ds = scope(Parquet.dataset(RemoteTable.Scoped(opened._1, scope), opened._2, options))
    expect(ds.files.map(f => (f.path, f.size)))
    ds

  /**
    * The version of each file of `ds` that its listing gave, when every one has a strong ETag (a
    * glob on S3): the files of the same versions have the same schema
    */
  def listedVersions(ds: ParquetDataset): Option[Seq[(String, ObjectVersion)]] =
    val vs = ds.files.map(f => (f.path, pins.expected(f.path)))
    Option.when(readsFiles && vs.nonEmpty && vs.forall(_._2.exists(_.strongETag.isDefined)))(
      vs.map((p, v) => (p, v.get))
    )

  /**
    * What identifies the data of `files`, the (path, size) of the dataset's files, across queries:
    * a digest of the S3 settings, credentials included, and each file's strong ETag, or a table's
    * metadata file, whose data files never change. None without them. Every file is checked against
    * the policies, as when it is read
    */
  def contentKey(files: Seq[(String, Long)]): Option[String] =
    files.foreach((f, _) => RemoteAccess.check(RemoteAccess.check(locationOf(f)), within))
    val versions: Option[Seq[String]] =
      if !readsFiles || files.isEmpty then
        None
      else if isTable then
        // Its files may redirect, which only the policy of the process that asks allows or refuses
        Option
          .when(!loc.isHttp || (within eq RemoteAccessPolicy.Open))(opened._1.metadataFile)
          .flatten
          .flatMap(m => digests.of(ObjectUri.parse(m).toString).map(Seq(m, _)))
      else
        val tags = files.map((f, _) => pins.expected(f).flatMap(_.strongETag))
        Option.when(tags.forall(_.isDefined))(tags.flatten)
    versions.map { vs =>
      val parts = Seq(path, s3.toString) ++ files.flatMap((f, size) => Seq(f, size.toString)) ++ vs
      // With their lengths, so that no two lists give the same text
      Encoding.sha256(parts.map(p => s"${p.length}:${p}").mkString)
    }

  /**
    * What this query listed of a glob on S3, only `files` (paths of the dataset's files) and
    * folders, for another process to read the same versions; None when a file's version has no
    * strong ETag
    */
  def listingsOf(files: Seq[String]): Option[Seq[RemoteListing]] =
    opened._1 match
      case s: RemoteTable.Snapshot
          if readsFiles && !isTable &&
            files.forall(f => pins.expected(f).exists(_.strongETag.isDefined)) =>
        val names = files.map(f => ObjectUri.parse(f).toString).toSet
        Some(
          s.listings
            .map(l => l.copy(entries = l.entries.filter((n, v) => v.isEmpty || names.contains(n))))
        )
      case _ =>
        None

  /**
    * The version of the Iceberg table that this query opened, for another process to read the same;
    * None for a glob, or when the data files aren't pinned
    */
  lazy val openedVersion: Option[RemoteTableVersion] =
    if !isTable || !readsFiles then
      None
    else
      opened
        ._1
        .metadataFile
        .map(m => RemoteTableVersion(m, digests.read, pins.pinned.filter(_._2.isPinned)))

  /**
    * Data file `name` (a path of the dataset's files), pinned to one version for the query. The
    * policy is checked each time
    */
  def file(name: String): RemoteFile = scope(opened._1.pin(name))

  /** Where data file `name` is read from. Its name isn't always a URL: it may need encoding */
  def locationOf(name: String): RemoteLocation = opened._1.locationOf(name)

  /**
    * Record each file's size as the listing or the manifests give it: a file pinned later must have
    * it, so that a file replaced after the listing fails the query
    */
  def expect(files: Seq[(String, Long)]): Unit = files.foreach((n, size) =>
    pins.expect(n, ObjectVersion(size, None, None))
  )

  // Whether uni reads each file as a plain file, asked once per query
  private val plain = mutable.Map.empty[String, Boolean]

  /**
    * [[ParquetDataset.readsAsPlainFile]] of `f`, asked once per query, with the errors of
    * [[RemoteFiles.datasetError]]: it may be the query's first read of the file
    */
  def readsAsPlainFile(ds: ParquetDataset, f: DatasetFile): Boolean =
    plain.synchronized(plain.get(f.path)) match
      case Some(b) =>
        b
      case None =>
        val b = RemoteFiles.guarded(path)(scope(ds.readsAsPlainFile(f)))
        plain.synchronized(plain.getOrElseUpdate(f.path, b))

end RemoteTable

private[catalog] object RemoteTable:
  /** The most bytes of one metadata, manifest, or delete file of a table on https */
  val MaxFileBytes: Int = 64 * 1024 * 1024

  /** The most bytes of all metadata, manifest, and delete files of a table on https */
  val MaxBytes: Long = 256L * 1024 * 1024

  /** The most files of a table on https, its metadata and data files included */
  val MaxFiles: Int = 1000

  /** Up to how many footers of a query's tables are read at once */
  val FooterParallelism: Int = 16

  /** The most bytes of file ends that a table keeps for the readers of its files' footers */
  val MaxFooterMemoBytes: Long = 64L * 1024 * 1024

  private def sync[A](a: => A): Rx[A] = Rx.single(()).map(_ => a)

  /**
    * The query of the threads calling into a table, for uni's own threads: a request that uni sends
    * from a prefetch thread runs as part of the query that called into the table last, so that a
    * cancel of the query stops it ([[QueryToken.lending]])
    */
  private[catalog] final class QueryScope:
    @volatile
    private var token: QueryToken = null

    def apply[A](body: => A): A =
      val current = QueryToken.current
      if current != null then
        token = current
        body
      else
        QueryToken.lending(token)(body)

  /**
    * The SHA-256 of a table's files that are read whole. A file that differs from the `expected`
    * digest, which another process read, fails the query
    */
  private[catalog] final class Digests(expected: Map[String, String]):
    private val contents = mutable.Map.empty[String, Array[Byte]]

    /** `bytes`, the content of file `name` at `at` */
    def checked(name: String, at: RemoteLocation, bytes: Array[Byte]): Array[Byte] =
      if expected.get(name).exists(_ != Encoding.sha256(bytes)) then
        throw RemoteHttp.changed(at)
      synchronized(contents(name) = bytes)
      bytes

    /** The digest of file `name`, if it was read */
    def of(name: String): Option[String] = synchronized(contents.get(name)).map(Encoding.sha256)

    /** The digests of the files read so far */
    def read: Seq[(String, String)] = synchronized(contents.toSeq)
      .map((n, b) => n -> Encoding.sha256(b))
      .sortBy(_._1)

  /** The data files of a query's table, each pinned to one version */
  private[catalog] final class Pins:
    private val files            = mutable.Map.empty[String, RemoteFile]
    private val expectedVersions = mutable.Map.empty[String, ObjectVersion]
    private val budget           = java.util.concurrent.atomic.AtomicLong(MaxFooterMemoBytes)

    private def key(name: String): String = ObjectUri.parse(name).toString

    /** Record the version of file `name` that a listing or manifest gives */
    def expect(name: String, v: ObjectVersion): Unit = synchronized {
      val k = key(name)
      expectedVersions.get(k) match
        case Some(known) if known.etag.isDefined || v.etag.isEmpty =>
          ()
        case _ =>
          expectedVersions(k) = v
    }

    /** The versions of the files pinned so far */
    def pinned: Seq[(String, ObjectVersion)] = synchronized(
      files.toSeq.map((n, f) => n -> f.version)
    ).sortBy(_._1)

    /** The version of file `name` that a listing or manifest gave */
    def expected(name: String): Option[ObjectVersion] = synchronized(
      expectedVersions.get(key(name))
    )

    /**
      * The pinned file `name`, opened once by `open` with the version expected of it. The version
      * opened must have the size, and the strong ETag, that is expected
      */
    def pin(name: String, at: RemoteLocation)(
        open: Option[ObjectVersion] => RemoteFile
    ): RemoteFile =
      val k = key(name)
      synchronized(files.get(k)) match
        case Some(f) =>
          f
        case None =>
          val want = expected(name)
          val f    = open(want)
          want.foreach { v =>
            val otherTag = v.strongETag.exists(e => !f.version.strongETag.contains(e))
            if v.size != f.version.size || otherTag then
              RemoteFiles.forget(f.cacheKey)
              throw RemoteHttp.changed(at)
          }
          val pinned = f.withFooterMemo(budget)
          synchronized(files.getOrElseUpdate(k, pinned))

  end Pins

  /** A store whose data files can be pinned */
  private[catalog] trait PinningStore extends ReadOnlyStore:
    /** Data file `name`, pinned to one version for the query */
    def pin(name: String): RemoteFile

    /** Where data file `name` is read from */
    def locationOf(name: String): RemoteLocation

    /** The Iceberg metadata file that the table was opened from */
    def metadataFile: Option[String]

  /** How a query's S3 snapshot pins data files: by the listing's version when it is given */
  private[catalog] final class S3Pins(pins: Pins, s3: S3Settings, within: RemoteAccessPolicy):
    def expect(info: ObjectInfo): Unit =
      if !info.isDirectory then
        pins.expect(info.uri.toString, ObjectVersion(info.size, info.etag, info.lastModified))

    def pin(name: String): RemoteFile =
      val at = RemoteAccess.check(RemoteAccess.check(name), within)
      pins.pin(name, at) { want =>
        want
          .flatMap(v => RemoteFiles.openListed(at, s3, v))
          .getOrElse(RemoteFiles.openDataFile(at, s3))
      }

  /** `store`, its requests run as part of `scope`'s query whatever thread sends them */
  private[catalog] class Scoped(store: ReadOnlyStore, scope: QueryScope) extends ReadOnlyStore:
    override def head(uri: ObjectUri): Option[ObjectInfo] = scope(store.head(uri))
    override def get(uri: ObjectUri): Array[Byte]         = scope(store.get(uri))
    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] = scope(
      store.getRange(uri, offset, length)
    )

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] = scope(
      store.list(uri, recursive)
    )

    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = sync(head(uri))
    override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = sync(get(uri))
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = sync(
      getRange(uri, offset, length)
    )

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = sync(
      list(uri, recursive)
    )

    // Each dataset of the query reads through the table's store, which the query closes
    override def close(): Unit = ()

  end Scoped

  /**
    * The files of an Iceberg table on https, as an object store. A web server lists nothing: a
    * folder is read by its version hint. Each request passes the policy, redirects included, and
    * carries no credentials. Metadata, manifest, and delete files are read whole, once, up to
    * [[MaxFileBytes]] each and [[MaxBytes]] in all; data files are read by ranges, each pinned to
    * the version first seen.
    */
  private[catalog] class WebStore(
      table: RemoteLocation,
      pins: Pins,
      digests: Digests,
      within: RemoteAccessPolicy
  ) extends PinningStore:
    @volatile
    private var metadataUrl = ""

    // As the table's path or version hint gives it
    @volatile
    private var givenUrl = ""

    @volatile
    private var folder = ""

    // Whether the names of the metadata are URLs, percent-encoded already
    @volatile
    private var encoded = false

    private val whole    = mutable.Map.empty[String, Array[Byte]]
    private val names    = mutable.Set.empty[String]
    private val loading  = mutable.Map.empty[String, AnyRef]
    private var received = 0L

    /** Read the table of the metadata file `url`, whose name may be of any kind */
    def open(url: String): String =
      use(url)
      metadataUrl

    /** The metadata file that the table at `path` reads, found once */
    def resolve(path: String): String =
      if IcebergUrls.isMetadataUrl(path) then
        open(path)
      else
        val hintAt = RemoteAccess.check(IcebergUrls.hintUrl(path))
        count(hintAt.url)
        val hint =
          try
            RemoteCall.run(
              RemoteHttp.download(hintAt, IcebergUrls.MaxHintBytes, _ => (), "a version hint")
            )
          catch
            case e: WvletLangException if e.statusCode == StatusCode.FILE_NOT_FOUND =>
              throw IcebergUrls.noHint(path, s"${table} has no metadata/version-hint.text")
            case e: Throwable =>
              throw RemoteHttp.error(hintAt, e)
        // A writer may have compressed the metadata file, which changes its name
        val candidates                          = IcebergUrls.metadataUrls(path, hint)
        def attempt(rest: List[String]): String =
          use(rest.head)
          try
            get(ObjectUri.parse(metadataUrl))
            metadataUrl
          catch
            case e: WvletLangException
                if e.statusCode == StatusCode.FILE_NOT_FOUND && rest.tail.nonEmpty =>
              attempt(rest.tail)
        try
          attempt(candidates)
        catch
          case e: WvletLangException if e.statusCode == StatusCode.FILE_NOT_FOUND =>
            throw IcebergUrls.noHint(
              path,
              s"${table}: the metadata file that its metadata/version-hint.text names is not found"
            )

    override def metadataFile: Option[String] = Option.when(givenUrl.nonEmpty)(givenUrl)

    private def use(url: String): Unit =
      givenUrl = url
      // uni asks for the files by the names it parses
      metadataUrl = ObjectUri.parse(url).toString
      folder = IcebergUrls.rootOf(metadataUrl)

    override def locationOf(name: String): RemoteLocation = urlOf(name)

    private def urlOf(name: String): RemoteLocation = RemoteAccess.check(
      RemoteAccess.check(IcebergUrls.urlOf(name, metadataUrl, folder, encoded)),
      within
    )

    private def count(name: String): Unit = synchronized {
      names += name
      if names.size > MaxFiles then
        IcebergUrls.error(
          s"${table} has more than ${MaxFiles} files, the most that is read of an Iceberg table"
        )
    }

    private def receive(n: Int): Unit = synchronized {
      received += n
      if received > MaxBytes then
        IcebergUrls.error(
          s"${table} has more than ${MaxBytes / 1024 /
              1024} MB of metadata, manifest, and delete files, the most that is read"
        )
    }

    override def get(uri: ObjectUri): Array[Byte] =
      val name = uri.toString
      val at   = urlOf(name)
      // One download per file, also when scans ask for it at once
      val lock = synchronized(loading.getOrElseUpdate(name, new Object))
      lock.synchronized {
        synchronized(whole.get(name)) match
          case Some(b) =>
            b
          case None =>
            count(name)
            val max   = math.min(MaxFileBytes, RemoteCall.maxWholeFileBytes)
            val bytes =
              try
                RemoteCall.run(
                  RemoteHttp.download(
                    at,
                    max,
                    receive,
                    "a metadata, manifest, or delete file",
                    within
                  )
                )
              catch
                case e: Throwable =>
                  throw RemoteHttp.error(at, e)
            digests.checked(name, at, bytes)
            if name == metadataUrl then
              encoded = IcebergUrls.recordsUrls(bytes)
            synchronized(whole(name) = bytes)
            bytes
      }

    end get

    // A data file, pinned to the version first seen
    private def file(name: String): RemoteFile =
      val at = urlOf(name)
      pins.pin(name, at) { want =>
        count(name)
        want
          .filter(_.isPinned)
          .fold(RemoteFiles.openTableFile(at, within))(
            RemoteFiles.openAt(at, S3Settings.default, _, within)
          )
      }

    override def pin(name: String): RemoteFile = file(name)

    override def head(uri: ObjectUri): Option[ObjectInfo] =
      val name = uri.toString
      synchronized(whole.get(name)) match
        case Some(b) =>
          urlOf(name)
          Some(ObjectInfo(uri, b.length.toLong))
        case None =>
          Some(ObjectInfo(uri, file(name).version.size))

    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] =
      val name = uri.toString
      synchronized(whole.get(name)) match
        case Some(b) =>
          urlOf(name)
          val from = math.min(offset, b.length.toLong).toInt
          java.util.Arrays.copyOfRange(b, from, math.min(from + length, b.length.toLong).toInt)
        case None =>
          file(name).read(offset, length.toInt)

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] = Nil

    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = sync(head(uri))
    override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = sync(get(uri))
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = sync(
      getRange(uri, offset, length)
    )

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = Rx.single(Nil)

  end WebStore

  /**
    * A store of one query: what is listed, and the files of `metadata/` (version hint, metadata,
    * manifests), are read once, so that every open of the table finds the same snapshot. With
    * `pins`, each data file is read at one version too. With `known` listings of another process's
    * snapshot, nothing else is listed
    */
  private[catalog] class Snapshot(
      store: ReadOnlyStore,
      pins: Option[S3Pins],
      known: Seq[RemoteListing],
      digests: Digests,
      within: RemoteAccessPolicy,
      isGlob: Boolean
  ) extends PinningStore:
    private val listed = mutable.Map.empty[(String, Boolean), Seq[ObjectInfo]]
    private val whole  = mutable.Map.empty[String, Array[Byte]]

    known.foreach { l =>
      val infos = l
        .entries
        .map { (name, version) =>
          val uri = ObjectUri.parse(name)
          version match
            case Some(v) =>
              ObjectInfo(uri, v.size, v.etag, v.lastModified)
            case None =>
              ObjectInfo(uri, 0L, isDirectory = true)
        }
      pins.foreach(p => infos.foreach(p.expect))
      listed((l.prefix, l.recursive)) = infos
    }

    /** What was listed so far */
    def listings: Seq[RemoteListing] = synchronized(listed.toSeq)
      .map { case ((prefix, recursive), infos) =>
        RemoteListing(
          prefix,
          recursive,
          infos
            .map(i =>
              i.uri.toString ->
                Option.when(!i.isDirectory)(ObjectVersion(i.size, i.etag, i.lastModified))
            )
            .toIndexedSeq
        )
      }
      .sortBy(l => (l.prefix, l.recursive))

    // uni reads one metadata file, that of the version it opens
    override def metadataFile: Option[String] =
      synchronized(whole.keys.toSeq).filter(n =>
        n.endsWith(".metadata.json") || n.endsWith(".metadata.json.gz")
      ) match
        case Seq(one) =>
          Some(one)
        case _ =>
          None

    // A folder of this name may hold data too
    private def isMetadata(uri: ObjectUri): Boolean =
      !isGlob && !uri.key.endsWith(".parquet") &&
        uri.key.split('/').dropRight(1).lastOption.contains("metadata")

    private def isData(uri: ObjectUri): Boolean = pins.isDefined && !isMetadata(uri)

    override def pin(name: String): RemoteFile = pins
      .getOrElse(throw IllegalStateException(s"Data files of ${name}'s table aren't pinned"))
      .pin(name)

    override def locationOf(name: String): RemoteLocation = RemoteLocation.parse(name)

    override def get(uri: ObjectUri): Array[Byte] =
      val at = RemoteAccess.check(RemoteAccess.check(uri.toString), within)
      if isData(uri) then
        val f = pin(uri.toString)
        f.read(0, f.version.size.toInt)
      else if !isMetadata(uri) then
        store.get(uri)
      else
        synchronized(whole.get(uri.toString)).getOrElse {
          val b = store.get(uri)
          // The hint of the next version may differ, and the metadata file is given instead
          if !uri.key.endsWith("version-hint.text") then
            digests.checked(uri.toString, at, b)
          synchronized(whole.getOrElseUpdate(uri.toString, b))
        }

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] =
      RemoteAccess.check(uri.toString)
      val key = (uri.toString, recursive)
      synchronized(listed.get(key)).getOrElse {
        if known.nonEmpty then
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"${RemoteFiles.display(uri.toString)} is not in the query's listing")
        val l = store.list(uri, recursive)
        pins.foreach(p => l.foreach(p.expect))
        synchronized(listed.getOrElseUpdate(key, l))
      }

    override def head(uri: ObjectUri): Option[ObjectInfo] =
      if isData(uri) then
        val v = pin(uri.toString).version
        Some(ObjectInfo(uri, v.size, v.etag, v.lastModified))
      else
        store.head(uri)

    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] =
      if isData(uri) then
        pin(uri.toString).read(offset, length.toInt)
      else
        store.getRange(uri, offset, length)

    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] =
      if isData(uri) then
        sync(head(uri))
      else
        store.headAsync(uri)

    override def getAsync(uri: ObjectUri): Rx[Array[Byte]] = sync(get(uri))
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] =
      if isData(uri) then
        sync(getRange(uri, offset, length))
      else
        store.getRangeAsync(uri, offset, length)

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = sync(
      list(uri, recursive)
    )

    override def close(): Unit = store.close()

  end Snapshot

end RemoteTable

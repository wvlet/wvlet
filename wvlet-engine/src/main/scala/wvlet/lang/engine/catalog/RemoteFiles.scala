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
import wvlet.lang.api.UrlRedaction
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.RemoteCall
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetDatasetOptions
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.StorageException
import wvlet.uni.rx.Rx

/**
  * One version of a Parquet file on https or S3. Every read asks for that version and fails when
  * the object is another one by then, so a query never mixes two versions.
  *
  * With a strong ETag, each request carries `If-Match` and the ETag of each answer is compared.
  * With a weak ETag or none, the ETag, the Last-Modified time, and the size of each answer are
  * compared as far as the server sends them.
  */
final class RemoteFile private[catalog] (
    val location: RemoteLocation,
    private[catalog] val version: ObjectVersion,
    private[catalog] val cacheKey: RemoteFile.Key,
    reader: (Long, Int) => Array[Byte]
):
  /** Bytes `[offset, offset + length)`. A cancelled query doesn't wait for them */
  def read(offset: Long, length: Int): Array[Byte] =
    val max = RemoteCall.maxResponseBytes
    if length <= max then
      fetch(offset, length)
    else
      val out = new Array[Byte](length)
      var pos = 0
      while pos < length do
        val n = math.min(max, length - pos)
        System.arraycopy(fetch(offset + pos, n), 0, out, pos, n)
        pos += n
      out

  private def fetch(offset: Long, length: Int): Array[Byte] =
    if length == 0 then
      Array.emptyByteArray
    else
      try
        RemoteCall.run(reader(offset, length))
      catch
        case e: Throwable =>
          val error = RemoteHttp.error(location, e)
          // What the caches know may be of the version that is gone
          RemoteFiles.forget(cacheKey)
          throw error

  // The footer of this version, parsed once
  @volatile
  private var footer: ParquetFooterCache.Entry = null

  /** The file, its footer reused when `cached` */
  def open(cached: Boolean): ParquetFooterCache.Opened =
    def parse(): ParquetFile = wrapped(Parquet.open(source()))
    if !cached then
      ParquetFooterCache.Opened(parse(), None, false)
    else
      val known = footer
      if known != null then
        ParquetFooterCache.Opened(ParquetFile.open(source(), known.metadata), Some(known), true)
      else
        RemoteFiles.cachedFooter(this) match
          case Some(e) =>
            footer = e
            ParquetFooterCache.Opened(ParquetFile.open(source(), e.metadata), Some(e), true)
          case None =>
            val f = parse()
            val e = ParquetFooterCache.Entry(version.size, 0L, f.metadata)
            footer = e
            RemoteFiles.cacheFooter(this, e)
            ParquetFooterCache.Opened(f, Some(e), false)

  private def wrapped[A](body: => A): A =
    try
      body
    catch
      case e: wvlet.uni.cloud.parquet.ParquetException =>
        throw RemoteHttp.error(location, e)

  private def source(): ByteSource =
    new ByteSource:
      def name: String                                 = location.display
      def size: Long                                   = version.size
      def read(offset: Long, length: Int): Array[Byte] = RemoteFile.this.read(offset, length)

end RemoteFile

object RemoteFile:
  /** What identifies a remote object: two S3 endpoints may hold different objects of one name */
  private[catalog] case class Key(location: String, s3: Option[S3Settings])

/**
  * Opens remote Parquet files and folders. Every path is checked against the process's
  * [[RemoteAccess]] policy here, each time it is opened, whatever is cached.
  */
object RemoteFiles:
  /** Up to how many files keep their version and footer */
  val MaxEntries: Int = 256

  private case class Head(readAt: Long, file: RemoteFile)

  private def lru[A](max: Int) =
    new java.util.LinkedHashMap[RemoteFile.Key, A](16, 0.75f, true):
      override def removeEldestEntry(e: java.util.Map.Entry[RemoteFile.Key, A]): Boolean =
        size() > max

  private val heads   = lru[Head](MaxEntries)
  private val footers = lru[(ObjectVersion, ParquetFooterCache.Entry)](MaxEntries)

  /** Forget what is known of every remote file */
  def clear(): Unit =
    heads.synchronized(heads.clear())
    footers.synchronized(footers.clear())

  private[catalog] def forget(key: RemoteFile.Key): Unit =
    heads.synchronized(heads.remove(key))
    footers.synchronized(footers.remove(key))

  // Only a strong ETag promises that a later version with it has the same bytes
  private[catalog] def cachedFooter(f: RemoteFile): Option[ParquetFooterCache.Entry] = f
    .version
    .strongETag
    .flatMap { _ =>
      footers
        .synchronized(Option(footers.get(f.cacheKey)))
        .filter((v, _) => v.size == f.version.size && v.etag == f.version.etag)
        .map(_._2)
    }

  private[catalog] def cacheFooter(f: RemoteFile, e: ParquetFooterCache.Entry): Unit =
    if f.version.strongETag.isDefined then
      footers.synchronized(footers.put(f.cacheKey, (f.version, e)))

  /**
    * Whether the remote `path` names one Parquet file rather than a glob or a table. The one rule
    * for checking a path and for opening it
    */
  def isSingleFile(path: String): Boolean =
    val rest  = withoutQuery(path).substring(path.indexOf("://") + 3)
    val slash = rest.indexOf('/')
    slash >= 0 && rest.endsWith(".parquet") && rest.length > slash + 1 &&
    !isGlob(rest.substring(slash))

  /** The http(s) `path` without its query string and fragment. Other paths are kept */
  private[engine] def withoutQuery(path: String): String =
    if path.startsWith("https://") || path.startsWith("http://") then
      path.takeWhile(c => c != '?' && c != '#')
    else
      path

  /** The name of the file at `path`, without its extensions */
  private[engine] def baseName(path: String): String = withoutQuery(path)
    .split('/')
    .last
    .takeWhile(_ != '.')

  // Only the bytes of a held file are read, so nothing is sent to a URL with a query string
  private def checked(path: String): RemoteLocation =
    if HeldFiles.contains(path) then
      RemoteAccess.check(RemoteLocation.parse(path, allowQuery = true))
    else
      RemoteAccess.check(path)

  private[catalog] def isGlob(path: String): Boolean = path.exists(c =>
    c == '*' || c == '{' || c == '['
  )

  /**
    * Check that this process may read the remote `path`, and that the engine can: a single Parquet
    * or text file on https or S3, or what uni's dataset reader reads of an object store
    */
  def validate(path: String): RemoteLocation =
    val loc                                = checked(path)
    def unsupported(what: String): Nothing =
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"The wvlet engine can't read ${loc}: ${what} not supported yet")
    val lower    = loc.path.toLowerCase
    val isSingle = isSingleFile(path)
    val isText   = RemoteText.isTextFile(path)
    loc.scheme match
      case _ if HeldFiles.contains(path) || ObjectDatabases.contains(path) =>
        ()
      case "http" | "https" =>
        if isGlob(loc.path) then
          unsupported("a glob on https is")
        else if !RemoteCall.canRequest && !isSingle then
          unsupported("on https, files other than .parquet are")
        else if !isSingle && !isText && !IcebergUrls.isTableUrl(path) then
          unsupported("on https, files other than Parquet, CSV, JSON, and Iceberg tables are")
      case "s3" | "gs" | "az" | "azure" =>
        if (isSingle || isText) && loc.scheme != "s3" then
          unsupported(s"single files on ${loc.scheme}:// are")
        else if (isSingle || isText) && loc.path.contains('?') then
          unsupported("a query string is")
        else if !isText &&
          Seq(".json", ".jsonl", ".ndjson", ".csv", ".tsv", ".gz", ".zst").exists(lower.endsWith) &&
          !lower.endsWith(".metadata.json")
        then
          unsupported("such a file is")
      case other =>
        unsupported(s"${other}:// paths are")
    loc

  end validate

  /**
    * The file at `path`, pinned to its current version, which is read again when the one known is
    * older than [[ParquetSource.VersionRecheckNanos]]
    */
  def open(path: String, s3: S3Settings): RemoteFile =
    val loc = validate(path)
    val key = RemoteFile.Key(loc.display, Option.when(!loc.isHttp)(s3))
    HeldFiles.open(path, key).getOrElse(openRemote(loc, s3, key))

  /** A data file of an Iceberg table on https, pinned to its current version */
  private[catalog] def openTableFile(loc: RemoteLocation): RemoteFile = openRemote(
    RemoteAccess.check(loc),
    S3Settings.default,
    RemoteFile.Key(loc.display, None)
  )

  private def openRemote(loc: RemoteLocation, s3: S3Settings, key: RemoteFile.Key): RemoteFile =
    val now   = VersionClock.nanoTime()
    val known = heads.synchronized(Option(heads.get(key)))
    known.filter(h => now - h.readAt < ParquetSource.VersionRecheckNanos) match
      case Some(h) =>
        h.file
      case None =>
        val file =
          try
            RemoteCall.run(probe(loc, s3, key))
          catch
            case e: Throwable =>
              forget(key)
              throw RemoteHttp.error(loc, e)
        heads.synchronized(heads.put(key, Head(now, file)))
        file

  private def probe(loc: RemoteLocation, s3: S3Settings, key: RemoteFile.Key): RemoteFile =
    val database = Option.when(!loc.isHttp)(ObjectDatabases.storeOf(loc.display)).flatten
    if database.isDefined then
      val (store, uri) = database.get
      val info         = store.head(uri).getOrElse(throw RemoteHttp.notFound(loc))
      val version      = ObjectVersion(info.size, info.etag, info.lastModified)
      // A data file of a database never changes after its commit, so its size pins it
      def read(offset: Long, length: Int): Array[Byte] =
        val bytes = store.getRange(uri, offset, length.toLong)
        if bytes.length != length then
          throw RemoteHttp.changed(loc)
        bytes
      RemoteFile(loc, version, key, read)
    else if loc.isHttp then
      val (version, at) = RemoteHttp.probe(loc)
      RemoteFile(loc, version, key, httpReader(loc, version, at))
    else if loc.scheme != "s3" then
      throw IllegalStateException(s"${loc.scheme}:// files are not read from S3")
    else
      val version = RemoteS3.probe(loc, s3)
      RemoteFile(loc, version, key, RemoteS3.reader(loc, s3, version))

  private def httpReader(
      loc: RemoteLocation,
      version: ObjectVersion,
      resolved: RemoteLocation
  ): (Long, Int) => Array[Byte] =
    // Where the redirects of `loc` led last: a signed URL that expires, in a data hub
    @volatile
    var at = resolved
    (offset, length) =>
      val (first, _) = RemoteHttp.range(at, version, offset, length)
      val expired    = (at ne loc) && Set(400, 401, 403, 404, 410)(first.statusCode)
      val resp       =
        if expired then
          val (r, next) = RemoteHttp.range(loc, version, offset, length)
          if r.isSuccessful then
            at = next
          r
        else
          first
      RemoteHttp.rangeBody(loc, version, resp, offset, length)

  /**
    * A glob of Parquet files on an object store, or an Iceberg table on https or S3, as one query
    * reads it ([[RemoteTable]]). Its metadata may name files anywhere, so the store checks every
    * object it is asked for. A table that the host downloaded opens as it is held ([[HeldTable]])
    */
  private[catalog] def openDataset(path: String, table: => RemoteTable): ParquetDataset =
    validate(path)
    HeldFiles.table(path) match
      case Some(t) =>
        Parquet.dataset(t.store, t.metadataUrl, ParquetDatasetOptions.default)
      case None =>
        table.open()

  /**
    * The error of a query for a dataset that can't be read, with nothing a store said. uni wraps
    * the errors of the store
    */
  private[catalog] def datasetError(path: String, e: Throwable): Throwable =
    val loc = RemoteLocation.parse(path)
    e match
      case p: ParquetException
          if (
            loc.path.endsWith(".metadata.json") || HeldFiles.isTable(path) ||
              IcebergUrls.isS3Folder(path)
          ) && p.getCause == null =>
        StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"The wvlet engine can't read the Iceberg table ${loc}: ${UrlRedaction.redact(
                p.getMessage
              )}"
          )
      case _: Exception =>
        RemoteHttp.error(loc, e)
      case _ =>
        e

  /** `it`, read from the dataset at `path`, with the errors of [[datasetError]] */
  private[catalog] def guarded[A](path: String, it: Iterator[A]): Iterator[A] =
    def errors[B](body: => B): B =
      try
        body
      catch
        case e: Exception =>
          throw datasetError(path, e)
    new Iterator[A]:
      def hasNext: Boolean = errors(it.hasNext)
      def next(): A        = errors(it.next())

  /** A read-only store that checks each object it is asked for against the policy */
  private[catalog] class GuardedStore(store: ObjectStore) extends ReadOnlyStore:
    private def checked(uri: ObjectUri): ObjectUri =
      RemoteAccess.check(uri.toString)
      uri

    /** Read `uri`: a cancelled query doesn't wait, and an error is built from its code only */
    private def read[A](uri: ObjectUri)(body: => A): A =
      val loc = RemoteAccess.check(uri.toString)
      try
        // uni's prefetch threads belong to no query: it interrupts them when one fails, which must
        // not count as a cancel of the query
        RemoteCall.run(body)
      catch
        // uni takes a missing object as one that isn't there
        case e: StorageException if e.isNotFound =>
          throw StorageException(e.code, s"${loc} is not found", e.statusCode)
        case e: Throwable =>
          throw RemoteHttp.error(loc, e)

    override def head(uri: ObjectUri): Option[ObjectInfo] = read(uri)(store.head(uri))
    override def get(uri: ObjectUri): Array[Byte]         = read(uri)(store.get(uri))
    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] =
      read(uri)(store.getRange(uri, offset, length))

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] =
      read(uri)(store.list(uri, recursive))

    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = store.headAsync(checked(uri))
    override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = store.getAsync(checked(uri))
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = store
      .getRangeAsync(checked(uri), offset, length)

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = store
      .listAsync(checked(uri), recursive)

    override def close(): Unit = store.close()

  end GuardedStore

  /** `path` as a message or a plan may print it */
  def display(path: String): String = UrlRedaction.redact(path)

end RemoteFiles

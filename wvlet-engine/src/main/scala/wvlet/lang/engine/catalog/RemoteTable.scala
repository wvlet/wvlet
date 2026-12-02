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
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.RemoteCall
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetDatasetOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.rx.Rx

import scala.collection.mutable

/**
  * A remote dataset as one query reads it: a glob of Parquet files on an object store, or an
  * Iceberg table on https or S3. The table's folder is resolved to one metadata file once, and what
  * its metadata names is read once, so that the schema and every scan of the query read one
  * snapshot. Data files are read lazily, by ranges.
  */
private[catalog] final class RemoteTable(path: String, s3: S3Settings):
  private val loc = RemoteFiles.validate(path)

  // An S3 folder opens as an Iceberg table only, never as a Delta table or plain files
  private val options =
    if loc.isHttp || IcebergUrls.isS3Folder(path) then
      ParquetDatasetOptions.default.withTableFormat(ParquetTableFormat.Iceberg)
    else
      ParquetDatasetOptions.default

  // The store, and the root that uni opens: an https folder's metadata file
  private lazy val opened: (ReadOnlyStore, String) =
    if loc.isHttp then
      val web = RemoteTable.WebStore(loc)
      (web, web.resolve(path))
    else
      val store =
        loc.scheme match
          case "s3" =>
            ObjectStore.s3(RemoteS3.config(s3))
          case "gs" =>
            ObjectStore.gcs()
          case _ =>
            ObjectStore.azure()
      (RemoteTable.Snapshot(RemoteFiles.GuardedStore(store)), path)

  /** The dataset, read from this query's snapshot */
  def open(): ParquetDataset = Parquet.dataset(opened._1, opened._2, options)

end RemoteTable

private[catalog] object RemoteTable:
  /** The most bytes of one metadata, manifest, or delete file of a table on https */
  val MaxFileBytes: Int = 64 * 1024 * 1024

  /** The most bytes of all metadata, manifest, and delete files of a table on https */
  val MaxBytes: Long = 256L * 1024 * 1024

  /** The most files of a table on https, its metadata and data files included */
  val MaxFiles: Int = 1000

  private def sync[A](a: => A): Rx[A] = Rx.single(()).map(_ => a)

  /**
    * The files of an Iceberg table on https, as an object store. A web server lists nothing: a
    * folder is read by its version hint. Each request passes the policy, redirects included, and
    * carries no credentials. Metadata, manifest, and delete files are read whole, once, up to
    * [[MaxFileBytes]] each and [[MaxBytes]] in all; data files are read by ranges, each pinned to
    * the version first seen.
    */
  private[catalog] class WebStore(table: RemoteLocation) extends ReadOnlyStore:
    @volatile
    private var metadataUrl = ""

    @volatile
    private var folder = ""

    // Whether the names of the metadata are URLs, percent-encoded already
    @volatile
    private var encoded = false

    private val whole    = mutable.Map.empty[String, Array[Byte]]
    private val files    = mutable.Map.empty[String, RemoteFile]
    private val names    = mutable.Set.empty[String]
    private val loading  = mutable.Map.empty[String, AnyRef]
    private var received = 0L

    /** The metadata file that the table at `path` reads, found once */
    def resolve(path: String): String =
      if IcebergUrls.isMetadataUrl(path) then
        use(path)
        metadataUrl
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

    private def use(url: String): Unit =
      // uni asks for the files by the names it parses
      metadataUrl = ObjectUri.parse(url).toString
      folder = IcebergUrls.rootOf(metadataUrl)

    private def urlOf(name: String): RemoteLocation = RemoteAccess.check(
      IcebergUrls.urlOf(name, metadataUrl, folder, encoded)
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
                  RemoteHttp.download(at, max, receive, "a metadata, manifest, or delete file")
                )
              catch
                case e: Throwable =>
                  throw RemoteHttp.error(at, e)
            if name == metadataUrl then
              encoded = IcebergUrls.recordsUrls(bytes)
            synchronized(whole(name) = bytes)
            bytes
      }

    // A data file, pinned to the version first seen
    private def file(name: String): RemoteFile =
      val at = urlOf(name)
      synchronized(files.get(name)) match
        case Some(f) =>
          f
        case None =>
          count(name)
          val f = RemoteFiles.openTableFile(at)
          synchronized(files.getOrElseUpdate(name, f))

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
    * manifests), are read once, so that every open of the table finds the same snapshot
    */
  private[catalog] class Snapshot(store: ReadOnlyStore) extends ReadOnlyStore:
    private val listed = mutable.Map.empty[(String, Boolean), Seq[ObjectInfo]]
    private val whole  = mutable.Map.empty[String, Array[Byte]]

    override def get(uri: ObjectUri): Array[Byte] =
      RemoteAccess.check(uri.toString)
      if !uri.key.contains("metadata/") then
        store.get(uri)
      else
        synchronized(whole.get(uri.toString)).getOrElse {
          val b = store.get(uri)
          synchronized(whole.getOrElseUpdate(uri.toString, b))
        }

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] =
      RemoteAccess.check(uri.toString)
      val key = (uri.toString, recursive)
      synchronized(listed.get(key)).getOrElse {
        val l = store.list(uri, recursive)
        synchronized(listed.getOrElseUpdate(key, l))
      }

    override def head(uri: ObjectUri): Option[ObjectInfo]                          = store.head(uri)
    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] = store.getRange(
      uri,
      offset,
      length
    )

    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = store.headAsync(uri)
    override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = sync(get(uri))
    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] = store
      .getRangeAsync(uri, offset, length)

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = sync(
      list(uri, recursive)
    )

    override def close(): Unit = store.close()

  end Snapshot

end RemoteTable

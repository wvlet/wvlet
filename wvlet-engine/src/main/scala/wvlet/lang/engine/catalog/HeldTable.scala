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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.storage.ObjectInfo
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxParallel

import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * One version of an Iceberg table on the web, with the bytes of all its files. Only files under
  * the table's folder are in it: the folder above `metadata/`, or that of the metadata file.
  *
  * @param url
  *   the URL that names the table: its folder's, or a metadata file's
  * @param metadataUrl
  *   the URL of the metadata file of the version
  * @param files
  *   the files, by the names that uni resolves from the metadata
  */
final class HeldTable private (
    val url: String,
    private[catalog] val metadataUrl: String,
    files: Map[String, HeldTable.File]
):
  /** The number of files, those of the metadata included */
  def numFiles: Int = files.size

  // Checks each file again whenever it is read
  private[catalog] val store: ReadOnlyStore = HeldTable.Store(
    uri => open(uri),
    uri => Rx.single(uri).map(open)
  )

  private def open(uri: ObjectUri): Array[Byte] =
    val f = files.getOrElse(
      uri.toString,
      HeldTable.error(s"${RemoteFiles.display(uri.toString)} is not a file of the table")
    )
    RemoteAccess.check(f.url)
    f.bytes

object HeldTable:
  private class File(val url: String, val bytes: Array[Byte])

  /** The most bytes of a table, as it is kept in memory */
  val MaxBytes: Long = 64L * 1024 * 1024

  /** The most files of a table, those of the metadata included */
  val MaxFiles: Int = 1000

  // RxParallel holds a lock while it passes its end on. Continue in another task, as a
  // parallel step that starts below the lock of an earlier one can deadlock where there are threads
  private def hop: Rx[Any] = Rx.delay(0, TimeUnit.MILLISECONDS)

  // Data files downloaded at a time
  private val Concurrency = 6

  private def error(message: String): Nothing = IcebergUrls.error(message)

  /**
    * Read the table of the metadata file at `url`: uni walks the metadata level by level, then the
    * data files are downloaded. Each file is checked against the process's [[RemoteAccess]] policy.
    *
    * @param download
    *   gets the bytes at a URL. It calls the function it is given with the size of each part that
    *   arrives, which throws when the table becomes too large
    * @return
    *   the table, or a WvletLangException that says why it can't be read
    */
  def load(url: String, download: (String, Int => Unit) => Rx[Array[Byte]]): Rx[HeldTable] = Rx
    .single(url)
    .flatMap { u =>
      if isMetadataUrl(u) then
        Loading(u, u, download).run
      else if isFolderUrl(u) then
        loadFolder(u, download)
      else
        error("it is not the URL of an Iceberg table")
    }
    .recoverWith[HeldTable] {
      case e: WvletLangException =>
        Rx.exception(e)
      case NonFatal(e) =>
        Rx.exception(
          StatusCode
            .QUERY_EXECUTION_FAILURE
            .newException(
              UrlRedaction.redact(Option(e.getMessage).getOrElse(e.getClass.getSimpleName))
            )
        )
    }

  // A web site doesn't list a folder, so the current version is the one that the folder's version
  // hint names
  private def loadFolder(
      url: String,
      download: (String, Int => Unit) => Rx[Array[Byte]]
  ): Rx[HeldTable] =
    var size = 0
    download(
      RemoteAccess.check(IcebergUrls.hintUrl(url)).url,
      n =>
        size += n
        if size > IcebergUrls.MaxHintBytes then
          error("its metadata/version-hint.text is not a version hint")
    ).recoverWith[Array[Byte]] { case NonFatal(e) =>
        Rx.exception(IcebergUrls.noHint(url, message(e)))
      }
      .flatMap { bytes =>
        // A writer may have compressed the metadata file, which changes its name
        def attempt(candidates: List[String]): Rx[HeldTable] =
          val loading = Loading(url, candidates.head, download)
          loading
            .run
            .recoverWith[HeldTable] {
              case NonFatal(e) if !loading.hasMetadata && candidates.tail.nonEmpty =>
                // When no name is there, tell the error of the first one
                attempt(candidates.tail).recoverWith[HeldTable] { case NonFatal(_) =>
                  Rx.exception(e)
                }
            }
        attempt(IcebergUrls.metadataUrls(url, bytes))
      }

  end loadFolder

  /** What a failed download said, without a status code, which the query's own error has */
  private def message(e: Throwable): String = Option(e.getMessage)
    .getOrElse(e.getClass.getSimpleName)
    .replaceFirst("^\\[[A-Z_]+\\] ", "")

  /** A table of files that are all there, by URL, for a test that can't wait for [[load]] */
  private[lang] def of(
      url: String,
      metadataUrl: String,
      files: Map[String, Array[Byte]]
  ): HeldTable = HeldTable(url, metadataUrl, files.map((name, bytes) => name -> File(name, bytes)))

  /** The files of one table as they arrive */
  private class Loading(
      tableUrl: String,
      url: String,
      download: (String, Int => Unit) => Rx[Array[Byte]]
  ):
    RemoteAccess.check(url)

    private val root: String = IcebergUrls.rootOf(url)

    private val files    = mutable.Map.empty[String, File]
    private var received = 0L
    private var asked    = 0
    // Whether the names of the metadata are URLs, percent-encoded already
    private var encodedNames = false

    /** Whether the metadata file was downloaded */
    def hasMetadata: Boolean = synchronized(files.contains(url))

    private def checkSize(bytes: Long): Unit =
      if bytes > MaxBytes then
        error(s"the table is larger than ${MaxBytes / 1024 / 1024} MB, the most that is read")

    private def receive(n: Int): Unit = synchronized {
      received += n
      checkSize(received)
    }

    private def urlOf(name: String): String = IcebergUrls.urlOf(name, url, root, encodedNames)

    // Asks for the file when it is subscribed to, so that only some files download at a time
    private def fetch(uri: ObjectUri, isData: Boolean): Rx[Array[Byte]] = Rx
      .single(uri)
      .flatMap(fetchNow(_, isData))

    private def fetchNow(uri: ObjectUri, isData: Boolean): Rx[Array[Byte]] =
      val name = uri.toString
      synchronized(files.get(name)) match
        case Some(f) =>
          Rx.single(f.bytes)
        case None =>
          val at  = urlOf(name)
          val loc = RemoteAccess.check(at)
          synchronized {
            asked += 1
            checkCount(asked)
          }
          download(loc.url, receive).map { bytes =>
            if name == url then
              encodedNames = IcebergUrls.recordsUrls(bytes)
            // A table is held only when its files open, so that a broken one downloads again
            if isData || name.endsWith(".parquet") then
              try
                Parquet.open(ByteSource.ofBytes(bytes, name)).close()
              catch
                case NonFatal(e) =>
                  error(
                    s"its file ${RemoteFiles.display(at)} is not a valid Parquet file: ${e
                        .getMessage}"
                  )
            synchronized {
              files(name) = File(at, bytes)
            }
            bytes
          }

    end fetchNow

    private def checkCount(n: Int): Unit =
      if n > MaxFiles then
        error(s"the table has more than ${MaxFiles} files, the most that is read")

    def run: Rx[HeldTable] =
      val store = Store(uri => error(s"${uri} is not downloaded yet"), fetch(_, isData = false))
      Parquet
        .datasetAsync(store, url)
        .flatMap { ds =>
          val data = ds.files
          ds.close()
          checkCount(asked + data.size)
          // What the manifests say; the bytes that arrive are counted, too
          checkSize(received + data.map(f => math.max(0L, f.size)).sum)
          hop.flatMap(_ =>
            RxParallel
              .parSequenceN(Concurrency)(
                data.map(f => fetch(ObjectUri.parse(f.path), isData = true))
              )
              .flatMap(_ => hop)
              .map(_ => HeldTable(tableUrl, url, synchronized(files.toMap)))
          )
        }

  end Loading

  /** Whether `path` is the URL of an Iceberg table: of a metadata file, or of its folder */
  private[engine] def isTableUrl(path: String): Boolean = IcebergUrls.isTableUrl(path)

  private def isMetadataUrl(path: String): Boolean = IcebergUrls.isMetadataUrl(path)
  private def isFolderUrl(path: String): Boolean   = IcebergUrls.isFolderUrl(path)

  /** The files as an object store: uni reads a table through one */
  private class Store(read: ObjectUri => Array[Byte], readAsync: ObjectUri => Rx[Array[Byte]])
      extends ReadOnlyStore:
    private def slice(uri: ObjectUri, b: Array[Byte], offset: Long, length: Long) =
      val from = math.min(offset, b.length.toLong).toInt
      java.util.Arrays.copyOfRange(b, from, math.min(from + length, b.length.toLong).toInt)

    private def info(uri: ObjectUri, b: Array[Byte]) = Option(ObjectInfo(uri, b.length.toLong))

    override def get(uri: ObjectUri): Array[Byte]         = read(uri)
    override def head(uri: ObjectUri): Option[ObjectInfo] = info(uri, read(uri))
    override def getRange(uri: ObjectUri, offset: Long, length: Long): Array[Byte] = slice(
      uri,
      read(uri),
      offset,
      length
    )

    override def list(uri: ObjectUri, recursive: Boolean): Seq[ObjectInfo] = Nil

    override def getAsync(uri: ObjectUri): Rx[Array[Byte]]         = readAsync(uri)
    override def headAsync(uri: ObjectUri): Rx[Option[ObjectInfo]] = readAsync(uri).map(
      info(uri, _)
    )

    override def getRangeAsync(uri: ObjectUri, offset: Long, length: Long): Rx[Array[Byte]] =
      readAsync(uri).map(slice(uri, _, offset, length))

    override def listAsync(uri: ObjectUri, recursive: Boolean): Rx[Seq[ObjectInfo]] = Rx.single(Nil)

end HeldTable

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

import wvlet.lang.compiler.analyzer.DataFilePath
import wvlet.lang.compiler.analyzer.DataFilePath.Compression
import wvlet.lang.compiler.analyzer.DataFilePath.Format
import wvlet.lang.compiler.remote.RemoteLocation
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.RemoteCall
import wvlet.lang.engine.exec.RemoteTooLargeException
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

/** CSV and JSON files on https and S3, which are read whole */
object RemoteText:
  /** The most bytes of a file after gunzip */
  val MaxInflatedBytes: Int = 256 * 1024 * 1024

  /**
    * Whether the remote `path` names one text file that the engine reads. The one rule for checking
    * a path and for opening it
    */
  def isTextFile(path: String): Boolean =
    val rest  = path.substring(path.indexOf("://") + 3)
    val slash = rest.indexOf('/')
    slash >= 0 && !RemoteFiles.isGlob(rest.substring(slash)) &&
    !rest.toLowerCase.endsWith(".metadata.json") && fileOf(path).isDefined

  // By the file's name, as the host and the folders may look like one
  private def fileOf(path: String): Option[DataFilePath] = DataFilePath
    .parse(nameOf(path))
    .filter(f =>
      f.format != Format.PARQUET && f.compression.forall(_ == Compression.GZ) &&
        // A name with a query string or fragment isn't the file that parse sees
        !nameOf(path).exists(c => c == '?' || c == '#')
    )

  private def nameOf(path: String): String = path.substring(path.lastIndexOf('/') + 1)

  private def download(path: String, s3: S3Settings): Array[Byte] =
    val loc = RemoteFiles.validate(path)
    val max = RemoteCall.maxWholeFileBytes
    if loc.isHttp then
      try
        RemoteCall.run(RemoteHttp.download(loc, max))
      catch
        case e: Throwable =>
          throw RemoteHttp.error(loc, e)
    else
      val f = RemoteFiles.open(path, s3)
      if f.version.size > max then
        throw RemoteHttp.tooLarge(loc, max)
      f.read(0, f.version.size.toInt)

  /** The bytes of the text file at `path`, gunzipped, reserved from `memory` */
  private def read(path: String, s3: S3Settings, memory: MemoryContext): Array[Byte] =
    val bytes = download(path, s3)
    memory.reserve(bytes.length)
    if !fileOf(path).exists(_.isGzip) then
      bytes
    else
      val loc      = RemoteLocation.parse(path)
      val inflated =
        try
          RemoteCall.gunzip(bytes, MaxInflatedBytes)
        catch
          case _: RemoteTooLargeException =>
            throw RemoteHttp.tooLarge(loc, MaxInflatedBytes)
          case e: java.io.IOException =>
            throw RemoteHttp.failed(loc, "it is not a valid gzip file")
      memory.reserve(inflated.length)
      inflated

  // Parsing holds the text, and a boxed value, a String, and a map entry per cell
  private val BytesPerCell = 160L

  private def parsingBytes(bytes: Array[Byte]): Long =
    var cells = 1L
    var i     = 0
    while i < bytes.length do
      val b = bytes(i)
      if b == ',' || b == '\t' || b == '\n' then
        cells += 1
      i += 1
    bytes.length * 2L + cells * BytesPerCell

  /** One text file, read once by each query that names it */
  class Source private[RemoteText] (
      val name: String,
      val path: String,
      val s3: S3Settings,
      memory: MemoryContext,
      sharing: Option[Source]
  ) extends TableSource:
    /** This file, read for one query, whose memory holds it */
    def forQuery: Source = Source(name, path, s3, MemoryContext.current, None)

    /** The bytes that `this` reads, under the name of `other` */
    private[engine] def named(other: Source): Source = Source(
      other.name,
      path,
      s3,
      memory,
      Some(this)
    )

    private lazy val bytes: Array[Byte] = sharing.map(_.bytes).getOrElse(read(path, s3, memory))

    private lazy val file: TableSource =
      val parsing = memory.child()
      try
        parsing.reserve(parsingBytes(bytes))
        val f =
          if fileOf(path).exists(_.isJson) then
            JsonSource(name, nameOf(path), Some(bytes))
          else
            CsvSource(name, nameOf(path), Some(bytes))
        f.scan(ScanSpec()).foreach(b => memory.reserve(MemoryContext.estimatedBytes(b)))
        f
      finally
        parsing.release()

    override def key: Any                     = file.key
    def schema: Schema                        = file.schema
    override def estimatedRows: Option[Long]  = file.estimatedRows
    def scan(spec: ScanSpec): Iterator[Batch] = file.scan(spec)

  end Source

  /** The source of the text file at `path`, which is read when a query first needs it */
  def source(name: String, path: String, s3: S3Settings): Source = Source(
    name,
    path,
    s3,
    MemoryContext.NoOp,
    None
  )

end RemoteText

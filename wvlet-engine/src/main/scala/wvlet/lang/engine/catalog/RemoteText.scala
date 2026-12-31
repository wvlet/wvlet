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
import wvlet.lang.engine.exec.QueryToken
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

  // A part is held by the buffer it is collected in, which grows by doubling, and once more when it
  // is copied out
  private val CopiesOfPart = 3L

  private def download(path: String, s3: S3Settings, held: MemoryContext): Array[Byte] =
    val loc = RemoteFiles.validate(path)
    val max = RemoteCall.maxWholeFileBytes
    if loc.isHttp then
      try
        RemoteCall.run(RemoteHttp.download(loc, max, n => held.reserve(n * CopiesOfPart)))
      catch
        case e: Throwable =>
          throw RemoteHttp.error(loc, e)
    else
      val f = RemoteFiles.open(path, s3)
      if f.version.size > max then
        throw RemoteHttp.tooLarge(loc, max)
      held.reserve(f.version.size * CopiesOfPart)
      f.read(0, f.version.size.toInt)

  /** The bytes of the text file at `path`, gunzipped. `held` counts what is held meanwhile */
  private def read(path: String, s3: S3Settings, held: MemoryContext): Array[Byte] =
    val bytes = download(path, s3, held)
    if !fileOf(path).exists(_.isGzip) then
      bytes
    else
      val loc = RemoteLocation.parse(path)
      try
        RemoteCall.gunzip(bytes, MaxInflatedBytes, n => held.reserve(n * CopiesOfPart))
      catch
        case _: RemoteTooLargeException =>
          throw RemoteHttp.tooLarge(loc, MaxInflatedBytes)
        case e: java.io.IOException =>
          throw RemoteHttp.failed(loc, "it is not a valid gzip file")

  // What parsing holds of a value, a record, or an object: a String, a boxed number, a collection
  // and its entry
  private val BytesPerItem = 200L

  // What a row holds of each column while it is built: an entry of its map, its name and value
  private val BytesPerCell = 100L

  /** The most rows times columns of a file: a few bytes make a row of every column */
  private val MaxCells = 200L * 1000 * 1000

  /** The deepest nesting of JSON, whose values are converted recursively */
  private val MaxDepth = 500

  private def parsingBytes(bytes: Array[Byte]): Long =
    var items = 1L
    var i     = 0
    while i < bytes.length do
      bytes(i) match
        case ',' | '\t' | '\n' | '\r' | '{' | '[' | ':' =>
          items += 1
        case _ =>
      i += 1
    bytes.length * 2L + items * BytesPerItem

  private def checkDepth(loc: RemoteLocation, bytes: Array[Byte]): Unit =
    var depth    = 0
    var inString = false
    var i        = 0
    while i < bytes.length do
      bytes(i) match
        case '\\' if inString =>
          i += 1
        case '"' =>
          inString = !inString
        case '[' | '{' if !inString =>
          depth += 1
          if depth > MaxDepth then
            throw RemoteHttp.failed(loc, s"its JSON is nested deeper than ${MaxDepth} levels")
        case ']' | '}' if !inString =>
          depth -= 1
        case _ =>
      i += 1

  /**
    * The table of the text file at `path`. `memory` counts it, and what is held until it is there
    */
  private def load(name: String, path: String, s3: S3Settings, memory: MemoryContext): TableSource =
    val held = memory.child()
    try
      val loc   = RemoteLocation.parse(path)
      val bytes = read(path, s3, held)
      val json  = fileOf(path).exists(_.isJson)
      if json then
        checkDepth(loc, bytes)
      QueryToken.check()
      held.reserve(parsingBytes(bytes))
      val beforeRows =
        (rows: Int, columns: Int) =>
          val cells = rows.toLong * columns
          if cells > MaxCells then
            throw RemoteHttp.failed(
              loc,
              s"its ${rows} rows of ${columns} columns have more than ${MaxCells} cells"
            )
          held.reserve(cells * BytesPerCell)
      val f =
        if json then
          JsonSource(name, nameOf(path), Some(bytes), beforeRows)
        else
          // The delimiter is chosen by what is in this name
          val delimited =
            if fileOf(path).exists(_.format == Format.TSV) then
              "file.tsv"
            else
              "file.csv"
          CsvSource(name, delimited, Some(bytes), beforeRows)
      val batches = f.scan(ScanSpec()).toIndexedSeq
      batches.foreach(b => memory.reserve(MemoryContext.estimatedBytes(b)))
      // The source keeps the text too
      memory.reserve(bytes.length)
      f
    finally
      held.release()
    end try

  end load

  /** One text file, read once by each query that names it */
  class Source private[RemoteText] (
      val name: String,
      val path: String,
      val s3: S3Settings,
      memory: MemoryContext,
      sharing: Option[Source],
      texts: Seq[CsvText] = Nil
  ) extends TableSource:
    /** This file, read for one query, whose memory holds it */
    def forQuery: Source = Source(name, path, s3, MemoryContext.current, None)

    /** The table that `this` reads, under the name of `other` */
    private[engine] def named(other: Source): Source = Source(
      other.name,
      path,
      s3,
      memory,
      Some(this)
    )

    /** This file with text columns, parsed again from the bytes that `this` downloads */
    override private[engine] def withTexts(added: Seq[CsvText]): Option[TableSource] = Some(
      Source(name, path, s3, memory, Some(this), added)
    )

    private lazy val textFile: Option[TableSource] = sharing
      .filter(_ => texts.nonEmpty)
      .flatMap(_.file.withTexts(texts))
      .map { f =>
        f.scan(ScanSpec()).foreach(b => memory.reserve(MemoryContext.estimatedBytes(b)))
        f
      }

    // A failure is kept, too, so that nothing downloads the file again
    private lazy val loaded: Either[Throwable, TableSource] =
      try
        Right(load(name, path, s3, memory))
      catch
        case e: Exception =>
          Left(e)

    private def file: TableSource =
      sharing match
        case Some(s) =>
          textFile.getOrElse(s.file)
        case None =>
          loaded.fold(e => throw e, identity)

    override def key: Any = file.key

    def schema: Schema =
      if sharing.isEmpty then
        file.schema
      else
        Schema(file.schema.fields.map(_.withQualifier(name)))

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

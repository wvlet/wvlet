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

import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.PType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileType

import scala.collection.mutable

/**
  * The column names and types of a CSV file, without building its rows. They equal those that
  * [[CsvSource]] infers when a query reads the file, which a plan typed with them relies on
  */
object CsvTypes:
  private val ChunkSize = 1 << 20

  /**
    * The columns of the local file at `path`, kept while the file doesn't change. None for a pipe,
    * which can be read only once, by the query
    */
  def ofFile(path: String): Seq[(String, PType)] =
    if FileSystem.info(path).fileType == FileType.Other then
      Nil
    else
      CsvTypesCache.getOrElseUpdate(path)(read(path))

  private def read(path: String): Seq[(String, PType)] =
    val scan = CsvTypes(CsvSource.delimiterOf(path))
    if path.endsWith(".gz") then
      val bytes = SourceIO.readGzipAsBytes(path)
      scan.add(bytes, bytes.length)
    else
      val chunks = FileSystem.readChunks(path, ChunkSize)
      try chunks.foreach { c =>
          QueryToken.check()
          scan.add(c, c.length)
        }
      finally
        chunks match
          case c: AutoCloseable =>
            c.close()
          case _ =>
    scan.result()

  /** The columns of CSV `bytes` */
  private[catalog] def of(bytes: Array[Byte], delimiter: Char, chunkSize: Int = ChunkSize) =
    val scan = CsvTypes(delimiter)
    bytes.grouped(chunkSize).foreach(c => scan.add(c, c.length))
    scan.result()

end CsvTypes

/** A scan over a file's chunks. Records end as in [[CsvSource.parse]], a change goes to both */
private[catalog] class CsvTypes(delimiter: Char):
  private val Quote = '"'.toByte
  private val Delim = delimiter.toByte

  private var header: IndexedSeq[String] = null
  private val headerCells                = mutable.ArrayBuffer.empty[String]
  private var types: Array[PType]        = Array.empty

  // The cell being read: its bytes up to what its type needs
  private var buf    = Array.ofDim[Byte](256)
  private var len    = 0
  private var column = 0
  // Whether the bytes of the cell matter. If not, only whether there are any
  private var keep = true

  private var inQuote = false
  // The last byte was a quote in a quoted part, which ends it unless another quote follows
  private var afterQuote = false
  private var afterCR    = false

  def add(chunk: Array[Byte], size: Int): Unit =
    var i = 0
    while i < size do
      val b = chunk(i)
      if inQuote && !afterQuote then
        if b == Quote then
          afterQuote = true
        else
          append(b)
      else if afterQuote && b == Quote then
        afterQuote = false
        append(b)
      else
        if afterQuote then
          afterQuote = false
          inQuote = false
        val lfOfCrLf = afterCR && b == '\n'
        afterCR = false
        if lfOfCrLf then
          ()
        else if b == Quote then
          inQuote = true
        else if b == Delim then
          endCell()
        else if b == '\n' || b == '\r' then
          endRecord()
          afterCR = b == '\r'
        else
          append(b)
      i += 1

  end add

  /** The columns, after the last chunk */
  def result(): Seq[(String, PType)] =
    if len > 0 || column > 0 then
      endRecord()
    if header == null then
      Nil
    else
      // A row keeps one value per name, that of the last such column
      header.map { name =>
        val t = types(header.lastIndexOf(name))
        name -> (
          if t == PType.Null then
            PType.Str
          else
            t
        )
      }

  private def append(b: Byte): Unit =
    if keep then
      if len == buf.length then
        buf = java.util.Arrays.copyOf(buf, len * 2)
      buf(len) = b
      len += 1
    else
      len = 1

  private def endCell(): Unit =
    if header == null then
      headerCells += text
    else if len > 0 && keep then
      val t = TypeInference.merge(types(column), typeOfCell)
      types(column) = t
    column += 1
    startCell()

  private def startCell(): Unit =
    len = 0
    keep = header == null || (column < types.length && types(column) != PType.Str)

  private def endRecord(): Unit =
    endCell()
    if header == null then
      header = headerCells.toIndexedSeq
      types = Array.fill[PType](header.size)(PType.Null)
    column = 0
    startCell()

  private def text: String = String(buf, 0, len, "UTF-8")

  // Whether the cell is the ASCII `word` in either case
  private def isWord(word: String): Boolean =
    len == word.length && {
      var i = 0
      while i < len && (buf(i) | 0x20) == word.charAt(i) do
        i += 1
      i == len
    }

  // Common values are told from their bytes, the rest as the run does
  private def typeOfCell: PType =
    var i =
      if buf(0) == '-' then
        1
      else
        0
    val start  = i
    var points = 0
    while i < len && ((buf(i) >= '0' && buf(i) <= '9') || (buf(i) == '.' && points == 0)) do
      if buf(i) == '.' then
        points += 1
      i += 1
    val digits = i - start - points
    if i == len && points == 0 && digits >= 1 && digits <= 18 then
      PType.Int64
    else if i == len && points == 1 && digits >= 1 && types(column) == PType.Float64 then
      // Not for the first one: on Scala.js the run takes 5.0 as an integer
      PType.Float64
    else if isWord("true") || isWord("false") then
      PType.Bool
    else
      TypeInference.typeOf(CsvSource.typed(text))

end CsvTypes

/**
  * Inferred columns by path, valid for the version of the file they were read from. The rules are
  * those of [[ParquetFooterCache]]
  */
private[catalog] object CsvTypesCache:
  private val MaxEntries = 256

  private case class Entry(version: (Long, Long), columns: Seq[(String, PType)])

  private val entries = mutable.LinkedHashMap.empty[String, Entry]

  def getOrElseUpdate(path: String)(infer: => Seq[(String, PType)]): Seq[(String, PType)] =
    // Taken before the file is read, so that it describes the bytes read or an older version
    val version = ParquetFooterCache.fileVersion(path)
    val cached  = entries.synchronized {
      entries.remove(path).filter(e => version.contains(e.version))
    }
    val columns = cached.map(_.columns).getOrElse(infer)
    version
      .filterNot(v => ParquetFooterCache.isRecentWrite(v._2))
      .foreach { v =>
        entries.synchronized {
          entries(path) = Entry(v, columns)
          if entries.size > MaxEntries then
            entries.remove(entries.head._1)
        }
      }
    columns

  /** Whether `path` has cached columns (for tests) */
  def contains(path: String): Boolean = entries.synchronized(entries.contains(path))

end CsvTypesCache

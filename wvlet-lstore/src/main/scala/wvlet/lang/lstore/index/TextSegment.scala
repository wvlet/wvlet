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
package wvlet.lang.lstore.index

import wvlet.lang.lstore.CheckedBytes.byteAt
import wvlet.lang.api.search.*
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogFrame
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.io.CRC32

import java.util.Arrays
import java.util.BitSet

/**
  * The parts of one field of a chunk, by their offsets in the chunk
  *
  * @param length
  *   the number of terms of all rows, repeated ones included
  * @param terms
  *   the number of different terms
  */
case class TextFieldInfo(
    length: Long,
    terms: Int,
    lengthsAt: Int,
    dictionaryAt: Int,
    postingsAt: Int,
    postingsBytes: Int
)

/** A chunk of a segment: where its bytes are, its rows, and the CRC32 of each of its pages */
case class TextChunkInfo(
    offset: Long,
    bytes: Int,
    rows: Int,
    fields: IndexedSeq[TextFieldInfo],
    pageChecksums: Array[Int]
)

/**
  * The text index of one data file: which rows have a term, and where. The rows are cut into
  * chunks, each of which is an index by itself and can be searched on its own thread
  */
class TextSegment private (
    storage: LogStorage,
    val path: String,
    val settings: TextIndexSettings,
    infos: IndexedSeq[TextChunkInfo]
):
  /** The chunks in the order of their rows */
  val chunks: IndexedSeq[TextChunk] =
    val starts = infos.scanLeft(0L)(_ + _.rows)
    infos.zip(starts).map((info, first) => TextChunk(storage, path, info, first))

  /** The number of rows of the data file */
  def rowCount: Long = infos.map(_.rows.toLong).sum

  /** The most memory that the chunks keep once they are read, in bytes */
  def retainedBytes: Long =
    infos
      .map(c =>
        1024L + 4L * c.pageChecksums.length + c.fields.map(f => f.postingsAt - f.lengthsAt).sum
      )
      .sum

  /** The index of a column in the fields of a chunk, or -1 */
  def fieldOf(columnId: Int): Int = settings.columnIds.indexOf(columnId)

  /** Reads every byte, and throws when one isn't as it was written */
  def verify(): Unit = chunks.foreach(_.verify())

object TextSegment:
  /** The version of the files this build writes, which their names hold */
  final val FormatVersion = 1

  /** A chunk ends after this many rows, or once a field has this many terms */
  final val MaxChunkRows  = 1 << 20
  final val MaxChunkTerms = 1 << 24

  /** The rows of a block of postings, which a search can skip as a whole */
  final val BlockRows = 128

  final val DictionaryBlockTerms = 32
  final val LengthBlockRows      = 4096

  /** The unit of checksums */
  final val PageBytes = 1 << 16

  private val magic       = "WVTI".getBytes("US-ASCII")
  private val TrailerSize = 8
  // Most footers are smaller, so that one read finds them
  private val TailBytes = 1 << 16

  /** An encoded chunk, whose place in its segment isn't known yet */
  class EncodedChunk private[index] (
      private[index] val bytes: Array[Byte],
      private[index] val info: TextChunkInfo
  ):
    def rowCount: Int = info.rows

  /**
    * Encodes rows that follow each other in a data file, as one chunk or, for many, as several. The
    * chunks of a file may be made on several threads
    *
    * @param rows
    *   gives each row in order to a function: the text of a column of `settings` by its index, or
    *   null
    */
  def encode(settings: TextIndexSettings)(
      rows: ((Int => String) => Unit) => Unit
  ): IndexedSeq[EncodedChunk] =
    val chunks           = IndexedSeq.newBuilder[EncodedChunk]
    val builder          = TextChunkBuilder(settings.analyzer, settings.columnIds.size)
    def endChunk(): Unit =
      val (bytes, info) = builder.encode()
      chunks += EncodedChunk(bytes, info)
    rows { textOf =>
      builder.add(textOf)
      if builder.isFull then
        endChunk()
    }
    if builder.rowCount > 0 then
      endChunk()
    chunks.result()

  /** Writes the segment with the chunks of a data file, in the order of its rows */
  def write(storage: LogStorage, path: String, settings: TextIndexSettings)(
      chunks: Iterator[EncodedChunk]
  ): Unit =
    storage.putStream(path) { out =>
      val infos  = IndexedSeq.newBuilder[TextChunkInfo]
      var offset = magic.length.toLong
      out.write(magic)
      chunks.foreach { c =>
        out.write(c.bytes)
        infos += c.info.copy(offset = offset)
        offset += c.bytes.length
      }
      out.write(footer(settings, infos.result()))
    }

  private[index] def footer(
      settings: TextIndexSettings,
      chunks: IndexedSeq[TextChunkInfo]
  ): Array[Byte] =
    def numbers(ns: Iterable[Long]) = ArrayValue(ns.map(LongValue(_)).toSeq)
    val body                        =
      LogFrame.encode(magic) { p =>
        LogBatchCodec.packValue(
          p,
          ArrayValue(
            Seq(
              LongValue(FormatVersion),
              StringValue(settings.analyzer.name),
              LongValue(TextAnalyzer.Version),
              numbers(settings.columnIds.map(_.toLong)),
              ArrayValue(
                chunks.map { c =>
                  ArrayValue(
                    Seq(
                      LongValue(c.offset),
                      LongValue(c.bytes),
                      LongValue(c.rows),
                      ArrayValue(
                        c.fields
                          .map(f =>
                            numbers(
                              Seq(
                                f.length,
                                f.terms,
                                f.lengthsAt,
                                f.dictionaryAt,
                                f.postingsAt,
                                f.postingsBytes
                              )
                            )
                          )
                      ),
                      numbers(c.pageChecksums.toSeq.map(Integer.toUnsignedLong))
                    )
                  )
                }
              )
            )
          )
        )
      }
    val out = ByteSink(body.length + TrailerSize)
    out.append(body, 0, body.length)
    out.fixed(body.length, 4)
    out.append(magic, 0, magic.length)
    Arrays.copyOf(out.bytes, out.size)

  end footer

  /**
    * The segment at `path`, or None when there is none. Throws CORRUPTED_LOG_RECORD when it can't
    * be read, or isn't what `settings` say. Reads only the end of the file
    */
  def open(storage: LogStorage, path: String, settings: TextIndexSettings): Option[TextSegment] =
    read(storage, path).map { segment =>
      if segment.settings != settings then
        throw corrupted(s"${path} has other settings than its name")
      segment
    }

  /** The segment at `path`, with the settings that it says it has */
  def read(storage: LogStorage, path: String): Option[TextSegment] =
    for
      size <- storage.info(path).map(_.size)
      tail <- storage.readRange(path, math.max(0, size - TailBytes), math.min(size, TailBytes))
    yield
      if size < magic.length + TrailerSize || tail.length != math.min(size, TailBytes) then
        throw corrupted(s"${path} is too short")
      val trailer = ByteReader(tail, tail.length - TrailerSize)
      val length  = trailer.fixed(4)
      if !Arrays.equals(tail.takeRight(magic.length), magic) || length <= 0 ||
        length > size - TrailerSize
      then
        throw corrupted(s"${path} has no footer")
      val body =
        if length + TrailerSize <= tail.length then
          Arrays.copyOfRange(tail, tail.length - TrailerSize - length, tail.length - TrailerSize)
        else
          storage
            .readRange(path, size - TrailerSize - length, length)
            .getOrElse(throw corrupted(s"${path} is gone"))
      val (settings, chunks) = decode(path, body)
      // So that no more is made for the rows of a chunk than its bytes can tell
      if chunks.exists(c =>
          c.offset < 0 || c.offset > size - c.bytes || c.rows < 0 || c.rows > MaxChunkRows ||
            c.rows / LengthBlockRows > c.bytes ||
            c.pageChecksums.length !=
            (c.bytes + PageBytes - 1L) / PageBytes
        )
      then
        throw corrupted(s"${path} has a chunk outside of its file")
      TextSegment(storage, path, settings, chunks)

  private def decode(
      path: String,
      footer: Array[Byte]
  ): (TextIndexSettings, IndexedSeq[TextChunkInfo]) =
    def int(v: LogValue): Int =
      v match
        case LongValue(n) if n >= 0 && n <= Int.MaxValue =>
          n.toInt
        case _ =>
          throw corrupted(s"${path} has a malformed footer")
    LogFrame.decode(magic, "text index", footer)(LogBatchCodec.unpackValue) match
      case ArrayValue(
            Seq(
              LongValue(FormatVersion),
              StringValue(analyzer),
              LongValue(version),
              ArrayValue(columns),
              ArrayValue(chunks)
            )
          )
          if version == TextAnalyzer.Version && columns.nonEmpty &&
            TextAnalyzer.all.exists(_.name == analyzer) =>
        val settings = TextIndexSettings.of(columns.map(int), TextAnalyzer.of(analyzer))
        val infos    =
          chunks
            .map {
              case ArrayValue(
                    Seq(LongValue(offset), bytes, rows, ArrayValue(fields), ArrayValue(checksums))
                  ) if fields.size == columns.size =>
                TextChunkInfo(
                  offset,
                  int(bytes),
                  int(rows),
                  fields
                    .map {
                      case ArrayValue(
                            Seq(LongValue(length), terms, lengthsAt, dictionaryAt, postingsAt, size)
                          ) =>
                        TextFieldInfo(
                          length,
                          int(terms),
                          int(lengthsAt),
                          int(dictionaryAt),
                          int(postingsAt),
                          int(size)
                        )
                      case _ =>
                        throw corrupted(s"${path} has a malformed footer")
                    }
                    .toIndexedSeq,
                  checksums
                    .map {
                      case LongValue(n) =>
                        n.toInt
                      case _ =>
                        throw corrupted(s"${path} has a malformed footer")
                    }
                    .toArray
                )
              case _ =>
                throw corrupted(s"${path} has a malformed footer")
            }
            .toIndexedSeq
        (settings, infos)
      case _ =>
        throw corrupted(s"${path} has a footer that this build can't read")
    end match

  end decode

end TextSegment

/**
  * One chunk of a segment. It reads the lengths and terms of a field when they are first needed,
  * and keeps them. Safe to use from several threads
  *
  * @param firstRow
  *   the row of the data file that is row 0 of the chunk
  */
class TextChunk private[index] (
    storage: LogStorage,
    path: String,
    info: TextChunkInfo,
    val firstRow: Long
):
  def rowCount: Int = info.rows

  private val fields: IndexedSeq[TextField] = info.fields.map(TextField(this, _))

  private[index] def field(i: Int): TextField = fields(i)

  /** `length` bytes of the chunk, checked against the checksums of their pages */
  private[index] def read(offset: Int, length: Int): Array[Byte] =
    if length == 0 then
      Array.emptyByteArray
    else
      import TextSegment.PageBytes
      if offset < 0 || length < 0 || length > info.bytes - offset then
        throw corrupted(s"${path} has a part outside of its chunk")
      val first = offset / PageBytes
      val last  = (offset + length - 1) / PageBytes
      val from  = first * PageBytes
      val until = math.min((last + 1L) * PageBytes, info.bytes).toInt
      val pages = storage
        .readRange(path, info.offset + from, until - from)
        .getOrElse(throw corrupted(s"${path} is gone"))
      if pages.length != until - from then
        throw corrupted(s"${path} is too short")
      var p = first
      while p <= last do
        val at = p * PageBytes - from
        if CRC32.compute(pages, at, math.min(PageBytes, pages.length - at)) != info.pageChecksums(p)
        then
          throw corrupted(s"${path} has a wrong checksum")
        p += 1
      if pages.length == length then
        pages
      else
        Arrays.copyOfRange(pages, offset - from, offset - from + length)

  private[index] def verify(): Unit =
    var at = 0
    while at < info.bytes do
      val n = math.min(64 * TextSegment.PageBytes, info.bytes - at)
      read(at, n)
      at += n

  /**
    * The postings of the chunk's rows, for one thread
    *
    * @param fieldIndexes
    *   for each field of a query, the index of its column in the segment
    * @param hidden
    *   the deleted rows, by their number in the data file
    */
  def source(fieldIndexes: IndexedSeq[Int], hidden: Option[BitSet] = None): PostingsSource =
    val used = fieldIndexes.map(fields(_)).toArray
    // The hidden rows of the chunk, by their number in the file
    val first      = firstRow.toInt
    val hiddenRows = hidden
      .toArray
      .flatMap(h =>
        Iterator
          .iterate(h.nextSetBit(first))(r => h.nextSetBit(r + 1))
          .takeWhile(r => r >= 0 && r < first + info.rows)
      )
      .map(_ - first)
    val hiddenLengths = used.map(f => hiddenRows.iterator.map(f.length(_).toLong).sum)
    new PostingsSource:
      override def rowCount: Int             = info.rows
      override def isLive(row: Int): Boolean = hiddenRows.isEmpty || !hidden.get.get(first + row)
      override def liveRowCount: Long        = info.rows - hiddenRows.length
      override def length(field: Int, row: Int): Int = used(field).length(row)
      override def totalLength(field: Int): Long = used(field).info.length - hiddenLengths(field)
      override def postings(field: Int, term: String, isPrefix: Boolean): PostingsCursor = used(
        field
      ).postings(term, isPrefix)
      override def termRowCount(field: Int, term: String): Option[Long] = Some(
        used(field).find(term).fold(0L)(_.rows.toLong)
      )

end TextChunk

/** What the dictionary says of a term: its rows, and where its postings are in the chunk */
private[index] case class TermInfo(rows: Int, offset: Int, rowBytes: Int, placeBytes: Int)

/** One column in a chunk */
private[index] class TextField(chunk: TextChunk, val info: TextFieldInfo):
  import TextSegment.*

  private lazy val lengths: Array[Byte] = chunk.read(
    info.lengthsAt,
    info.dictionaryAt - info.lengthsAt
  )

  // Where the numbers of each block start; their width is in the byte before
  private lazy val lengthBlocks: Array[Int] =
    val n = (chunk.rowCount + LengthBlockRows - 1) / LengthBlockRows
    if n > lengths.length then
      throw corrupted("the lengths of rows don't fill their part")
    val out = new Array[Int](n)
    var at  = 0
    var i   = 0
    while i < n do
      val width = lengths.byteAt(at)
      if width < 1 || width > 4 then
        throw corrupted(s"the length of a row in ${width} bytes")
      out(i) = at + 1
      at += 1 + width * math.min(LengthBlockRows, chunk.rowCount - i * LengthBlockRows)
      i += 1
    if at != lengths.length then
      throw corrupted("the lengths of rows don't fill their part")
    out

  def length(row: Int): Int =
    val start = lengthBlocks(row / LengthBlockRows)
    val width = lengths(start - 1)
    var at    = start + (row % LengthBlockRows) * width
    var n     = lengths(at) & 0xff
    var shift = 8
    while shift < 8 * width do
      at += 1
      n |= (lengths(at) & 0xff) << shift
      shift += 8
    n

  // The offsets of the blocks from the end of the offsets, and then the blocks
  private lazy val dictionary: Array[Byte] = chunk.read(
    info.dictionaryAt,
    info.postingsAt - info.dictionaryAt
  )

  private val blockCount = (info.terms + DictionaryBlockTerms - 1) / DictionaryBlockTerms

  private def blockAt(block: Int): Int = blockCount * 4 + ByteReader(dictionary, block * 4).fixed(4)

  /** Reads the terms of the dictionary from the first one of a block */
  private class Terms(block: Int):
    private var next   = block * DictionaryBlockTerms
    private val in     = ByteReader(dictionary)
    private var offset = 0
    private var buf    = new Array[Byte](64)

    var size: Int       = 0
    var found: TermInfo = null

    def hasNext: Boolean = next < info.terms

    def read(): Unit =
      if next % DictionaryBlockTerms == 0 then
        in.at = blockAt(next / DictionaryBlockTerms)
        offset = in.varint()
      val shared = in.varint()
      val length = in.varint()
      if shared < 0 || shared > size || length < 0 || length > dictionary.length - in.at then
        throw corrupted("a term is outside of its dictionary")
      size = shared + length
      if size > buf.length then
        buf = Arrays.copyOf(buf, size * 2)
      System.arraycopy(dictionary, in.at, buf, shared, length)
      in.at += length
      found = TermInfo(in.varint(), info.postingsAt + offset, in.varint(), in.varint())
      if found.rows < 0 || found.rows > chunk.rowCount then
        throw corrupted(s"a term is in ${found.rows} of ${chunk.rowCount} rows")
      offset += found.rowBytes + found.placeBytes
      next += 1

    /** Compares the term with another, by the bytes of both */
    def compare(other: Array[Byte]): Int =
      var i = 0
      while i < size && i < other.length do
        if buf(i) != other(i) then
          return (buf(i) & 0xff) - (other(i) & 0xff)
        i += 1
      size - other.length

    def startsWith(prefix: Array[Byte]): Boolean =
      size >= prefix.length && {
        var i = 0
        while i < prefix.length && buf(i) == prefix(i) do
          i += 1
        i == prefix.length
      }

  end Terms

  /** The terms from the first one that isn't before `name`, already read; None without such one */
  private def seek(name: Array[Byte]): Option[Terms] =
    // The last block whose first term isn't after the name
    var low  = 0
    var high = blockCount - 1
    while low < high do
      val mid   = (low + high + 1) >>> 1
      val terms = Terms(mid)
      terms.read()
      if terms.compare(name) <= 0 then
        low = mid
      else
        high = mid - 1
    val terms = Terms(low)
    var found = false
    while !found && terms.hasNext do
      terms.read()
      found = terms.compare(name) >= 0
    Option.when(found)(terms)

  def find(term: String): Option[TermInfo] =
    val name = TermBytes.of(term)
    seek(name).filter(_.compare(name) == 0).map(_.found)

  /** The terms that start with `prefix`, in their order, which is that of their postings */
  def withPrefix(prefix: String): IndexedSeq[TermInfo] =
    val name = TermBytes.of(prefix)
    val out  = IndexedSeq.newBuilder[TermInfo]
    seek(name).foreach { terms =>
      var matches = terms.startsWith(name)
      while matches do
        out += terms.found
        matches =
          terms.hasNext && {
            terms.read()
            terms.startsWith(name)
          }
    }
    out.result()

  def postings(term: String, isPrefix: Boolean): PostingsCursor =
    val terms =
      if isPrefix then
        withPrefix(term)
      else
        find(term).toIndexedSeq
    terms.size match
      case 0 =>
        PostingsCursor.empty
      case 1 =>
        val t = terms.head
        BlockCursor(chunk.rowCount).open(
          t.rows,
          chunk.read(t.offset, t.rowBytes),
          0,
          () => (chunk.read(t.offset + t.rowBytes, t.placeBytes), 0)
        )
      case _ =>
        // Next to each other, so one read has all of them
        val from  = terms.head.offset
        val last  = terms.last
        val bytes = chunk.read(from, last.offset + last.rowBytes + last.placeBytes - from)
        MergedPostings(terms, bytes, from, chunk.rowCount)

end TextField

/** The rows of a term, decoded one block at a time. [[open]] starts it, also for another term */
private[index] class BlockCursor(chunkRows: Int) extends PostingsCursor:
  import TextSegment.BlockRows

  private var rowCount                             = 0
  private var blockCount                           = 0
  private var in: ByteReader                       = null
  private var readPlaces: () => (Array[Byte], Int) = null

  // For each block, its last row, and where its rows and positions start. With one block, the last
  // row is known only once the block is read
  private var lastRows    = new Array[Int](1)
  private var rowStarts   = new Array[Int](1)
  private var placeStarts = new Array[Int](1)
  private var frequencies = new Array[Int](1)
  private var shortest    = new Array[Int](1)
  private var foundBlock  = 0

  private var block  = -1
  private val rows   = new Array[Int](BlockRows)
  private val counts = new Array[Int](BlockRows)
  private var size   = 0
  private var i      = 0
  private var now    = -1

  private var places: Array[Byte] = null
  private var placesAt            = 0
  private var positions           = Array.emptyIntArray
  private val firsts              = new Array[Int](BlockRows + 1)
  private var blockOfPositions    = -1

  /**
    * Goes before the first row of a term, whose rows are at `at` of `bytes`
    *
    * @param places
    *   the bytes with its positions and where they start, read only for a phrase
    */
  def open(
      rowCount: Int,
      bytes: Array[Byte],
      at: Int,
      places: () => (Array[Byte], Int)
  ): this.type =
    this.rowCount = rowCount
    in = ByteReader(bytes, at)
    readPlaces = places
    this.places = null
    block = -1
    blockOfPositions = -1
    size = 0
    i = 0
    now = -1
    blockCount = (rowCount + BlockRows - 1) / BlockRows
    if blockCount > 1 && blockCount > bytes.length - at then
      throw corrupted(s"${blockCount} blocks in ${bytes.length - at} bytes")
    if lastRows.length < blockCount then
      lastRows = new Array[Int](blockCount)
      rowStarts = new Array[Int](blockCount)
      placeStarts = new Array[Int](blockCount)
      frequencies = new Array[Int](blockCount)
      shortest = new Array[Int](blockCount)
    foundBlock = 0
    if blockCount == 1 then
      lastRows(0) = PostingsCursor.End - 1
      rowStarts(0) = at
      placeStarts(0) = 0
      frequencies(0) = Int.MaxValue
      shortest(0) = 0
    else
      var last    = -1
      var rowAt   = 0
      var placeAt = 0
      var b       = 0
      while b < blockCount do
        last += in.varint() + 1
        lastRows(b) = last
        rowStarts(b) = rowAt
        placeStarts(b) = placeAt
        rowAt += in.varint()
        placeAt += in.varint()
        frequencies(b) = in.varint()
        shortest(b) = in.varint()
        b += 1
      b = 0
      while b < blockCount do
        rowStarts(b) += in.at
        b += 1
    this

  end open

  override def row: Int       = now
  override def frequency: Int = counts(i)

  override def advance(target: Int): Int =
    if now < target then
      if block < 0 || target > lastRows(block) then
        var b = block + 1
        while b < blockCount && lastRows(b) < target do
          b += 1
        if b == blockCount then
          now = PostingsCursor.End
          return now
        read(b)
      while i < size && rows(i) < target do
        i += 1
      now =
        if i < size then
          rows(i)
        else
          PostingsCursor.End
    now

  override def findBlock(target: Int): Int =
    while foundBlock < blockCount && lastRows(foundBlock) < target do
      foundBlock += 1
    if foundBlock < blockCount then
      lastRows(foundBlock)
    else
      PostingsCursor.End

  override def maxFrequency: Int =
    if foundBlock < blockCount then
      frequencies(foundBlock)
    else
      0

  override def minLength: Int =
    if foundBlock < blockCount then
      shortest(foundBlock)
    else
      0

  private def read(b: Int): Unit =
    in.at = rowStarts(b)
    size = math.min(BlockRows, rowCount - b * BlockRows)
    var last =
      if b == 0 then
        -1
      else
        lastRows(b - 1)
    if last < -1 || last >= chunkRows then
      throw corrupted(s"row ${last} of ${chunkRows}")
    // All bits of the gaps between rows
    var gaps = 0
    var j    = 0
    if size == BlockRows then
      in.packed(rows, size)
      in.packed(counts, size)
      while j < size do
        gaps |= rows(j)
        last += rows(j) + 1
        rows(j) = last
        counts(j) += 1
        j += 1
    else
      while j < size do
        val n = in.varint()
        gaps |= n >>> 1
        last += (n >>> 1) + 1
        rows(j) = last
        counts(j) =
          if (n & 1) == 0 then
            1
          else
            in.varint() + 1
        j += 1
    // The sum of a block's gaps can't overflow, so `last` is the largest row
    if gaps < 0 || gaps >= TextSegment.MaxChunkRows || last >= chunkRows then
      throw corrupted(s"a row outside of the ${chunkRows} rows of the chunk")
    block = b
    i = 0

  end read

  override def position(n: Int): Int =
    if blockOfPositions != block then
      readPositions()
    positions(firsts(i) + n)

  private def readPositions(): Unit =
    if places == null then
      val (bytes, at) = readPlaces()
      places = bytes
      placesAt = at
    var total = 0
    var j     = 0
    while j < size do
      firsts(j) = total
      total += counts(j)
      if total <= firsts(j) then
        throw corrupted(s"a term is ${counts(j)} times in a row")
      j += 1
    firsts(size) = total
    if total > places.length - placesAt then
      throw corrupted(s"${total} positions in ${places.length - placesAt} bytes")
    if positions.length < total then
      positions = new Array[Int](total * 2)
    val from = ByteReader(places, placesAt + placeStarts(block))
    j = 0
    while j < size do
      var p = 0
      var k = firsts(j)
      while k < firsts(j + 1) do
        p += from.varint()
        positions(k) = p
        k += 1
      j += 1
    blockOfPositions = block

end BlockCursor

/**
  * The occurrences of several terms as those of one
  *
  * @param bytes
  *   the postings of the terms, from the offset `from` of the chunk
  */
private[index] class MergedPostings(
    terms: IndexedSeq[TermInfo],
    bytes: Array[Byte],
    from: Int,
    chunkRows: Int
) extends PostingsCursor:
  import PostingsCursor.End

  private val cursor = BlockCursor(chunkRows)

  private inline def foreachRow(inline body: Unit): Unit = terms.foreach { t =>
    val at = t.offset - from
    cursor.open(t.rows, bytes, at, () => (bytes, at + t.rowBytes))
    var r = cursor.advance(0)
    while r != End do
      body
      r = cursor.advance(r + 1)
  }

  // The positions of row r are those from firsts(r) until firsts(r + 1)
  private val firsts = new Array[Int](chunkRows + 1)
  foreachRow {
    firsts(cursor.row + 1) += cursor.frequency
  }

  for r <- 0 until chunkRows do
    firsts(r + 1) += firsts(r)
    // Each position takes a byte or more
    if firsts(r + 1) < firsts(r) || firsts(r + 1) > bytes.length then
      throw corrupted(s"${firsts(r + 1)} positions in ${bytes.length} bytes")

  private lazy val positions: Array[Int] =
    val out  = new Array[Int](firsts(chunkRows))
    val next = Arrays.copyOf(firsts, chunkRows)
    foreachRow {
      val r = cursor.row
      var i = 0
      while i < cursor.frequency do
        out(next(r)) = cursor.position(i)
        next(r) += 1
        i += 1
    }
    var r = 0
    while r < chunkRows do
      if firsts(r + 1) - firsts(r) > 1 then
        Arrays.sort(out, firsts(r), firsts(r + 1))
      r += 1
    out

  private var now = -1

  override def row: Int = now

  override def advance(target: Int): Int =
    if now < target then
      now = target
      while now < chunkRows && firsts(now) == firsts(now + 1) do
        now += 1
      if now >= chunkRows then
        now = End
    now

  override def frequency: Int        = firsts(now + 1) - firsts(now)
  override def position(i: Int): Int = positions(firsts(now) + i)

end MergedPostings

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

import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.format.*

import scala.collection.immutable.ArraySeq
import scala.reflect.ClassTag

/**
  * Reads a Parquet footer without uni's intermediate Thrift tree (the `parquet_direct_footer`
  * optimization). A file has a column chunk per row group and column, thousands in a large file,
  * and the first query on it waits for all of them to be decoded.
  *
  * Only the row groups are decoded here. uni reads the rest of the footer (schema, key-values), as
  * the footer of a file without row groups. It also reads any footer that holds something this
  * reader doesn't know, so that such a file opens, or fails, as it does without this reader.
  */
private[engine] object ParquetFooterReader:
  // Thrift compact protocol types
  private final val BoolTrue   = 1
  private final val BoolFalse  = 2
  private final val TByte      = 3
  private final val TI16       = 4
  private final val TI32       = 5
  private final val TI64       = 6
  private final val TDouble    = 7
  private final val TBinary    = 8
  private final val TList      = 9
  private final val TSet       = 10
  private final val TMap       = 11
  private final val TStruct    = 12
  private final val MaxDepth   = 64
  private final val TailLength = 64 * 1024

  // ColumnMetaData's type, codec, num_values, sizes, and data_page_offset, a bit per field id
  private final val RequiredColumnFields = 1 << 1 | 1 << 4 | 1 << 5 | 1 << 6 | 1 << 7 | 1 << 9

  private val Magic = "PAR1".getBytes("UTF-8")

  private def byId[A: ClassTag](values: Array[A])(id: A => Int): Array[Option[A]] =
    Array.tabulate(values.map(id).max + 1)(i => values.find(v => id(v) == i))

  private val physicalTypes = byId(PhysicalType.values)(_.id)
  private val codecs        = byId(CompressionCodec.values)(_.id)
  private val encodings     = byId(Encoding.values)(_.id)

  /** Something that uni should read instead */
  private object Unsupported extends RuntimeException("unsupported footer", null, false, false)

  /** Open a Parquet file, decoding its footer here when possible */
  def open(source: ByteSource): ParquetFile =
    val metadata =
      try
        val (tail, size) = source.readTail(TailLength)
        footerOf(tail, size, source)
          .flatMap((bytes, off, len) => decode(bytes, off, len))
          .filter(chunksAreWithin(_, size))
      catch
        case e: Throwable =>
          source.close()
          throw e
    metadata match
      case Some(m) =>
        ParquetFile.open(source, m)
      case None =>
        ParquetFile.open(source)

  // uni checks the chunks it reads against the file's size, which a file opened with a footer lacks
  private def chunksAreWithin(m: FileMetaData, size: Long): Boolean = m
    .rowGroups
    .forall(
      _.columns
        .forall { c =>
          val start = c.startOffset
          val len   = c.totalCompressedSize
          start >= 0 && len >= 0 && start <= size && len <= size - start
        }
    )

  /** The array holding the footer, its offset there, and its length; None when it isn't valid */
  private def footerOf(
      tail: Array[Byte],
      size: Long,
      source: ByteSource
  ): Option[(Array[Byte], Int, Int)] =
    val n = tail.length
    if size < 12 || n < 8 || !(0 until 4).forall(i => tail(n - 4 + i) == Magic(i)) then
      None
    else
      val len = (0 until 4).map(i => (tail(n - 8 + i) & 0xff) << (8 * i)).reduce(_ | _)
      if len <= 0 || len > size - 12 then
        None
      else if len <= n - 8 then
        Some((tail, n - 8 - len, len))
      else
        Some((source.read(size - 8 - len, len), 0, len))

  /** Decode the footer in `len` bytes from `off`; None when uni should read it */
  private[catalog] def decode(bytes: Array[Byte], off: Int, len: Int): Option[FileMetaData] =
    try
      val r                              = Reader(bytes, off, off + len)
      var groups: ArraySeq[RowGroupMeta] = null
      var listStart                      = 0
      var listEnd                        = 0
      r.struct { (id, tpe) =>
        if id == 4 then
          if groups != null then
            throw Unsupported
          listStart = r.pos
          groups = r.rowGroups(tpe)
          listEnd = r.pos
        else
          r.skip(tpe, 0)
      }
      Option
        .when(groups != null)(restOf(bytes, off, len, listStart, listEnd))
        .filterNot(mayHaveWrongDecimalBounds)
        .map(_.copy(rowGroups = groups))
    catch
      case Unsupported =>
        None

  /**
    * A footer in two parts: its row groups, and `base`, a Parquet file of the rest without rows
    * ([[open]] reads it), which files of one schema and writer share
    */
  private[catalog] case class Split(base: Array[Byte], rowGroups: IndexedSeq[RowGroupMeta])

  /**
    * The parts of the footer `bytes` of a file of `size` bytes; None when it holds something that
    * they can't give back
    */
  private[catalog] def split(bytes: Array[Byte], size: Long): Option[Split] = decode(
    bytes,
    0,
    bytes.length
  ).filter(m => chunksAreWithin(m, size) && m.numRows == m.rowGroups.map(_.numRows).sum)
    .flatMap { m =>
      val r         = Reader(bytes, 0, bytes.length)
      var rowsStart = -1
      var rowsEnd   = -1
      var listStart = -1
      var listEnd   = -1
      r.struct { (id, tpe) =>
        val start = r.pos
        r.skip(tpe, 0)
        if id == 3 then
          rowsStart = start
          rowsEnd = r.pos
        else if id == 4 then
          listStart = start
          listEnd = r.pos
      }
      Option.when(rowsStart >= 0 && rowsEnd <= listStart) {
        val rest = java.io.ByteArrayOutputStream(bytes.length - (listEnd - listStart) + 2)
        rest.write(bytes, 0, rowsStart)
        // Zero rows
        rest.write(0)
        rest.write(bytes, rowsEnd, listStart - rowsEnd)
        // An empty list of structs
        rest.write(TStruct)
        rest.write(bytes, listEnd, bytes.length - listEnd)
        Split(fileOf(rest.toByteArray), m.rowGroups)
      }
    }

  /** A Parquet file of only `footer` */
  private def fileOf(footer: Array[Byte]): Array[Byte] =
    val file = java.io.ByteArrayOutputStream(footer.length + 12)
    file.write(Magic, 0, 4)
    file.write(footer, 0, footer.length)
    (0 until 4).foreach(i => file.write(footer.length >>> (8 * i)))
    file.write(Magic, 0, 4)
    file.toByteArray

  /**
    * True for DECIMALs stored as bytes by Arrow C++ before 4.0.0, whose bounds can exclude values
    * of the column (PARQUET-1655). uni drops these bounds
    */
  private def mayHaveWrongDecimalBounds(m: FileMetaData): Boolean =
    m.createdBy.exists(_.startsWith("parquet-cpp version")) &&
      m.schema
        .exists { e =>
          (e.physicalType, e.logicalType) match
            case (
                  Some(PhysicalType.BYTE_ARRAY | PhysicalType.FIXED_LEN_BYTE_ARRAY),
                  Some(LogicalType.Decimal(_, _))
                ) =>
              true
            case _ =>
              false
        }

  /** The footer without its row groups, the list at [listStart, listEnd), as uni reads it */
  private def restOf(
      bytes: Array[Byte],
      off: Int,
      len: Int,
      listStart: Int,
      listEnd: Int
  ): FileMetaData =
    val rest = java.io.ByteArrayOutputStream(len - (listEnd - listStart) + 1)
    rest.write(bytes, off, listStart - off)
    // An empty list of structs
    rest.write(TStruct)
    rest.write(bytes, listEnd, off + len - listEnd)
    val f = Parquet.open(ByteSource.ofBytes(fileOf(rest.toByteArray)))
    try f.metadata
    finally f.close()

  /**
    * A list of a column chunk in the previous row group, which the column's chunk in the next row
    * group nearly always repeats
    */
  private final class Repeated[A]:
    private var start    = 0
    private var end      = 0
    private var value: A = null.asInstanceOf[A]

    def read(r: Reader, tpe: Int)(decode: => A): A =
      val from = r.pos
      r.skip(tpe, 0)
      val to = r.pos
      if value == null || !r.sameBytes(start, end, from, to) then
        r.pos = from
        value = decode
        start = from
        end = to
      value

  /** Reads the values in bytes [pos, end) */
  private final class Reader(bytes: Array[Byte], var pos: Int, end: Int):
    private var paths: Array[Repeated[Seq[String]]]           = Array.empty
    private var encodingLists: Array[Repeated[Seq[Encoding]]] = Array.empty

    def sameBytes(start1: Int, end1: Int, start2: Int, end2: Int): Boolean =
      val n = end1 - start1
      var i = 0
      while i < n && end2 - start2 == n && bytes(start1 + i) == bytes(start2 + i) do
        i += 1
      i == n && end2 - start2 == n

    private def byte(): Int =
      if pos >= end then
        throw Unsupported
      val b = bytes(pos) & 0xff
      pos += 1
      b

    private def varLong(): Long =
      var result = 0L
      var shift  = 0
      var b      = byte()
      while (b & 0x80) != 0 do
        result |= (b & 0x7fL) << shift
        shift += 7
        if shift > 63 then
          throw Unsupported
        b = byte()
      result | (b.toLong << shift)

    /** A varint of 32 bits; uni rejects a longer one */
    private def varInt(): Int =
      val start = pos
      val n     = varLong()
      if pos - start > 5 || (n >>> 32) != 0 then
        throw Unsupported
      n.toInt

    private def length(): Int =
      val n = varInt()
      if n < 0 || n > end - pos then
        throw Unsupported
      n

    private def zigzag(): Long =
      val n = varLong()
      (n >>> 1) ^ -(n & 1)

    private def zigzagInt(): Int =
      val n = varInt()
      (n >>> 1) ^ -(n & 1)

    private def expect(tpe: Int, expected: Int): Unit =
      if tpe != expected then
        throw Unsupported

    private def long(tpe: Int): Long =
      expect(tpe, TI64)
      zigzag()

    private def int(tpe: Int): Int =
      expect(tpe, TI32)
      zigzagInt()

    private def bool(tpe: Int): Boolean =
      if tpe != BoolTrue && tpe != BoolFalse then
        throw Unsupported
      tpe == BoolTrue

    private def binary(tpe: Int): Array[Byte] =
      expect(tpe, TBinary)
      val n     = length()
      val value = java.util.Arrays.copyOfRange(bytes, pos, pos + n)
      pos += n
      value

    private def string(tpe: Int): String = String(binary(tpe), "UTF-8")

    /** Read a struct: `field` reads the value of each field, given its id and type */
    inline def struct(inline field: (Int, Int) => Unit): Unit =
      var id     = 0
      var header = byte()
      while (header & 0x0f) != 0 do
        val delta = header >>> 4
        id =
          if delta == 0 then
            zigzagInt().toShort.toInt
          else
            id + delta
        field(id, header & 0x0f)
        header = byte()

    /** Read the header of a list of `elementType`, and return its size */
    private def listOf(tpe: Int, elementType: Int): Int =
      expect(tpe, TList)
      val header = byte()
      val size   =
        if (header >>> 4) == 15 then
          length()
        else
          header >>> 4
      if size > 0 then
        expect(header & 0x0f, elementType)
      if size > end - pos then
        throw Unsupported
      size

    def skip(tpe: Int, depth: Int): Unit =
      if depth > MaxDepth then
        throw Unsupported
      tpe match
        case BoolTrue | BoolFalse =>
        // The value is in the type
        case TByte =>
          byte()
        case TI16 | TI32 =>
          varInt()
        case TI64 =>
          varLong()
        case TDouble =>
          skipBytes(8)
        case TBinary =>
          skipBytes(length())
        case TList | TSet =>
          val header = byte()
          val size   =
            if (header >>> 4) == 15 then
              length()
            else
              header >>> 4
          skipElements(header & 0x0f, size, depth)
        case TMap =>
          val size = length()
          if size > 0 then
            val types = byte()
            var i     = 0
            while i < size do
              skipElements(types >>> 4, 1, depth)
              skipElements(types & 0x0f, 1, depth)
              i += 1
        case TStruct =>
          struct((_, t) => skip(t, depth + 1))
        case _ =>
          throw Unsupported
      end match

    end skip

    // A boolean in a list or a map is a byte
    private def skipElements(tpe: Int, size: Int, depth: Int): Unit =
      var i = 0
      while i < size do
        if tpe == BoolTrue || tpe == BoolFalse then
          byte()
        else
          skip(tpe, depth + 1)
        i += 1

    private def skipBytes(n: Int): Unit =
      if n > end - pos then
        throw Unsupported
      pos += n

    def rowGroups(tpe: Int): ArraySeq[RowGroupMeta] =
      val groups = Array.ofDim[RowGroupMeta](listOf(tpe, TStruct))
      groups.indices.foreach(i => groups(i) = rowGroup())
      ArraySeq.unsafeWrapArray(groups)

    private def rowGroup(): RowGroupMeta =
      var columns: ArraySeq[ColumnChunkMeta] = ArraySeq.empty
      var totalByteSize                      = 0L
      var numRows                            = -1L
      var ordinal: Option[Int]               = None
      var sorting: ArraySeq[SortingColumn]   = ArraySeq.empty
      struct { (id, tpe) =>
        id match
          case 1 =>
            val chunks = Array.ofDim[ColumnChunkMeta](listOf(tpe, TStruct))
            if paths.length < chunks.length then
              paths = Array.fill(chunks.length)(Repeated())
              encodingLists = Array.fill(chunks.length)(Repeated())
            chunks.indices.foreach(i => chunks(i) = columnChunk(i))
            columns = ArraySeq.unsafeWrapArray(chunks)
          case 2 =>
            totalByteSize = long(tpe)
          case 3 =>
            numRows = long(tpe)
          case 4 =>
            sorting = ArraySeq.fill(listOf(tpe, TStruct))(sortingColumn())
          case 7 =>
            expect(tpe, TI16)
            ordinal = Some(zigzag().toShort.toInt)
          case _ =>
            skip(tpe, 0)
      }
      if numRows < 0 then
        throw Unsupported
      RowGroupMeta(columns, totalByteSize, numRows, ordinal, sorting)

    end rowGroup

    private def sortingColumn(): SortingColumn =
      var column     = -1
      var descending = false
      var nullsFirst = false
      struct { (id, tpe) =>
        id match
          case 1 =>
            column = int(tpe)
          case 2 =>
            descending = bool(tpe)
          case 3 =>
            nullsFirst = bool(tpe)
          case _ =>
            skip(tpe, 0)
      }
      if column < 0 then
        throw Unsupported
      SortingColumn(column, descending, nullsFirst)

    private def columnChunk(index: Int): ColumnChunkMeta =
      var chunk: ColumnChunkMeta          = null
      var filePath: Option[String]        = None
      var offsetIndexOffset: Option[Long] = None
      var offsetIndexLength: Option[Int]  = None
      var columnIndexOffset: Option[Long] = None
      var columnIndexLength: Option[Int]  = None
      struct { (id, tpe) =>
        id match
          case 1 =>
            filePath = Some(string(tpe))
          case 3 =>
            expect(tpe, TStruct)
            chunk = columnMetaData(index)
          case 4 =>
            offsetIndexOffset = Some(long(tpe))
          case 5 =>
            offsetIndexLength = Some(int(tpe))
          case 6 =>
            columnIndexOffset = Some(long(tpe))
          case 7 =>
            columnIndexLength = Some(int(tpe))
          case 8 | 9 =>
            // An encrypted column
            throw Unsupported
          case _ =>
            skip(tpe, 0)
      }
      if chunk == null then
        throw Unsupported
      if filePath.isEmpty && offsetIndexOffset.isEmpty && offsetIndexLength.isEmpty &&
        columnIndexOffset.isEmpty && columnIndexLength.isEmpty
      then
        chunk
      else
        chunk.copy(
          filePath = filePath,
          offsetIndexOffset = offsetIndexOffset,
          offsetIndexLength = offsetIndexLength,
          columnIndexOffset = columnIndexOffset,
          columnIndexLength = columnIndexLength
        )

    end columnChunk

    private def columnMetaData(index: Int): ColumnChunkMeta =
      // The required fields read, a bit each
      var found                          = 0
      var physicalType                   = PhysicalType.BOOLEAN
      var codec                          = CompressionCodec.UNCOMPRESSED
      var encodingList: Seq[Encoding]    = Nil
      var path: Seq[String]              = Nil
      var numValues                      = 0L
      var uncompressedSize               = 0L
      var compressedSize                 = 0L
      var dataPageOffset                 = 0L
      var dictionaryOffset: Option[Long] = None
      var stats: Option[Statistics]      = None
      var bloomOffset: Option[Long]      = None
      var bloomLength: Option[Int]       = None
      struct { (id, tpe) =>
        if id > 0 && id < 32 then
          found |= 1 << id
        id match
          case 1 =>
            physicalType = known(physicalTypes, int(tpe))
          case 2 =>
            encodingList =
              encodingLists(index).read(this, tpe) {
                Vector
                  .fill(listOf(tpe, TI32))(zigzag().toInt)
                  .flatMap(i => encodings.lift(i).flatten)
              }
          case 3 =>
            path = paths(index).read(this, tpe)(Vector.fill(listOf(tpe, TBinary))(string(TBinary)))
          case 4 =>
            codec = known(codecs, int(tpe))
          case 5 =>
            numValues = long(tpe)
          case 6 =>
            uncompressedSize = long(tpe)
          case 7 =>
            compressedSize = long(tpe)
          case 9 =>
            dataPageOffset = long(tpe)
          case 11 =>
            dictionaryOffset = Some(long(tpe))
          case 12 =>
            expect(tpe, TStruct)
            stats = Some(statistics())
          case 14 =>
            bloomOffset = Some(long(tpe))
          case 15 =>
            bloomLength = Some(int(tpe))
          case _ =>
            skip(tpe, 0)
        end match
      }
      if (found & RequiredColumnFields) != RequiredColumnFields then
        throw Unsupported
      ColumnChunkMeta(
        path = path,
        physicalType = physicalType,
        encodings = encodingList,
        codec = codec,
        numValues = numValues,
        totalUncompressedSize = uncompressedSize,
        totalCompressedSize = compressedSize,
        dataPageOffset = dataPageOffset,
        dictionaryPageOffset = dictionaryOffset,
        statistics = stats,
        offsetIndexOffset = None,
        offsetIndexLength = None,
        columnIndexOffset = None,
        columnIndexLength = None,
        bloomFilterOffset = bloomOffset,
        bloomFilterLength = bloomLength,
        filePath = None,
        isEncrypted = false
      )

    end columnMetaData

    private def known[A](values: Array[Option[A]], id: Int): A = values
      .lift(id)
      .flatten
      .getOrElse(throw Unsupported)

    private def statistics(): Statistics =
      var legacyMax: Option[Array[Byte]] = None
      var legacyMin: Option[Array[Byte]] = None
      var max: Option[Array[Byte]]       = None
      var min: Option[Array[Byte]]       = None
      var nullCount: Option[Long]        = None
      var distinctCount: Option[Long]    = None
      var isMaxExact: Option[Boolean]    = None
      var isMinExact: Option[Boolean]    = None
      struct { (id, tpe) =>
        id match
          case 1 =>
            legacyMax = Some(binary(tpe))
          case 2 =>
            legacyMin = Some(binary(tpe))
          case 3 =>
            nullCount = Some(long(tpe))
          case 4 =>
            distinctCount = Some(long(tpe))
          case 5 =>
            max = Some(binary(tpe))
          case 6 =>
            min = Some(binary(tpe))
          case 7 =>
            isMaxExact = Some(bool(tpe))
          case 8 =>
            isMinExact = Some(bool(tpe))
          case _ =>
            skip(tpe, 0)
      }
      // The deprecated fields, whose order isn't defined for strings, only when both others are absent
      val legacy = max.isEmpty && min.isEmpty
      Statistics(
        min =
          if legacy then
            legacyMin
          else
            min
        ,
        max =
          if legacy then
            legacyMax
          else
            max
        ,
        nullCount = nullCount,
        distinctCount = distinctCount,
        isMinExact = isMinExact,
        isMaxExact = isMaxExact,
        isLegacyMinMax = legacy
      )

    end statistics

  end Reader

end ParquetFooterReader

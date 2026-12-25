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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ObjectDatabases
import wvlet.uni.io.CRC32
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/** Checks of L-Store data files against their catalog entries */
object LogFiles:
  /** The CRC32 of a data file's bytes, as its entry records it */
  def checksum(bytes: Array[Byte]): Long = Integer.toUnsignedLong(
    CRC32.compute(bytes, 0, bytes.length)
  )

  /**
    * A stream that passes bytes to `out` through a buffer of `bufferSize` bytes and keeps their
    * CRC32 and count, combining one CRC per buffer rather than per small write. Closing it closes
    * `out` once
    */
  class ChecksumStream(out: java.io.OutputStream, bufferSize: Int = 1 << 20)
      extends java.io.OutputStream:
    private val buf    = new Array[Byte](bufferSize)
    private var filled = 0
    private var crc    = 0L
    private var count  = 0L
    private var closed = false

    /** The CRC32 of the bytes written so far, as [[checksum]] of them would give */
    def checksum: Long =
      drain()
      crc

    /** The number of bytes written so far */
    def size: Long = count + filled

    // The last writes, latest first: a Parquet writer ends with the footer, then its length and magic
    private var last = List.empty[Array[Byte]]

    /** The Parquet footer that the bytes written end with; None when they end otherwise */
    def footer: Option[Array[Byte]] =
      last match
        case tail :: footer :: _
            if tail.length == 8 && String(tail, 4, 4, "US-ASCII") == "PAR1" &&
              java.nio.ByteBuffer.wrap(tail).order(java.nio.ByteOrder.LITTLE_ENDIAN).getInt ==
              footer.length =>
          Some(footer)
        case _ =>
          None

    override def write(b: Int): Unit =
      last = Nil
      if filled == buf.length then
        drain()
      buf(filled) = b.toByte
      filled += 1

    override def write(b: Array[Byte], off: Int, len: Int): Unit =
      last =
        if off == 0 && len == b.length then
          b :: last.take(1)
        else
          Nil
      if len >= buf.length then
        drain()
        pass(b, off, len)
      else
        if filled + len > buf.length then
          drain()
        System.arraycopy(b, off, buf, filled, len)
        filled += len

    private def pass(b: Array[Byte], off: Int, len: Int): Unit =
      if len > 0 then
        out.write(b, off, len)
        crc = combine(crc, Integer.toUnsignedLong(CRC32.compute(b, off, len)), len)
        count += len

    private def drain(): Unit =
      pass(buf, 0, filled)
      filled = 0

    override def flush(): Unit =
      drain()
      out.flush()

    override def close(): Unit =
      if !closed then
        closed = true
        drain()
        out.close()

  end ChecksumStream

  /**
    * The CRC32 and size of the bytes `chunks` yields in order, holding one chunk at a time: equal
    * to [[checksum]] of their concatenation
    */
  def checksumOf(chunks: Iterator[Array[Byte]]): (Long, Long) =
    var crc  = 0L
    var size = 0L
    chunks.foreach { c =>
      crc = combine(crc, checksum(c), c.length)
      size += c.length
    }
    (crc, size)

  /**
    * The CRC32 of bytes A followed by bytes B, from the CRC32 `a` of A, `b` of B, and B's length
    * (zlib's `crc32_combine`): appends `lengthB` zero bytes to `a` by squaring the operator of one
    * zero bit
    */
  def combine(a: Long, b: Long, lengthB: Long): Long =
    if lengthB <= 0 then
      a
    else
      def times(mat: Array[Long], vec0: Long): Long =
        var sum = 0L
        var vec = vec0
        var i   = 0
        while vec != 0 do
          if (vec & 1) != 0 then
            sum ^= mat(i)
          vec >>>= 1
          i += 1
        sum
      def square(sq: Array[Long], mat: Array[Long]): Unit =
        var n = 0
        while n < 32 do
          sq(n) = times(mat, mat(n))
          n += 1
      val odd  = Array.ofDim[Long](32)
      val even = Array.ofDim[Long](32)
      // The operator of one zero bit
      odd(0) = 0xedb88320L
      var row = 1L
      var n   = 1
      while n < 32 do
        odd(n) = row
        row <<= 1
        n += 1
      square(even, odd)
      square(odd, even)
      var crc  = a
      var len  = lengthB
      var done = false
      while !done do
        square(even, odd)
        if (len & 1) != 0 then
          crc = times(even, crc)
        len >>= 1
        if len == 0 then
          done = true
        else
          square(odd, even)
          if (len & 1) != 0 then
            crc = times(odd, crc)
          len >>= 1
          done = len == 0
      crc ^ b

  /**
    * Why the file at absolute path `path` doesn't match its entry `f` by existence and size, or
    * None when it does. An entry without a size (0) only needs the file to exist
    */
  def sizeMismatch(path: String, f: DataFile): Option[String] =
    val size: Option[Long] =
      ObjectDatabases.storeOf(path) match
        case Some((store, uri)) =>
          store.head(uri).map(_.size)
        case None =>
          val p = IOPath.parse(path)
          Option.when(FileSystem.exists(p))(FileSystem.info(p).size)
    size match
      case None =>
        Some(s"data file ${f.path} is missing")
      case Some(size) =>
        Option.when(f.bytes > 0 && size != f.bytes)(
          s"data file ${f.path} is ${size} bytes, but its catalog entry records ${f.bytes}: " +
            "it was truncated or replaced"
        )

  /**
    * Fails with CORRUPTED_DATA_FILE when a file of `files` (absolute paths) of table `table` is
    * missing or its size differs from its entry; one stat per file (a HEAD on an object store, sent
    * in parallel), before any footer is read
    */
  def checkSizes(table: String, files: Seq[DataFile]): Unit =
    // A file outside the database is checked when it is read
    val stored   = files.filterNot(_.isExternal)
    val isRemote = stored.exists(f => ObjectDatabases.contains(f.path))
    // A file that opens without a request fails the same way when a read finds it damaged
    val fs =
      if isRemote then
        LogDataFiles.know(stored).toIndexedSeq
      else
        stored.toIndexedSeq
    val mismatches =
      if isRemote then
        LogCatalog.parallelCalls(fs.size)(i => sizeMismatch(fs(i).path, fs(i))).iterator.flatten
      else
        fs.iterator.flatMap(f => sizeMismatch(f.path, f))
    mismatches
      .nextOption()
      .foreach { why =>
        throw corrupted(s"Table ${table}: ${why}")
      }
    if isRemote then
      LogDataFiles.knowSizes(fs)

  private[lstore] def corrupted(why: String): WvletLangException = StatusCode
    .CORRUPTED_DATA_FILE
    .newException(why)

end LogFiles

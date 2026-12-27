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

import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogFrame
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.io.CRC32

import java.util.Arrays

/**
  * A chunk of a vector segment: where its bytes are, and what they hold
  *
  * @param headBytes
  *   the size of the part that says where the others are, whose CRC32 is `headChecksum`
  * @param dimension
  *   the length of the vectors in its clusters and of its last rows, 0 when it has neither
  */
case class VectorChunkInfo(
    offset: Long,
    headBytes: Int,
    headChecksum: Int,
    rows: Int,
    dimension: Int,
    clusters: Int
)

/**
  * The vector index of one data file: its rows in clusters of near vectors, each with a code of one
  * bit per dimension, which estimates a distance, and a vector of 8 bits per dimension, which
  * estimates it better. The rows are cut into chunks, each with clusters of its own
  */
class VectorSegment private (
    storage: LogStorage,
    val path: String,
    val settings: VectorIndexSettings,
    infos: IndexedSeq[VectorChunkInfo]
):
  /** The chunks in the order of their rows */
  val chunks: IndexedSeq[VectorChunk] =
    val starts = infos.scanLeft(0L)(_ + _.rows)
    infos.zip(starts).map((info, first) => VectorChunk(storage, path, settings, info, first))

  /** The number of rows of the data file */
  def rowCount: Long = infos.map(_.rows.toLong).sum

  /** The most memory that the chunks keep once their heads are read, in bytes */
  def retainedBytes: Long = infos.map(c => 1024L + 2L * c.headBytes + 16L * c.clusters).sum

  /** Reads every byte, and throws when one isn't as it was written */
  def verify(): Unit = chunks.foreach(_.verify())

object VectorSegment:
  /** The version of the files this build writes, which their names hold */
  final val FormatVersion = 1

  /** A longer vector isn't in a cluster. A sum of this many products of two bytes is an Int */
  final val MaxDimension = 1 << 16

  /** A chunk ends after this many rows, or once its 8-bit vectors may take this many bytes */
  final val MaxChunkRows  = 1 << 20
  final val MaxChunkBytes = 1 << 28

  /** What each row takes in its cluster, beside its code */
  private[index] final val RowBytes = 20

  /** The 64-bit words of a code */
  private[index] def words(dimension: Int): Int = (dimension + 63) / 64

  private[index] def maxRows(dimension: Int): Int =
    if dimension == 0 then
      MaxChunkRows
    else
      math.min(MaxChunkRows, MaxChunkBytes / dimension)

  private val magic       = "WVVI".getBytes("US-ASCII")
  private val TrailerSize = 8
  private val TailBytes   = 1 << 12

  /** An encoded chunk, whose place in its segment isn't known yet */
  class EncodedChunk private[index] (
      private[index] val info: VectorChunkInfo,
      private[index] val parts: () => Iterator[Array[Byte]]
  ):
    def rowCount: Int = info.rows

  /** Writes the segment with the chunks of a data file, in the order of its rows */
  def write(storage: LogStorage, path: String, settings: VectorIndexSettings)(
      chunks: Iterator[EncodedChunk]
  ): Unit =
    storage.putStream(path) { out =>
      val infos  = IndexedSeq.newBuilder[VectorChunkInfo]
      var offset = magic.length.toLong
      out.write(magic)
      chunks.foreach { c =>
        infos += c.info.copy(offset = offset)
        c.parts()
          .foreach { p =>
            out.write(p)
            offset += p.length
          }
      }
      out.write(footer(settings, infos.result()))
    }

  private[index] def footer(
      settings: VectorIndexSettings,
      chunks: IndexedSeq[VectorChunkInfo]
  ): Array[Byte] =
    val body =
      LogFrame.encode(magic) { p =>
        LogBatchCodec.packValue(
          p,
          ArrayValue(
            Seq(
              LongValue(FormatVersion),
              StringValue(settings.metric.name),
              LongValue(settings.columnId),
              ArrayValue(
                chunks.map(c =>
                  ArrayValue(
                    Seq(
                      LongValue(c.offset),
                      LongValue(c.headBytes),
                      LongValue(Integer.toUnsignedLong(c.headChecksum)),
                      LongValue(c.rows),
                      LongValue(c.dimension),
                      LongValue(c.clusters)
                    )
                  )
                )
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
  def open(
      storage: LogStorage,
      path: String,
      settings: VectorIndexSettings
  ): Option[VectorSegment] = read(storage, path).map { segment =>
    if segment.settings != settings then
      throw corrupted(s"${path} has other settings than its name")
    segment
  }

  /** The segment at `path`, with the settings that it says it has */
  def read(storage: LogStorage, path: String): Option[VectorSegment] =
    for
      size <- storage.info(path).map(_.size)
      tail <- storage.readRange(path, math.max(0, size - TailBytes), math.min(size, TailBytes))
    yield
      if size < magic.length + TrailerSize || tail.length != math.min(size, TailBytes) then
        throw corrupted(s"${path} is too short")
      val length = ByteReader(tail, tail.length - TrailerSize).fixed(4)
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
      if chunks.exists(c =>
          c.offset < 0 || c.offset > size - c.headBytes || c.clusters > c.headBytes / 8
        )
      then
        throw corrupted(s"${path} has a chunk outside of its file")
      VectorSegment(storage, path, settings, chunks)

  private def decode(
      path: String,
      footer: Array[Byte]
  ): (VectorIndexSettings, IndexedSeq[VectorChunkInfo]) =
    def malformed        = corrupted(s"${path} has a malformed footer")
    def int(v: LogValue) =
      v match
        case LongValue(n) if n >= 0 && n <= Int.MaxValue =>
          n.toInt
        case _ =>
          throw malformed
    LogFrame.decode(magic, "vector index", footer)(LogBatchCodec.unpackValue) match
      case ArrayValue(
            Seq(LongValue(FormatVersion), StringValue(name), columnId, ArrayValue(chunks))
          ) =>
        val metric = VectorMetric.of(name).getOrElse(throw malformed)
        val infos  = chunks.map {
          case ArrayValue(
                Seq(LongValue(offset), headBytes, LongValue(checksum), rows, dimension, clusters)
              ) =>
            val c = VectorChunkInfo(
              offset,
              int(headBytes),
              checksum.toInt,
              int(rows),
              int(dimension),
              int(clusters)
            )
            if c.dimension > MaxDimension || c.rows > maxRows(c.dimension) || c.clusters > c.rows ||
              c.dimension == 0 && c.clusters > 0
            then
              throw malformed
            c
          case _ =>
            throw malformed
        }
        (VectorIndexSettings(int(columnId), metric), infos.toIndexedSeq)
      case _ =>
        throw corrupted(s"${path} has a footer that this build can't read")

  end decode

end VectorSegment

/**
  * One chunk of a segment. It reads its head when that is first needed, and keeps it. Safe to use
  * from several threads. Its rows are numbered from 0
  *
  * @param firstRow
  *   the row of the data file that is row 0 of the chunk
  */
class VectorChunk private[index] (
    storage: LogStorage,
    path: String,
    settings: VectorIndexSettings,
    info: VectorChunkInfo,
    val firstRow: Long
):
  import VectorSegment.*

  def rowCount: Int     = info.rows
  def dimension: Int    = info.dimension
  def clusterCount: Int = info.clusters

  private val codeWords = words(dimension)

  private class Head(
      val exactRows: Array[Int],
      val lastRows: Array[Int],
      // The first position of each cluster's rows among all rows in clusters, and their number
      val starts: Array[Int],
      val checksums: Array[Int],
      val centroids: Array[Float]
  )

  private lazy val head: Head =
    val bytes = read(info.offset, info.headBytes)
    if CRC32.compute(bytes) != info.headChecksum then
      throw corrupted(s"${path} has a wrong checksum")
    val in     = ByteReader(bytes)
    def rows() =
      val n = in.varint()
      if n < 0 || n > bytes.length - in.at then
        throw corrupted(s"${path} has a head of ${n} rows in ${bytes.length} bytes")
      val out = new Array[Int](n)
      var row = -1
      var i   = 0
      while i < out.length do
        row += in.varint() + 1
        out(i) = row
        i += 1
      out
    val exact     = rows()
    val last      = rows()
    val starts    = new Array[Int](clusterCount + 1)
    val checksums = new Array[Int](clusterCount)
    var c         = 0
    while c < clusterCount do
      starts(c + 1) = starts(c) + in.fixed(4)
      if starts(c + 1) < starts(c) || starts(c + 1) > rowCount then
        throw corrupted(s"${path} has a cluster outside of its rows")
      checksums(c) = in.fixed(4)
      c += 1
    val centroids = in.floats(clusterCount * dimension)
    Head(exact, last, starts, checksums, centroids)

  end head

  private def read(offset: Long, length: Int): Array[Byte] =
    val bytes = storage
      .readRange(path, offset, length)
      .getOrElse(throw corrupted(s"${path} is gone"))
    if bytes.length != length then
      throw corrupted(s"${path} is too short")
    bytes

  /**
    * Rows in no cluster that a search must rank by their stored vectors whatever it visits: those
    * of another length, for which a scan fails, and those out of the range of floats
    */
  def exactRows: Array[Int] = head.exactRows

  /**
    * Rows in no cluster that rank after all others by the metric, so that they matter only to a
    * search that visits every cluster
    */
  def lastRows: Array[Int] = head.lastRows

  /** The number of rows in a cluster */
  def clusterSize(c: Int): Int = head.starts(c + 1) - head.starts(c)

  /** How near the center of a cluster is to the query; a higher score is nearer */
  def centroidScore(c: Int, query: VectorQuery): Double =
    val from = c * dimension
    if settings.metric == VectorMetric.Euclidean then
      -VectorMath.squaredDistance(head.centroids, from, query.rotated)
    else
      VectorMath.dot(head.centroids, from, query.rotated)

  private def blockBytes(rows: Int): Long = rows * (RowBytes + 8L * codeWords)

  /** Reads the codes of a cluster */
  def cluster(c: Int): VectorCluster =
    val start = head.starts(c)
    val n     = clusterSize(c)
    val bytes = read(info.offset + info.headBytes + blockBytes(start), blockBytes(n).toInt)
    if CRC32.compute(bytes) != head.checksums(c) then
      throw corrupted(s"${path} has a wrong checksum")
    val in = ByteReader(bytes)
    VectorCluster(
      this,
      start,
      rows = in.ints(n),
      offsets = in.floats(n),
      factors = in.floats(n),
      scales = in.floats(n),
      checksums = in.ints(n),
      codes = in.longs(n * codeWords),
      centroid = Arrays.copyOfRange(head.centroids, c * dimension, (c + 1) * dimension)
    )

  private def vectorsAt: Long = info.offset + info.headBytes + blockBytes(head.starts(clusterCount))

  /** The 8-bit vector at a position among all rows in clusters */
  private[index] def vector(position: Int, checksum: Int): Array[Byte] =
    val bytes = read(vectorsAt + position.toLong * dimension, dimension)
    if CRC32.compute(bytes) != checksum then
      throw corrupted(s"${path} has a wrong checksum")
    bytes

  private[index] def verify(): Unit =
    val seen                = new Array[Boolean](rowCount)
    def see(row: Int): Unit =
      if row < 0 || row >= rowCount || seen(row) then
        throw corrupted(s"${path} has a wrong row")
      seen(row) = true
    exactRows.foreach(see)
    lastRows.foreach(see)
    (0 until clusterCount).foreach { c =>
      val cs = cluster(c)
      cs.rows.foreach(see)
      if cs.size > 0 then
        val bytes = read(vectorsAt + cs.start.toLong * dimension, cs.size * dimension)
        var i     = 0
        while i < cs.size do
          if CRC32.compute(bytes, i * dimension, dimension) != cs.checksums(i) then
            throw corrupted(s"${path} has a wrong checksum")
          i += 1
    }

end VectorChunk

/**
  * The rows of a cluster with their codes
  *
  * @param start
  *   the position of the first row among all rows in clusters
  * @param offsets
  *   the part of each row's score that doesn't depend on the query
  * @param factors
  *   what turns the product of a code and the query into an estimate
  * @param scales
  *   what one step of each row's 8-bit vector stands for
  */
class VectorCluster private[index] (
    chunk: VectorChunk,
    private[index] val start: Int,
    val rows: Array[Int],
    offsets: Array[Float],
    factors: Array[Float],
    scales: Array[Float],
    private[index] val checksums: Array[Int],
    codes: Array[Long],
    centroid: Array[Float]
):
  def size: Int = rows.length

  /** The memory it takes, in bytes */
  def retainedBytes: Long =
    128L + size * VectorSegment.RowBytes.toLong + 8L * codes.length + 4L * centroid.length

  private val words = VectorSegment.words(chunk.dimension)

  /**
    * Calls `found` with the index and the estimated score of each row that `keeps` accepts by its
    * number in the chunk
    */
  def estimate(query: VectorQuery, keeps: Int => Boolean)(found: (Int, Double) => Unit): Unit =
    val d    = chunk.dimension
    val q    = query.rotated
    val isL2 = query.metric == VectorMetric.Euclidean
    // The query from the center, in 4 bits per dimension, as one plane per bit
    val planes  = new Array[Long](4 * words)
    var low     = Double.MaxValue
    var high    = -Double.MaxValue
    var sum     = 0.0
    var squares = 0.0
    var product = 0.0
    var j       = 0
    while j < d do
      val c = centroid(j).toDouble
      val x = q(j) - c
      sum += x
      squares += x * x
      product += q(j) * c
      if x < low then
        low = x
      if x > high then
        high = x
      j += 1
    val step = (high - low) / 15
    if step > 0 then
      j = 0
      while j < d do
        val v    = math.min(15, ((q(j) - centroid(j).toDouble - low) / step + 0.5).toInt).toLong
        val word = j >> 6
        val bit  = j & 63
        planes(word) |= (v & 1) << bit
        planes(words + word) |= ((v >> 1) & 1) << bit
        planes(2 * words + word) |= ((v >> 2) & 1) << bit
        planes(3 * words + word) |= ((v >> 3) & 1) << bit
        j += 1
    var i = 0
    while i < size do
      if keeps(rows(i)) then
        val at   = i * words
        var ones = 0
        var s0   = 0
        var s1   = 0
        var s2   = 0
        var s3   = 0
        var w    = 0
        while w < words do
          val x = codes(at + w)
          ones += java.lang.Long.bitCount(x)
          s0 += java.lang.Long.bitCount(x & planes(w))
          s1 += java.lang.Long.bitCount(x & planes(words + w))
          s2 += java.lang.Long.bitCount(x & planes(2 * words + w))
          s3 += java.lang.Long.bitCount(x & planes(3 * words + w))
          w += 1
        // The query's numbers where the row's sign is +, less those where it is -
        val signed =
          2 *
            (low * ones + step * (s0 + 2 * s1 + 4 * s2 + 8 * s3)) - sum
        val estimate = signed * factors(i)
        found(
          i,
          if isL2 then
            2 * estimate - offsets(i) - squares
          else
            product + offsets(i) + estimate
        )
      i += 1
    end while

  end estimate

  /** A closer estimate of the score of row `i`, from its 8-bit vector, which this reads */
  def score(query: VectorQuery, i: Int): Double =
    val v = chunk.vector(start + i, checksums(i))
    if query.metric == VectorMetric.Euclidean then
      -VectorMath.squaredDistance(v, scales(i), query.rotated)
    else
      VectorMath.dot(v, scales(i), query.rotated)

end VectorCluster

private[index] object VectorMath:
  def dot(a: Array[Float], from: Int, b: Array[Double]): Double =
    var s = 0.0
    var i = 0
    while i < b.length do
      s += a(from + i) * b(i)
      i += 1
    s

  def squaredDistance(a: Array[Float], from: Int, b: Array[Double]): Double =
    var s = 0.0
    var i = 0
    while i < b.length do
      val d = a(from + i) - b(i)
      s += d * d
      i += 1
    s

  def dot(a: Array[Byte], scale: Double, b: Array[Double]): Double =
    var s = 0.0
    var i = 0
    while i < b.length do
      s += a(i) * b(i)
      i += 1
    s * scale

  def squaredDistance(a: Array[Byte], scale: Double, b: Array[Double]): Double =
    var s = 0.0
    var i = 0
    while i < b.length do
      val d = a(i) * scale - b(i)
      s += d * d
      i += 1
    s

  /** The product of two vectors of bytes that start at `af` and `bf` */
  def dot(a: Array[Byte], af: Int, b: Array[Byte], bf: Int, n: Int): Int =
    var s = 0
    var i = 0
    while i < n do
      s += a(af + i) * b(bf + i)
      i += 1
    s

end VectorMath

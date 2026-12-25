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

import wvlet.uni.io.CRC32

import java.util.Arrays
import scala.collection.mutable

/**
  * Encodes the vectors of a data file as chunks of a [[VectorSegment]]. It holds 8 bits per
  * dimension of the rows of one chunk. The chunks depend only on the rows and the settings, not on
  * how the rows come in batches or on the number of threads
  *
  * @param parallel
  *   calls a function with 0 until n, maybe on several threads, and returns when all calls did
  */
class VectorChunkBuilder(settings: VectorIndexSettings, parallel: (Int, Int => Unit) => Unit):
  import VectorChunkBuilder.*
  import VectorSegment.*

  // Rows that follow each other in a chunk: their 8-bit vectors, one after the other
  private class Part(val rows: Int, val dimension: Int):
    val vectors = new Array[Byte](rows * dimension)
    val scales  = new Array[Float](rows)
    val kinds   = new Array[Byte](rows)

  private val parts     = mutable.ArrayBuffer.empty[Part]
  private var rows      = 0
  private var dimension = 0

  /**
    * Adds the next `count` rows, and returns the chunks that they end
    *
    * @param vectorOf
    *   gives the vector of a row of the batch, on any thread: null for NULL, and an empty one for a
    *   list with a NULL element
    */
  def add(count: Int, vectorOf: Int => Array[Double]): Seq[EncodedChunk] =
    val done = Seq.newBuilder[EncodedChunk]
    var from = 0

    def addPart(until: Int): Unit =
      val first = from
      val n     = until - first
      val part  = Part(n, dimension)
      inBlocks(n)(i => encodeRow(vectorOf(first + i), part, i))
      parts += part
      rows += n
      from = until

    while from < count do
      if dimension > 0 then
        addPart(math.min(count, from + maxRows(dimension) - rows))
      else
        // The first vector gives the dimension, and the rows before it end no chunk by their bytes
        val end   = math.min(count, from + MaxChunkRows - rows)
        val first = Iterator
          .range(from, end)
          .find { i =>
            val v = vectorOf(i)
            v != null && v.nonEmpty && v.length <= MaxDimension
          }
          .getOrElse(end)
        if first > from then
          addPart(first)
        else
          val d = vectorOf(from).length
          if rows >= maxRows(d) then
            done += endChunk()
          dimension = d
      if rows >= maxRows(dimension) then
        done += endChunk()
    done.result()

  end add

  /** The chunk of the rows left, if any */
  def finish(): Option[EncodedChunk] = Option.when(rows > 0)(endChunk())

  private def encodeRow(v: Array[Double], part: Part, i: Int): Unit =
    if v != null then
      part.kinds(i) = Exact
      if v.length == part.dimension && part.dimension > 0 then
        VectorValues.prepared(v, settings.metric) match
          case Some(x) =>
            part.kinds(i) = Ranked
            part.scales(i) = toBytes(x, 0, part.dimension, part.vectors, i * part.dimension)
          case None if VectorValues.ranksLast(v, settings.metric) =>
            part.kinds(i) = Last
          case None =>
            ()

  private def endChunk(): EncodedChunk =
    val chunk = encode(parts.toArray, rows, dimension)
    parts.clear()
    rows = 0
    dimension = 0
    chunk

  private def encode(parts: Array[Part], rows: Int, dimension: Int): EncodedChunk =
    val exact = Array.newBuilder[Int]
    val last  = Array.newBuilder[Int]
    // The ranked rows: their number in the chunk, and where their vectors are
    val rowOf  = Array.newBuilder[Int]
    val partOf = Array.newBuilder[Int]
    var first  = 0
    val starts = parts.map { p =>
      val s = first
      first += p.rows
      s
    }
    parts
      .indices
      .foreach { p =>
        var i = 0
        while i < parts(p).rows do
          val row = starts(p) + i
          parts(p).kinds(i) match
            case Ranked =>
              rowOf += row
              partOf += p
            case Exact =>
              exact += row
            case Last =>
              last += row
            case _ =>
              ()
          i += 1
      }
    val vectors = Vectors(dimension, parts, starts, rowOf.result(), partOf.result())
    val head    = ByteSink()
    writeRows(head, exact.result())
    writeRows(head, last.result())
    val (blocks, order) =
      if vectors.size == 0 then
        (Array.empty[Array[Byte]], Array.emptyIntArray)
      else
        encodeClusters(vectors, head)
    val headBytes = Arrays.copyOf(head.bytes, head.size)
    val info      = VectorChunkInfo(
      offset = 0,
      headBytes.length,
      CRC32.compute(headBytes),
      rows,
      if blocks.isEmpty then
        0
      else
        dimension
      ,
      blocks.length
    )
    EncodedChunk(
      info,
      () =>
        Iterator(headBytes) ++ blocks.iterator ++
          order
            .iterator
            .grouped(BlockRows)
            .map { is =>
              val out = new Array[Byte](is.size * dimension)
              is.iterator
                .zipWithIndex
                .foreach((i, at) =>
                  System.arraycopy(vectors.bytes(i), vectors.at(i), out, at * dimension, dimension)
                )
              out
            }
    )

  end encode

  private def writeRows(out: ByteSink, rows: Array[Int]): Unit =
    out.varint(rows.length)
    var last = -1
    rows.foreach { r =>
      out.varint(r - last - 1)
      last = r
    }

  // Adds the clusters to the head, and returns their blocks and the order of the 8-bit vectors
  private def encodeClusters(vectors: Vectors, head: ByteSink): (Array[Array[Byte]], Array[Int]) =
    val d         = vectors.dimension
    val n         = vectors.size
    val count     = math.max(1, math.sqrt(n.toDouble).round.toInt)
    val centroids = train(vectors, count)
    val nearest   = new Array[Int](n)
    val centers   = Centers(centroids, count, d)
    inBlocks(n)(i => nearest(i) = centers.nearest(vectors, i))
    val starts = new Array[Int](count + 1)
    nearest.foreach(c => starts(c + 1) += 1)
    (0 until count).foreach(c => starts(c + 1) += starts(c))
    val order = new Array[Int](n)
    val next  = starts.clone()
    var i     = 0
    while i < n do
      order(next(nearest(i))) = i
      next(nearest(i)) += 1
      i += 1
    val blocks = new Array[Array[Byte]](count)
    parallel(
      count,
      c => blocks(c) = encodeCluster(vectors, order, starts(c), starts(c + 1), centroids, c * d)
    )
    (0 until count).foreach { c =>
      head.fixed(starts(c + 1) - starts(c), 4)
      head.fixed(CRC32.compute(blocks(c)), 4)
    }
    centroids.foreach(head.float)
    (blocks, order)

  end encodeClusters

  private def encodeCluster(
      vectors: Vectors,
      order: Array[Int],
      from: Int,
      until: Int,
      centroids: Array[Float],
      center: Int
  ): Array[Byte] =
    val d       = vectors.dimension
    val n       = until - from
    val offsets = new Array[Float](n)
    val factors = new Array[Float](n)
    val codes   = new Array[Long](n * words(d))
    val out     = ByteSink(n * (RowBytes + 8 * words(d)))
    var i       = 0
    while i < n do
      val v       = order(from + i)
      val bytes   = vectors.bytes(v)
      val at      = vectors.at(v)
      val scale   = vectors.scale(v).toDouble
      val code    = i * words(d)
      var squares = 0.0
      var sum     = 0.0
      var product = 0.0
      var j       = 0
      while j < d do
        val c = centroids(center + j).toDouble
        val x = bytes(at + j) * scale - c
        squares += x * x
        product += x * c
        sum += math.abs(x)
        if x > 0 then
          codes(code + (j >> 6)) |= 1L << (j & 63)
        j += 1
      offsets(i) =
        (
          if settings.metric == VectorMetric.Euclidean then
            squares
          else
            product
        ).toFloat
      factors(i) =
        if sum == 0 then
          0
        else
          (squares / sum).toFloat
      out.fixed(vectors.row(v), 4)
      i += 1
    end while
    offsets.foreach(out.float)
    factors.foreach(out.float)
    i = from
    while i < until do
      out.float(vectors.scale(order(i)))
      i += 1
    i = from
    while i < until do
      out.fixed(CRC32.compute(vectors.bytes(order(i)), vectors.at(order(i)), d), 4)
      i += 1
    codes.foreach { w =>
      out.fixed(w.toInt, 4)
      out.fixed((w >>> 32).toInt, 4)
    }
    Arrays.copyOf(out.bytes, out.size)

  end encodeCluster

  /** The centers of `count` clusters, by k-means over a sample of the vectors */
  private def train(vectors: Vectors, count: Int): Array[Float] =
    val d       = vectors.dimension
    val sampled = math.min(vectors.size.toLong, count.toLong * SampleRows).toInt
    val sample  = Array.tabulate(sampled)(i => (i.toLong * vectors.size / sampled).toInt)
    val centers = new Array[Float](count * d)

    def setCenter(c: Int, i: Int): Unit =
      val bytes = vectors.bytes(i)
      val at    = vectors.at(i)
      val scale = vectors.scale(i)
      var j     = 0
      while j < d do
        centers(c * d + j) = (bytes(at + j) * scale.toDouble).toFloat
        j += 1

    (0 until count).foreach(c => setCenter(c, sample((c.toLong * sampled / count).toInt)))
    if count > 1 then
      val nearest = new Array[Int](sampled)
      (0 until TrainingRounds).foreach { round =>
        val now = Centers(centers, count, d)
        inBlocks(sampled)(i => nearest(i) = now.nearest(vectors, sample(i)))
        val sums  = new Array[Double](count * d)
        val sizes = new Array[Int](count)
        var i     = 0
        while i < sampled do
          val c     = nearest(i)
          val bytes = vectors.bytes(sample(i))
          val at    = vectors.at(sample(i))
          val scale = vectors.scale(sample(i)).toDouble
          sizes(c) += 1
          var j = 0
          while j < d do
            sums(c * d + j) += bytes(at + j) * scale
            j += 1
          i += 1
        (0 until count).foreach { c =>
          var norm = sizes(c).toDouble
          if settings.metric == VectorMetric.Cosine then
            norm = 0
            var j = c * d
            while j < (c + 1) * d do
              norm += sums(j) * sums(j)
              j += 1
            norm = math.sqrt(norm)
          if sizes(c) == 0 || norm == 0 then
            // An empty cluster starts again from another vector
            setCenter(c, sample(((c * 7919L + round * 104729L) % sampled).toInt))
          else
            var j = c * d
            while j < (c + 1) * d do
              centers(j) = (sums(j) / norm).toFloat
              j += 1
        }
      }
    end if
    centers

  end train

  private def inBlocks(n: Int)(f: Int => Unit): Unit = parallel(
    (n + BlockRows - 1) / BlockRows,
    { b =>
      var i   = b * BlockRows
      val end = math.min(n, i + BlockRows)
      while i < end do
        f(i)
        i += 1
    }
  )

  /** The ranked vectors of a chunk, by their index among them */
  private class Vectors(
      val dimension: Int,
      parts: Array[Part],
      starts: Array[Int],
      rowOf: Array[Int],
      partOf: Array[Int]
  ):
    def size: Int                  = rowOf.length
    def row(i: Int): Int           = rowOf(i)
    def bytes(i: Int): Array[Byte] = parts(partOf(i)).vectors
    def at(i: Int): Int            = (rowOf(i) - starts(partOf(i))) * dimension
    def scale(i: Int): Float       = parts(partOf(i)).scales(rowOf(i) - starts(partOf(i)))

  /** Centers in 8 bits per dimension, to compare them with the vectors as integers */
  private class Centers(centers: Array[Float], count: Int, d: Int):
    private val bytes     = new Array[Byte](count * d)
    private val scales    = new Array[Double](count)
    private val halfNorms = new Array[Double](count)
    parallel(
      count,
      { c =>
        val v    = Array.tabulate(d)(j => centers(c * d + j).toDouble)
        var norm = 0.0
        v.foreach(x => norm += x * x)
        halfNorms(c) = norm / 2
        scales(c) = toBytes(v, 0, d, bytes, c * d).toDouble
      }
    )

    /** The center at the least distance: the largest product less half its squared norm */
    def nearest(vectors: Vectors, i: Int): Int =
      val v         = vectors.bytes(i)
      val at        = vectors.at(i)
      val scale     = vectors.scale(i).toDouble
      var best      = 0
      var bestScore = Double.NegativeInfinity
      var c         = 0
      while c < count do
        val s = VectorMath.dot(v, at, bytes, c * d, d) * scale * scales(c) - halfNorms(c)
        if s > bestScore then
          best = c
          bestScore = s
        c += 1
      best

  end Centers

end VectorChunkBuilder

object VectorChunkBuilder:
  private final val BlockRows = 256

  // The vectors that train one center, and how many times they do
  private final val SampleRows     = 64
  private final val TrainingRounds = 8

  // What a row is, 0 for NULL
  private final val Ranked: Byte = 1
  private final val Exact: Byte  = 2
  private final val Last: Byte   = 3

  /** Rounds `n` numbers to 8 bits each, and returns what one step stands for */
  private def toBytes(v: Array[Double], from: Int, n: Int, out: Array[Byte], at: Int): Float =
    var max = 0.0
    var i   = 0
    while i < n do
      max = math.max(max, math.abs(v(from + i)))
      i += 1
    val scale = (max / 127).toFloat
    if scale > 0 then
      val s = scale.toDouble
      i = 0
      while i < n do
        val x = math.floor(v(from + i) / s + 0.5)
        out(at + i) = math.max(-127.0, math.min(127.0, x)).toByte
        i += 1
    scale

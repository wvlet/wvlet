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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.util.Random

/** A segment holds each row once, and its estimates rank near vectors first */
class VectorSegmentTest extends UniTest:
  private val path = "indexes/t/a.x"

  private def serial(n: Int, f: Int => Unit): Unit = (0 until n).foreach(f)

  private def write(
      rows: IndexedSeq[Array[Double]],
      settings: VectorIndexSettings,
      storage: MemoryLogStorage = MemoryLogStorage(),
      batch: Int = 1000,
      parallel: (Int, Int => Unit) => Unit = serial
  ): MemoryLogStorage =
    val builder = VectorChunkBuilder(settings, parallel)
    val chunks  = rows.grouped(batch).flatMap(b => builder.add(b.size, b(_))).toSeq
    VectorSegment.write(storage, path, settings)((chunks ++ builder.finish()).iterator)
    storage

  private def segmentOf(
      rows: IndexedSeq[Array[Double]],
      settings: VectorIndexSettings
  ): VectorSegment = VectorSegment.open(write(rows, settings), path, settings).get

  private def settingsOf(metric: VectorMetric) = VectorIndexSettings(3, metric)

  // Vectors around a few centers, as embeddings are, of different lengths
  private def vectors(n: Int, d: Int, random: Random): IndexedSeq[Array[Double]] =
    val centers = IndexedSeq.fill(1 + n / 50)(Array.fill(d)(random.nextGaussian()))
    IndexedSeq.fill(n) {
      val c      = centers(random.nextInt(centers.size))
      val length = 0.5 + random.nextDouble()
      c.map(x => length * (x + 0.7 * random.nextGaussian()))
    }

  // As the engine measures them; a higher score is nearer
  private def score(a: Array[Double], b: Array[Double], metric: VectorMetric): Double =
    def sum(f: Int => Double): Double =
      var s = 0.0
      var i = 0
      while i < a.length do
        s += f(i)
        i += 1
      s
    metric match
      case VectorMetric.Cosine =>
        sum(i => a(i) * b(i)) / math.sqrt(sum(i => a(i) * a(i)) * sum(i => b(i) * b(i)))
      case VectorMetric.Euclidean =>
        -sum(i => (a(i) - b(i)) * (a(i) - b(i)))
      case VectorMetric.InnerProduct =>
        sum(i => a(i) * b(i))

  test("should keep lengths and distances when rotating") {
    val random = Random(1)
    Seq(1, 2, 3, 5, 8, 13, 100, 384, 768, 1000).foreach { d =>
      val rotation       = VectorRotation(d)
      val a              = Array.fill(d)(random.nextGaussian())
      val b              = Array.fill(d)(random.nextGaussian())
      val (before, norm) =
        (score(a, b, VectorMetric.Euclidean), score(a, a, VectorMetric.InnerProduct))
      rotation.rotate(a)
      rotation.rotate(b)
      math.abs(score(a, b, VectorMetric.Euclidean) - before) < 1e-9 * d shouldBe true
      math.abs(score(a, a, VectorMetric.InnerProduct) - norm) < 1e-9 * d shouldBe true
    }
  }

  test("should spread a single number over the dimensions when rotating") {
    Seq(64, 100, 384, 768, 1536).foreach { d =>
      Seq(0, d / 2, d - 1).foreach { i =>
        val v = new Array[Double](d)
        v(i) = 1
        VectorRotation(d).rotate(v)
        v.map(math.abs).max < 8 / math.sqrt(d) shouldBe true
      }
    }
  }

  test("should hold every row once") {
    val random = Random(2)
    VectorMetric
      .values
      .foreach { metric =>
        Seq(1 -> 1, 2 -> 3, 70 -> 5, 500 -> 64, 900 -> 65).foreach { (n, d) =>
          val rows = vectors(n, d, random).map(v =>
            if random.nextInt(10) == 0 then
              null
            else
              v
          )
          val segment = segmentOf(rows, settingsOf(metric))
          segment.verify()
          segment.rowCount shouldBe n.toLong
          val found = segment
            .chunks
            .flatMap(c => (0 until c.clusterCount).flatMap(i => c.cluster(i).rows.toSeq))
          found.sorted shouldBe rows.indices.filter(rows(_) != null)
          segment.chunks.flatMap(c => c.exactRows.toSeq ++ c.lastRows).isEmpty shouldBe true
        }
      }
  }

  test("should estimate scores") {
    val random = Random(3)
    val d      = 256
    val rows   = vectors(2000, d, random)
    VectorMetric
      .values
      .foreach { metric =>
        val segment = segmentOf(rows, settingsOf(metric))
        val chunk   = segment.chunks.head
        val target  = rows(random.nextInt(rows.size)).map(_ + 0.3 * random.nextGaussian())
        val query   = VectorQuery.of(target, metric).get
        // Cosine scores are of unit vectors, others of the vectors as they are
        val spread = rows.map(score(_, target, metric)).max - rows.map(score(_, target, metric)).min
        var bias   = 0.0
        var worst  = 0.0
        var worst8 = 0.0
        var count  = 0
        (0 until chunk.clusterCount).foreach { c =>
          val cluster = chunk.cluster(c)
          cluster.estimate(query, _ => true) { (i, estimate) =>
            val exact = score(rows(cluster.rows(i)), target, metric)
            bias += estimate - exact
            worst = math.max(worst, math.abs(estimate - exact))
            worst8 = math.max(worst8, math.abs(cluster.score(query, i) - exact))
            count += 1
          }
        }
        count shouldBe rows.size
        debug(
          s"${metric}: bias ${bias / count / spread}, worst ${worst / spread}, ${worst8 / spread}"
        )
        math.abs(bias / count) < 0.01 * spread shouldBe true
        worst < 0.25 * spread shouldBe true
        worst8 < 0.01 * spread shouldBe true
      }
  }

  test("should find most of the nearest rows in a part of the clusters") {
    val random = Random(4)
    val rows   = vectors(5000, 128, random)
    // Inner products need more clusters: a long vector can be near although its center isn't
    Seq(VectorMetric.Cosine -> 4, VectorMetric.Euclidean -> 4, VectorMetric.InnerProduct -> 2)
      .foreach { (metric, part) =>
        val chunk                     = segmentOf(rows, settingsOf(metric)).chunks.head
        def recall(part: Int): Double =
          val r     = Random(8)
          val found =
            Seq.fill(50) {
              val target     = rows(r.nextInt(rows.size)).map(_ + 0.2 * r.nextGaussian())
              val query      = VectorQuery.of(target, metric).get
              val candidates = (0 until chunk.clusterCount)
                .sortBy(c => -chunk.centroidScore(c, query))
                .take(chunk.clusterCount / part)
                .flatMap { c =>
                  val cluster = chunk.cluster(c)
                  val out     = Seq.newBuilder[(Double, VectorCluster, Int)]
                  cluster.estimate(query, _ => true)((i, s) => out += ((s, cluster, i)))
                  out.result()
                }
                .sortBy(-_._1)
                .take(100)
              val nearest = candidates
                .map((_, c, i) => c.score(query, i) -> c.rows(i))
                .sortBy(-_._1)
                .take(10)
                .map(_._2)
              val scores = rows.map(score(_, target, metric))
              nearest.intersect(rows.indices.sortBy(i => -scores(i)).take(10)).size / 10.0
            }
          found.sum / found.size
        debug(s"${metric}: ${Seq(10, 4, 2, 1).map(p => s"1/${p}: ${recall(p)}").mkString(", ")}")
        recall(part) >= 0.9 shouldBe true
      }
  }

  test("should skip rows that a filter rejects") {
    val rows    = vectors(300, 16, Random(5))
    val chunk   = segmentOf(rows, settingsOf(VectorMetric.Cosine)).chunks.head
    val query   = VectorQuery.of(rows.head, VectorMetric.Cosine).get
    val visited = Seq.newBuilder[Int]
    (0 until chunk.clusterCount).foreach { c =>
      val cluster = chunk.cluster(c)
      cluster.estimate(query, _ % 7 == 0)((i, _) => visited += cluster.rows(i))
    }
    visited.result().sorted shouldBe rows.indices.filter(_ % 7 == 0)
  }

  test("should set rows apart that no cluster can hold") {
    val zero     = Array(0.0, 0.0)
    val other    = Array(1.0, 2.0, 3.0)
    val withNull = Array.empty[Double]
    val infinite = Array(1.0, Double.PositiveInfinity)
    val nan      = Array(Double.NaN, 1.0)
    val huge     = Array(1e300, 1.0)
    val tiny     = Array(1e-300, 0.0)
    val rows = IndexedSeq(null, withNull, Array(1.0, 2.0), zero, other, infinite, nan, huge, tiny)
    def apart(m: VectorMetric) =
      val segment = segmentOf(rows, settingsOf(m))
      segment.verify()
      val c = segment.chunks.head
      c.dimension shouldBe 2
      (c.exactRows.toSeq, c.lastRows.toSeq)
    apart(VectorMetric.Cosine) shouldBe (Seq(1, 4), Seq(3, 5, 6))
    apart(VectorMetric.Euclidean) shouldBe (Seq(1, 4, 5, 6, 7), Nil)
    apart(VectorMetric.InnerProduct) shouldBe (Seq(1, 4, 5, 6, 7), Nil)
  }

  test("should know the length of vectors that are all zeros") {
    val rows  = IndexedSeq(null, Array(0.0, 0.0, 0.0), Array(0.0, 0.0), Array(0.0, 0.0, 0.0))
    val chunk = segmentOf(rows, settingsOf(VectorMetric.Cosine)).chunks.head
    (chunk.dimension, chunk.clusterCount) shouldBe (3, 0)
    (chunk.exactRows.toSeq, chunk.lastRows.toSeq) shouldBe (Seq(2), Seq(1, 3))
  }

  test("should not search for a query that can't be ranked") {
    val m = VectorMetric.Cosine
    VectorQuery.of(Array(0.0, 0.0), m) shouldBe None
    VectorQuery.of(Array.empty[Double], m) shouldBe None
    VectorQuery.of(Array(Double.NaN), m) shouldBe None
    VectorQuery.of(Array(0.0, 0.0), VectorMetric.Euclidean).isDefined shouldBe true
  }

  test("should write the same bytes whatever the batches and threads are") {
    val random   = Random(6)
    val rows     = IndexedSeq.fill(40)(null) ++ vectors(1500, 20, random)
    val settings = settingsOf(VectorMetric.Euclidean)
    val expected = write(rows, settings).read(path).get.toSeq
    Seq(1, 7, 333, 5000).foreach { batch =>
      write(rows, settings, batch = batch).read(path).get.toSeq shouldBe expected
    }
    // Calls in another order, as threads may make them
    write(rows, settings, parallel = (n, f) => (0 until n).reverse.foreach(f))
      .read(path)
      .get
      .toSeq shouldBe expected
  }

  test("should cut chunks at the limit of rows, whatever the batches are") {
    // 65,536 dimensions allow 4,096 rows; most rows are NULL, which take no time
    val d    = VectorSegment.MaxDimension
    val v    = Array.tabulate(d)(i => (i % 7) - 3.0)
    val rows =
      IndexedSeq.tabulate(9200)(i =>
        if i == 5000 then
          v
        else
          null
      )
    val settings = settingsOf(VectorMetric.Euclidean)
    Seq(100, 9200).foreach { batch =>
      val segment = VectorSegment.open(write(rows, settings, batch = batch), path, settings).get
      segment.verify()
      // The rows before the first vector are more than a chunk of vectors may have
      segment.chunks.map(c => (c.firstRow, c.rowCount, c.dimension)) shouldBe
        Seq((0L, 5000, 0), (5000L, 4096, d), (9096L, 104, 0))
    }
  }

  test("should hold no rows") {
    val segment = segmentOf(IndexedSeq.empty, settingsOf(VectorMetric.Cosine))
    segment.verify()
    segment.rowCount shouldBe 0L
    val nulls = segmentOf(IndexedSeq.fill(5)(null), settingsOf(VectorMetric.Cosine))
    nulls.verify()
    (nulls.rowCount, nulls.chunks.head.clusterCount) shouldBe (5L, 0)
  }

  test("should fail on any changed byte") {
    val settings = settingsOf(VectorMetric.Cosine)
    val storage  = write(vectors(60, 9, Random(7)), settings)
    val bytes    = storage.read(path).get
    bytes
      .indices
      .drop(4)
      .foreach { i =>
        val changed = bytes.clone()
        changed(i) = (changed(i) ^ 0x10).toByte
        val s = MemoryLogStorage()
        s.put(path, changed)
        val e = intercept[WvletLangException](VectorSegment.open(s, path, settings).get.verify())
        e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
      }
    Seq(0, 5, bytes.length / 2, bytes.length - 1).foreach { n =>
      val s = MemoryLogStorage()
      s.put(path, bytes.take(n))
      intercept[WvletLangException](VectorSegment.open(s, path, settings))
    }
    VectorSegment.open(MemoryLogStorage(), path, settings) shouldBe None
    intercept[WvletLangException](
      VectorSegment.open(storage, path, settingsOf(VectorMetric.Euclidean))
    )
  }

  test("should tell its files by their names") {
    val s = settingsOf(VectorMetric.Cosine).suffix
    s.startsWith("vector-1-") shouldBe true
    IndexFiles.isKnownVector(s) shouldBe true
    IndexFiles.isCurrentVector(s) shouldBe true
    IndexFiles.isKnownText(s) shouldBe false
    IndexFiles.isKnownVector("vector-2-0123456789abcdef") shouldBe false
    VectorMetric.values.map(settingsOf(_).suffix).distinct.length shouldBe 3
    VectorIndexSettings(4, VectorMetric.Cosine).suffix == s shouldBe false
  }

end VectorSegmentTest

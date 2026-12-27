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

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.search.PostingsCursor
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.ReaderFuzzTest
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.io.CRC32

import java.nio.ByteBuffer
import java.nio.ByteOrder
import scala.util.Random

/**
  * Searches of index files whose chunks or footers were changed and have right checksums, so that
  * the readers behind the checksums run
  */
class IndexSegmentsFuzzTest extends ReaderFuzzTest:

  // A search takes an index out of bounds as a damaged file (SegmentLookup.damaged)
  override protected def fuzzConfig = super
    .fuzzConfig
    .withExpectedCases {
      case _: WvletLangException        =>
      case _: IndexOutOfBoundsException =>
    }

  private def fileOf(magic: String, body: Array[Byte], footer: Array[Byte]): MemoryLogStorage =
    val s = MemoryLogStorage()
    s.put("x", magic.getBytes("US-ASCII") ++ body ++ footer)
    s

  // A changed frame with the checksum, length, and magic after it made right
  private def footerOf(magic: String, frame: Array[Byte]): Array[Byte] =
    val length = ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN).putInt(frame.length).array()
    sealedBytes(frame) ++ length ++ magic.getBytes("US-ASCII")

  private val texts = TextIndexSettings.of(Seq(1, 2), TextAnalyzer.default)

  private lazy val textChunk =
    val words = IndexedSeq("apple", "apply", "banana", "band", "cat", "dog")
    TextSegment
      .encode(texts) { add =>
        (0 until 400).foreach(r =>
          add(i =>
            if i == 1 && r % 7 == 0 then
              null
            else
              s"${words(r % 6)} ${words((r + i) % 5)} w${r % 40} ${words(r % 6)}"
          )
        )
      }
      .head

  private def search(s: MemoryLogStorage): Unit = TextSegment
    .read(s, "x")
    .foreach { segment =>
      segment
        .chunks
        .foreach { c =>
          val source = c.source(segment.settings.columnIds.indices)
          for
            field            <- segment.settings.columnIds.indices
            (term, isPrefix) <- Seq("apple" -> false, "ban" -> true, "w1" -> true, "zoo" -> false)
          do
            source.termRowCount(field, term)
            val cursor = source.postings(field, term, isPrefix)
            var last   = -1
            var row    = cursor.advance(0)
            while row != PostingsCursor.End do
              // Rows that don't ascend would never end
              (row > last) shouldBe true
              cursor.findBlock(row)
              source.length(field, row)
              cursor.position(cursor.frequency - 1)
              last = row
              row = cursor.advance(row + 1)
        }
    }

  private def textFile(bytes: Array[Byte]): MemoryLogStorage =
    val checksums =
      bytes.grouped(TextSegment.PageBytes).map(p => CRC32.compute(p, 0, p.length)).toArray
    val info = textChunk.info.copy(offset = 4, bytes = bytes.length, pageChecksums = checksums)
    fileOf("WVTI", bytes, TextSegment.footer(texts, IndexedSeq(info)))

  test("should end any search of a text index in rows or an error") {
    search(textFile(textChunk.bytes))
    fuzz("text-index-chunk")
      .withMaxLength(16384)
      .withSeedBytes(textChunk.bytes) { b =>
        val s = textFile(b)
        bounded(b)(search(s))
      }
    val chunk  = textChunk.bytes
    val footer = textFile(chunk).read("x").get.drop(4 + chunk.length).dropRight(8)
    search(fileOf("WVTI", chunk, footerOf("WVTI", footer)))
    fuzz("text-index-footer").withSeedBytes(footer) { b =>
      val s = fileOf("WVTI", chunk, footerOf("WVTI", b))
      bounded(b ++ chunk)(search(s))
    }
  }

  test("should reject a text index with more rows than a chunk has") {
    val chunk = textChunk.bytes
    val info  = textChunk.info.copy(offset = 4, rows = Int.MaxValue)
    val s     = fileOf("WVTI", chunk, TextSegment.footer(texts, IndexedSeq(info)))
    intercept[WvletLangException](TextSegment.read(s, "x")).getMessage shouldContain
      "outside of its file"
    // More than its bytes could tell if it were smaller
    val some = info.copy(rows = TextSegment.MaxChunkRows + 1)
    val more = fileOf(
      "WVTI",
      new Array[Byte](16 << 16),
      TextSegment.footer(
        texts,
        IndexedSeq(some.copy(bytes = 16 << 16, pageChecksums = new Array[Int](16)))
      )
    )
    intercept[WvletLangException](TextSegment.read(more, "x"))
  }

  private val vectors = VectorIndexSettings(3, VectorMetric.Euclidean)
  private val query   = VectorQuery.of(Array.fill(9)(0.3), VectorMetric.Euclidean).get

  private lazy val vectorChunk =
    val random = Random(1)
    val rows   =
      IndexedSeq.tabulate(200)(i =>
        if i % 50 == 0 then
          Array(1.0)
        else
          Array.fill(9)(random.nextGaussian())
      )
    val builder = VectorChunkBuilder(vectors, (n, f) => (0 until n).foreach(f))
    (builder.add(rows.size, rows(_)) ++ builder.finish()).head

  private lazy val vectorBytes = vectorChunk.parts().toArray.flatten

  private def nearest(s: MemoryLogStorage): Unit = VectorSegment
    .read(s, "x")
    .foreach { segment =>
      segment
        .chunks
        .foreach { c =>
          c.exactRows
          c.lastRows
          if c.dimension == 9 then
            (0 until c.clusterCount).foreach { i =>
              c.centroidScore(i, query)
              val cluster = c.cluster(i)
              cluster.estimate(query, _ => true)((row, _) =>
                if row < 3 then
                  cluster.score(query, row)
              )
            }
        }
    }

  test("should end any search of a vector index in rows or an error") {
    val headBytes                                        = vectorChunk.info.headBytes
    def vectorFile(bytes: Array[Byte]): MemoryLogStorage =
      val head = bytes.take(headBytes)
      val info = vectorChunk
        .info
        .copy(offset = 4, headBytes = head.length, headChecksum = CRC32.compute(head))
      fileOf("WVVI", bytes, VectorSegment.footer(vectors, IndexedSeq(info)))
    nearest(vectorFile(vectorBytes))
    fuzz("vector-index-chunk")
      .withMaxLength(16384)
      .withSeedBytes(vectorBytes) { b =>
        val s = vectorFile(b)
        bounded(b)(nearest(s))
      }
    val footer = vectorFile(vectorBytes).read("x").get.drop(4 + vectorBytes.length).dropRight(8)
    nearest(fileOf("WVVI", vectorBytes, footerOf("WVVI", footer)))
    fuzz("vector-index-footer").withSeedBytes(footer) { b =>
      val s = fileOf("WVVI", vectorBytes, footerOf("WVVI", b))
      bounded(b ++ vectorBytes)(nearest(s))
    }
  }

end IndexSegmentsFuzzTest

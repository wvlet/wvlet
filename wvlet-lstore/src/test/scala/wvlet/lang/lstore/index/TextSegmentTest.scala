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
import wvlet.lang.api.search.*
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import scala.util.Random

/** A segment gives the postings that reading its texts gives, whatever the texts are */
class TextSegmentTest extends UniTest:
  private val path = "indexes/t/a.x"

  private def settingsOf(fields: Int, analyzer: TextAnalyzer = TextAnalyzer.default) =
    TextIndexSettings.of(0 until fields, analyzer)

  private def segmentOf(
      rows: IndexedSeq[IndexedSeq[String]],
      settings: TextIndexSettings,
      storage: MemoryLogStorage = MemoryLogStorage()
  ): TextSegment =
    TextSegment.write(storage, path, settings)(
      TextSegment.encode(settings)(add => rows.foreach(add)).iterator
    )
    TextSegment.open(storage, path, settings).get

  private def occurrences(c: PostingsCursor, targets: Iterator[Int]): Seq[(Int, Seq[Int])] =
    val out = Seq.newBuilder[(Int, Seq[Int])]
    var r   = c.advance(0)
    while r != PostingsCursor.End do
      out += r -> (0 until c.frequency).map(c.position)
      r = c.advance(r + targets.next())
    out.result()

  // Every term of the texts by itself and as a prefix, some of their prefixes, and one they lack
  private def checkTerms(
      rows: IndexedSeq[IndexedSeq[String]],
      settings: TextIndexSettings,
      random: Random
  ): Unit =
    val segment = segmentOf(rows, settings)
    segment.verify()
    segment.rowCount shouldBe rows.size.toLong
    val terms = scala.collection.mutable.TreeSet("zzz", "\u0001")
    rows
      .flatten
      .filter(_ != null)
      .foreach(
        settings.analyzer.newTokenizer().tokenize(_, (cs, n, _, _, _) => terms += String(cs, 0, n))
      )
    val fields = settings.columnIds.map(i => s"c${i}")
    val asked  = random.shuffle(terms.toSeq).take(60)
    val nodes  = asked.flatMap(t =>
      Seq(
        PhraseTerm(t, 0),
        PhraseTerm(t, 0, true),
        PhraseTerm(t.take(1 + random.nextInt(2)), 0, true)
      )
    )
    var first = 0
    segment
      .chunks
      .foreach { chunk =>
        chunk.firstRow shouldBe first.toLong
        val expected = ScannedPostings(
          SearchQuery(
            settings.analyzer,
            fields,
            Some(
              SearchNode.And(
                nodes
                  .zipWithIndex
                  .map((t, i) => SearchNode.Phrase(i, List(t), fields.indices.toList))
                  .toList
              )
            )
          )
        )
        rows.slice(first, first + chunk.rowCount).foreach(expected.add(_))
        val found = chunk.source(fields.indices)
        found.rowCount shouldBe expected.rowCount
        found.liveRowCount shouldBe expected.liveRowCount
        for f <- fields.indices do
          found.totalLength(f) shouldBe expected.totalLength(f)
          (0 until chunk.rowCount).map(found.length(f, _)) shouldBe
            (0 until chunk.rowCount).map(expected.length(f, _))
          nodes.foreach { t =>
            val steps = Seq.fill(8)(1 + random.nextInt(1 + random.nextInt(300)))
            def in(s: PostingsSource, by: Seq[Int]) = occurrences(
              s.postings(f, t.text, t.isPrefix),
              Iterator.continually(by).flatten
            )
            in(found, Seq(1)) shouldBe in(expected, Seq(1))
            in(found, steps) shouldBe in(expected, steps)
          }
        first += chunk.rowCount
      }
    first shouldBe rows.size

  end checkTerms

  private val alphabet = "ab cde  éÉ東京都港区ab0\ud83d\ude00\ud83d-".toIndexedSeq

  private def randomText(random: Random, size: Int): String =
    random.nextInt(8) match
      case 0 =>
        null
      case 1 =>
        ""
      case 2 =>
        String(Array.fill(random.nextInt(size * 4))(alphabet(random.nextInt(alphabet.size))))
      case _ =>
        // Some words are in most rows, and most are in few
        Seq
          .fill(random.nextInt(size))(s"w${(math.pow(random.nextDouble(), 4) * 500).toInt}")
          .mkString(" ")

  test("should give what a scan of the texts gives") {
    for seed <- 0 until 15 do
      val random   = Random(seed)
      val analyzer = TextAnalyzer.all(seed % TextAnalyzer.all.size)
      val fields   = 1 + random.nextInt(3)
      val size     = Seq(0, 1, 127, 128, 129, 700, 5000)(seed % 7)
      val rows     = IndexedSeq.fill(size)(IndexedSeq.fill(fields)(randomText(random, 12)))
      checkTerms(rows, settingsOf(fields, analyzer), random)
  }

  test("should hold long texts, long words, and many occurrences in a row") {
    val random = Random(1)
    val long   = Seq.fill(70000)(s"x${random.nextInt(3)}").mkString(" ")
    checkTerms(
      IndexedSeq(IndexedSeq(long), IndexedSeq("y" * 100000), IndexedSeq("x1 x1"), IndexedSeq(null)),
      settingsOf(1),
      random
    )
  }

  test("should cut the rows into chunks") {
    val rows = IndexedSeq.tabulate(TextSegment.MaxChunkRows + 10)(i => IndexedSeq(s"a${i % 7}"))
    val s    = segmentOf(rows, settingsOf(1))
    s.chunks.map(c => (c.firstRow, c.rowCount)) shouldBe
      Seq((0L, TextSegment.MaxChunkRows), (TextSegment.MaxChunkRows.toLong, 10))
    s.chunks(1).source(IndexedSeq(0)).postings(0, "a6", false).advance(0) shouldBe
      (6 - TextSegment.MaxChunkRows % 7 + 7) % 7
  }

  test("should pass over the blocks of rows that can't score enough") {
    val blocks = 20
    val best   = 10 * TextSegment.BlockRows + 7
    val rows   =
      IndexedSeq.tabulate(blocks * TextSegment.BlockRows)(i =>
        IndexedSeq(
          if i == best then
            "word word word word e f g h"
          else
            "word a b c d e f g"
        )
      )
    val query  = SearchQuery.parse("word", Seq("c0"))
    val source = segmentOf(rows, settingsOf(1)).chunks.head.source(0 until 1)
    val bm25   = Bm25(SearchMatcher(query, source).statistics)
    def scores(move: SearchMatcher => Boolean): Map[Int, Double] =
      val m     = SearchMatcher(query, source)
      val found = Map.newBuilder[Int, Double]
      while move(m) do
        found += m.row -> m.score(bm25)
      found.result()
    val all = scores(_.next())
    all.size shouldBe rows.size
    all.maxBy(_._2)._1 shouldBe best
    val high = scores(_.nextAtLeast(bm25, all(best) * 0.999))
    high.get(best) shouldBe all.get(best)
    high.size <= 2 * TextSegment.BlockRows shouldBe true
  }

  test("should write the same bytes for the same texts") {
    val random       = Random(3)
    val rows         = IndexedSeq.fill(300)(IndexedSeq(randomText(random, 9)))
    val (one, other) = (MemoryLogStorage(), MemoryLogStorage())
    segmentOf(rows, settingsOf(1), one)
    segmentOf(rows, settingsOf(1), other)
    one.read(path).get.toSeq shouldBe other.read(path).get.toSeq
  }

  test("should find every changed byte") {
    val storage  = MemoryLogStorage()
    val settings = settingsOf(1)
    val random   = Random(5)
    segmentOf(IndexedSeq.fill(200)(IndexedSeq(randomText(random, 9))), settings, storage)
    val bytes                  = storage.read(path).get
    def isRead(b: Array[Byte]) =
      storage.put(path, b)
      try
        TextSegment.open(storage, path, settings).get.verify()
        true
      catch
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
          false
    isRead(bytes) shouldBe true
    // The first 4 bytes only name the format
    for i <- 4 until bytes.length do
      val b = bytes.clone()
      b(i) = (b(i) ^ (1 << random.nextInt(8))).toByte
      if isRead(b) then
        fail(s"A change of byte ${i} of ${bytes.length} isn't found")
    for n <- Seq(0, 3, 11, bytes.length / 2, bytes.length - 1) do
      isRead(bytes.take(n)) shouldBe false
  }

  test("should have another name for other settings, and name the data file") {
    val words = TextIndexSettings.of(Seq(3, 1), TextAnalyzer.default)
    words shouldBe TextIndexSettings.of(Seq(1, 3, 3), TextAnalyzer.default)
    val others = Seq(
      TextIndexSettings.of(Seq(1), TextAnalyzer.default),
      TextIndexSettings.of(Seq(13), TextAnalyzer.default),
      TextIndexSettings.of(Seq(1, 3), TextAnalyzer(stemming = true))
    )
    (words +: others).map(_.suffix).distinct.size shouldBe 4
    val data = "data/01J.0/01K-2.parquet"
    val name = IndexFiles.pathOf(data, words).get
    name shouldBe s"indexes/01J.0/01K-2.${words.suffix}"
    IndexFiles.parse(name) shouldBe Some((data, words.suffix))
    IndexFiles.isKnownText(words.suffix) shouldBe true
    IndexFiles.isKnownText("text-1-999-0") shouldBe false
    IndexFiles.isKnownText("vector-1-1-0") shouldBe false
    IndexFiles.pathOf("elsewhere/a.parquet", words) shouldBe None
    IndexFiles.parse("indexes/readme") shouldBe None
    IndexFiles.parse("indexes/t/.hidden") shouldBe None
  }

  test("should refuse a segment of other settings") {
    val storage = MemoryLogStorage()
    segmentOf(IndexedSeq(IndexedSeq("a")), settingsOf(1), storage)
    intercept[WvletLangException] {
      TextSegment.open(storage, path, settingsOf(2))
    }.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    TextSegment.open(storage, "indexes/t/b.x", settingsOf(1)) shouldBe None
  }

end TextSegmentTest

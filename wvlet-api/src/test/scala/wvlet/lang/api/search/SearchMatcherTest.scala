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
package wvlet.lang.api.search

import wvlet.uni.test.UniTest

import scala.util.Random

class SearchMatcherTest extends UniTest:
  private val fields = List("title", "body")

  private type Row = (String, String)

  private def scan(query: SearchQuery, rows: Seq[Row]): ScannedPostings =
    val source = ScannedPostings(query)
    rows.foreach { row =>
      source.add(i =>
        if i == 0 then
          row._1
        else
          row._2
      )
    }
    source

  /** Hides rows, as a data file with a delete file does */
  private class WithDeletes(source: ScannedPostings, deleted: Set[Int]) extends PostingsSource:
    private def live                               = (0 until rowCount).filter(isLive)
    override def rowCount: Int                     = source.rowCount
    override def isLive(row: Int): Boolean         = !deleted.contains(row)
    override def liveRowCount: Long                = live.size
    override def length(field: Int, row: Int): Int = source.length(field, row)
    override def totalLength(field: Int): Long     = live.map(length(field, _).toLong).sum
    override def postings(field: Int, term: String, isPrefix: Boolean): PostingsCursor = source
      .postings(field, term, isPrefix)

  /** Rows and scores over sources, each with the number of its first row */
  private def search(query: SearchQuery, sources: Seq[(PostingsSource, Seq[Int])]) =
    val statistics =
      sources
        .map((s, _) => SearchMatcher(query, s).statistics)
        .foldLeft(SearchStatistics.empty(query))(_ + _)
    val bm25 = Bm25(statistics)
    sources.flatMap { (s, ids) =>
      val m     = SearchMatcher(query, s)
      val found = Seq.newBuilder[(Int, Double)]
      while m.next() do
        found += ids(m.row) -> m.score(bm25)
      m.next() shouldBe false
      found.result()
    }

  private def matches(query: String, rows: Row*): Seq[Int] =
    val q = SearchQuery.parse(query, fields)
    search(q, Seq((scan(q, rows), rows.indices))).map(_._1)

  private val articles: Seq[Row] = List(
    ("Columnar engines", "A columnar engine reads columns"),
    ("Row stores", "An engine that is not columnar"),
    (null, null),
    ("東京タワー", "東京都港区にある"),
    (null, "engine columnar engine")
  )

  test("should find terms, phrases, prefixes, and combinations of them") {
    matches("columnar engine", articles*) shouldBe Seq(0, 1, 4)
    matches("\"columnar engine\"", articles*) shouldBe Seq(0, 4)
    matches("eng*", articles*) shouldBe Seq(0, 1, 4)
    matches("engine NOT title: stores", articles*) shouldBe Seq(0, 4)
    matches("title: columnar OR row", articles*) shouldBe Seq(0, 1)
    matches("title: (columnar body: engine)", articles*) shouldBe Nil
    matches("missing", articles*) shouldBe Nil
    matches("", articles*) shouldBe Nil
  }

  test("should not find a phrase across columns") {
    matches("\"a b\"", ("a", "b"), ("a b", null), ("b a", "b a b")) shouldBe Seq(1, 2)
  }

  test("should find every substring of Japanese text") {
    val text = "東京都港区"
    for
      from <- 0 until text.length
      to   <- from + 1 to text.length
    do
      matches(text.substring(from, to), (s"新${text}", null)) shouldBe Seq(0)
      matches(text.substring(from, to), (null, s"${text}に")) shouldBe Seq(0)
    matches("都京", articles*) shouldBe Nil
    matches("区東", articles*) shouldBe Nil
  }

  test("should count occurrences and lengths") {
    val q = SearchQuery.parse("\"a a\" OR b* OR (c AND d)", fields)
    val m = SearchMatcher(q, scan(q, List(("a a a", "ba bb c"))))
    m.statistics shouldBe SearchStatistics(1, 6, IndexedSeq(1, 1, 1, 0))
    m.next() shouldBe true
    // `c` is in an alternative that doesn't match
    (0 to 3).map(m.frequency) shouldBe Seq(2, 2, 0, 0)
    m.length shouldBe 6
  }

  test("should score more occurrences, shorter rows, and rarer terms higher") {
    val bm25 = Bm25(SearchStatistics(100, 1000, IndexedSeq(99, 5)))
    (bm25.score(0, 1, 10) > 0) shouldBe true
    (bm25.score(1, 1, 10) > bm25.score(0, 1, 10)) shouldBe true
    for
      f   <- 1 to 20
      len <- f to 100
    do
      (bm25.score(1, f + 1, len + 1) > bm25.score(1, f, len + 1)) shouldBe true
      (bm25.score(1, f, len + 1) < bm25.score(1, f, len)) shouldBe true
  }

  private val words = "a b c ab abc 東 京 東京 京都 東京都".split(' ').toIndexedSeq

  private def randomText(random: Random): String =
    if random.nextInt(6) == 0 then
      null
    else
      Seq
        .fill(random.nextInt(9))(words(random.nextInt(words.size)))
        .mkString(
          if random.nextBoolean() then
            " "
          else
            ""
        )

  private def randomQuery(random: Random, depth: Int): String =
    def word = words(random.nextInt(words.size))
    random.nextInt(
      if depth == 0 then
        4
      else
        8
    ) match
      case 0 | 1 =>
        word
      case 2 =>
        s"\"${word} ${word}\""
      case 3 =>
        s"${fields(random.nextInt(2))}: ${word}*"
      case i =>
        val op = Vector("AND", "OR", "NOT", "")(i - 4)
        s"(${randomQuery(random, depth - 1)}) ${op} (${randomQuery(random, depth - 1)})"

  test("should give the same rows and scores however the rows are split") {
    val random = Random(20261224)
    for _ <- 0 until 500 do
      val rows    = Seq.fill(random.nextInt(40))((randomText(random), randomText(random)))
      val query   = SearchQuery.parse(randomQuery(random, 3), fields)
      val deleted = rows.indices.filter(_ => random.nextInt(5) == 0).toSet
      val kept    = rows.indices.filterNot(deleted)
      val whole   = search(query, Seq((scan(query, kept.map(rows)), kept)))

      search(query, Seq((WithDeletes(scan(query, rows), deleted), rows.indices))) shouldBe whole

      val size  = 1 + random.nextInt(10)
      val parts =
        rows
          .indices
          .grouped(size)
          .map { ids =>
            val hidden = ids.indices.filter(i => deleted.contains(ids(i))).toSet
            (WithDeletes(scan(query, ids.map(rows)), hidden), ids)
          }
          .toSeq
      search(query, parts) shouldBe whole
  }

  test("should agree with evaluating each part of the query by itself") {
    val random = Random(7)
    for _ <- 0 until 300 do
      val rows              = Seq.fill(20)((randomText(random), randomText(random)))
      val (left, right)     = (randomQuery(random, 2), randomQuery(random, 2))
      def rowsOf(q: String) = matches(q, rows*).toSet
      val (l, r)            = (rowsOf(left), rowsOf(right))
      rowsOf(s"(${left}) (${right})") shouldBe (l & r)
      rowsOf(s"(${left}) OR (${right})") shouldBe (l | r)
      rowsOf(s"(${left}) NOT (${right})") shouldBe (l -- r)
  }

  test("should run long and deep queries") {
    for op <- List(" OR ", " AND ", " NOT ", " ") do
      val q = SearchQuery.parse(List.tabulate(20000)(i => s"w${i}").mkString(op), fields)
      q.phrases.size shouldBe 20000
      search(q, Seq((scan(q, List(("w0", null))), Seq(0)))).size shouldBe (
        if op == " OR " || op == " NOT " then
          1
        else
          0
      )
    val depth = SearchQuery.MaxDepth
    matches("(b OR " * depth + "a" + ")" * depth, ("a", null), ("c", null)) shouldBe Seq(0)
    matches("(a NOT " * depth + "b" + ")" * depth, ("a", null)).size shouldBe 0
  }

  test("should be reusable after clear") {
    val q      = SearchQuery.parse("a", fields)
    val source = scan(q, List(("a", "a")))
    source.clear()
    source.add(_ => "b a")
    SearchMatcher(q, source).statistics shouldBe SearchStatistics(1, 4, IndexedSeq(1))
  }

end SearchMatcherTest

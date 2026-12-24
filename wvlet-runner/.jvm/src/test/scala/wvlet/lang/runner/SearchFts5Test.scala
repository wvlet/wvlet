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
package wvlet.lang.runner

import wvlet.lang.api.search.*
import wvlet.uni.test.UniTest

import java.sql.Connection
import java.sql.DriverManager
import scala.util.Random
import scala.util.Using

/**
  * Compares the matches and scores of full-text search with SQLite's FTS5, over generated texts and
  * queries. Where the two differ on purpose:
  *   - Chinese, Japanese, and Korean text: FTS5 has one term for a run of it, not pairs. Not
  *     generated here
  *   - Trigrams: FTS5 finds nothing for words shorter than three characters, and rows are two terms
  *     shorter, so only matches of longer words are compared
  *   - Marks of Indic and other scripts separate words in FTS5. Not generated here
  *   - Accents of Greek and Cyrillic letters stay in FTS5, and only those of Latin ones are
  *     removed. Not generated here
  *   - The weight of a phrase: FTS5's is replaced by a constant when over half of the rows have it.
  *     Scores are compared with that weight given to [[Bm25]]
  *   - A phrase in an alternative that doesn't match as a whole, such as `b` in `a OR (b AND c)`,
  *     adds to the score in FTS5 depending on how the query runs. Such queries compare rows only
  *   - Parentheses side by side with words need an AND in FTS5, `AND NOT` is an error, and so is
  *     punctuation outside quotes. Generated queries have none of them
  */
class SearchFts5Test extends UniTest:
  private val fields = List("title", "body")

  private def fts5Weight(rowCount: Long, phraseRowCount: Long): Double =
    val w = math.log((rowCount - phraseRowCount + 0.5) / (phraseRowCount + 0.5))
    if w <= 0 then
      1e-6
    else
      w

  private val accented = "naïve café CAFÉ Ünï Straße ΟΔΟΣ οδος елка ЕЛКА".split(' ').toVector

  private val english =
    """connect connected connecting connection connections relational conditional rational valenci
      |hesitanci digitizer conformabli radicalli differentli vileli analogousli vietnamization
      |predication operator feudalism decisiveness hopefulness callousness formaliti sensitiviti
      |sensibiliti triplicate formative formalize electriciti electrical hopeful goodness revival
      |allowance inference airliner gyroscopic adjustable defensible irritant replacement adjustment
      |dependent adoption homologou communism activate angulariti homologous effective bowdlerize
      |probate rate cease controll roll caresses ponies ties caress cats feed agreed plastered bled
      |motoring sing conflated troubled sized hopping tanned falling hissing fizzed failing filing
      |happy sky running flies dies sayings analogies technology apologi possibly"""
      .stripMargin
      .split("\\s+")
      .toVector

  private class Generator(random: Random, words: Vector[String], minPrefix: Int):
    private val separators = Vector(" ", " ", " ", ", ", "-", " (", ".\n")

    def pick[A](from: Vector[A]): A = from(random.nextInt(from.size))

    def text(): String =
      if random.nextInt(10) == 0 then
        null
      else
        val b = StringBuilder()
        for _ <- 0 until random.nextInt(12) do
          b.append(pick(words)).append(pick(separators))
        b.result()

    def phrase(): String =
      val star =
        if random.nextInt(4) == 0 then
          "*"
        else
          ""
      random.nextInt(4) match
        case 0 =>
          s"\"${pick(words)} ${pick(words)}\"${star}"
        case 1 if star.nonEmpty =>
          val w = pick(words)
          s"\"${w.take(minPrefix + random.nextInt(w.length - minPrefix + 1))}\"*"
        case _ =>
          s"\"${pick(words)}\"${star}"

    def query(depth: Int): String =
      random.nextInt(
        if depth == 0 then
          4
        else
          9
      ) match
        case 0 | 1 =>
          phrase()
        case 2 =>
          s"${pick(fields.toVector)}: ${phrase()}"
        case 3 =>
          s"${phrase()} ${phrase()}"
        case 4 =>
          s"${pick(fields.toVector)}: (${query(depth - 1)})"
        case i =>
          s"(${query(depth - 1)}) ${Vector("AND", "OR", "OR", "NOT")(i - 5)} (${query(depth - 1)})"

  end Generator

  // An AND or NOT below an OR may leave a phrase of a row that is in no matching alternative
  private def hasPartialAlternative(node: SearchNode, inOr: Boolean = false): Boolean =
    node match
      case _: SearchNode.Phrase =>
        false
      case SearchNode.And(nodes) =>
        inOr || nodes.exists(hasPartialAlternative(_, inOr))
      case SearchNode.Or(nodes) =>
        nodes.exists(hasPartialAlternative(_, true))
      case SearchNode.Not(node, _) =>
        inOr || hasPartialAlternative(node, inOr)

  private def ours(
      query: SearchQuery,
      rows: Seq[(String, String)],
      weight: (Long, Long) => Double
  ) =
    val source = ScannedPostings(query)
    rows.foreach { (title, body) =>
      source.add(i =>
        if i == 0 then
          title
        else
          body
      )
    }
    val matcher = SearchMatcher(query, source)
    val bm25    = Bm25(matcher.statistics, weight)
    val found   = Map.newBuilder[Int, Double]
    while matcher.next() do
      found += matcher.row -> matcher.score(bm25)
    found.result()

  private def fts5(conn: Connection, query: String): Map[Int, Double] =
    Using.resource(conn.prepareStatement("select rowid, -bm25(t) from t where t match ?")) { stmt =>
      stmt.setString(1, query)
      val rs    = stmt.executeQuery()
      val found = Map.newBuilder[Int, Double]
      while rs.next() do
        found += rs.getInt(1) -> rs.getDouble(2)
      found.result()
    }

  private def fts5Highlights(conn: Connection, query: String): Seq[(String, String)] =
    val sql = "select highlight(t, 0, '[', ']'), highlight(t, 1, '[', ']') from t where t match ?"
    Using.resource(conn.prepareStatement(sql)) { stmt =>
      stmt.setString(1, query)
      val rs    = stmt.executeQuery()
      val found = Seq.newBuilder[(String, String)]
      while rs.next() do
        found += ((rs.getString(1), rs.getString(2)))
      found.result()
    }

  private def compare(
      tokenizer: String,
      analyzer: TextAnalyzer,
      words: Vector[String],
      comparesScores: Boolean = true,
      minPrefix: Int = 1
  ): Unit =
    Using.resource(DriverManager.getConnection("jdbc:sqlite::memory:")) { conn =>
      val random    = Random(20261224)
      val generator = Generator(random, words, minPrefix)
      var matched   = 0
      var scored    = 0
      var ordered   = 0
      for _ <- 0 until 40 do
        val rows = Seq.fill(1 + random.nextInt(60))((generator.text(), generator.text()))
        Using.resource(conn.createStatement()) { stmt =>
          stmt.execute("drop table if exists t")
          stmt.execute(s"create virtual table t using fts5(title, body, tokenize = '${tokenizer}')")
        }
        Using.resource(
          conn.prepareStatement("insert into t(rowid, title, body) values (?, ?, ?)")
        ) { stmt =>
          for ((title, body), i) <- rows.zipWithIndex do
            stmt.setInt(1, i)
            stmt.setString(2, title)
            stmt.setString(3, body)
            stmt.executeUpdate()
        }
        for _ <- 0 until 50 do
          val text     = generator.query(2)
          val query    = SearchQuery.parse(text, fields, analyzer)
          val expected = fts5(conn, text)
          val actual   = ours(query, rows, fts5Weight)
          if actual.keySet != expected.keySet then
            val row = ((actual.keySet | expected.keySet) -- (actual.keySet & expected.keySet)).head
            fail(
              s"${text}: rows ${actual.keys.toSeq.sorted}, FTS5 has ${expected
                  .keys
                  .toSeq
                  .sorted}. Row ${row}: ${rows(row)}"
            )
          if expected.nonEmpty then
            matched += 1
          if comparesScores && !query.root.exists(hasPartialAlternative(_)) then
            for (row, score) <- expected do
              scored += 1
              if math.abs(actual(row) - score) > 1e-9 * math.max(1.0, score) then
                fail(s"${text}: row ${row} scores ${actual(row)}, ${score} in FTS5: ${rows(row)}")
            // With one phrase the weight is the same for all rows, so our own gives FTS5's order
            if query.phrases.size == 1 then
              val own = ours(query, rows, Bm25.inverseRowFrequency).toSeq.sortBy(-_._2).map(_._1)
              ordered += 1
              own
                .zip(own.drop(1))
                .foreach((a, b) => (expected(a) >= expected(b) - 1e-12) shouldBe true)
      end for
      debug(s"${tokenizer}: ${matched} queries with rows, ${scored} scores, ${ordered} orders")
      (matched > 500) shouldBe true
      if comparesScores then
        (scored > 1000 && ordered > 100) shouldBe true
    }

  private val plain = "a b c ab abc abcd bcd Zebra x1 42".split(' ').toVector

  test("should mark the same parts of the texts as highlight") {
    for (tokenizer, analyzer, words) <- Seq(
        ("unicode61 remove_diacritics 2", TextAnalyzer.default, plain ++ accented),
        ("porter unicode61 remove_diacritics 2", TextAnalyzer(stemming = true), english)
      )
    do
      Using.resource(DriverManager.getConnection("jdbc:sqlite::memory:")) { conn =>
        val generator = Generator(Random(20261225), words, 1)
        Using.resource(conn.createStatement())(
          _.execute(s"create virtual table t using fts5(title, body, tokenize = '${tokenizer}')")
        )
        val rows = Seq.fill(200)((generator.text(), generator.text()))
        Using.resource(conn.prepareStatement("insert into t(title, body) values (?, ?)")) { stmt =>
          for (title, body) <- rows do
            stmt.setString(1, title)
            stmt.setString(2, body)
            stmt.executeUpdate()
        }
        var marked = 0
        for _ <- 0 until 200 do
          // Without column names, which SearchMarker ignores
          val query                          = s"${generator.phrase()} ${generator.phrase()}"
          val marker                         = SearchMarker(query, analyzer)
          def unmarked(text: String): String = text.filterNot("[]".contains(_))
          for
            (title, body) <- fts5Highlights(conn, query)
            text          <- Seq(title, body)
            if text != null
          do
            marked += 1
            marker.highlight(unmarked(text), "[", "]") shouldBe text
        debug(s"${tokenizer}: ${marked} texts")
        (marked > 500) shouldBe true
      }
  }

  test("should agree with unicode61 on words") {
    compare("unicode61 remove_diacritics 2", TextAnalyzer.default, plain ++ accented)
  }

  test("should agree with porter on stems") {
    compare("porter unicode61 remove_diacritics 2", TextAnalyzer(stemming = true), english)
  }

  test("should agree with trigram on substrings of three characters or more") {
    compare(
      "trigram",
      TextAnalyzer(TermKind.Trigrams),
      "abc abcabc bcab Zebra zebras cabbage".split(' ').toVector,
      comparesScores = false,
      minPrefix = 3
    )
  }

end SearchFts5Test

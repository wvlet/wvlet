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

class SearchMarkerTest extends UniTest:
  private def highlight(text: String, query: String, tokenizer: String = "words"): String =
    SearchMarker(query, TextAnalyzer.of(tokenizer)).highlight(text, "[", "]")

  private def snippet(text: String, query: String, size: Int): String = SearchMarker(
    query,
    TextAnalyzer.default
  ).snippet(text, size, "[", "]")

  test("should mark words, phrases, and prefixes as they are written in the text") {
    highlight("A Columnar engine, columnar!", "columnar") shouldBe
      "A [Columnar] engine, [columnar]!"
    highlight("a b c, a c", "\"a b\"") shouldBe "[a b] c, a c"
    highlight("columns of a column", "colum*") shouldBe "[columns] of a [column]"
    highlight("It is log-structured.", "log-structured") shouldBe "It is [log-structured]."
    highlight("nothing here", "columnar") shouldBe "nothing here"
    highlight("nothing here", "") shouldBe "nothing here"
    highlight("", "columnar") shouldBe ""
  }

  test("should mark overlapping matches once") {
    highlight("a b c", "\"a b\" OR \"b c\"") shouldBe "[a b c]"
    highlight("a a a", "\"a a\"") shouldBe "[a a a]"
    highlight("a b a", "a OR \"a b\"") shouldBe "[a b] [a]"
  }

  test("should mark accented letters, also those of two characters") {
    highlight("Un Café, un café\u0301 noir", "cafe") shouldBe "Un [Café], un [café\u0301] noir"
    highlight("un cafe\u0301 noir", "café") shouldBe "un [cafe\u0301] noir"
  }

  test("should mark only the characters found in Chinese, Japanese, and Korean text") {
    highlight("東京都港区にある", "港区") shouldBe "東京都[港区]にある"
    highlight("東京都港区にある", "港") shouldBe "東京都[港]区にある"
    highlight("東京都と京都", "京都") shouldBe "東[京都]と[京都]"
    highlight("東京都", "東京都") shouldBe "[東京都]"
    highlight("東京都", "都") shouldBe "東京[都]"
    highlight("Wvletは速いengineです", "engine 速い") shouldBe "Wvletは[速い][engine]です"
    // A character outside the BMP takes two chars
    highlight("a𠮷野家b", "𠮷") shouldBe "a[𠮷]野家b"
  }

  test("should use the tokenizer") {
    highlight("She reads and is reading", "read", "words+porter") shouldBe
      "She [reads] and is [reading]"
    highlight("columns", "lum", "trigrams") shouldBe "co[lum]ns"
    highlight("columns", "olumn", "trigrams") shouldBe "c[olumn]s"
    highlight("columns", "um", "trigrams") shouldBe "col[um]ns"
  }

  test("should mark what the query looks for in any column, and not what it excludes") {
    highlight("a b c", "a NOT b") shouldBe "[a] b c"
    highlight("a b c", "title: a AND body: (b missing)") shouldBe "[a] [b] c"
  }

  private val numbers = (1 to 20).mkString(" ")

  test("should cut the text around the matches") {
    snippet(numbers, "10", 5) shouldBe "…8 9 [10] 11 12…"
    snippet(numbers, "1", 5) shouldBe "[1] 2 3 4 5…"
    snippet(numbers, "20", 5) shouldBe "…16 17 18 19 [20]"
    snippet(numbers, "10 12", 5) shouldBe "…9 [10] 11 [12] 13…"
    snippet(numbers, "10", 20) shouldBe numbers.replace("10", "[10]")
    snippet(numbers, "missing", 3) shouldBe "1 2 3…"
    snippet("a. b; (c) d!", "c", 1) shouldBe "…[c]…"
    snippet("a. b; (c) d!", "d", 2) shouldBe "…c) [d]!"
  }

  test("should prefer the part with the most words of the query") {
    snippet("a x x x a a a x x x b a x x", "a b", 4) shouldBe "…x [b] [a] x…"
    // The first of equal ones
    snippet("x a x x x x x a x", "a", 3) shouldBe "x [a] x…"
  }

  test("should prefer different words over many places of one") {
    snippet("a a a a x x x a b x x", "a a* b", 4) shouldBe "…x [a] [b] x…"
  }

  test("should show the start of a phrase that is longer than the snippet") {
    snippet(numbers, "\"10 11 12 13\"", 2) shouldBe "…[10 11]…"
  }

  test("should cut Japanese text between characters") {
    snippet("吾輩は猫である。名前はまだ無い。", "名前", 6) shouldBe "…ある。[名前]はま…"
    snippet("東京都内港区。東京港区だ", "東京 OR 港区", 5) shouldBe "…[港区]。[東京][港]…"
  }

  test("should count characters as words with trigrams") {
    val marker = SearchMarker("lum", TextAnalyzer(TermKind.Trigrams))
    marker.snippet("columns", 3, "[", "]") shouldBe "…[lum]…"
    marker.snippet("columns", 5, "[", "]") shouldBe "…o[lum]n…"
  }

end SearchMarkerTest

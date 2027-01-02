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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class SearchQueryTest extends UniTest:
  private val fields = List("title", "body")

  private def show(node: SearchNode): String =
    node match
      case SearchNode.Phrase(_, terms, in) =>
        val text = terms
          .map { t =>
            val star =
              if t.isPrefix then
                "*"
              else
                ""
            s"${t.text}${star}@${t.offset}"
          }
          .mkString(" ")
        val field =
          if in.size == fields.size then
            ""
          else
            in.map(fields).mkString("", ",", ":")
        s"${field}${text}"
      case SearchNode.And(nodes) =>
        nodes.map(show).mkString("(", " & ", ")")
      case SearchNode.Or(nodes) =>
        nodes.map(show).mkString("(", " | ", ")")
      case SearchNode.Not(node, excluded) =>
        s"(${show(node)} - ${show(excluded)})"

  private def parse(query: String, analyzer: TextAnalyzer = TextAnalyzer.default): String =
    SearchQuery.parse(query, fields, analyzer).root.map(show).getOrElse("")

  private def failure(query: String, code: StatusCode = StatusCode.SYNTAX_ERROR): String =
    val e = intercept[WvletLangException] {
      SearchQuery.parse(query, fields)
    }
    e.statusCode shouldBe code
    e.getMessage

  test("should require all words by default") {
    parse("Columnar") shouldBe "columnar@0"
    parse("columnar  engine") shouldBe "(columnar@0 & engine@0)"
    parse("a AND b") shouldBe "(a@0 & b@0)"
    parse("and or not") shouldBe "(and@0 & or@0 & not@0)"
  }

  test("should read phrases and prefixes") {
    parse("\"columnar engine\"") shouldBe "columnar@0 engine@1"
    parse("log-structured") shouldBe "log@0 structured@1"
    parse("colum*") shouldBe "colum*@0"
    parse("\"columnar eng\"*") shouldBe "columnar@0 eng*@1"
    parse("\"say \"\"hi\"\"\"") shouldBe "say@0 hi@1"
    parse("\"AND\"") shouldBe "and@0"
  }

  test("should bind side by side, NOT, AND, OR from the tightest") {
    parse("a b OR c") shouldBe "((a@0 & b@0) | c@0)"
    parse("a OR b AND c") shouldBe "(a@0 | (b@0 & c@0))"
    parse("a b NOT c d") shouldBe "((a@0 & b@0) - (c@0 & d@0))"
    parse("a AND NOT b") shouldBe "(a@0 - b@0)"
    parse("(a OR b) c") shouldBe "((a@0 | b@0) & c@0)"
    parse("a OR b OR c") shouldBe "(a@0 | b@0 | c@0)"
    parse("a AND b AND c") shouldBe "(a@0 & b@0 & c@0)"
    parse("a NOT b AND c NOT d") shouldBe "((a@0 & c@0) - (b@0 | d@0))"
  }

  test("should restrict words to columns") {
    parse("title: a b") shouldBe "(title:a@0 & b@0)"
    parse("TITLE:\"a b\"") shouldBe "title:a@0 b@1"
    parse("\"body\" : (a OR b)") shouldBe "(body:a@0 | body:b@0)"
    parse("title: (a body: b)") shouldBe "(title:a@0 & :b@0)"
  }

  test("should cut queries as texts are cut") {
    parse("東") shouldBe "東*@0"
    parse("東京") shouldBe "東京@0"
    parse("東京都*") shouldBe "東京@0 京都@1"
    parse("東京tower*") shouldBe "東京@0 tower*@2"
    parse("tower東*") shouldBe "tower@0 東*@1"
    val trigrams = TextAnalyzer(TermKind.Trigrams)
    parse("ab abcd \"a b\"", trigrams) shouldBe "(ab*@0 & abc@0 bcd@1 & a b@0)"
    parse("connections*", TextAnalyzer(stemming = true)) shouldBe "connect*@0"
  }

  test("should leave out what has no words") {
    parse("") shouldBe ""
    parse(" & ") shouldBe ""
    parse("a & b") shouldBe "(a@0 & b@0)"
    parse("a OR &") shouldBe "a@0"
    parse("a NOT &") shouldBe "a@0"
    parse("& NOT a") shouldBe ""
    parse("a - b") shouldBe "(a@0 & b@0)"
    parse("a -> b -- c") shouldBe "(a@0 & b@0 & c@0)"
    // The phrases that stay are numbered without gaps
    parse("& NOT a OR b") shouldBe "b@0"
    parse("(& NOT a) b") shouldBe "b@0"
    parse("& NOT a AND b") shouldBe "(b@0 - a@0)"
  }

  test("should number phrases and tell which are scored") {
    val q = SearchQuery.parse("a NOT (b OR c) AND d", fields)
    q.phrases.map(_.terms.head.text) shouldBe IndexedSeq("a", "b", "c", "d")
    q.phrases.map(_.id) shouldBe IndexedSeq(0, 1, 2, 3)
    q.isScored shouldBe IndexedSeq(true, false, false, true)
  }

  test("should reject malformed queries") {
    failure("\"a b") shouldContain "The quote is not closed"
    failure("a (b OR c") shouldContain "character 3: '(' is not closed"
    failure("a)") shouldContain "no matching '('"
    failure("()") shouldContain "no matching"
    failure("a OR") shouldContain "missing at the end"
    failure("NOT a") shouldContain "NOT must stand between two words"
    failure("a OR NOT b") shouldContain "NOT must stand between two words"
    failure("a AND OR b") shouldContain "OR must stand between two words"
    failure("* a") shouldContain "'*' must follow"
    failure("a*b") shouldContain "'*' must be at the end"
    failure("a -b") shouldContain "Use NOT"
    failure("a -𠮷") shouldContain "Use NOT"
    failure("a -\"b c\"") shouldContain "Use NOT"
    failure("a -(b OR c)") shouldContain "Use NOT"
    failure("title: ") shouldContain "missing at the end"
    failure("title: body: a") shouldContain "':' must follow a column name"
    failure("https://wvlet.org", StatusCode.COLUMN_NOT_FOUND) shouldContain "title, body"
    failure("(" * 300 + "a" + ")" * 300) shouldContain "nested deeper"
  }

end SearchQueryTest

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
package wvlet.lang.compiler.parser

import wvlet.lang.compiler.SourceFile
import wvlet.uni.test.UniTest

class KeywordTableTest extends UniTest:

  private def find[Token](table: KeywordTable[Token], text: String): Option[Token] =
    // Within other characters, as in a source text
    val index = table.indexOf(s"x${text}y".toCharArray, 1, text.length)
    Option.when(index >= 0)(table.tokenAt(index))

  test("should find every keyword and symbol, and nothing else") {
    val wv = WvletToken.tokenTypeInfo.keywordsAndSymbols
    WvletToken.keywords.foreach(t => find(wv, t.str) shouldBe Some(t))
    Seq("", "fro", "fromm", "From", "FROM", "a_very_long_name_that_is_not_a_keyword").foreach(s =>
      find(wv, s) shouldBe None
    )
    val sql = SqlToken.tokenTypeInfo.keywordsAndSymbols
    SqlToken
      .keywords
      .foreach { t =>
        find(sql, t.str) shouldBe Some(t)
        find(sql, t.str.toUpperCase) shouldBe Some(t)
      }
    find(sql, "Select") shouldBe None
  }

  test("should find a keyword in mixed case") {
    val sql                                   = SqlToken.tokenTypeInfo.keywordsAndSymbols
    def mixed(text: String): Option[SqlToken] =
      val index = sql.indexOfMixedCase(s"X${text}y".toCharArray, 1, text.length)
      Option.when(index >= 0)(sql.tokenAt(index))
    mixed("Select") shouldBe Some(SqlToken.SELECT)
    mixed("tRY_CASt") shouldBe Some(SqlToken.TRY_CAST)
    // Without a mix, or with the Kelvin sign, which is `k` in lower case
    Seq("", "select", "SELECT", "Selec", "Selects", "Li\u212ae").foreach(s =>
      mixed(s) shouldBe None
    )
  }

  test("should take the last of tokens with the same text, and an empty table") {
    find(KeywordTable(Seq("a" -> 1, "b" -> 2, "a" -> 3)), "a") shouldBe Some(3)
    find(KeywordTable[Int](Nil), "a") shouldBe None
  }

  test("should give the same tokens when looking and peeking ahead") {
    val src = SourceFile.fromString(
      "a.wv",
      "from t -- c\nselect f(a = 1, s\"x${b + 1}y\") as c, `d e`, 1_000 -- end"
    )
    val config = ScannerConfig(skipComments = true)
    val plain  = WvletScanner(src, config)
    val tokens = Iterator.continually(plain.nextToken()).takeWhile(_.token != WvletToken.EOF).toList
    val s      = WvletScanner(src, config)
    tokens.foreach { t =>
      s.lookAhead() shouldBe t
      val two = s.peekAhead(2).toList
      s.peekAhead(1).toList shouldBe two.take(1)
      s.peekAhead(4).toList.take(2) shouldBe two
      s.peekAhead(2).toList shouldBe two
      s.lookAhead() shouldBe t
      s.nextToken() shouldBe t
    }
    s.lookAhead().token shouldBe WvletToken.EOF
    s.getCommentTokens() shouldBe plain.getCommentTokens()
  }

end KeywordTableTest

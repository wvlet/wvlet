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
package wvlet.lang.ui.component.editor

import wvlet.uni.test.UniTest
import wvlet.uni.text.syntax.TokenKind
import wvlet.uni.text.syntax.TokenKind.*

class WvletSyntaxTest extends UniTest:
  private val lang = WvletSyntax.language(functionNames = Set("upper"))

  /** The (text, kind) of each non-blank token of `text`, line by line */
  private def tokens(text: String): Seq[(String, TokenKind)] =
    val lines = text.split("\n", -1)
    lang
      .tokenizer
      .tokenizeAll(text)
      .zip(lines)
      .flatMap { (ts, line) =>
        ts.map(t => line.substring(t.start, t.end) -> t.kind)
      }
      .filter(_._1.trim.nonEmpty)

  test("should color keywords, names, and numbers") {
    tokens("from nation where n_nationkey = 1") shouldBe
      Seq(
        "from"        -> Keyword,
        "nation"      -> Identifier,
        "where"       -> Keyword,
        "n_nationkey" -> Identifier,
        "="           -> Operator,
        "1"           -> Number
      )
  }

  test("should color type keywords and type names apart") {
    tokens("def f(x: int): Person") shouldContain ("int"    -> Constant)
    tokens("def f(x: int): Person") shouldContain ("Person" -> Type)
  }

  test("should color a name before a parenthesis as a call, but not a keyword") {
    tokens("select count(*), sum (x)") shouldContain ("sum"   -> Function)
    tokens("select count(*), sum (x)") shouldContain ("count" -> Keyword)
    tokens("where x in (1, 2)") shouldContain ("in"           -> Keyword)
  }

  test("should color a known member function after a dot") {
    tokens("select name.upper, t.n_name") shouldContain ("upper"  -> Function)
    tokens("select name.upper, t.n_name") shouldContain ("n_name" -> Identifier)
  }

  test("should color a keyword after a dot as a field, or a call when called") {
    tokens("select t.type, o.date") shouldContain ("type"    -> Identifier)
    tokens("select t.type, o.date") shouldContain ("date"    -> Identifier)
    tokens("where x.between(1, 2)") shouldContain ("between" -> Function)
    tokens("select sum\t(x)") shouldContain ("sum"           -> Function)
  }

  test("should color line and block comments") {
    tokens("select 1 -- note") shouldContain ("-- note" -> Comment)
    val block = tokens("---\nselect 1\n---\nfrom t")
    block.take(3).map(_._2) shouldBe Seq(Comment, Comment, Comment)
    block.last shouldBe ("t" -> Identifier)
  }

  test("should color strings across lines and inside interpolation") {
    tokens("'a' `b c`") shouldBe Seq("'a'" -> String, "`b c`" -> String)
    val s = tokens("\"\"\"x\ny ${n + 1} z\"\"\" from")
    s.last shouldBe ("from" -> Keyword)
    s shouldContain ("n"    -> Identifier)
    s shouldContain ("1"    -> Number)
  }

end WvletSyntaxTest

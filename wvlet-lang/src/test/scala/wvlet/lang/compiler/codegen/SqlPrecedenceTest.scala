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
package wvlet.lang.compiler.codegen

import wvlet.uni.test.UniTest

class SqlPrecedenceTest extends UniTest:

  private def idList(n: Int): String = (1 to n).mkString("id in (", ", ", ")")

  private def nanosOf(sql: String): Long = (1 to 3)
    .map { _ =>
      val start = System.nanoTime()
      SqlPrecedence.ofText(sql) shouldBe SqlPrecedence.Comparison
      System.nanoTime() - start
    }
    .min

  test("should read a long list in a time that grows with its length") {
    nanosOf(idList(5000))
    val short = nanosOf(idList(5000))
    val long  = nanosOf(idList(40000))
    debug(s"5000 ids: ${short} ns, 40000 ids: ${long} ns")
    // 8 times the text. A copy of the rest for each token would take about 64 times as long
    (long < short * 30) shouldBe true
  }

  test("should read a long text in quotes") {
    val text = "x" * 200000
    SqlPrecedence.ofText(s"'${text}'") shouldBe SqlPrecedence.Atom
    SqlPrecedence.ofText(s"a = '${text}'") shouldBe SqlPrecedence.Comparison
    SqlPrecedence.ofText("a || 'it''s or' || \"b\"\"and\"") shouldBe SqlPrecedence.Other
  }

  test("should find an operator after letters that are longer in lower case") {
    SqlPrecedence.ofText("city = 'İstanbul''da' or x = 'a'") shouldBe SqlPrecedence.Or
  }

end SqlPrecedenceTest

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
package wvlet.lang.engine.expr

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class SearchFunctionsTest extends UniTest:
  private def constant(v: Any): VExpr =
    v match
      case n: Long =>
        Const(n, PType.Int64)
      case s =>
        Const(s, PType.Str)

  private def call(name: String, args: Any*): Any = ScalarFunctions
    .lookup(name, args.map(constant))
    .get
    .eval(Batch.ofRows(1))
    .get(0)

  test("should mark words and cut texts") {
    call("highlight", "Un Café", "cafe", "<", ">", "words") shouldBe "Un <Café>"
    call("snippet", "a b c d e", "d", 2L, "<", ">", "words") shouldBe "…<d> e"
    call("highlight", null, "a", "<", ">", "words") shouldBe null
    call("highlight", "a", null, "<", ">", "words") shouldBe null
  }

  test("should take another query and tokenizer in each row") {
    val columns = Seq(
      Array("a reads", "a reads", "a reads", null),
      Array("a", "reading", "reading", "a"),
      Array("words", "words", "words+porter", "words")
    ).map(c => StrVec(c, null))
    val args = Seq(
      ColRef(0, PType.Str, "c0"),
      ColRef(1, PType.Str, "c1"),
      constant("<"),
      constant(">"),
      ColRef(2, PType.Str, "c2")
    )
    val out = ScalarFunctions.lookup("highlight", args).get.eval(Batch(columns.toArray, 4))
    (0 until 4).map(out.get) shouldBe Seq("<a> reads", "a reads", "a <reads>", null)
  }

  test("should reject a wrong query, size, and tokenizer") {
    def status(name: String, args: Any*): StatusCode =
      intercept[WvletLangException](call(name, args*)).statusCode
    status("highlight", "a", "\"a", "<", ">", "words") shouldBe StatusCode.SYNTAX_ERROR
    status("highlight", "a", "a", "<", ">", "letters") shouldBe StatusCode.INVALID_ARGUMENT
    status("snippet", "a", "a", 0L, "<", ">", "words") shouldBe StatusCode.INVALID_ARGUMENT
  }

end SearchFunctionsTest

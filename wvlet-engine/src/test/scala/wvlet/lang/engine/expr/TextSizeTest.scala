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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

class TextSizeTest extends UniTest:
  test("should count the texts and lists of a batch together") {
    TextSize.of("abc") shouldBe 3L
    TextSize.of(Seq(1, 2)) shouldBe 16L
    TextSize.of(null) shouldBe 0L
    TextSize.checkBatch("repeat", 1000L)
    val e = intercept[WvletLangException](TextSize.checkBatch("repeat", Long.MaxValue))
    e.getMessage shouldContain "repeat makes texts of"
  }

  test("should know the row functions that make larger texts") {
    val text  = Const("a", PType.Str)
    val count = Const(3L, PType.Int64)
    Seq(
      "repeat" -> Seq(text, count),
      "lpad"   -> Seq(text, count, text),
      "rpad"   -> Seq(text, count, text)
    ).foreach { (name, args) =>
      ScalarFunctions.lookup(name, args) match
        case Some(f: RowFn) =>
          TextSize.growing.contains(f.name) shouldBe true
        case other =>
          fail(s"${name} is not a row function: ${other}")
    }
  }

end TextSizeTest

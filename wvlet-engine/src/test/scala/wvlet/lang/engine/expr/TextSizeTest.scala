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
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.vector.Batch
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

  test("should refuse a batch whose texts fit one by one but not together") {
    // The rows share one text, so the batch takes little memory even when nothing refuses it
    val text = "a" * 1000000
    val rows = SpillCompat.maxHeapBytes / 8 / text.length + 1
    // The heap of Scala.js has no known limit
    if rows < Int.MaxValue then
      val repeat = RowFn("repeat", Nil, PType.Str, _ => text)
      repeat.eval(Batch.ofRows(1)).get(0) shouldBe text
      val e = intercept[WvletLangException](repeat.eval(Batch.ofRows(rows.toInt)))
      e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      e.getMessage shouldContain "repeat makes texts of"
  }

  test("should know the row functions that make larger texts") {
    val text  = Const("a", PType.Str)
    val count = Const(3L, PType.Int64)
    val list  = Const(Seq("a", "b"), PType.AnyT)
    Seq(
      "repeat"          -> Seq(text, count),
      "lpad"            -> Seq(text, count, text),
      "rpad"            -> Seq(text, count, text),
      "replace"         -> Seq(text, text, text),
      "regexp_replace"  -> Seq(text, text, text),
      "concat"          -> Seq(text, text),
      "concat_ws"       -> Seq(text, text, text),
      "array_to_string" -> Seq(list, text)
    ).foreach { (name, args) =>
      ScalarFunctions.lookup(name, args) match
        case Some(f: RowFn) =>
          (name -> TextSize.growing.contains(f.name)) shouldBe (name -> true)
        case other =>
          fail(s"${name} is not a row function: ${other}")
    }
  }

end TextSizeTest

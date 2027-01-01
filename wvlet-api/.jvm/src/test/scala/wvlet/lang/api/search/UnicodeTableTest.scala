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

import java.text.Normalizer

class UnicodeTableTest extends UniTest:
  private def requireJdkOfTable(): Unit =
    if Runtime.version().feature() != UnicodeTableGenerator.JdkVersion then
      val reason = s"The table is of the Unicode version of JDK ${UnicodeTableGenerator.JdkVersion}"
      if sys.env.get("CI").contains("true") then
        fail(
          s"${reason}. Keep a CI job on that JDK, or write the table for the new one and raise TextAnalyzer.Version"
        )
      ignore(reason)

  test("should hold what the generator writes") {
    requireJdkOfTable()
    if UnicodeTableData.classes != UnicodeTableGenerator.classes ||
      UnicodeTableData.folds != UnicodeTableGenerator.folds
    then
      fail(
        "UnicodeTableData is stale. Run: ./sbt \"apiJVM/Test/runMain wvlet.lang.api.search.UnicodeTableGenerator\", and raise TextAnalyzer.Version"
      )
  }

  test("should decode the classes and foldings of all code points") {
    requireJdkOfTable()
    val wrong = (0 to Character.MAX_CODE_POINT).filter { cp =>
      UnicodeTable.classOf(cp) != UnicodeTableGenerator.classOf(cp) ||
      UnicodeTable.fold(cp) != UnicodeTableGenerator.fold(cp)
    }
    wrong shouldBe Nil
  }

  test("should compose kana and Hangul as NFC does") {
    def nfc(base: Int, mark: Int): Int =
      val s = Normalizer.normalize(
        Character.toString(base) + Character.toString(mark),
        Normalizer.Form.NFC
      )
      if s.codePointCount(0, s.length) == 1 then
        s.codePointAt(0)
      else
        -1
    val kana =
      for
        base <- 0x3041 to 0x30ff
        mark <- List(0x3099, 0x309a)
      yield (base, mark)
    val syllables =
      for
        base <- 0x1100 to 0x1112
        mark <- 0x1161 to 0x1175
      yield (base, mark)
    val finals =
      for
        base <- 0xac00 to 0xac00 + 60
        mark <- 0x11a7 to 0x11c3
      yield (base, mark)
    (kana ++ syllables ++ finals).filter((base, mark) =>
      UnicodeTable.compose(base, mark) != nfc(base, mark)
    ) shouldBe Nil
  }

end UnicodeTableTest

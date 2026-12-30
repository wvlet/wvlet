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
package wvlet.lang.compiler

import wvlet.lang.api.StatementSecrets
import wvlet.lang.compiler.SourceFile
import wvlet.uni.test.UniTest

class SourceFileTest extends UniTest:
  test("find line and column positions") {
    val src = SourceFile.fromWvletString("a\nb\nc")
    src.length shouldBe 5

    test("find line index") {
      src.offsetToLine(0) shouldBe 0
      src.offsetToLine(1) shouldBe 0
      src.offsetToLine(2) shouldBe 1
      src.offsetToLine(3) shouldBe 1
      src.offsetToLine(4) shouldBe 2
    }

    test("find column index") {
      src.offsetToColumn(0) shouldBe 1
      src.offsetToColumn(1) shouldBe 2
      src.offsetToColumn(2) shouldBe 1
      src.offsetToColumn(3) shouldBe 2
      src.offsetToColumn(4) shouldBe 1
    }

    test("find startOfLine") {
      src.startOfLine(0) shouldBe 0
      src.startOfLine(1) shouldBe 0
      src.startOfLine(2) shouldBe 2
      src.startOfLine(3) shouldBe 2
      src.startOfLine(4) shouldBe 4
    }
  }

  test("should hide the secrets of the text that a reload brings") {
    var text = "select password: 'the-first-value'"
    val file =
      new VirtualFile:
        override def name: String                 = "a.wv"
        override def path: String                 = "a.wv"
        override def exists: Boolean              = true
        override def isDirectory: Boolean         = false
        override def listFiles: List[VirtualFile] = Nil
        override def lastUpdatedAt: Long          = 0L
        override def contentString: String        = text
    val src = SourceFile(file)
    src.hideSecrets("near 'the-first-value'") shouldBe "near '***'"
    src.hideSecrets("near 'harmless-value'") shouldBe "near 'harmless-value'"
    text = "select password: 'another-secret'"
    src.reload()
    src.hideSecrets("near 'another-secret'") shouldBe "near '***'"
  }

  test("hide the values of parameters, also in what is said about a copy of the text") {
    val source = SourceFile.fromWvletString("from t where a = 'bob' and password = 'kept-one'")
    source.hideSecrets("bob, kept-one") shouldBe "bob, ***"
    source.hideParameters(StatementSecrets.valuesOfParameters(Seq("bob")))
    source.hideSecrets("bob, kept-one") shouldBe "***, ***"
    val copy = SourceFile.fromWvletString(source.getContentAsString)
    copy.hideParametersOf(source)
    copy.hideSecrets("bob, kept-one") shouldBe "***, ***"
  }

end SourceFileTest

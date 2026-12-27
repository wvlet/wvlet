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
package wvlet.lang.ui.docs

import wvlet.lang.ui.playground.PlaygroundEngine
import wvlet.uni.test.UniTest

/**
  * Every ```wvlet run block of website/docs and website/blog runs on the engine the docs site runs
  * it on, and its `test` lines pass
  */
class DocExamplesTest extends UniTest:
  private val engine = PlaygroundEngine()

  test("should find runnable examples in the docs") {
    DocExamples.all.nonEmpty shouldBe true
  }

  DocExamples
    .all
    .foreach { e =>
      test(s"should run ${e.file}:${e.line}") {
        val out = engine.run(e.code, rowLimit = DocsRunner.rowLimit)
        DocsRunner.errorOf(out) shouldBe None
        out.result.exists(_.columns.nonEmpty) shouldBe true
      }
    }

end DocExamplesTest

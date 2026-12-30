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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.ui.playground.PlaygroundEngine
import wvlet.uni.test.UniTest

/**
  * Every ```wvlet block of README.md, website/docs, and website/blog parses. A `run` block also
  * runs on the engine the docs site runs it on, and its `test` lines pass. A `skip` block isn't
  * checked.
  */
class DocExamplesTest extends UniTest:
  private val engine = PlaygroundEngine()

  test("should find examples of the docs") {
    DocExamples.all.exists(_.mode == "run") shouldBe true
    DocExamples.all.exists(e => e.mode == "parse" && e.file.startsWith("website/docs/")) shouldBe
      true
    DocExamples.all.exists(_.file == "README.md") shouldBe true
  }

  DocExamples
    .all
    .foreach { e =>
      e.mode match
        case "run" =>
          test(s"should run ${e.file}:${e.line}") {
            val out = engine.run(e.code, rowLimit = DocsRunner.rowLimit)
            DocsRunner.errorOf(out) shouldBe None
            out.result.exists(_.columns.nonEmpty) shouldBe true
          }
        case "parse" =>
          test(s"should parse ${e.file}:${e.line}") {
            ParserPhase.parseOnly(CompilationUnit.fromWvletString(e.code))
          }
        case _ =>
    }

end DocExamplesTest

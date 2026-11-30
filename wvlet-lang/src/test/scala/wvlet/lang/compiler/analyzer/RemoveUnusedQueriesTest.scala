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
package wvlet.lang.compiler.analyzer

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

class RemoveUnusedQueriesTest extends UniTest:
  private def compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def defs = CompilationUnit.fromWvletString("""model m = {
      |  from [[1]] as t(a)
      |}""".stripMargin)

  private def query = CompilationUnit.fromWvletString("from [[2]] as t(a)")

  test("compile the units that define something, and the context unit") {
    val c      = compiler
    val (d, q) = (defs, query)
    val flow   = CompilationUnit.fromWvletString("""flow f = {
      |  stage s = from [[1]] as t(a)
      |}""".stripMargin)
    val tpe    = CompilationUnit.fromWvletString("type T = { a: int }")
    val others = List(d, q, flow, tpe)
    // The second compilation reads the kept answers
    (1 to 2).foreach { _ =>
      val main  = query
      val units = c.compileMultipleUnits(others, main).units
      units.exists(_.isFailed) shouldBe false
      units.exists(_ eq d) shouldBe true
      units.exists(_ eq flow) shouldBe true
      units.exists(_ eq tpe) shouldBe true
      units.exists(_ eq q) shouldBe false
      units.exists(_ eq main) shouldBe true
    }
  }

  test("look again at a unit that has another plan or was reloaded") {
    val unit = query
    unit.hasDefinitions shouldBe false
    unit.unresolvedPlan = ParserPhase.parseOnly(defs)
    unit.hasDefinitions shouldBe true
    unit.unresolvedPlan = ParserPhase.parseOnly(query)
    unit.hasDefinitions shouldBe false

    val defined = defs
    defined.unresolvedPlan = ParserPhase.parseOnly(defined)
    defined.hasDefinitions shouldBe true
    defined.reload()
    defined.hasDefinitions shouldBe false
  }

end RemoveUnusedQueriesTest

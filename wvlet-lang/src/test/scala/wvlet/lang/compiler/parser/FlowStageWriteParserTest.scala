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
package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.AppendTo
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.SaveTo
import wvlet.lang.model.plan.StageDef
import wvlet.uni.test.UniTest

/** A stage body ending with `save to` or `append to` writes its rows to that table */
class FlowStageWriteParserTest extends UniTest:
  private def stages(wv: String): Map[String, StageDef] =
    val plan  = ParserPhase.parseOnly(CompilationUnit.fromWvletString(wv))
    var found = List.empty[StageDef]
    plan.traverse { case f: FlowDef =>
      found = f.stages
    }
    found.map(s => s.name.name -> s).toMap

  test("parse save to and append to at the end of a stage body") {
    val s = stages("""flow F = {
        |  stage src = from [[1]] as t(id)
        |  stage saved = from src
        |    | where id > 0
        |    save to db.main.saved
        |  stage appended = from src append to db.main.log
        |    depends on saved
        |}""".stripMargin)
    s("saved").body.get shouldMatch { case _: SaveTo =>
    }
    s("saved").inputRefs.map(_.fullName) shouldBe List("src")
    s("appended").body.get shouldMatch { case _: AppendTo =>
    }
    s("appended").dependsOn.map(_.fullName) shouldBe List("saved")
  }

  test("reject the block form of save to in a stage") {
    val e = intercept[WvletLangException] {
      stages("""flow F = {
          |  stage src = from [[1]] as t(id)
          |  stage saved = from src save to db.main.saved {
          |    from src
          |  }
          |}""".stripMargin)
    }
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage shouldContain "without { } to write the rows"
  }

end FlowStageWriteParserTest

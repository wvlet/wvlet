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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/** `show versions in <table>`, and `describe <table>` as a statement after another query */
class ShowVersionsParserTest extends UniTest:
  private def parse(s: String): List[LogicalPlan] =
    WvletParser(CompilationUnit.fromWvletString(s)).parse() match
      case p: PackageDef =>
        p.statements
      case other =>
        List(other)

  test("parse show versions in a table") {
    parse("show versions in mydb.nation") shouldMatch {
      case List(Query(s: Show, _)) if s.showType == ShowType.versions =>
        s.inExpr.fullName shouldBe "mydb.nation"
    }
  }

  test("require a table in show versions") {
    intercept[WvletLangException] {
      parse("show versions")
    }.getMessage shouldContain "show versions in <table>"
  }

  test("read describe followed by a name as a new statement") {
    parse("show tables\ndescribe nation") shouldMatch { case List(_: Query, d: Describe) =>
      d.child shouldMatch { case _: TableRef =>
      }
    }
    parse("from nation\ndescribe") shouldMatch { case List(_: Describe) =>
    }
  }

end ShowVersionsParserTest

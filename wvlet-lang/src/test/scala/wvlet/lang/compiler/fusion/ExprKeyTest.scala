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
package wvlet.lang.compiler.fusion

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.Filter
import wvlet.uni.test.UniTest

class ExprKeyTest extends UniTest:

  /** The condition of `select * from t where <cond>` */
  private def condition(cond: String): Expression =
    val unit  = CompilationUnit(SourceFile.fromString("q.sql", s"select * from t where ${cond}"))
    var found = Option.empty[Expression]
    ParserPhase
      .parseOnly(unit)
      .traverse { case f: Filter =>
        found = Some(f.filterExpr)
      }
    found.get

  test("should give equal keys to conditions that differ in spaces and letter case") {
    ExprKey.of(condition("Lower(a) = 'x'")) shouldBe ExprKey.of(condition("lower( A )  = 'x'"))
    ExprKey.of(condition("lower(a) = 'x'")).isDefined shouldBe true
  }

  test("should give no key to a call whose value may change") {
    val calls = List(
      "random()",
      "uuid()",
      "uuidv7()",
      "nanoid()",
      "nanoid(10)",
      "gen_random_uuid()",
      "uuid_string()",
      "generate_uuid()",
      "shuffle(b)",
      "now()",
      "today()",
      "getdate()"
    )
    calls.filter(c => ExprKey.of(condition(s"a = ${c}")).isDefined) shouldBe Nil
  }

  test("should give no key to SQL text with a call that returns a new value, but one to the time") {
    def sql(text: String) = ExprKey.of(
      InterpolatedString(
        UnquotedIdentifier("sql", NoSpan),
        List(StringPart(text, NoSpan)),
        DataType.StringType,
        false,
        NoSpan
      )
    )
    sql("cast(uuid() as varchar)") shouldBe None
    sql("cast(now() as date)").isDefined shouldBe true
  }

end ExprKeyTest

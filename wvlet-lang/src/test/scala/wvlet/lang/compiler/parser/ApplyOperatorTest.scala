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
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.PartialQueryApply
import wvlet.lang.model.plan.Project
import wvlet.uni.test.UniTest

class ApplyOperatorTest extends UniTest:
  private def parse(q: String): LogicalPlan = WvletParser(CompilationUnit.fromWvletString(q))
    .parse()

  private def collect[A](plan: LogicalPlan)(f: PartialFunction[LogicalPlan, A]): List[A] =
    val found = List.newBuilder[A]
    plan.traverse {
      case p if f.isDefinedAt(p) =>
        found += f(p)
    }
    found.result()

  /** The applied names and argument counts, in source order */
  private def applied(q: String): List[(String, Int)] =
    collect(parse(q)) { case p: PartialQueryApply =>
      (p.partialQueryRef.fullName, p.args.size)
    }.reverse

  test("should apply an operator with `apply`") {
    applied("from org\napply reachable(manager, report)\nwhere origin = 'ann'") shouldBe
      List(("reachable", 2))
  }

  test("should apply a partial query without arguments on the same line") {
    applied("from org apply is_adult") shouldBe List(("is_adult", 0))
  }

  test("should accept `|` before `apply`") {
    applied("from org | apply in_segment('a') | apply is_adult") shouldBe
      List(("in_segment", 1), ("is_adult", 0))
  }

  test("should require `apply` before the name of a fragment") {
    for
      (call, hint) <- List(
        "is_adult"        -> "write 'apply is_adult'",
        "in_segment('a')" -> "write 'apply in_segment(...)'",
        "`is_adult`"      -> "write 'apply `is_adult`'"
      )
      q <- List(
        s"from org\n${call}",
        s"from org | ${call}",
        s"from org where id > 1 ${call}",
        s"def f = where id > 1 | ${call}",
        s"model m = {\n  from org\n  ${call}\n}"
      )
    do
      val e = intercept[WvletLangException](parse(q))
      e.statusCode shouldBe StatusCode.SYNTAX_ERROR
      (q, e.getMessage.contains(hint)) shouldBe (q, true)
  }

  test("should keep `|` optional before other operators") {
    parse("from org | where id > 1 | count")
    parse("from org\nwhere id > 1\ncount")
  }

  test("should read a backquoted `apply` as a fragment name") {
    applied("from org\napply `apply`\napply is_adult") shouldBe List(("apply", 0), ("is_adult", 0))
  }

  test("should keep `apply` usable as a function name") {
    val plan = parse("from [[1]] as t(x)\nselect apply([x], v -> v + 1) as y")
    collect(plan) { case p: Project =>
      p
    }.size shouldBe 1
    collect(plan) { case p: PartialQueryApply =>
      p
    } shouldBe Nil
  }

end ApplyOperatorTest

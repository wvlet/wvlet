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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.BracedRelation
import wvlet.lang.model.plan.FileRef
import wvlet.lang.model.plan.LogicalPlan
import wvlet.uni.test.UniTest

class SqlFileRelationTest extends UniTest:
  private def parse(sql: String): LogicalPlan = SqlParser(CompilationUnit.fromSqlString(sql))
    .parse()

  private def count(p: LogicalPlan)(f: PartialFunction[LogicalPlan, Unit]): Int =
    var n = 0
    p.traverse {
      case x if f.isDefinedAt(x) =>
        n += 1
    }
    n

  test("keep the aliases of files joined in parentheses visible, as of tables") {
    val p = parse("select a.id from ('a.csv' as a join 'b.csv' as b on a.id = b.id)")
    count(p) { case _: FileRef =>
      ()
    } shouldBe 2
    count(p) { case _: BracedRelation =>
      ()
    } shouldBe 0
  }

end SqlFileRelationTest

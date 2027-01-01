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
package wvlet.lang.model.plan

import wvlet.uni.test.UniTest
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.expr.UnquotedIdentifier
import wvlet.lang.model.plan.*

/** The statements that JDBC runs with executeUpdate() */
class ExecuteUpdateTest extends UniTest:

  test("Update trait should imply requiresExecuteUpdate") {
    val saveTo = SaveTo(EmptyRelation(NoSpan), UnquotedIdentifier("table1", NoSpan), Nil, NoSpan)
    saveTo.requiresExecuteUpdate shouldBe true

    val ctas = CreateTableAs(
      UnquotedIdentifier("table1", NoSpan),
      CreateMode.NoOverwrite,
      EmptyRelation(NoSpan),
      Nil,
      Nil,
      NoSpan
    )
    ctas.requiresExecuteUpdate shouldBe true

    val truncate = Truncate(UnquotedIdentifier("table1", NoSpan), NoSpan)
    truncate.requiresExecuteUpdate shouldBe true

    val query = Query(EmptyRelation(NoSpan), NoSpan)
    query.requiresExecuteUpdate shouldBe false
  }

end ExecuteUpdateTest

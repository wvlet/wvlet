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
package wvlet.lang.engine.plan

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.PushDownFilters
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.uni.test.UniTest

class VolatileLambdaTest extends UniTest:
  private def parse(sql: String): Expression = SqlParser(CompilationUnit.fromSqlString(sql))
    .expression()

  test("find volatile functions in the unbound expression") {
    for e <- Seq(
        "random()",
        "RANDOM()",
        "1 + uuid()",
        "uuidv7()",
        "nanoid(10, 'ab')",
        "list_transform(xs, lambda y: random())",
        "list_transform(xs, lambda y: list_transform(ys, lambda z: z + random()))",
        "list_reduce(xs, lambda a, b: a, random())",
        "case when y > 0 then 1 else random() end",
        "y in (1, random())",
        "y in (select random() from t)"
      )
    do
      (e -> Binder.callsVolatile(parse(e))) shouldBe (e -> true)
    for e <- Seq("y + 1", "'random()'", "random", "list_transform(xs, lambda y: abs(y))") do
      (e -> Binder.callsVolatile(parse(e))) shouldBe (e -> false)
  }

  test("find native functions") {
    val ulid = NativeExpression("ulid_string", Some(DataType.StringType), NoSpan)
    Binder.callsVolatile(ulid) shouldBe true
    Binder.callsVolatile(LambdaExpr(Nil, ulid, NoSpan)) shouldBe true
    // A function of the target database, which the engine doesn't evaluate
    Binder.callsVolatile(
      NativeExpression("not_implemented", Some(DataType.StringType), NoSpan)
    ) shouldBe false
  }

  test("keep a call of a volatile lambda over constants") {
    def call(isVolatile: Boolean) = TestRowFn(
      "list_transform",
      Seq(Const(List(1), PType.AnyT)),
      PType.AnyT,
      KeyedFn.ofLambda("y", isVolatile)(a => a(0))
    )
    call(true).isConstant shouldBe false
    PushDownFilters.isDeterministic(call(true)) shouldBe false
    BoundExprSimplifier.fold(call(true)).isInstanceOf[RowFn] shouldBe true
    call(false).isConstant shouldBe true
    BoundExprSimplifier.fold(call(false)).isInstanceOf[Const] shouldBe true
    // The binder finds the call by its signature
    call(true).display shouldBe call(true).display
    call(true).display shouldBe call(false).display
  }

end VolatileLambdaTest

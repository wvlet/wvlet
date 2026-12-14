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

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

import scala.compiletime.testing.typeCheckErrors

class RowFnConstructionTest extends UniTest:
  private val s = ColRef(0, PType.Str, "s")

  test("should not compile a row function of a closure outside the expression package") {
    typeCheckErrors("""RowFn("f", Seq(s), PType.Int64, _ => 1L)""").nonEmpty shouldBe true
    typeCheckErrors("""RowFn("f", Seq(s), PType.Int64, _ => 1L, false, FnRef.Unregistered)""")
      .nonEmpty shouldBe true
    val r = RowFn.of("reverse", Seq(s), PType.Str, FnRef.Scalar("reverse", Seq(s), 0), false)
    typeCheckErrors("""r.copy(f = (_: Array[Any]) => "x")""").nonEmpty shouldBe true
    typeCheckErrors("""r.copy(ref = FnRef.Unregistered)""").nonEmpty shouldBe true
    // What may be called here compiles
    typeCheckErrors("""r.withArgs(Seq(s)).display""") shouldBe Nil
  }

  test("should make a row function of a reference, with the id of the call that made it") {
    val r = RowFn.of("reverse", Seq(s), PType.Str, FnRef.Scalar("reverse", Seq(s), 0), false)
    ScalarFunctions.lookup("reverse", Seq(s)).map(_.id) shouldBe Some(r.id)
    r.withArgs(Seq(ColRef(1, PType.Str, "t"))).id == r.id shouldBe false
  }

end RowFnConstructionTest

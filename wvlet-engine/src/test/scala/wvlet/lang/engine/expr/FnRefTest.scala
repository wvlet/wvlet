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
package wvlet.lang.engine.expr

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class FnRefTest extends UniTest:
  private val s = ColRef(0, PType.Str, "s")

  private def evalRow(e: VExpr, values: Any*): Any =
    val vecs = e.children.zip(values).map((c, v) => Vec.fromValues(c.ptype, Seq(v))).toArray
    e match
      case r: RowFn =>
        r.copy(args = r.args.indices.map(i => ColRef(i, r.args(i).ptype, s"c${i}")))
          .eval(Batch(vecs, 1))
          .get(0)
      case other =>
        fail(s"Not a row function: ${other}")

  test("should hash a row function as the case class without its reference did") {
    val f: Array[Any] => Any = _ => 1
    val x                    = RowFn("f", Seq(s), PType.Int64, f, nullSafe = true)
    val legacy               = FnRefTest.legacy.RowFn("f", Seq(s), PType.Int64, f, true)
    x.hashCode shouldBe legacy.hashCode
  }

  test("should compare row functions without their references") {
    val f: Array[Any] => Any = _ => 1
    val x                    = RowFn("f", Seq(s), PType.Int64, f)
    val y                    = x.copy(ref = FnRef.Named("to_list", Nil))
    x shouldBe y
    x.hashCode shouldBe y.hashCode
    x shouldNotBe x.copy(f = (_: Array[Any]) => 1)
  }

  test("should record the scalar function call that made a row function") {
    val args = Seq(s)
    ScalarFunctions.lookup("reverse", args) match
      case Some(r: RowFn) =>
        r.ref shouldBe FnRef.Scalar("reverse", args, 0)
        val again = r.copy(f = FnRef.resolve(r.ref))
        (again.f eq r.f) shouldBe false
        evalRow(again, "abc") shouldBe "cba"
      case other =>
        fail(s"Not a row function: ${other}")
  }

  test("should make a scalar function over constant arguments again") {
    val args = Seq(s, Const(5L, PType.Int64), Const("*", PType.Str))
    ScalarFunctions.lookup("lpad", args) match
      case Some(r: RowFn) =>
        val again = r.copy(f = FnRef.resolve(r.ref))
        again.sig shouldBe r.sig
        evalRow(again, "ab", 5L, "*") shouldBe evalRow(r, "ab", 5L, "*")
      case other =>
        fail(s"Not a row function: ${other}")
  }

  test("should make registry functions of their parameters") {
    val r = RowFns("struct", Seq(s, s), PType.AnyT, nullSafe = true)("struct", Seq("a", "b"))
    r.ref shouldBe FnRef.Named("struct", List(Seq("a", "b")))
    val again = r.copy(f = FnRef.resolve(r.ref))
    again.sig shouldBe r.sig
    evalRow(again, "x", "y") shouldBe Map("a" -> "x", "b" -> "y")

    val iv  = Interval(1, 2, 0L)
    val add =
      RowFns("add_interval", Seq(ColRef(0, PType.Date, "d")), PType.Date)(
        "add_interval",
        iv,
        PType.Date,
        PType.Date
      )
    add.copy(f = FnRef.resolve(add.ref)).sig shouldBe add.sig
  }

  test("should reject functions that can't be made again") {
    intercept[WvletLangException] {
      FnRef.resolve(FnRef.Opaque("lambda"))
    }
    intercept[WvletLangException] {
      RowFns.resolve("no_such_entry", Nil)
    }
  }

end FnRefTest

object FnRefTest:
  object legacy:
    // The fields RowFn had before its reference, whose generated hash RowFn keeps
    case class RowFn(
        name: String,
        args: Seq[VExpr],
        ptype: PType,
        f: Array[Any] => Any,
        nullSafe: Boolean
    )

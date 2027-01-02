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
        again.display shouldBe r.display
        evalRow(again, "ab", 5L, "*") shouldBe evalRow(r, "ab", 5L, "*")
      case other =>
        fail(s"Not a row function: ${other}")
  }

  test("should make registry functions of their parameters") {
    val r = RowFns("struct", Seq(s, s), PType.AnyT, nullSafe = true)("struct", Seq("a", "b"))
    r.ref shouldBe FnRef.Named("struct", List(Seq("a", "b")))
    val again = r.copy(f = FnRef.resolve(r.ref))
    again.display shouldBe r.display
    evalRow(again, "x", "y") shouldBe Map("a" -> "x", "b" -> "y")

    val iv  = Interval(1, 2, 0L)
    val add =
      RowFns("add_interval", Seq(ColRef(0, PType.Timestamp, "t")), PType.Timestamp)(
        "add_interval",
        iv
      )
    val added = add.copy(f = FnRef.resolve(add.ref))
    added.display shouldBe add.display
    val day = 86400000000L
    // 1970-01-01 plus a month and two days
    evalRow(added, 0L) shouldBe 33 * day
  }

  test("should make lambda calls over lists of their bound bodies") {
    val xs                     = ColRef(0, PType.AnyT, "xs")
    val x                      = ColRef(0, PType.Int64, "x")
    val acc                    = ColRef(0, PType.Int64, "acc")
    val y                      = ColRef(1, PType.Int64, "y")
    val plus                   = Arith(ArithOp.Add, x, Const(1L, PType.Int64), PType.Int64)
    def common(name: String)   = Seq(name, PType.AnyT, s"text-${name}", false, false)
    def again(r: RowFn): RowFn =
      val x = r.copy(f = FnRef.resolve(r.ref))
      x.display shouldBe r.display
      x
    val transform =
      RowFns("list_transform", Seq(xs), PType.AnyT)(
        "list_lambda",
        (common("list_transform") ++ Seq(plus, PType.Int64))*
      )
    evalRow(again(transform), List(1L, 2L)) shouldBe List(2L, 3L)
    val filter =
      RowFns("list_filter", Seq(xs), PType.AnyT)(
        "list_lambda",
        (common("list_filter") ++ Seq(Compare(CmpOp.Gt, x, Const(1L, PType.Int64)), PType.Int64))*
      )
    evalRow(again(filter), List(1L, 2L, 3L)) shouldBe List(2L, 3L)
    val sum    = Arith(ArithOp.Add, acc, y, PType.Int64)
    val reduce =
      RowFns("list_reduce", Seq(xs), PType.Int64)(
        "list_reduce_lambda",
        (common("list_reduce") ++ Seq(sum, PType.Int64, PType.Int64, PType.Int64, false))*
      )
    evalRow(again(reduce), List(1L, 2L, 3L)) shouldBe 6L
    val zip =
      RowFns("zip_with", Seq(xs, xs), PType.AnyT)(
        "zip_with_lambda",
        (
          Seq(PType.AnyT, PType.AnyT, "text-zip", false, false) ++
            Seq(Arith(ArithOp.Add, acc, y, PType.Int64), PType.Int64, PType.Int64)
        )*
      )
    evalRow(again(zip), List(1L, 2L), List(10L, 20L)) shouldBe List(11L, 22L)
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

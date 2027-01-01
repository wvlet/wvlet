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
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.expr.*
import wvlet.uni.test.UniTest

/** `x is null` tests x where `x = ...` names a column, a grouping key, or an argument */
class IsNullItemTest extends UniTest:
  private def item(s: String): SingleColumn = WvletParser(CompilationUnit.fromWvletString(s))
    .selectItem()

  test("read `x is null` as a test in a select item") {
    item("x is null") shouldMatch {
      case SingleColumn(n, Eq(x: Identifier, _: NullLiteral, _), _) if n.isEmpty =>
        x.leafName shouldBe "x"
    }
    item("x is not null") shouldMatch {
      case SingleColumn(n, NotEq(_: Identifier, _: NullLiteral, _), _) if n.isEmpty =>
    }
    item("x is null as y") shouldMatch {
      case SingleColumn(n, Eq(_: Identifier, _: NullLiteral, _), _) if n.leafName == "y" =>
    }
    item("`x` is null") shouldMatch {
      case SingleColumn(n, Eq(_: Identifier, _: NullLiteral, _), _) if n.isEmpty =>
    }
    item("x /* c */ is null") shouldMatch {
      case SingleColumn(n, Eq(_: Identifier, _: NullLiteral, _), _) if n.isEmpty =>
    }
    item("x is null and y = 1") shouldMatch {
      case SingleColumn(n, _: And, _) if n.isEmpty =>
    }
  }

  test("read `x = ...` as a name in a select item") {
    item("x = null") shouldMatch {
      case SingleColumn(n, _: NullLiteral, _) if n.leafName == "x" =>
    }
    item("x = y") shouldMatch {
      case SingleColumn(n, y: Identifier, _) if n.leafName == "x" && y.leafName == "y" =>
    }
    item("x = (y is null)") shouldMatch {
      case SingleColumn(n, _: ParenthesizedExpression, _) if n.leafName == "x" =>
    }
  }

  test("take the whole rest of an item after `x =` as the value") {
    for value <- List(
        "y > 1",
        "y and z",
        "not y",
        "y = z",
        "y is null",
        "y in (1, 2)",
        "y like 'a%' or z",
        "y between 1 and 2"
      )
    do
      val expected =
        nodes(s"from t select (${value}) as x") { case p: ParenthesizedExpression =>
          p.child.getClass
        }
      def valueClass(text: String) =
        nodes(text) {
          case SingleColumn(n, e, _) if n.leafName == "x" =>
            e.getClass
          case k: UnresolvedGroupingKey if k.name.leafName == "x" =>
            k.child.getClass
          case a: FunctionArg if a.name.exists(_.name == "x") =>
            a.value.getClass
        }
      for text <- List(
          s"from t select x = ${value}, b",
          s"from t add x = ${value}",
          s"from t group by x = ${value}",
          s"from t group by a agg x = ${value}",
          s"from m(x = ${value}, 1)",
          s"run flow f(x = ${value})",
          s"call f(x = ${value})",
          s"from t activate('a', x = ${value})"
        )
      do
        valueClass(text) shouldBe expected
  }

  test("keep a comparison that doesn't start with a name and =") {
    for text <- List("(x = y) and z", "t.x = y", "_ = 1", "1 = x", "(x = y) as b", "x != y") do
      item(text) shouldMatch {
        case c: SingleColumn if c.nameExpr.isEmpty || c.nameExpr.leafName == "b" =>
      }
    // An argument of a function is a comparison, unless the function has a parameter x
    nodes("from t select count_if(x = y and z) as n") { case a: FunctionArg =>
      (a.name, a.value.isInstanceOf[And])
    } shouldBe List((None, true))
  }

  test("print parentheses only where x = v would name the rest of the item") {
    def printed(query: String): String = WvletGenerator().print(
      WvletParser(CompilationUnit.fromWvletString(query)).parse()
    )
    printed("from t select count_if(x = y and z) as n") shouldContain "count_if(x = y and z)"
    for text <- List("from f((x = y) and z)", "from f((x = y and z))") do
      printed(text) shouldContain "(x = y"
      printed(printed(text)) shouldBe printed(text)
  }

  test("refuse a second name") {
    for text <- List("x = y as z", "x = y > 1 as z") do
      intercept[WvletLangException](item(text)).getMessage shouldContain
        "The column already has the name x"
  }

  private def nodes[A](query: String)(f: PartialFunction[Any, A]): List[A] =
    val found            = List.newBuilder[A]
    def go(x: Any): Unit =
      f.lift(x).foreach(found += _)
      x match
        case xs: Iterable[?] =>
          xs.foreach(go)
        case p: Product =>
          p.productIterator.foreach(go)
        case _ =>
    go(WvletParser(CompilationUnit.fromWvletString(query)).parse())
    found.result()

  test("read `x is null` as a test in a grouping key") {
    def keys(query: String) =
      nodes(query) { case k: UnresolvedGroupingKey =>
        (k.name.isEmpty, k.child.isInstanceOf[Eq])
      }
    keys("from t group by x is null") shouldBe List((true, true))
    keys("from t group by x = y").map(_._1) shouldBe List(false)
  }

  test("read `x is null` as a test in an activate argument") {
    def names(args: String) =
      nodes(s"from t activate('a', ${args})") { case a: FunctionArg =>
        a.name.map(_.name)
      }
    names("x is null") shouldBe List(None)
    names("x = 1") shouldBe List(Some("x"))
  }

end IsNullItemTest

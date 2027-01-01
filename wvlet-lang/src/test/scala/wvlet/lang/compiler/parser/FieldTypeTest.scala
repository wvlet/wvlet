package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.model.plan.FieldDef
import wvlet.lang.model.plan.FlowJump
import wvlet.lang.model.plan.PackageDef
import wvlet.lang.model.plan.TypeDef
import wvlet.uni.test.UniTest

/** Types of the fields of a table or a type */
class FieldTypeTest extends UniTest:
  private def parse(text: String) = ParserPhase.parseOnly(CompilationUnit.fromWvletString(text))

  test("read nested types of fields") {
    for tpe <- List(
        "array[array[int]]",
        "map[string, array[int]]",
        "array[map[string, decimal[10, 2]]]",
        "array[int]",
        "decimal[15, 2]",
        "int"
      )
    do
      val plan = parse(s"table t = {\n  grid: ${tpe} not null\n  id: int\n}")
      plan shouldMatch { case PackageDef(_, List(t: TypeDef), _, _) =>
        t.elems.size shouldBe 2
        t.elems.head shouldMatch { case f: FieldDef =>
          f.notNull shouldBe true
        }
      }
      val printed = WvletGenerator().print(plan)
      // Without the spaces and quotes, which nested types are printed with in part
      printed.replaceAll("[` ]", "") shouldContain s"grid:${tpe.replace(" ", "")}notnull"
      WvletGenerator().print(parse(printed)) shouldBe printed
  }

  test("read the bound of a field's type argument") {
    parse("table t = {\n  xs: array[a of b]\n}")
  }

  test("keep jumps with a pipe, and lambdas in a stage") {
    def jumps(stage: String): Int =
      var n = 0
      parse(s"flow f = {\n  stage s = ${stage}\n}").traverse { case _: FlowJump =>
        n += 1
      }
      n
    jumps("from users where active | -> Onboarding") shouldBe 1
    jumps("from users where xs.exists(x -> x > 1)") shouldBe 0
    jumps("from users select xs.transform(x -> y) as ys") shouldBe 0
  }

  test("read a lambda after a stage with an error") {
    val parsed = ParserPhase.parseIntact(
      CompilationUnit.fromWvletString(
        "flow f = {\n  stage s = from t where a = = b\n}\n;\nfrom t select {f: x -> y}"
      )
    )
    parsed.errors.size shouldBe 1
  }

end FieldTypeTest

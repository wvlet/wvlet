package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.expr.LambdaExpr
import wvlet.lang.model.plan.FlowRoute
import wvlet.uni.test.UniTest

class FlowRouteParserTest extends UniTest:

  private def parse(cases: String): FlowRoute =
    val unit = CompilationUnit.fromWvletString(
      s"flow F = {\n  stage check = from users | route { ${cases} }\n}"
    )
    var route = Option.empty[FlowRoute]
    ParserPhase
      .parseOnly(unit)
      .traverse { case r: FlowRoute =>
        route = Some(r)
      }
    route.get

  private def targetsOf(r: FlowRoute): List[String] =
    r.cases.map(_.target.fullName) ++ r.elseTarget.map(_.fullName)

  test("end a condition at the arrow after a name") {
    List(
      "case _.score > min_score -> high else -> low",
      "case active -> high else -> low",
      "case (active) -> high else -> low",
      "case _.score > min_score -> high; case active -> low",
      "case active -> high -- the active ones\n case _.score > min_score -> low"
    ).foreach { cases =>
      targetsOf(parse(cases)) shouldBe List("high", "low")
    }
    targetsOf(parse("case _.score > min_score -> high")) shouldBe List("high")
    // A stage may have the name of a keyword that isn't reserved
    targetsOf(parse("case _.score > min_score -> merge else -> count")) shouldBe
      List("merge", "count")
  }

  test("keep lambdas in the arguments of a condition") {
    List("case _.tags.exists(x -> x) -> high", "case _.tags.exists((x) -> x) -> high").foreach {
      cases =>
        val r = parse(cases)
        targetsOf(r) shouldBe List("high")
        var lambdas = 0
        r.cases
          .flatMap(_.condition)
          .foreach(
            _.traverseExpressions { case _: LambdaExpr =>
              lambdas += 1
            }
          )
        lambdas shouldBe 1
    }
  }

end FlowRouteParserTest

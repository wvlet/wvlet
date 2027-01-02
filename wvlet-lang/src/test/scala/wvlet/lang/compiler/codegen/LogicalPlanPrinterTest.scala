package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.test.UniTest

class LogicalPlanPrinterTest extends UniTest:
  test("should print the default of a parameter") {
    val unit = CompilationUnit.fromWvletString("def f(a: int, b: int = 42): int = a + b")
    ParserPhase.parseOnly(unit).pp shouldContain "b: int = 42"
  }

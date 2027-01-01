package wvlet.lang.model

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.compiler.VariableValue
import wvlet.lang.model.expr.DurationLiteral
import wvlet.lang.model.expr.DurationUnit
import wvlet.uni.test.UniTest

class LiteralValuesTest extends UniTest:

  test("should print a whole double with its fraction on every platform") {
    def sqlOf(v: Double): String = VariableValue.Number(v).toLiteral(NoSpan).sqlExpr
    sqlOf(2.0) shouldBe "2.0"
    sqlOf(-3.0) shouldBe "-3.0"
    sqlOf(0.5) shouldBe "0.5"
  }

  test("should keep a very long duration positive") {
    DurationLiteral(2, DurationUnit.Days, NoSpan).toMillis shouldBe 172800000L
    for
      unit  <- DurationUnit.values
      value <- List(200000000000L, Long.MaxValue)
    do
      val millis = DurationLiteral(value, unit, NoSpan).toMillis
      (millis > 0) shouldBe true
      (System.currentTimeMillis() + millis > 0) shouldBe true
  }

end LiteralValuesTest

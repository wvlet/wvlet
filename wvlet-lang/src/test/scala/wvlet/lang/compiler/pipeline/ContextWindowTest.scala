package wvlet.lang.compiler.pipeline

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.InterpolatedString
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.StringPart
import wvlet.uni.test.UniTest

class ContextWindowTest extends UniTest:
  private def sqlTemplate(text: String) = InterpolatedString(
    NameExpr.fromString("sql"),
    List(StringPart(text, NoSpan)),
    DataType.TimestampType(DataType.TimestampField.TIMESTAMP, withTimeZone = false),
    isTripleQuote = false,
    NoSpan
  )

  test("read the build's time in stdlib now() on every dialect") {
    ContextWindow.isContext(sqlTemplate("now() AT TIME ZONE 'UTC'")) shouldBe true
    ContextWindow.isContext(
      sqlTemplate("cast(current_timestamp AT TIME ZONE 'UTC' as timestamp(6))")
    ) shouldBe true
    ContextWindow.isContext(sqlTemplate("sysdate()")) shouldBe true
  }

  test("not treat other volatile SQL as the build's time") {
    ContextWindow.isContext(sqlTemplate("now() + random()")) shouldBe false
  }

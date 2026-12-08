package wvlet.lang.compiler.parser

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.TimestampField
import wvlet.lang.model.expr.GenericLiteral
import wvlet.uni.test.UniTest

/** SQL typed literals for times have the types DuckDB and Trino give them */
class SqlTimestampLiteralTest extends UniTest:
  private def literalTypes(sql: String): List[DataType] =
    val plan  = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
    var types = List.empty[DataType]
    plan.traverseExpressions { case g: GenericLiteral =>
      types = types :+ g.literalType
    }
    types

  test("should type a timestamp literal as a timestamp without a time zone") {
    literalTypes("select timestamp '2024-02-29 12:00:00'") shouldBe
      List(DataType.TimestampType(TimestampField.TIMESTAMP, withTimeZone = false))
  }

  test("should type a time literal as a time without a time zone") {
    literalTypes("select time '12:00:00'") shouldBe
      List(DataType.TimestampType(TimestampField.TIME, withTimeZone = false))
  }

  test("should keep the time zone of a timestamptz literal") {
    literalTypes("select timestamptz '2024-02-29 12:00:00+09'") shouldBe
      List(DataType.TimestampType(TimestampField.TIMESTAMP, withTimeZone = true))
  }

end SqlTimestampLiteralTest

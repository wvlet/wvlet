package wvlet.lang.compiler.parser

import wvlet.uni.test.UniTest
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.*
import wvlet.lang.model.expr.*

class SqlUpdateParserTest extends UniTest:

  private def parse(sql: String): LogicalPlan =
    SqlParser(CompilationUnit.fromSqlString(sql)).parse() match
      case PackageDef(_, statements, _, _) =>
        statements.head
      case other =>
        other

  test("should parse UPDATE ... SET ... WHERE") {
    parse("update accounts set balance = balance + $1, note = 'x' where id = 3") match
      case u: UpdateRows =>
        u.target.toString shouldContain "accounts"
        u.assignments.map(_.target.leafName) shouldBe List("balance", "note")
        u.assignments.head.expr shouldMatch {
          case ArithmeticBinaryExpr(BinaryExprType.Add, _, _, _) =>
        }
        u.cond.isDefined shouldBe true
      case other =>
        fail(s"Unexpected plan: ${other}")
  }

  test("should parse UPDATE without WHERE") {
    parse("UPDATE t SET a = 1") match
      case u: UpdateRows =>
        u.cond shouldBe None
      case other =>
        fail(s"Unexpected plan: ${other}")
  }

  test("should parse DOUBLE PRECISION casts") {
    parse("select ('0.5'::double precision), cast(1 as DOUBLE PRECISION)") match
      case Query(Project(_, items, _), _) =>
        items.map(_.dataType.typeName.name) shouldBe List("double", "double")
      case other =>
        fail(s"Unexpected plan: ${other}")
  }

end SqlUpdateParserTest

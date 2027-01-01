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

  test("should parse MERGE INTO as a keyed append with when clauses") {
    parse("""merge into users u using staged s on u.id = s.id
             |when matched and s.op = 'd' then delete
             |when matched then update set visits = u.visits + s.visits
             |when not matched then insert (id, visits) values (s.id, s.visits)
             |when not matched by source then delete""".stripMargin) match
      case a: AppendTo =>
        a.keyColumns.map(_.leafName) shouldBe List("id")
        a.mergeClauses.map(_.kind) shouldBe
          List(MergeKind.Matched, MergeKind.Matched, MergeKind.Unmatched, MergeKind.Missing)
        // The aliases become the table's name and `new`
        a.mergeClauses.head.condition.get.toString shouldContain "new"
        a.mergeClauses(1).action.toString shouldContain "users"
        a.mergeClauses(2).action shouldMatch { case MergeAction.Insert(List(_, _)) =>
        }
      case other =>
        fail(s"Unexpected plan: ${other}")
  }

  test("should reject MERGE ON conditions other than same-named key columns") {
    intercept[wvlet.lang.api.WvletLangException] {
      parse("merge into users u using staged s on u.id = s.user_id when matched then delete")
    }.getMessage shouldContain "same-named columns"
  }

  test("should reject an action its MERGE clause can't take") {
    for (clause, message) <- List(
        "when matched then insert (id) values (s.id)" -> "takes update or delete, not insert",
        "when not matched then delete"                -> "takes insert",
        "when matched then insert values (1)"         -> "needs a column list"
      )
    do
      intercept[wvlet.lang.api.WvletLangException] {
        parse(s"merge into users u using staged s on u.id = s.id ${clause}")
      }.getMessage shouldContain message
  }

  test("should take the source table's name as its MERGE alias by default") {
    parse("merge into users using staged on users.id = staged.id when matched then delete") match
      case a: AppendTo =>
        a.keyColumns.map(_.leafName) shouldBe List("id")
      case other =>
        fail(s"Unexpected plan: ${other}")
  }

end SqlUpdateParserTest

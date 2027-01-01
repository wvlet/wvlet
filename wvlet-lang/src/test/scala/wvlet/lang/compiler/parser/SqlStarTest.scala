package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.LogicalPlan
import wvlet.uni.test.UniTest

class SqlStarTest extends UniTest:
  private def parse(sql: String): LogicalPlan = ParserPhase.parseOnly(
    CompilationUnit.fromSqlString(sql)
  )

  for sql <- List(
      "select 1 as *",
      "drop table *",
      "create table * (a int)",
      "select * from a join b using (*)",
      "select * from a as *",
      "with * as (select 1) select 1",
      "describe input *"
    )
  do
    test(s"should not take a star as a name: ${sql}") {
      intercept[WvletLangException](parse(sql)).statusCode shouldBe StatusCode.SYNTAX_ERROR
    }

  for sql <- List(
      "select * from a",
      "select a.*, b.* from a, b",
      "select (*) from a",
      "select count(*), count(a.*) from a",
      "select s.a.* from s.a",
      "select 2 * 3 as x",
      "select count(*) over () from a"
    )
  do
    test(s"should read a star in its places: ${sql}") {
      parse(sql)
    }

end SqlStarTest

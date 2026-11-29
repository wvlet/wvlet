package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

class SqlTrailingTokensTest extends UniTest:
  private def parse(sql: String): LogicalPlan = SqlParser(CompilationUnit.fromSqlString(sql))
    .parse()

  private def syntaxError(sql: String): String =
    val e = intercept[WvletLangException](parse(sql))
    e.statusCode shouldBe StatusCode.SYNTAX_ERROR
    e.getMessage

  test("should reject a misspelled WHERE instead of dropping the filter") {
    syntaxError("select id from t a whree id = 1") shouldContain "whree"
    syntaxError("delete from t whree id = 1") shouldContain "whree"
  }

  test("should reject QUALIFY with a workaround") {
    syntaxError("select id from t a qualify row_number() over (order by id) = 1") shouldContain
      "QUALIFY is not supported"
  }

  test("should reject tokens after a complete statement") {
    syntaxError("select 1) ")
    syntaxError("select id from t limit 1 2")
  }

  test("should accept statement separators and comments at the end") {
    Seq("select 1", "select 1;", "select 1; select 2", "select 1 -- end", "select 1; -- end")
      .foreach { sql =>
        parse(sql) match
          case p: PackageDef =>
            p.statements.nonEmpty shouldBe true
          case other =>
            fail(s"Unexpected plan: ${other}")
      }
  }

  private def query(sql: String): Relation =
    parse(sql) match
      case PackageDef(_, List(q: Query), _, _) =>
        q.child
      case other =>
        fail(s"Unexpected plan: ${other}")

  test("should read OFFSET and FETCH after a relation as clauses, not as its alias") {
    query("select * from t offset 2") shouldMatch { case _: Offset =>
    }
    query("select * from t fetch first 2 rows only") shouldMatch { case l: Limit =>
      l.limit.value shouldBe 2L
    }
    query("select * from t offset 1 rows fetch next row only") shouldMatch {
      case Limit(_: Offset, n, _) =>
        n.value shouldBe 1L
    }
    query("select * from t offset 2 limit 3") shouldMatch { case Limit(_: Offset, _, _) =>
    }
    query("select * from t offset") shouldMatch { case Project(_: AliasedRelation, _, _) =>
    }
  }

  test("should read clauses after GROUP BY keys as clauses, not as key aliases") {
    query("select a from t group by a offset 2") shouldMatch { case _: Offset =>
    }
    parse("insert into table s select a from t group by a cluster by a")
  }

  test("should apply a trailing ORDER BY and LIMIT to the whole set operation") {
    for sql <- Seq(
        "(select 1 as x) union all (select 2 as x) order by x limit 1",
        "select 1 as x union all (select 2 as x) order by x limit 1",
        "select 1 as x union all select 2 as x order by x limit 1",
        "select 1 as x union all select 2 as x union all select 3 as x order by x limit 1",
        "select 1 as x union all select 2 as x union all (select 3 as x) order by x limit 1"
      )
    do
      query(sql) shouldMatch { case Limit(Sort(_: Union, _, _), _, _) =>
      }
  }

  test("should keep table function arguments") {
    query("select * from generate_series(1, 3)") shouldMatch {
      case Project(f: TableFunctionCall, _, _) =>
        f.args.size shouldBe 2
    }
  }

  test("should keep an alias after TABLESAMPLE") {
    query("select * from t tablesample bernoulli (20) as s") shouldMatch {
      case Project(_: AliasedRelation, _, _) =>
    }
  }

end SqlTrailingTokensTest

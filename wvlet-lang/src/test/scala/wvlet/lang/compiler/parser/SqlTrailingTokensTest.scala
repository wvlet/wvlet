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

  test("should reject a CASE without a branch") {
    syntaxError("select (case e end)") shouldContain "Expected 'when'"
    syntaxError("select case e else 1 end") shouldContain "Expected 'when'"
  }

  test("should reject QUALIFY without a window function") {
    syntaxError("select id from t a qualify id = 1") shouldContain "QUALIFY needs a window function"
    val rn = "qualify row_number() over (order by id) = 1"
    syntaxError(s"select id from t ${rn} order by 2") shouldContain "out of range"
    syntaxError(s"select distinct id from t ${rn} order by 2") shouldContain "out of range"
    parse("select id from t a qualify row_number() over (order by id) = 1")
    parse("select id, row_number() over (order by id) as rn from t qualify rn = 1 order by id")
  }

  test("should reject a CTE name defined twice in one WITH") {
    syntaxError("with cte1 as (select 42), cte1 as (select 42) select * from cte1") shouldContain
      "Duplicate CTE name cte1"
    syntaxError("with src as (select 'a' as k), SRC as (select 'b' as k) select * from src")
    parse("with a as (select 1 as x), b as (select x from a) select * from b")
    parse("with a as (select 1 as x) select * from (with a as (select 2 as x) select x from a) s")
  }

  test("should reject a window frame that ends before it starts") {
    def frame(f: String): String = s"select sum(a) over (order by a ${f}) from t"
    Seq(
      "rows between current row and 1 preceding",
      "range between 1 following and current row",
      "rows between 1 following and 1 preceding",
      "range between unbounded following and unbounded preceding",
      "range between unbounded preceding and unbounded preceding",
      "rows 1 following",
      "range between -1 preceding and current row",
      "range between current row and -1 following"
    ).foreach(f => syntaxError(frame(f)))
    Seq(
      "rows between 2 preceding and 1 preceding",
      "rows between 1 following and 2 following",
      "range between unbounded preceding and current row",
      "rows between current row and unbounded following",
      "rows 1 preceding",
      "rows unbounded preceding"
    ).foreach(f => parse(frame(f)))
  }

  test("should reject tokens after a complete statement") {
    syntaxError("select 1) ")
    syntaxError("select id from t limit 1 2")
  }

  test("should accept statement separators and comments at the end") {
    Seq(
      "select 1"                -> 1,
      "select 1;"               -> 1,
      "select 1; select 2"      -> 2,
      "select 1 -- end"         -> 1,
      "select 1; -- end"        -> 1,
      "select 1; select 2; -- " -> 2
    ).foreach { (sql, statements) =>
      parse(sql) match
        case p: PackageDef =>
          (sql, p.statements.size) shouldBe (sql, statements)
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
      query(sql) shouldMatch { case Limit(Sort(_: Union, _, _, _), _, _) =>
      }
  }

  for sql <- Seq(
      "select * from ((select 1 as x) union all select 2 as x order by x limit 1) t",
      "select * from ((select 1 as x) except select 2 as x order by x limit 1) t",
      "select a from t where a > 1 distribute by a sort by a limit 10",
      "select a from t group by a sort by a limit 10",
      "values (2), (1) order by 1 limit 1",
      "values (1) union all select 2",
      "select * from (values (1) union all select 2) t",
      "select 1 fetch first 1 row only",
      "select 1 as x fetch next row only",
      "select 1 cluster by x",
      "(select a from t) union all select a from u where a > 1 cluster by a",
      "select a, b from t group by a, b",
      "select a, count(*) from t group by a, grouping sets ((b), ())",
      "select a, count(*) from t group by rollup(a, b) order by a"
    )
  do
    test(s"should parse: ${sql}") {
      parse(sql)
    }

  test("should keep the LIMIT after Hive partition clauses") {
    query("select a from t where a > 1 distribute by a sort by a limit 10") shouldMatch {
      case Limit(_: PartitioningHint, _, _) =>
    }
  }

  test("should require commas between GROUP BY keys") {
    syntaxError("select a from t group by a, 1 limt 10") shouldContain "10"
    syntaxError("select a from t group by a b c") shouldContain "c"
  }

  test("should keep table function arguments") {
    query("select * from generate_series(1, 3)") shouldMatch {
      case Project(f: TableFunctionCall, _, _) =>
        f.args.size shouldBe 2
    }
  }

  test("should sample the table before TABLESAMPLE, not its join") {
    Seq(
      "a cross join b tablesample bernoulli (10)",
      "a, b tablesample bernoulli (10)",
      "a left join b tablesample bernoulli (10) on a.x = b.x"
    ).foreach { from =>
      query(s"select * from ${from}") shouldMatch {
        case Project(Join(_, _, _: Sample, _, _, _), _, _) =>
      }
    }
    query("select * from a cross join unnest(a.xs) as t(x) tablesample bernoulli (10)") shouldMatch {
      case Project(Sample(_: Join, _, _, _, _, _), _, _) =>
    }
    query("select * from (a cross join b) tablesample bernoulli (10)") shouldMatch {
      case Project(Sample(_: Join, _, _, _, _, _), _, _) =>
    }
  }

  test("should sample the rows of FROM with USING SAMPLE") {
    def sampleOf(sample: String): (Option[SamplingMethod], SamplingSize) =
      query(s"select x from a, b using sample ${sample}") match
        case Project(Sample(_: Join, method, size, _, _, _), _, _) =>
          (method, size)
        case other =>
          fail(s"Not a sample of the join: ${other}")
    sampleOf("bernoulli (5%)") shouldBe (Some(SamplingMethod.bernoulli), SamplingSize.Percentage(5))
    sampleOf("reservoir (5 rows)") shouldBe (Some(SamplingMethod.reservoir), SamplingSize.Rows(5))
    sampleOf("10% (bernoulli)") shouldBe
      (Some(SamplingMethod.bernoulli), SamplingSize.Percentage(10))
    sampleOf("10 (bernoulli)") shouldBe
      (Some(SamplingMethod.bernoulli), SamplingSize.Percentage(10))
    sampleOf("10 (reservoir)") shouldBe (Some(SamplingMethod.reservoir), SamplingSize.Rows(10))
    sampleOf("0.5 percent") shouldBe (Some(SamplingMethod.system), SamplingSize.Percentage(0.5))
    sampleOf("5") shouldBe (Some(SamplingMethod.reservoir), SamplingSize.Rows(5))
    sampleOf("10 percent") shouldBe (Some(SamplingMethod.system), SamplingSize.Percentage(10))

    query(
      "select x, sum(y) over w as s from a where x > 1 window w as (order by x) qualify s > 1 " +
        "using sample 5 rows order by x limit 3"
    ) shouldMatch {
      case Limit(Sort(Qualify(Project(Filter(_: Sample, _, _), _, _), _, _), _, _, _), _, _) =>
    }
  }

  test("should keep an alias after TABLESAMPLE") {
    query("select * from t tablesample bernoulli (20) as s") shouldMatch {
      case Project(_: AliasedRelation, _, _) =>
    }
  }

end SqlTrailingTokensTest

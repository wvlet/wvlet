/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine.generated

import wvlet.uni.test.UniTest

/**
  * SQL forms that SqlParser once misread, run on the engine and on DuckDB. A form is either read as
  * DuckDB reads it (same rows), or rejected with an error, never run as another query
  */
class SqlParserDuckDBTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def run(sql: String): (String, String) = runner.results(
    KnownDifferences.Entry(sql, "", KnownDifferences.Language.Sql, sql, "", "")
  )

  /** The engine returns DuckDB's rows */
  private def sameAsDuckDB(sql: String): Unit =
    val (duckdb, engine) = run(sql)
    if duckdb.startsWith("error") then
      fail(s"DuckDB rejects ${sql}: ${duckdb}")
    engine shouldBe duckdb

  /** The engine rejects the query with `message`, whatever DuckDB does */
  private def rejected(sql: String, message: String): Unit =
    val (_, engine) = run(sql)
    engine shouldContain "error"
    engine shouldContain message

  private val lr =
    "with l(a, x) as (values (1, 'p'), (2, 'q'), (null, 'r'), (2, 's')), " +
      "r(b, a) as (values (1, 1), (1, 1), (null, 2)) "

  test("should read SEMI and ANTI JOIN as DuckDB does") {
    for kind <- Seq("semi", "ANTI") do
      sameAsDuckDB(s"${lr}select a, x from l ${kind} join r on l.a = b")
      sameAsDuckDB(s"${lr}select l.a, l.x from l ${kind} join r on l.a = r.b and r.a = 1")
      sameAsDuckDB(s"${lr}select a, x from l ${kind} join r using (a)")
      sameAsDuckDB(s"${lr}select t.x from l as t ${kind} join r as u using (a)")
      sameAsDuckDB(
        s"${lr}select count(*) as n from l ${kind} join r on l.a = b join r as s on l.a = s.a"
      )
  }

  test("should chain SEMI and ANTI JOIN and read a bare ON condition") {
    sameAsDuckDB(s"${lr}select a, x from l semi join r using (a) anti join r as s on l.a = s.b")
    sameAsDuckDB(s"${lr}select a, x from l semi join r using (a) semi join r as s using (a)")
    sameAsDuckDB(
      "with l(a) as (values (1), (2)), r(f) as (values (true), (false)) " +
        "select a from l semi join r on f"
    )
  }

  test("should read a bare name after ON as a condition") {
    val ab =
      "with a(x) as (values (1), (2)), b(ok, y) as (values (true, 5), (false, 6), (null, 7)) "
    for kind <- Seq("join", "left join", "right join", "full join") do
      sameAsDuckDB(s"${ab}select x, y from a ${kind} b on ok")
    // The comma starts another table
    sameAsDuckDB(s"${ab}select x, y, z from a join b on ok, (values (7), (8)) as c(z)")
    sameAsDuckDB(s"${ab}select x, y, z from (values (7)) as c(z), a join b on ok")
    // The name has to be of one side only
    rejected("select 1 from (values (true)) as a(x) join (values (true)) as b(x) on x", "x")
  }

  test("should reject a SEMI JOIN of two relations of the same name") {
    rejected(s"${lr}select count(*) from l semi join l using (a)", "Duplicate table name l")
    rejected(
      s"${lr}select count(*) from l as t anti join r as t using (a)",
      "Duplicate table name t"
    )
  }

  test("should reject POSITIONAL JOIN and SEMI JOIN USING over a join") {
    rejected(s"${lr}select count(*) from l positional join r", "POSITIONAL JOIN is not supported")
    rejected(
      s"${lr}select count(*) from (l cross join r as s) semi join r using (a)",
      "needs a name for each side"
    )
    rejected(s"${lr}select count(*) from l semi join r", "needs ON or USING")
  }

  test("should reject EXPORT_STATE instead of reading it as an alias") {
    val t = "from (values (1), (2)) as t(x)"
    rejected(s"select sum(x) EXPORT_STATE ${t}", "EXPORT_STATE is not supported")
    rejected(s"select min(x) export_state as s ${t}", "EXPORT_STATE is not supported")
    sameAsDuckDB(s"select min(x) as export_state ${t}")
    sameAsDuckDB(s"""select max(x) "export_state" ${t}""")
  }

  test("should reject a word that can follow an expression as a column alias without AS") {
    val t = "from (values (1, 2)) as t(a, b)"
    rejected("select date '2020-01-01' + 1 month", "can't be a column alias without AS")
    rejected("select 1 year, 5", "can't be a column alias without AS")
    rejected(s"select a filter ${t}", "can't be a column alias without AS")
    rejected("select 1::integer precision", "can't be a column alias without AS")
    rejected("select 1 glob", "can't be a column alias without AS")
    sameAsDuckDB(s"""select a as month, b as filter, a "over", b `without`, a type ${t}""")
    sameAsDuckDB("select date '2020-01-01' + interval 1 month as d")
    sameAsDuckDB("select 'a'::character varying as v, cast('b' as char varying(3)) as w")
  }

  test("should read IGNORE NULLS inside a call's parentheses") {
    val t = "from (values (1, null), (2, 3), (3, null)) as t(i, a)"
    sameAsDuckDB(s"select i, first_value(a ignore nulls) over (order by i) as x ${t}")
    sameAsDuckDB(s"select i, last_value(a ignore nulls) over (order by i) as x ${t}")
    sameAsDuckDB(s"select i, nth_value(a, 1 ignore nulls) over (order by i) as x ${t}")
    sameAsDuckDB(s"select i, first_value(a respect nulls) over (order by i) as x ${t}")
  }

  test("should reject IGNORE NULLS where it can't be read") {
    val t = "from (values (1, null), (2, 3)) as t(i, a)"
    rejected(s"select count(a ignore nulls) over () as x ${t}", "IGNORE NULLS")
    rejected(s"select first_value(a ignore nulls) as x ${t}", "needs an OVER clause")
    rejected(s"select first_value(a ignore nulls) ignore nulls over () as x ${t}", "given twice")
    rejected(s"select a ignore nulls as x ${t}", "Unexpected 'ignore'")
    // DuckDB rejects FILTER on a window function too; the OVER after FILTER is read
    rejected(
      s"select first_value(a ignore nulls) filter (where i > 1) over (order by i) as x ${t}",
      "FILTER"
    )
  }

  private val ab = "from (values (1), (2), (null)) as t(a)"

  test("should reject IN lists without a comma or with an empty item") {
    rejected(s"select a ${ab} where a in (1 2)", "SYNTAX_ERROR")
    rejected(s"select a ${ab} where a in (1, , 2)", "SYNTAX_ERROR")
    rejected(s"select a ${ab} where a not in (1 2)", "SYNTAX_ERROR")
    rejected(s"select a ${ab} where a in (1, 2,,)", "SYNTAX_ERROR")
    sameAsDuckDB(s"select a ${ab} where a in (1, 2,)")
    sameAsDuckDB(s"select a ${ab} where a in (1, 2)")
    sameAsDuckDB(s"select a ${ab} where a in ()")
    sameAsDuckDB(s"select a ${ab} where a in (select 1 union all select 2)")
    sameAsDuckDB("select cast([1, 2][2] as integer) as x")
  }

  test("should reject IS with a value other than NULL, TRUE, FALSE, UNKNOWN, or DISTINCT FROM") {
    rejected(s"select a ${ab} where a is not a", "SYNTAX_ERROR")
    rejected(s"select a ${ab} where a is 1", "SYNTAX_ERROR")
    sameAsDuckDB(s"select a, a is null as n, a is not distinct from 1 as d ${ab}")
    sameAsDuckDB(s"select a, a = 1 is unknown as u, a = 1 is not unknown as k ${ab}")
    sameAsDuckDB(s"select a, a = 1 is true as t, a = 1 is not false as f ${ab}")
  }

  test("should reject NULLS without FIRST or LAST") {
    rejected(s"select a ${ab} order by a nulls limit 1", "Expected FIRST or LAST after NULLS")
    rejected(s"select a ${ab} order by a desc nulls", "Expected FIRST or LAST after NULLS")
    sameAsDuckDB(s"select a ${ab} order by a nulls first limit 1")
    sameAsDuckDB(s"select a ${ab} order by a desc nulls last limit 1")
  }

  test("should reject a SELECT without items") {
    rejected(s"select ${ab}", "Expected a column or '*'")
    rejected(s"select distinct ${ab}", "Expected a column or '*'")
  }

  test("should reject chained comparisons") {
    val msg = "Chained comparisons are not supported"
    rejected("select 1 = 1 = 1 as x", msg)
    rejected("select 1 < 2 < 3 as x", msg)
    rejected("select 1 = 1 < true as x", msg)
    rejected("select 1 is null = false = true as x", msg)
    rejected("select 1 is null is distinct from false is distinct from true as x", msg)
    rejected("select 1 = (select 1) = true as x", msg)
    sameAsDuckDB("select (1 = 1) = true as x, 1 = 1 is null as y, 1 is null = false as z")
    sameAsDuckDB("select 1 in (1) = true as x, 1 between 0 and 2 = true as y")
    sameAsDuckDB("select 1 = 1 is distinct from false as x, 1 is not null is not null as y")
  }

  test("should reject a SELECT as an argument without parentheses") {
    rejected(s"select coalesce(a, select 1) as x ${ab}", "A subquery needs parentheses")
    rejected(s"select sum(select 1) as x ${ab}", "A subquery needs parentheses")
    rejected("select 1 + select 1 as x", "A subquery needs parentheses")
    sameAsDuckDB(s"select coalesce(a, (select 1)) as x ${ab}")
  }

  test("should reject an ORDER BY key that is a constant other than a position") {
    val msg = "ORDER BY non-integer literal has no effect"
    rejected(s"select a ${ab} order by 'x', a", msg)
    rejected(s"select a ${ab} order by null, a", msg)
    rejected(s"select a ${ab} order by true, a", msg)
    rejected(s"select a ${ab} order by 1.5", msg)
    rejected(s"select a ${ab} union select a ${ab} order by false", msg)
    rejected(s"select string_agg(cast(a as varchar), ',' order by 'x') as s ${ab}", msg)
    rejected(s"select a ${ab} order by 0", "ORDER term out of range")
    rejected(s"select a ${ab} order by -1", "ORDER term out of range")
    rejected("select 42 order by -9223372036854775808", "ORDER term out of range")
    rejected(s"select a ${ab} order by 2", "ORDER term out of range")
    rejected(s"select * ${ab} order by 2", "ORDER term out of range")
    sameAsDuckDB(s"select string_agg(cast(a as varchar), ',' order by 1) as s ${ab}")
    sameAsDuckDB(s"select a ${ab} order by 1 nulls first limit 2")
    sameAsDuckDB(s"select a, count(a) over (order by 'x') as s ${ab}")
    sameAsDuckDB(s"select a ${ab} order by a + 0, 1")
  }

  test("should read ARRAY with a query") {
    run("select array(select 1) as x")._2 shouldContain "([1])"
  }

  test("should reject a join without ON or USING") {
    val t = "with t(a) as (values (1)), u(b) as (values (2)) "
    for kind <- Seq("join", "inner join", "left join", "right join", "full join") do
      rejected(s"${t}select * from t ${kind} u", "JOIN needs ON or USING")
    sameAsDuckDB(s"${t}select * from t cross join u")
    sameAsDuckDB(s"${t}select * from t left join u on true")
  }

  test("should reject a type whose parentheses don't close, without hanging") {
    rejected("select cast(a as varchar ( as c2 from (values (1)) as t(a)", "SYNTAX_ERROR")
    rejected("select cast(a as row ( as c2 from (values (1)) as t(a)", "don't close")
    rejected("select cast(null as decimal(9 and 2)) as x", "SYNTAX_ERROR")
    rejected("select cast(null as decimal((, 10))) as x", "SYNTAX_ERROR")
    rejected("select cast(null as decimal(, 10)) as x", "SYNTAX_ERROR")
    sameAsDuckDB("select cast(1.5 as decimal(9, 2)) as x, cast('ab' as varchar(10)) as y")
  }

  test("should reject other syntax errors of DuckDB's corpus") {
    rejected("select 1.5.abs() as x", "SYNTAX_ERROR")
    rejected("select 1e5.abs() as x", "SYNTAX_ERROR")
    rejected("select 1 between 0 and 2 in (true) as x", "SYNTAX_ERROR")
    rejected(s"select a ${ab} where a between 0 and 2 not in (1) ", "SYNTAX_ERROR")
    rejected(s"select a ${ab} where a between 0 and 2 like 'x' ", "SYNTAX_ERROR")
    rejected("select 1.abs() as x", "SYNTAX_ERROR")
    sameAsDuckDB("select (1.5).abs() as x, (-2).abs() as y, 'abc'.upper() as z")
    sameAsDuckDB("select 1 between 0 and 2 = true as x")
    rejected(
      "with t(a) as (values (1)) select * from t left join t a0 left join t a1 on true",
      "SYNTAX_ERROR"
    )
  }

  test("should reject a reserved word as a table alias") {
    for w <- Seq("from", "where", "select", "on", "and", "order", "union", "using") do
      rejected(s"select a from (values (1), (2)) as ${w}", "reserved word")
    sameAsDuckDB("""select "from".a from (values (1), (2)) as "from"(a) order by 1""")
    sameAsDuckDB("select date.a from (values (1), (2)) as date(a) order by 1")
    sameAsDuckDB("select 1 as from")
  }

  test("should read (*) as *") {
    sameAsDuckDB("select (*) from (values (1, 2), (3, 4)) as t(a, b) order by 1")
    sameAsDuckDB("select count((*)) as n from (values (1), (2)) as t(a)")
    rejected("select (*) + 1 as n from (values (1), (2)) as t(a)", "list of columns")
    rejected("select abs(*) as n from (values (1), (2)) as t(a)", "*")
    sameAsDuckDB("""select "*" from (select 1 as "*") as t""")
  }

  private val bools = "from (values (true), (false), (null)) as t(a)"

  test("should read NOT of NOT and GROUP BY NOT") {
    sameAsDuckDB(s"select a ${bools} where not not a")
    sameAsDuckDB(s"select a, not not not a as b ${bools} order by a nulls last")
    sameAsDuckDB(s"select not a as b, count(*) as n ${bools} group by not a order by b nulls last")
    sameAsDuckDB(s"select a ${bools} where not a = false")
  }

  test("should read LEFT and RIGHT as functions") {
    sameAsDuckDB("select left('abc', 2) as x, right('abc', 2) as y")
    sameAsDuckDB("select right('a😀b', 2) as x, left('a😀b', 2) as y")
    sameAsDuckDB("select left('abcd', -1) as a, right('abcd', -1) as b, left('abc', -10) as c")
    sameAsDuckDB("select left('abc', 0) as a, right('abc', 10) as b, left(null, 1) as c")
    sameAsDuckDB(
      "select left(s, 1) as x from (values ('ab'), ('cd')) as t(s) left join " +
        "(values ('ab')) as u(s2) on right(t.s, 2) = u.s2 order by x"
    )
  }

  test("should read escape strings E'...' as DuckDB does") {
    sameAsDuckDB("""select e'a\nb' = concat(chr(97), chr(10), chr(98)) as x""")
    sameAsDuckDB("""select E'a\'b''c' as x""")
    sameAsDuckDB("""select e'\\' as x, length(e'\\\\') as n""")
    sameAsDuckDB("""select e'\x41\101\1012' as x, e'\x' as y, e'\q' as z""")
    sameAsDuckDB("""select e'\t\r\b\f' = concat(chr(9), chr(13), chr(8), chr(12)) as x""")
    sameAsDuckDB("""select e'\303\251\xc3\xa9é😀' as x""")
    sameAsDuckDB("""select length(e'a\033') as n""")
    sameAsDuckDB("""select e'\x４１' as x""")
    sameAsDuckDB("""select 'a\nb' as x, e as y from (values (1)) as t(e)""")
    rejected("""select e'\000' as x""", "Null character")
    rejected("""select e'\400' as x""", "Null character")
    rejected("""select e'\xFF' as x""", "Invalid UTF-8")
    rejected("""select e'abc""", "Unclosed string literal")
  }

  test("should read SELECT ALL as SELECT") {
    val t = "from (values (1), (2), (null)) as t(a)"
    sameAsDuckDB("select all 60 * 74 as x")
    sameAsDuckDB(s"select all a ${t} order by a")
    sameAsDuckDB(s"select all a, count(*) as n ${t} group by a order by a")
    // DuckDB reserves ALL; Trino and Hive read it as a column before FROM, a comma, AS, `.`, or `[`
    run("select all from (values (1), (2)) as t(all) order by 1")._2 shouldContain "(1) (2)"
    run("select all, all as b from (values (1), (2)) as t(all) order by 1")._2 shouldContain
      "(1, 1) (2, 2)"
  }

  private val ints = "from (values (0), (1), (2), (3), (null)) as t(a)"

  test("should read ALL in an aggregate as the set quantifier") {
    sameAsDuckDB(s"select count(all a) as n, max(all a) as s ${ints}")
    sameAsDuckDB(s"select count ( ALL + + a ) as n, min ( ALL - a ) as m ${ints}")
    sameAsDuckDB(s"select max(all (a)) as m ${ints}")
    // Trino and Hive read a column named all
    run("select count(all) as n from (values (1), (null)) as t(all)")._2 shouldContain "(1)"
    run("select coalesce(all, 0) as n from (values (null)) as t(all)")._2 shouldContain "(0)"
    run("select count(all = 1) as n from (values (1), (2)) as t(all)")._2 shouldContain "(2)"
    run("select max(all is null) as n from (values (1)) as t(all)")._2 shouldContain "false"
  }

  test("should read NOT BETWEEN") {
    sameAsDuckDB(s"select a ${ints} where a not between 1 and 2 order by a")
    sameAsDuckDB(s"select a, a not between 1 and 2 as b ${ints} order by a nulls last")
    sameAsDuckDB(s"select a ${ints} where not a not between 1 and 2 order by a")
    rejected("select 1 not between 0 and 2 in (true) as x", "Chained comparisons")
  }

  test("should reject array literals without a comma or with an empty item") {
    rejected("select [1 2] as x", "SYNTAX_ERROR")
    rejected("select [1, , 2] as x", "SYNTAX_ERROR")
    rejected("select [,] as x", "SYNTAX_ERROR")
    rejected("select ['x' collate nocase] as x", "applies only the binary collation")
    rejected("select array[1 2] as x", "SYNTAX_ERROR")
    sameAsDuckDB("select cast([1, 2,][2] as integer) as x")
    sameAsDuckDB("select cast(cardinality([]) as integer) as n")
    sameAsDuckDB("select cast(array[1, 2][1] as integer) as x")
  }

  private def nestedBetween(operand: String, levels: Int, not: String = ""): String =
    ("(" * levels) + operand + (s")::int ${not}between 0 and 2" * levels)

  test("should run nested BETWEEN without copying the operand per level") {
    sameAsDuckDB(s"select ${nestedBetween("1", 30)} as x")
    sameAsDuckDB(s"select ${nestedBetween("1", 30, "not ")} as x")
    sameAsDuckDB(
      s"select a, ${nestedBetween("a", 30)} as x, ${nestedBetween("a * 3", 31, "not ")} as y " +
        "from (values (0), (1), (5), (null)) as t(a) order by a nulls last"
    )
    sameAsDuckDB(
      s"select a from (values (0), (1), (5), (null)) as t(a) where ${nestedBetween("a", 25)} " +
        "order by a"
    )
    sameAsDuckDB("select (1 between 0 and 2) between false and true as x")
    sameAsDuckDB(s"select ${("(" * 10) + "1" + (")::int between null and 2" * 10)} as x")
  }

  test("should reject an expression nested deeper than 1000 levels, as DuckDB does") {
    def nested(open: String, close: String, n: Int, inner: String = "1") =
      s"select ${open * n}${inner}${close * n} as x"
    val msg = "Max expression depth limit"
    rejected(nested("(", ")", 1000), msg)
    rejected(nested("abs(", ")", 1000), msg)
    rejected(nested("[", "]", 1000), msg)
    rejected(nested("not ", "", 1000, "true"), msg)
    rejected(nested("(select ", ")", 1000), msg)
    rejected(nested("- ", "", 1000), msg)
    sameAsDuckDB(nested("- ", "", 2))
    rejected(nested("(", ")", 100000), msg)
    rejected(nested("not ", "", 1001, "true"), "Max expression depth limit of 1000 exceeded")
    sameAsDuckDB(nested("(", ")", 200))
    sameAsDuckDB(nested("abs(", ")", 200))
    sameAsDuckDB(s"select ${(1 to 500).mkString(" + ")} as x")
  }

  test("read a sign or a parameter right after an operator") {
    sameAsDuckDB("select 2 =-1 as a, 3*-1 as b, 1+-1 as c, 1<-1 as d, 1>=-1 as e, 2<>-1 as f")
    sameAsDuckDB("select 4/-2 as a, 2*+3 as b, 2-+1 as c")
    sameAsDuckDB("select 2 =--comment\n2 as a, 3 *-- c\n 2 as b, 1 - -1 as c")
  }

  test("group all rows by (), also when there are none") {
    for where <- Seq("", "where false") do
      val t = s"from (values (1), (2), (2)) as t(a) ${where}"
      sameAsDuckDB(s"select count(*) as n ${t} group by ()")
      sameAsDuckDB(s"select 1 as x ${t} group by ()")
      sameAsDuckDB(s"select a, count(*) as n ${t} group by a, () order by a")
      sameAsDuckDB(s"select count(*) as n ${t} group by () having count(*) > 1")
  }

  test("read grouping sets with keys without parentheses") {
    val t = "from (values (1, 2), (1, 3)) as t(a, b)"
    sameAsDuckDB(
      s"select a, b, count(*) as n ${t} group by grouping sets (a, (a, b), ()) " +
        "order by a nulls first, b nulls first"
    )
    sameAsDuckDB(s"select a, count(*) as n ${t} group by grouping sets (a)")
  }

  test("sort and limit a subquery in parentheses inside the parentheses of another") {
    val q = "(select * from (values (1), (3), (2)) as t(x))"
    sameAsDuckDB(s"select * from (${q} order by x desc limit 2) order by x")
    sameAsDuckDB(s"select u.x from ((${q}) order by x limit 1) as u")
    sameAsDuckDB(s"select * from (${q} limit 1 offset 1)")
  }

  test("read ISNULL and NOTNULL after a value") {
    val t = "from (values (1, 1), (null, 2)) as t(a, b)"
    sameAsDuckDB(s"select b, a isnull as n, a notnull as m ${t} order by b")
    sameAsDuckDB(s"select b, (a isnull) as x ${t} order by b")
    sameAsDuckDB(s"select b ${t} where a isnull and b notnull")
    sameAsDuckDB(s"select b, a = b isnull as n, a + 1 notnull as m ${t} order by b")
    // They stay names where no value comes before them
    sameAsDuckDB(s"select b, a as isnull ${t} order by b")
  }

  test("read a cast after the OVER of a call with IGNORE NULLS") {
    sameAsDuckDB("select first_value(1 ignore nulls) over ()::varchar as s")
  }

  test("need a key after partition by, and commas between keys") {
    def windowOf(spec: String): String =
      s"${lr}select a, x, count(*) over (${spec}) from l order by a, x"
    sameAsDuckDB(windowOf("partition by a, x"))
    sameAsDuckDB(windowOf("partition by a,"))
    sameAsDuckDB(windowOf("partition by a, order by x"))
    sameAsDuckDB(windowOf("partition by a order by x rows between 1 preceding and current row"))
    rejected(windowOf("partition by"), "Expected a partition key")
    rejected(windowOf("partition by order by x"), "Expected a partition key")
    rejected(windowOf("partition by rows between 1 preceding and current row"), "partition key")
    rejected(windowOf("partition by , a"), "Expected a value")
    rejected(windowOf("partition by a x"), "Expected ','")
  }

end SqlParserDuckDBTest

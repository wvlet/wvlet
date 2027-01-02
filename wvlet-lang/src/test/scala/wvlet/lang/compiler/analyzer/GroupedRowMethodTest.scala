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
package wvlet.lang.compiler.analyzer

import wvlet.uni.test.UniTest
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL

/** Row methods before an aggregation after group by, e.g. `n.sqrt.sum` */
class GroupedRowMethodTest extends UniTest:
  private val rows = "from [['a', 4, 'x', [1, 2], '2024-01-04'::date]] as ev(k, n, s, xs, d)\n"

  // Compiling the standard library takes most of the time, so the queries of a target share a
  // compiler. Each query is released before the next one, which must not see its definitions
  private val compilers = scala.collection.mutable.Map.empty[DBType, Compiler]
  private var release   = () => ()

  private def compile(wv: String, dbType: DBType) =
    release()
    val compiler = compilers.getOrElseUpdate(
      dbType,
      Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    )
    val unit = CompilationUnit.fromWvletString(wv)
    release = () => compiler.releaseUnit(unit)
    val result = compiler.compileSingleUnit(unit)
    (unit, result)

  private def sql(query: String, dbType: DBType = DBType.DuckDB): String =
    val (unit, result) = compile(s"${rows}${query}", dbType)
    GenSQL.generateSQL(unit)(using result.context)

  private def grouped(expr: String, dbType: DBType = DBType.DuckDB): String = sql(
    s"group by k\nagg ${expr} as a",
    dbType
  )

  test("resolve a numeric, string, or date method before an aggregation") {
    grouped("n.sqrt.sum") shouldContain "sum(sqrt(n)) as a"
    grouped("n.round(1).sum") shouldContain "sum(round(n,1)) as a"
    grouped("s.upper.max") shouldContain "max(upper(s)) as a"
    grouped("s.substring(1, 1).max") shouldContain "max(substring(s,1,1)) as a"
    grouped("d.year.max") shouldContain "max(extract(year from d)) as a"
  }

  test("resolve a chain and an expression before an aggregation") {
    grouped("n.abs.sqrt.sum.round(1)") shouldContain "round(sum(sqrt(abs(n))),1) as a"
    grouped("(n + 1).abs.sum") shouldContain "sum(abs((n + 1))) as a"
    grouped("(n + n.abs).sqrt.sum") shouldContain "sum(sqrt((n + abs(n)))) as a"
    grouped("n.abs.sum / n.count") shouldContain "sum(abs(n)) / count(n) as a"
  }

  test("resolve methods in the arguments of an aggregation") {
    grouped("n.count_if(n.abs > 5)") shouldContain "count(case when abs(n) > 5 then 1 end)"
    grouped("_.count_if(n.abs > 5)") shouldContain "count(case when abs(n) > 5 then 1 end)"
    grouped("s.max_by(n.abs)") shouldContain "max_by(s, abs(n))"
    grouped("n.abs.to_array(n.sqrt)") shouldContain "array_agg(abs(n) order by sqrt(n))"
  }

  test("resolve methods in the arguments of a SQL aggregate") {
    grouped("sum(n.abs)") shouldContain "sum(abs(n))"
    grouped("array_agg(s.upper)") shouldContain "array_agg(upper(s))"
    grouped("any_value(s.upper)") shouldContain "any_value(upper(s))"
    grouped("arg_max(n.abs, n.abs)") shouldContain "arg_max(abs(n), abs(n))"
    grouped("entropy(n.abs)") shouldContain "entropy(abs(n))"
    grouped("mad(n.abs)") shouldContain "mad(abs(n))"
    grouped("geometric_mean(n.abs)", DBType.Trino) shouldContain "geometric_mean(abs(n))"
  }

  test("order the groups by an aggregation of their rows after agg") {
    sql("group by k\nagg n.max as a\norder by n.sum") shouldContain "order by sum(n)"
    sql("group by k\nagg n.max as a\norder by n.abs.sum desc") shouldContain
      "order by sum(abs(n)) desc"
    sql("group by k\nagg n.max as a\norder by s.upper.max, a") shouldContain
      "order by max(upper(s)), a"
    sql("group by k\nagg n.max as a\norder by n.abs.sum + 1") shouldContain
      "order by sum(abs(n)) + 1"
    // An output column of agg wins
    sql("group by k\nagg n.sum as n\norder by n") shouldContain "order by n"
    sql("group by k\nagg n.max as a\norder by a desc") shouldContain "order by a desc"
  }

  test("resolve a row method of a column of negative literals") {
    val negative       = "from [['a', -5], ['a', 3]] as t(k, n)\ngroup by k\n"
    val (unit, result) = compile(
      s"${negative}agg n.abs.sum as a\norder by n.abs.sum",
      DBType.DuckDB
    )
    val q = GenSQL.generateSQL(unit)(using result.context)
    q shouldContain "sum(abs(n)) as a"
    q shouldContain "order by sum(abs(n))"
  }

  test("resolve methods in a selection or a filter of groups") {
    sql("group by k\nselect k, n.abs.sum as a") shouldContain "sum(abs(n)) as a"
    sql("group by k\nwhere n.abs.sum > 5\nagg _.count as c") shouldContain "sum(abs(n)) > 5"
  }

  test("compile a row method for every target") {
    Seq(DBType.Trino, DBType.Snowflake, DBType.Hive, DBType.BigQuery, DBType.Wvlet).foreach { t =>
      grouped("n.sqrt.sum", t) shouldContain "sum(sqrt(n)) as a"
      grouped("s.upper.max", t) shouldContain "max(upper(s)) as a"
      grouped("d.year.max", t) shouldContain "max(extract(year from d)) as a"
    }
  }

  test("collect the results of a row method with and without group by") {
    grouped("n.abs.to_array") shouldContain "array_agg(abs(n)) as a"
    sql("agg n.abs.to_array as a") shouldContain "array_agg(abs(n)) as a"
  }

  test("use the row's method of a name that arrays have too") {
    grouped("s.length.max", DBType.Trino) shouldContain "max(length(s)) as a"
    grouped("s.reverse.max") shouldContain "max(reverse(s)) as a"
    grouped("s.concat('z').max") shouldContain "max(s || 'z') as a"
    grouped("s.trim.length.max", DBType.Trino) shouldContain "max(length(regexp_replace(s,"
  }

  test("keep the array method of a real array column") {
    grouped("xs.size.max") shouldContain "max(length(xs)) as a"
    grouped("xs.sort.size.max") shouldContain "max(length(list_sort(xs))) as a"
    unknownMember(grouped("xs.sqrt.sum"))
    unknownMember(sql("select xs.sqrt as a"))
  }

  /** The error of a member that a value of a known type doesn't have */
  private def unknownMember(compile: => String): Unit =
    val e = intercept[WvletLangException](compile)
    e.statusCode shouldBe StatusCode.FUNCTION_NOT_FOUND
    e.getMessage shouldContain "has no method"

  test("report a row method without an aggregation") {
    unknownMember(grouped("n.sqrt"))
    unknownMember(grouped("s.upper.reverse"))
    unknownMember(grouped("n.abs.sum over ()"))
    unknownMember(grouped("sum(n.abs) over ()"))
    unknownMember(grouped("n.sqrt", DBType.Trino))
    grouped("(n.abs.sum).sum over ()") shouldContain "sum((sum(abs(n)))) over ()"
  }

  test("read a row column rather than a grouping key of the same name") {
    sql("group by n.to_string as n\nagg n.sqrt.sum as a") shouldContain "sum(sqrt(n)) as a"
    sql("group by s.length as s\nagg s.upper.max as a") shouldContain "max(upper(s)) as a"
    sql("group by k\nagg k.upper.max as a, k.lower as b") shouldContain
      "max(upper(k)) as a, lower(k) as b"
  }

  test("resolve methods on the grouping key of an earlier group by") {
    Seq(
      "agg s.upper.max as a"                               -> "max(upper(s)) as a",
      "agg s.max.upper as a"                               -> "upper(max(s)) as a",
      "agg (if s.starts_with('a') then 2 else 3).sum as a" ->
        "sum((if(starts_with(s,'a'), 2, 3))) as a"
    ).foreach { (agg, expected) =>
      sql(s"group by s\nagg n.sum as total\ngroup by total\n${agg}") shouldContain expected
    }
    sql(
      "group by s.lower as v\nagg n.sum as total\ngroup by total\nagg v.upper.max as a"
    ) shouldContain "max(upper(v)) as a"
  }

  test("name no grouping key after the method it calls") {
    sql("group by s.length\nagg n.sum as total") shouldNotContain "as length"
    sql("group by s.upper.length\nagg n.sum as total") shouldNotContain "as length"
    sql("group by ev.s\nagg n.sum as total\ngroup by total\nagg s.upper.max as a") shouldContain
      "max(upper(s)) as a"
  }

  test("resolve methods in the body of a function called in an aggregation") {
    val f = "def magnitude(x: int): int = x.abs\n"
    Seq(
      "magnitude(n).sum"             -> "sum(abs(n))",
      "n.count_if(magnitude(n) > 5)" -> "count(case when abs(n) > 5 then 1 end)"
    ).foreach { (expr, expected) =>
      val (unit, result) = compile(s"${f}${rows}group by k\nagg ${expr} as a", DBType.DuckDB)
      GenSQL.generateSQL(unit)(using result.context) shouldContain expected
    }
  }

  test("type an array of grouped columns as an array of their values") {
    grouped("[s, s].get(1).trim.max") shouldContain "max(trim([s, s][1])) as a"
  }

  test("resolve row methods of a qualified column") {
    grouped("ev.n.abs.sum") shouldContain "sum(abs(ev.n)) as a"
    grouped("ev.s.length.max", DBType.Trino) shouldContain "max(length(ev.s)) as a"
    grouped("s.max_by(ev.n.abs)") shouldContain "max_by(s, abs(ev.n))"
    grouped("ev.n.round.sum") shouldContain "sum(round(ev.n,0)) as a"
  }

  private def unknown(query: String, dbType: DBType = DBType.DuckDB): String =
    val (unit, result) = compile(s"from no_such_table ${query}", dbType)
    GenSQL.generateSQL(unit)(using result.context)

  test("keep the type of a bare grouped column") {
    grouped("n.max.from_unixtime") shouldContain "make_timestamp(cast(max(n) as bigint) * 1000000)"
  }

  test("type an average of grouped integers as a double") {
    grouped("n.avg.from_unixtime") shouldContain "make_timestamp(cast(avg(n) * 1000000 as bigint))"
    Seq("avg", "median", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp")
      .foreach { f =>
        grouped(s"n.${f}.to_int") shouldContain "cast(trunc("
        grouped(s"n.${f}.truncate") shouldContain "trunc("
      }
    for
      c <- Seq("n", "n::tinyint", "n::smallint", "n::bigint", "(n + 1)", "n.abs")
      g <- Seq("", "group by k\n")
    do
      sql(s"${g}agg ${c}.avg.to_int as a") shouldContain "cast(trunc(avg("
      sql(s"${g}agg (${c}.avg + 0).to_int as a") shouldContain "cast(trunc(("
    sql("group by k\nagg n.avg as a\nselect a.to_int as b") shouldContain "cast(trunc(a) as bigint)"
    sql("select n.avg.or_else(0).to_int as a") shouldContain "cast(trunc(coalesce(avg(n),0))"
    sql("group by k\nagg n.count.or_else(n.avg.to_int) as a") shouldContain
      "cast(trunc(avg(n)) as bigint)"
    val (unit, result) = compile(
      s"def whole_avg(x: int): int = x.avg.to_int\n${rows}group by k\nagg whole_avg(n) as a",
      DBType.DuckDB
    )
    GenSQL.generateSQL(unit)(using result.context) shouldContain "trunc(avg(n))"
    val structs = "from [['a', {n: 4}]] as t(k, ev)\ngroup by k\nagg "
    Seq("ev.n.avg.to_int", "(ev.n + 1).avg.to_int").foreach { e =>
      val (unit, result) = compile(s"${structs}${e} as a", DBType.DuckDB)
      GenSQL.generateSQL(unit)(using result.context) shouldContain "trunc(avg("
    }
    // An unknown type keeps the method of any
    unknown("agg x.avg.to_int as y") shouldContain "cast(avg(x) as bigint)"
    unknown("where p.first.to_int > 1") shouldContain "cast("
    // Not rounded, so nothing to truncate
    grouped("n.sum.to_int") shouldNotContain "trunc("
    grouped("n.max.to_int") shouldNotContain "trunc("
  }

  test("resolve concat of an aggregated column of unknown type to the string method") {
    Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive, DBType.BigQuery, DBType.Wvlet)
      .foreach { t =>
        unknown("group by k agg x.max.concat('a') as y", t) shouldContain "max(x) || 'a' as y"
        unknown("group by k agg max(x).concat('a') as y", t) shouldContain "max(x) || 'a' as y"
        unknown("group by k agg x.concat('a').max as y", t) shouldContain "max(x || 'a') as y"
        unknown("select x.concat('a') as y", t) shouldContain "x || 'a' as y"
        grouped("s.max.concat('a')", t) shouldContain "max(s) || 'a' as a"
      }
    unknown("group by k agg x.max.concat('a').upper as y") shouldContain "upper(max(x) || 'a')"
  }

  test("type a SQL aggregate of a grouped column as the column's values") {
    grouped("max(s).concat('z')") shouldContain "max(s) || 'z' as a"
    grouped("any_value(s).concat('z')") shouldContain "any_value(s) || 'z' as a"
    grouped("max(s).upper") shouldContain "upper(max(s)) as a"
    grouped("max(k).concat('z')") shouldContain "max(k) || 'z' as a"
    grouped("max(xs).concat([9])") shouldContain "list_concat(max(xs),[9]) as a"
    sql("group by s.length as len\nagg max(len).abs as a") shouldContain "abs(max(len)) as a"
    grouped("count_if(n.abs > 3)") shouldContain "count(case  when abs(n) > 3 then 1 end)"
    Seq(DBType.Trino, DBType.Snowflake, DBType.Wvlet).foreach { t =>
      grouped("max(s).concat('z')", t) shouldContain "max(s) || 'z' as a"
    }
  }

  test("keep the array concat of a grouped column without an aggregation") {
    unknown("group by k agg x.concat('a') as y") shouldContain "list_concat(x,'a')"
    unknown("group by k agg x.concat('a').max over () as y") shouldContain "list_concat(x,'a')"
    unknown("agg x.concat('a') as y") shouldContain "list_concat(x,'a')"
    grouped("s.concat('a')") shouldContain "list_concat(list(s),'a')"
  }

  test("keep the array concat when a column is read outside of the aggregation") {
    val arrayConcat = "list_concat("
    unknown("select x.max as m, y.concat('a') as c") shouldContain arrayConcat
    unknown("select count(*) as n, y.concat('a') as c") shouldContain arrayConcat
    unknown("group by k agg (s + x.max).concat('a') as c") shouldContain arrayConcat
    unknown("group by k agg (x.max over ()).concat('a') as c") shouldContain arrayConcat
    // A window call doesn't aggregate the rows
    unknown("select x.concat('a') as c, y.sum over () as s") shouldContain "x || 'a' as c"
    unknown("group by k agg (x.max + x.min).concat('a') as c") shouldContain
      "(max(x) + min(x)) || 'a'"
    unknown("group by k agg x.max.trim.concat('a') as c") shouldContain "|| 'a'"
  }

  test("keep the array concat of an array") {
    unknown("select x.concat([1]) as y") shouldContain "list_concat(x,[1])"
    unknown("group by k agg x.to_array.concat('a') as y") shouldContain
      "list_concat(array_agg(x),'a')"
    grouped("xs.max.concat([9])") shouldContain "list_concat(max(xs),[9])"
  }

  test("report no type mismatch for operands that resolve against the group") {
    Seq("d.count_if(d.or_else(d) > '2024-01-05')", "(d - d).max", "n.abs.sum", "(s + 'x').max")
      .foreach { expr =>
        val (unit, _) = compile(s"${rows}group by k\nagg ${expr} as a", DBType.DuckDB)
        unit.typerErrors shouldBe Nil
      }
  }

  /** The array members that take an array value or a window, not the rows of a group */
  private val otherMembers = Set(
    "length",
    "size",
    "get",
    "exclude",
    "exists",
    "not_exists",
    "contains",
    "mk_string",
    "distinct",
    "flatten",
    "sort",
    "reverse",
    "index_of",
    "concat",
    "transform",
    "filter",
    "reduce",
    "forall",
    "zip_with",
    "euclidean_distance",
    "inner_product",
    "cosine_similarity",
    "cosine_distance",
    "lag",
    "lead",
    "first_value",
    "last_value",
    "nth_value"
  )

  test("classify every array member of the standard library") {
    val (_, result) = compile("select 1", DBType.DuckDB)
    val members     =
      result
        .context
        .findSymbolByName(Name.typeName("array"))
        .get
        .symbolInfo
        .members
        .map(_.name.name)
        .toSet
    val aggregations = AggregationFunctions.aggregates ++ AggregationFunctions.statistics
    (members -- aggregations -- otherMembers).toList shouldBe Nil
    (aggregations -- members).toList shouldBe Nil
  }

  test("take only an index itself as a grouping key, and report one without a key") {
    sql("group by k\nselect _1, n.sum as _2") shouldContain "sum(n) as _2"
    grouped("n.sum as _1, n.max") shouldContain "sum(n) as _1"
    for index <- List("_0", "_2", "_99999999999") do
      val e = intercept[WvletLangException](sql(s"group by k\nselect ${index}"))
      e.statusCode shouldBe StatusCode.SYNTAX_ERROR
      e.getMessage shouldContain s"Invalid grouping key index: ${index}"
  }

end GroupedRowMethodTest

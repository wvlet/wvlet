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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SmallStack
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.SqlParser
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.Limit
import wvlet.lang.model.plan.Offset
import wvlet.uni.test.UniTest

/**
  * Generated SQL for pipelines that SqlGenerator must not fold into one SELECT block. The Lean
  * model in formal/WvletFormal/SqlFold proves the folding rules; SqlFoldConformanceTest replays
  * them. These cases pin the SQL text of the folds that used to change results.
  */
class SqlBlockFoldingTest extends UniTest:

  private def config = CodeFormatterConfig(sqlDBType = DBType.DuckDB)

  private def wvletToSQL(wv: String): String =
    val plan = WvletParser(CompilationUnit.fromWvletString(wv)).parse()
    SqlGenerator(config).print(plan)

  private def sqlToSQL(sql: String): String =
    val plan = SqlParser(CompilationUnit.fromSqlString(sql)).parse()
    SqlGenerator(config).print(plan)

  private def selects(sql: String): Int = "(?i)\\bselect\\b".r.findAllIn(sql).size

  test("nest a filter after a limit") {
    val sql = wvletToSQL("from t limit 3 where x > 0")
    selects(sql) shouldBe 2
    // The filter applies to the limited rows, outside the subquery
    sql.indexOf("limit 3") < sql.indexOf("where x > 0") shouldBe true
  }

  test("nest a group by and a select distinct after a limit") {
    selects(wvletToSQL("from t limit 3 group by k")) shouldBe 2
    selects(wvletToSQL("from t limit 3 select distinct a")) shouldBe 2
    selects(wvletToSQL("from t limit 3 agg x.sum as s")) shouldBe 2
  }

  test("keep a limit after a count outside the count") {
    val sql = wvletToSQL("from t count limit 0")
    selects(sql) shouldBe 1
    sql shouldContain "count(*)"
    sql shouldContain "limit 0"
  }

  test("keep DISTINCT on its own projection") {
    val sql = wvletToSQL("from t select distinct a select b")
    selects(sql) shouldBe 2
    sql shouldContain "select distinct a"
    sql shouldNotContain "select distinct b"
  }

  test("fold a projection under a later dedup into select distinct") {
    wvletToSQL("from t select a dedup") shouldContain "select distinct a"
    val sql = wvletToSQL("from t dedup select a")
    selects(sql) shouldBe 2
    sql shouldNotContain "select distinct a"
  }

  test("nest a filter that reads a computed or renamed column") {
    selects(wvletToSQL("from t select a as b where b > 0")) shouldBe 2
    selects(wvletToSQL("from t select a, x + 1 as c where c > 0")) shouldBe 2
    selects(wvletToSQL("from t group by k select k, _.count as c where c > 1")) shouldBe 2
  }

  test("nest a filter on the field of a projected struct") {
    selects(wvletToSQL("from t select s.y where y > 0")) shouldBe 2
  }

  test("parenthesize a nested group by under a refused HAVING") {
    val sql = wvletToSQL("from t group by a where a > 0 count")
    selects(sql) shouldBe 2
    sql shouldContain "from ("
    SqlParser(CompilationUnit.fromSqlString(sql)).parse()
  }

  test("keep a filter on a passed-through column in the same block") {
    selects(wvletToSQL("from t select a, x + 1 as c where a > 0")) shouldBe 1
    selects(wvletToSQL("from t where a > 0 select a")) shouldBe 1
  }

  test("nest an order by under a group by or a select distinct") {
    selects(wvletToSQL("from t order by x group by k")) shouldBe 2
    selects(wvletToSQL("from t order by x select distinct a")) shouldBe 2
    // ORDER BY of a SELECT DISTINCT takes only selected expressions
    selects(wvletToSQL("from t select distinct a order by random()")) shouldBe 2
    // ORDER BY after the projection stays in the block
    selects(wvletToSQL("from t select a order by a")) shouldBe 1
  }

  test("keep a distinct aggregation with its group by") {
    val sql = wvletToSQL("from t group by k select distinct k, _.count as c where k > 0")
    selects(sql) shouldBe 2
    // The aggregation stays in the inner block with its GROUP BY
    sql.indexOf("group by k") < sql.indexOf("where k > 0") shouldBe true
  }

  test("render the select list of a nested group by") {
    val sql = wvletToSQL("from t group by k group by k")
    selects(sql) shouldBe 2
    sql shouldNotContain "select *"
  }

  test("keep ORDER BY on an unselected input column of a SQL query flat") {
    selects(sqlToSQL("select a as b from t order by a")) shouldBe 1
  }

  private def compiledFor(dbType: DBType, text: String, isSQL: Boolean): String =
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(text)
      else
        CompilationUnit.fromWvletString(text)
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
      .compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  test("parse LIMIT and OFFSET into a limit over an offset") {
    val plan  = SqlParser(CompilationUnit.fromSqlString("select * from t limit 3 offset 2")).parse()
    var found = false
    plan.traverse { case Limit(_: Offset, _, _) =>
      found = true
    }
    found shouldBe true
  }

  test("render LIMIT and OFFSET in one block") {
    val sql = sqlToSQL("select * from t order by x limit 3 offset 2")
    selects(sql) shouldBe 1
    sql shouldContain "limit 3"
    sql shouldContain "offset 2"
  }

  test("print OFFSET before LIMIT for Trino, which reads no other order") {
    val sql = "select * from t order by x limit 3 offset 2"
    compiledFor(DBType.Trino, sql, isSQL = true) shouldContain "order by x offset 2 limit 3"
    for t <- List(DBType.DuckDB, DBType.Snowflake) do
      compiledFor(t, sql, isSQL = true) shouldContain "order by x limit 3 offset 2"
  }

  test("put NULLs last in a flow's descending order, and keep the order of SQL text") {
    for t <- List(DBType.Snowflake, DBType.PostgreSQL, DBType.Redshift, DBType.Oracle) do
      compiledFor(t, "from t order by x desc, y", isSQL = false) shouldContain
        "order by x desc nulls last, y"
      compiledFor(t, "from t order by x desc nulls first", isSQL = false) shouldContain
        "x desc nulls first"
      compiledFor(t, "select * from t order by x desc", isSQL = true) shouldNotContain "nulls last"
    for t <- List(DBType.Trino, DBType.DuckDB) do
      compiledFor(t, "from t order by x desc", isSQL = false) shouldNotContain "nulls last"
  }

  test("nest an offset after a limit") {
    // `(… limit 3) offset 2` takes three rows, then skips two
    selects(sqlToSQL("select * from (select * from t order by x limit 3) offset 2")) shouldBe 2
  }

  test("nest a filter after a windowed select and a window after a limit in every dialect") {
    for db <- List(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive) do
      def sql(wv: String): String =
        val plan = WvletParser(CompilationUnit.fromWvletString(wv)).parse()
        SqlGenerator(CodeFormatterConfig(sqlDBType = db)).print(plan)
      selects(sql("from t select a, sum(b) over (partition by c) as s where a > 0")) shouldBe 2
      selects(sql("from t limit 3 select a, sum(b) over () as s")) shouldBe 2
      // The filter keeps or drops whole partitions
      selects(sql("from t select a, sum(b) over (partition by a) as s where a > 0")) shouldBe 1
      // Only DuckDB keeps the order of a subquery
      selects(sql("from t order by a select a, row_number() over () as n")) shouldBe (
        if db == DBType.DuckDB then
          2
        else
          1
      )
      if db != DBType.DuckDB then
        // The window carries the order of the rows
        sql("from t order by a select a, row_number() over () as n") shouldContain
          "row_number() over (order by a)"
        // Also through a filter or a limit between them
        for op <- List("where b > 0", "limit 3") do
          sql(s"from t order by a ${op} select a, row_number() over () as n") shouldContain
            "row_number() over (order by a)"
        sql("from t order by a select a, b.first_value over () as n") shouldContain
          "over (order by a rows between unbounded preceding and unbounded following)"
        sql("from t order by a select a, rank() over () as n") shouldContain "rank() over ()"
        sql("from t order by a select a, sum(b) over () as n") shouldContain "sum(b) over ()"
        // A window in a sort key stays out of the windows
        sql("from t order by sum(b) over () select a, row_number() over () as n") shouldContain
          "row_number() over ()"
        // The window of a subquery reads rows of its own
        sql(
          "from t order by a select a, row_number() over () as n, (from u select c.first_value over ()) as y"
        ) shouldContain "c.first_value over ()"
        val arrayAgg = sql("from t order by a select a, b.to_array over () as xs")
        if db == DBType.Snowflake then
          arrayAgg shouldNotContain "order by a rows"
        else
          arrayAgg shouldContain "over (order by a rows between"
  }

  test("keep ORDER BY and LIMIT of a windowed SQL query in one block") {
    selects(sqlToSQL("select a, rank() over (order by b) r from t order by r limit 3")) shouldBe 1
    selects(sqlToSQL("select row_number() over () n from t where a > 0 order by a")) shouldBe 1
    selects(sqlToSQL("select a from t order by rank() over (order by b) limit 3")) shouldBe 1
  }

  test("nest a select of one table's columns below a filter that reads them by their bare names") {
    val join = "from c join o on c.id = o.id"
    for q <- List(
        s"${join} select c.* where id > 1",
        s"${join} select c.* where id.to_string = '1'",
        s"${join} select c.* order by id + 1 limit 1",
        // A field of each row
        "from t select s.* where x > 1"
      )
    do
      selects(wvletToSQL(q)) shouldBe 2
    for q <- List(
        s"${join} select c.* where c.id > 1",
        s"${join} where x > 1 select c.*",
        // A subquery would hide the table that another clause names
        s"${join} select c.* where c.id > 1 where x > 2",
        s"${join} select c.* where x > 1 order by c.y limit 10",
        "from 'c.parquet' join 'o.parquet' on c.id = o.id select c.* where c.id > 1",
        s"${join} order by x select c.*",
        s"${join} select c.* order by id",
        s"${join} select * where x > 1",
        "from t select t.* where x > 1",
        "from t as a where x > 1 select a.* where y > 1"
      )
    do
      selects(wvletToSQL(q)) shouldBe 1
    // The columns are known, and only one table has x. Each VALUES has a select of its own
    val known = "from [[1, 2]] as c(id, x) join { from [[1, 3]] as o0(id, y) } as o on c.id = o.id"
    selects(wvletToSQL(s"${known} select c.* where x > 1")) shouldBe
      selects(wvletToSQL(s"${known} select c.*"))
    selects(wvletToSQL(s"${known} select c.* where id > 1")) shouldBe
      selects(wvletToSQL(s"${known} select c.*")) + 1
    // A subquery in the filter has a select of its own, and names of its own
    selects(
      wvletToSQL(s"${join} select c.* where exists { from p where p.cid = c.id select p.cid }")
    ) shouldBe 2
    selects(wvletToSQL(s"${join} select c.* where id in (from o select o.id)")) shouldBe 3
    def trino(wv: String): String = SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.Trino))
      .print(WvletParser(CompilationUnit.fromWvletString(wv)).parse())
    // Trino would lose the order of a subquery
    selects(trino(s"${join} order by c.x desc select c.* where y > 1 limit 10")) shouldBe 1
    selects(trino(s"${join} select c.* where id > 1")) shouldBe 2
  }

  test("find a window in SQL text") {
    for w <- List("over (order by b)", "over w", "over ${w}") do
      selects(wvletToSQL(s"from t select a, sql\"count(*) ${w}\" as n where a > 0")) shouldBe 2
  }

  test("not treat a window of a subquery as the select list's") {
    val sql = wvletToSQL(
      "from t select a, (from u select sum(b) over () as s limit 1) as s where a > 0"
    )
    selects(sql) shouldBe 2
  }

  test("write out only the names in a sort key that read a computed column") {
    def sqlExpr(e: String): Expression = SqlParser(CompilationUnit.fromSqlString(e)).expression()
    val items = List(SingleColumn(NameExpr.fromString("v"), sqlExpr("10 - v"), NoSpan))
    def unchanged(key: String): Unit =
      val e = sqlExpr(key)
      SqlGenerator.readComputedColumns(e, items) shouldBeTheSameInstanceAs e
    SqlGenerator.readComputedColumns(sqlExpr("sum(v)"), items).toString shouldContain
      "ParenthesizedExpression"
    unchanged("sum(s.v)")
    unchanged("sum(list_sum(transform(arr, v -> v + 1)))")
    SqlGenerator
      .readComputedColumns(sqlExpr("sum(list_sum(transform(arr, x -> x + v)))"), items)
      .toString shouldContain "ParenthesizedExpression"
    unchanged("(select max(v) from t2)")
    unchanged("id in (select v from t2)")
  }

  test("print more filters in a row than a small stack has room for") {
    val n    = 900
    val plan = WvletParser(CompilationUnit.fromWvletString(s"from t${"\nwhere a = 1" * n}")).parse()
    var sql  = ""
    val failed =
      SmallStack.errorOf("filters in a row") {
        sql = SqlGenerator(config).print(plan)
      }
    failed shouldBe null
    selects(sql) shouldBe 1
    "a = 1".r.findAllIn(sql).size shouldBe n
    wvletToSQL("from t where a or b where c and (d or e) where f").replaceAll(
      "\\s+",
      " "
    ) shouldContain "where (a or b) and c and (d or e) and f"
  }

end SqlBlockFoldingTest

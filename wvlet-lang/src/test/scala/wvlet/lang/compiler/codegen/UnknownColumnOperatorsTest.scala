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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/**
  * Column operators over a table with no known schema keep the table's other columns through star
  * modifiers, or report that the columns are unknown when the SQL dialect has none
  */
class UnknownColumnOperatorsTest extends UniTest:
  private def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  private def normalized(sql: String): String = sql
    .linesIterator
    .filterNot(_.startsWith("--"))
    .map(_.trim)
    .mkString(" ")

  private def sql(wv: String, dbType: DBType = DBType.DuckDB): String = normalized(
    generateSQL(wv, dbType)
  )

  test("exclude, rename, and shift keep the other columns of a table with no schema") {
    sql("from lineitem exclude l_comment") shouldBe "select * exclude (l_comment) from lineitem"
    sql("from lineitem rename l_shipdate as ship_date") shouldBe
      "select * rename (l_shipdate as ship_date) from lineitem"
    sql("from lineitem shift l_orderkey") shouldBe
      "select l_orderkey, * exclude (l_orderkey) from lineitem"
    sql("from lineitem shift to right l_orderkey") shouldBe
      "select * exclude (l_orderkey), l_orderkey from lineitem"
  }

  test("report a star of unknown columns below an operator without star modifiers") {
    for
      op     <- List("exclude y", "rename y as z", "shift y")
      dbType <- List(DBType.Trino, DBType.Hive)
    do
      val e = intercept[WvletLangException](sql(s"from lineitem select *, x as y ${op}", dbType))
      e.getMessage shouldContain "unknown"
    val known = "from [[1, 10]] as t(id, k) select *, 1 as m"
    sql(s"${known} exclude m", DBType.Trino) shouldContain "select id, k from"
    sql(s"${known} rename m as n", DBType.Trino) shouldContain "select id, k, m as n from"
    sql(s"${known} shift m", DBType.Trino) shouldContain "select m, id, k from"
  }

  test("edit the named columns of a query whose columns are unknown") {
    for input <- List("from sql\"select 1, 2\" as t(a, b)", "from lineitem as t(a, b)") do
      sql(s"${input} exclude a") shouldContain "select * exclude (a) from"
      sql(s"${input} rename a as x") shouldContain "select * rename (a as x) from"
      sql(s"${input} rename t.a as x") shouldContain "select * rename (t.a as x) from"
      sql(s"${input} shift b") shouldContain "select b, * exclude (b) from"
      sql(s"${input} add a + 1 as c exclude a") shouldContain "* exclude (a)"
      sql(s"${input} exclude a", DBType.Trino) shouldContain "select b from"
      sql(s"${input} rename a as x", DBType.Trino) shouldContain "select a as x, b from"
      sql(s"${input} shift b", DBType.Trino) shouldContain "select b, a from"
    val abc = "from sql\"select 1, 2, 3\" as t(a, b, c)"
    sql(s"${abc} exclude a rename b as x", DBType.Trino) shouldContain "select b as x, c from"
    sql(s"${abc} shift c exclude a", DBType.Trino) shouldContain "select c, b from"
    val join = "from lineitem as l(id, x) join orders as o(id, y) on l.id = o.id"
    sql(s"${join} exclude x", DBType.Trino) shouldContain "select l.id, o.id, y from"
    sql(s"${join} rename o.id as oid", DBType.Trino) shouldContain
      "select l.id, x, o.id as oid, y from"
    sql("from lineitem unpivot v for m in (a, b) exclude m") shouldContain "select * exclude (m)"
  }

  test("use a star modifier for known columns that share a name") {
    val join = "from [[1, 10]] as a(id, k) join [[7, 20]] as b(id, v) on a.id < b.id"
    sql(s"${join} exclude k, nope") shouldContain "select * exclude (k) from"
    sql(s"${join} rename k as kk, nope as x") shouldContain "select * rename (k as kk) from"
    sql(s"${join} shift v") shouldContain "select v, * exclude (v) from"
    // `select id, id` over a subquery would read the first id twice
    sql(s"${join} select a.id, b.id, v exclude v") shouldContain
      "select * exclude (v) from ( select a.id, b.id, v from"
    // The columns that are left have different names
    sql(s"${join} exclude id") shouldContain "select k, v from"
    sql(s"${join} exclude id", DBType.Trino) shouldContain "select k, v from"
  }

  test("reject shift and rename of a name that two columns have") {
    val join = "from [[1, 10]] as a(id, k) join [[7, 20]] as b(id, v)"
    for
      on     <- List("on a.id < b.id", "on a.id = b.id")
      op     <- List("shift ID", "shift to right v, id", "rename id as x", "rename v as w, id as x")
      dbType <- List(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Wvlet)
    do
      val e = intercept[WvletLangException](generateSQL(s"${join} ${on} ${op}", dbType))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage.toLowerCase shouldContain
        "ambiguous column reference: id. qualify it: a.id or b.id"
    // The relations can't be named here
    intercept[WvletLangException] {
      generateSQL(s"${join} on a.id < b.id select a.id, b.id shift id")
    }.getMessage shouldContain "Give the inputs different names"
    // A join on the name has one such column
    sql(s"${join} on id shift v, id") shouldContain "select v, id, k from"
  }

  test("shift and rename a column by its qualified name") {
    val join = "from [[1, 10]] as a(id, k) join [[7, 20]] as b(id, v) on a.id < b.id"
    sql(s"${join} shift b.id") shouldContain "select b.id, * exclude (b.id) from"
    sql(s"${join} rename a.id as x, b.id as y") shouldContain
      "select * rename (a.id as x, b.id as y) from"
    // DuckDB ignores a name in `* rename` that a subquery hides
    sql(s"${join} dedup rename b.id as x") shouldContain "select a.id, k, b.id as x, v from"
    // Another name is enough where only one column has it
    sql(s"${join} shift b.v") shouldContain "select v, * exclude (v) from"
    sql(s"${join} rename a.id as x rename b.id as y") shouldContain "select x, k, id as y, v from"
    for dbType <- List(DBType.Trino, DBType.Snowflake) do
      sql(s"${join} shift b.id", dbType) shouldContain "select b.id, a.id, k, v from"
      sql(s"${join} rename b.id as x", dbType) shouldContain "select a.id, k, b.id as x, v from"
    // b.id is the key that the join merged, so b's own column isn't enough
    def merged(joinType: String) =
      s"from [[1, 10]] as a(id, k) ${joinType} join [[1, 30]] as b(id, v) on id " +
        "join [[5, 10]] as c(id, k2) on a.k = c.k2"
    sql(s"${merged("left")} shift b.id") shouldContain "select a.id, k, v, c.id, k2 from"
    sql(s"${merged("right")} rename a.id as x") shouldContain
      "select b.id as x, k, v, c.id, k2 from"
    sql(s"${merged("full")} rename b.id as x") shouldContain "select id as x, k, v, c.id, k2 from"
    intercept[WvletLangException](
      generateSQL(s"${join} select a.id, b.id join [[5]] as c(id) on true dedup rename c.id as x")
    ).getMessage shouldContain "Give them different names"
    val braced = "from {from [[1, 10]] as a(id, k) where k > 0}"
    sql(s"${braced} join [[7, 20]] as b(id, v) on k < v rename b.id as x") shouldContain
      "select * rename (b.id as x) from"
    sql(
      s"${braced} left join [[1, 30]] as b(id, v) on id join [[5, 10]] as c(id, k2) on k = c.k2 shift b.id"
    ) shouldContain "select id, k, v, c.id, k2 from"
    // An input keeps its name through the operators before the join
    val projected =
      "from [[1, 10]] as a(id, k) add k + 1 as m join [[7, 20]] as b(id, v) on a.id < b.id"
    sql(s"${projected} rename a.id as x") shouldContain "select * rename (a.id as x) from"
    intercept[WvletLangException](generateSQL(s"${projected} shift id")).getMessage shouldContain
      "Qualify it: a.id or b.id"
    // DuckDB would ignore these names in `* rename`
    for
      op <- List("rename c.v as x", "rename a.v as x", "add 1 as c rename b.id as x", "shift c.v")
      dbType <- List(DBType.DuckDB, DBType.Trino)
    do
      val e = intercept[WvletLangException](generateSQL(s"${join} ${op}", dbType))
      e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
  }

  test("edit the columns of a join with a table that has no schema") {
    for right <- List("orders as o", "[[1, 2]] as o(k, v)") do
      val join = s"from lineitem as l join ${right} on l.k = o.k"
      sql(s"${join} exclude c") shouldContain "select * exclude (c) from"
      sql(s"${join} rename c as x") shouldContain "select * rename (c as x) from"
      sql(s"${join} rename o.k as x") shouldContain "select * rename (o.k as x) from"
      sql(s"${join} shift o.k") shouldContain "select o.k, * exclude (o.k) from"
      val e = intercept[WvletLangException](generateSQL(s"${join} exclude c", DBType.Trino))
      e.getMessage shouldContain "exclude needs the columns of lineitem"
      // Only DuckDB reads qualified names in star modifiers
      for op <- List("shift o.k", "rename o.k as x") do
        intercept[WvletLangException](generateSQL(s"${join} ${op}", DBType.Snowflake))
          .statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

  test("keep the unknown columns after add") {
    sql("from lineitem add 1 as r exclude l_comment") shouldBe
      "select * exclude (l_comment) from ( select *, 1 as r from lineitem )"
    sql("from lineitem add to left 1 as r exclude l_comment") shouldBe
      "select * exclude (l_comment) from ( select 1 as r, * from lineitem )"
  }

  test("replace a column of a table with no schema when the new column reads it") {
    sql("from lineitem add l_tax * 2 as l_tax, 1 as r") shouldBe
      "select * replace (l_tax * 2 as l_tax), 1 as r from lineitem"
    sql("from lineitem add to left 1 as r, abs(l_tax) as l_tax") shouldBe
      "select 1 as r, * replace (abs(l_tax) as l_tax) from lineitem"
    sql("from lineitem add l_tax * 2 as l_tax", DBType.BigQuery) shouldContain
      "* replace (l_tax * 2 as l_tax)"
    sql("from lineitem add l_tax * 2 as l_tax where l_tax > 1") shouldBe
      "select * from ( select * replace (l_tax * 2 as l_tax) from lineitem ) where l_tax > 1"
    // The name of a function or a lambda's argument isn't a column
    sql("from lineitem add abs(l_tax) as abs") shouldBe "select *, abs(l_tax) as abs from lineitem"
  }

  test("write the name of each replaced column of a table with no schema") {
    sql("from lineitem add l_tax") shouldBe "select * replace (l_tax as l_tax) from lineitem"
    sql("from lineitem add row_number() over (order by l_tax) as l_tax") shouldBe
      "select * replace (row_number() over (order by l_tax) as l_tax) from lineitem"
  }

  test("replace a column that a star or an unnamed column hides") {
    val t = "from [[1, 10, 'a']] as t(id, k, s)"
    sql(s"${t} select * add k + 1 as k") shouldContain "select * replace (k + 1 as k) from"
    sql(s"${t} select * add k + 1 as k", DBType.Trino) shouldContain "select id, k + 1 as k, s from"
    sql(s"${t} select *, 1 as m add m + 1 as m", DBType.Trino) shouldContain
      "select id, k, s, m + 1 as m from"
    sql(s"${t} select * add k + 1 as k add k + 1 as k", DBType.Trino) shouldContain
      "select id, k + 1 as k, s from ( select id, k + 1 as k, s from"
    sql(s"${t} select id, upper(s) add id + 1 as id") shouldContain
      "select * replace (id + 1 as id) from"
    sql("from lineitem select *, 1 as m add m + 1 as m") shouldContain
      "select * replace (m + 1 as m) from"
    sql("from lineitem group by l_tax add 'x' as l_tax") shouldContain
      "select * replace ('x' as l_tax) from"
  }

  test("keep the columns that the compiler doesn't know") {
    // One input of the join has no schema
    val join = "from lineitem as l join [[1, 20]] as b(id, v) on l.l_orderkey = b.id"
    sql(s"${join} add v + 1 as v") shouldContain "select * replace (v + 1 as v) from"
    sql(s"${join} add 1 as r add r + 1 as r") shouldContain "select * replace (r + 1 as r) from"
    intercept[WvletLangException](generateSQL(s"${join} add v + 1 as v", DBType.Trino))
    // Two names for three columns
    sql("from [[1, 10, 'a']] as t(id, k) add k + 1 as k") shouldContain
      "select * replace (k + 1 as k) from"
    intercept[WvletLangException] {
      generateSQL("from lineitem as l(a) add a + 1 as a", DBType.PostgreSQL)
    }
    sql("from sql\"select 1, 2\" as t(a, b) add a + 1 as a", DBType.Trino) shouldContain
      "select a + 1 as a, b from"
    // Qualified by the table
    sql("from lineitem as l add l.l_tax * 2 as l_tax") shouldContain
      "* replace (l.l_tax * 2 as l_tax)"
    sql("from lineitem as l add l.l_tax as l") shouldContain "select *, l.l_tax as l from"
  }

  test("not take a unit of time or a hidden column for a column of the table") {
    sql("from events add date_trunc(ts, month) as month", DBType.Snowflake) shouldContain
      "select *, "
    sql("from events add rowid as rowid") shouldContain "select *, "
    sql("from events add month + 1 as month") shouldContain "* replace (month + 1 as month)"
  }

  test("not list the columns of a pivot, which its values name") {
    val q =
      """from [[1, 'a', 10], [1, 'b', 20]] as t(id, s, k)
        |pivot on s
        |group by id
        |agg k.sum as total
        |add id + 1 as id""".stripMargin
    sql(q) shouldContain "* replace (id + 1 as id)"
    val star = q.linesIterator.toSeq.init.mkString("\n") + "\nselect *, 1 as m\nadd m + 1 as m"
    sql(star) shouldContain "select * replace (m + 1 as m) from"
  }

  test("replace a column of a join, or report it when the dialect has no star modifier") {
    val q =
      """from [[1, 10]] as a(id, k)
        |join [[1, 20]] as b(id, v) on a.id = b.id
        |add k + 1 as k""".stripMargin
    sql(q) shouldContain "select * replace (k + 1 as k) from"
    val e = intercept[WvletLangException](generateSQL(q, DBType.Trino))
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "add replaces k"
    sql("from [[1, 10]] as t(id, k) add k + 1 as k", DBType.Trino) shouldContain
      "select id, k + 1 as k from"
  }

  test("compile the introduction's chained column operators") {
    sql("""from lineitem
        |add l_quantity * l_extendedprice as revenue
        |rename l_shipdate as ship_date
        |exclude l_comment
        |shift l_orderkey, revenue, ship_date
        |limit 5""".stripMargin) shouldBe
      "select l_orderkey, revenue, ship_date, * exclude (l_orderkey, revenue, ship_date) " +
      "from ( select * exclude (l_comment) " + "from ( select * rename (l_shipdate as ship_date) " +
      "from ( select *, l_quantity * l_extendedprice as revenue from lineitem ) ) ) limit 5"
  }

  test("keep a filter on a renamed column above the rename") {
    sql("from lineitem rename l_shipdate as ship_date where ship_date > 1") shouldBe
      "select * from ( select * rename (l_shipdate as ship_date) from lineitem ) where ship_date > 1"
  }

  test("use explicit columns after a select closes the column list") {
    sql("from lineitem select l_orderkey, l_quantity exclude l_quantity") shouldNotContain
      "* exclude"
  }

  test("keep explicit column lists for a known schema") {
    sql("from [[1, 2, 3]] as t(a, b, c) exclude b") shouldNotContain "* exclude"
    sql("from [[1, 2, 3]] as t(a, b, c) exclude b") shouldContain "select a, c"
  }

  test("use each dialect's star modifier") {
    sql("from lineitem exclude l_comment", DBType.Snowflake) shouldContain
      "select * exclude (l_comment)"
    sql("from lineitem rename l_shipdate as ship_date", DBType.Snowflake) shouldContain
      "select * rename (l_shipdate as ship_date)"
    sql("from lineitem exclude l_comment", DBType.BigQuery) shouldContain
      "select * except (l_comment)"
    sql("from lineitem shift l_orderkey", DBType.BigQuery) shouldContain
      "select l_orderkey, * except (l_orderkey)"
  }

  test("report unknown columns when the dialect has no star modifier") {
    val e = intercept[WvletLangException] {
      generateSQL("from lineitem exclude l_comment", DBType.Trino)
    }
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "exclude needs the columns of lineitem"
    e.getMessage shouldContain "* exclude"

    val r = intercept[WvletLangException] {
      generateSQL("from lineitem rename l_shipdate as ship_date", DBType.BigQuery)
    }
    r.getMessage shouldContain "rename needs the columns of lineitem"

    intercept[WvletLangException] {
      generateSQL("from lineitem shift l_orderkey", DBType.Generic)
    }
  }

end UnknownColumnOperatorsTest

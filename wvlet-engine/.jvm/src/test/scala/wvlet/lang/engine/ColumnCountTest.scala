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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.uni.test.UniTest

import scala.util.control.NonFatal

/** `v.count` counts the values that aren't NULL, as `count(v)` does, and `_.count` counts rows */
class ColumnCountTest extends UniTest:

  private val t = "[[1, 'a', 10], [2, 'a', null], [3, 'b', null], [4, null, 5]] as t(id, k, v)"

  private val sqlT =
    "(values (1, 'a', 10), (2, 'a', null), (3, 'b', null), (4, null, 5)) t(id, k, v)"

  private def duckdb(sql: String): List[String] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          r.rows.map(_.mkString(",")).sorted.toList
        case other =>
          throw IllegalStateException(s"${other}\n${sql}")
    finally conn.close()

  private def compiled[A](flow: String, db: DBType)(body: (CompilationUnit, Context) => A): A =
    val unit = CompilationUnit.fromWvletString(flow)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(unit, r.context)

  private def engine(flow: String): List[String] =
    compiled(flow, DBType.Wvlet) { (unit, context) =>
      given Context = context
      val q         = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, context)
      DifferentialRunner
        .engineRows(WvletEngine().execute(q))
        .rows
        .map(_.mkString(","))
        .sorted
        .toList
    }

  private def generated(flow: String): List[String] = duckdb(
    compiled(flow, DBType.DuckDB)((u, c) => GenSQL.generateSQL(u)(using c))
  )

  for (flow, sql) <- List(
      s"from ${t}\nagg v.count as n"               -> s"select count(v) from ${sqlT}",
      s"from ${t}\nagg _.count as n"               -> s"select count(*) from ${sqlT}",
      s"from ${t}\nagg v.count as n, _.count as m" -> s"select count(v), count(*) from ${sqlT}",
      s"from ${t}\ngroup by k\nagg v.count as n"   -> s"select k, count(v) from ${sqlT} group by k",
      s"from ${t}\ngroup by k\nagg _.count as n"   -> s"select k, count(*) from ${sqlT} group by k",
      s"from ${t}\ngroup by k\nagg k.count as n"   -> s"select k, count(k) from ${sqlT} group by k",
      s"from ${t}\ngroup by k\nselect k, v.count as n" ->
        s"select k, count(v) from ${sqlT} group by k",
      s"from ${t}\ngroup by k\nselect k, _.count as n" ->
        s"select k, count(*) from ${sqlT} group by k",
      s"from ${t}\nagg (v + 1).count as n" -> s"select count(v + 1) from ${sqlT}",
      s"from ${t}\nagg t.v.count as n"     -> s"select count(v) from ${sqlT}",
      s"from ${t}\ngroup by k\nagg v.count as n\nwhere n > 0" ->
        s"select k, count(v) from ${sqlT} group by k having count(v) > 0",
      s"from ${t}\ngroup by k\nagg v.count + _.count as n" ->
        s"select k, count(v) + count(*) from ${sqlT} group by k",
      s"from ${t}\nselect id, v.count over (partition by k) as n" ->
        s"select id, count(v) over (partition by k) from ${sqlT}",
      s"from ${t}\nselect id, _.count over (partition by k) as n" ->
        s"select id, count(*) over (partition by k) from ${sqlT}",
      s"from ${t}\ncount"                           -> s"select count(*) from ${sqlT}",
      s"from ${t}\nwhere id > 10\nagg v.count as n" -> "select 0",
      s"from ${t}\nagg t.count as n"                -> s"select count(*) from ${sqlT}",
      s"from ${t}\ngroup by k\nagg t.count as n" -> s"select k, count(*) from ${sqlT} group by k",
      s"from ${t}\nagg (_).count as n"           -> s"select count(*) from ${sqlT}",
      "from [[1], [2]] as l(x)\nleft join [[1, 5]] as r(x, y) on l.x = r.x\nagg r.count as n" ->
        "select 2",
      s"from ${t}\nwhere id > 1\nagg _.count as n\nadd n + 1 as m" ->
        s"select count(*), count(*) + 1 from ${sqlT} where id > 1",
      s"from ${t}\nselect id, (from ${t} where id > 1 agg _.count as n) as a, (from ${t} where id > 2 agg _.count as n) as b" ->
        s"select id, 3, 2 from ${sqlT}",
      "from [[1], [2]] as l(x)\nleft join [[1, 5]] as r(x, y) on l.x = r.x\ngroup by l.x\nagg r.y.count as n" ->
        "select * from (values (1, 1), (2, 0)) a"
    )
  do
    for (route, run) <- List[(String, String => List[String])](
        "engine"        -> engine,
        "generated SQL" -> generated
      )
    do
      test(s"${flow.replace("\n", " | ").replace(t, "t")}: ${route}") {
        val rows =
          try
            run(flow)
          catch
            case NonFatal(e) =>
              fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")
        rows shouldBe duckdb(sql)
      }

  end for

  test("give TPC-H Q13 the rows of its standard SQL") {
    val data            = java.nio.file.Path.of("spec/tpch/data")
    def read(p: String) = java.nio.file.Files.readString(java.nio.file.Path.of(p))
    val conn            = DuckDB.connect()
    val expected        =
      try
        for name <- List("customer", "orders") do
          DuckDB.execute(conn, s"create view ${name} as from '${data}/${name}.parquet'")
        DifferentialRunner.duckdb(conn, read("spec/sql/tpc-h/q13.sql"), 10000) match
          case Ran.Ok(r) =>
            r.rows.map(_.mkString(","))
          case other =>
            fail(other.toString)
      finally
        conn.close()
    // Customers without orders
    expected.head shouldBe "(exact,0,integer),(exact,500,integer)"
    for f <- List("q13.wv", "q13-opt.wv") do
      val e = WvletEngine()
      for name <- List("customer", "orders") do
        e.catalog.registerParquet(name, s"${data}/${name}.parquet")
      val unit     = CompilationUnit.fromWvletString(read(s"spec/tpch/${f}"))
      val compiler = Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
      )
      compiler.setDefaultCatalog(
        catalog.EngineCatalog.toCompileCatalog(e.catalog.tableNames.map(e.catalog.get))
      )
      compiler.setDefaultSchema(catalog.EngineCatalog.SchemaName)
      val r = compiler.compileSingleUnit(unit)
      r.failureReport.headOption.foreach((_, x) => throw x)
      given Context = r.context
      val rows      = e.execute(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context))
      (f, DifferentialRunner.engineRows(rows).rows.map(_.mkString(","))) shouldBe (f, expected)
  }

end ColumnCountTest

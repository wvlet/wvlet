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
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.lang.engine.generated.Rows
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * SQL with QUALIFY returns the rows that DuckDB returns for it: on the engine, as the SQL
  * generated for DuckDB and for a target without QUALIFY, and converted to Wvlet
  */
class QualifyConformanceTest extends UniTest:

  private val t =
    """(values (1, 'a', 10, 3), (2, 'a', 30, 3), (3, 'b', 20, 1), (4, 'b', NULL, 2), (5, 'b', 5, 2),
      |(6, NULL, 20, 1), (7, NULL, NULL, NULL), (8, 'c', 30, 1)) t(id, k, x, y)""".stripMargin

  private val u = "(values (1, 'p'), (2, 'q'), (3, 'p'), (8, 'q')) u(id, z)"

  private def show(r: Rows, ordered: Boolean): List[Seq[String]] =
    val rows = r.rows.map(_.map(v => String.valueOf(v))).toList
    if ordered then
      rows
    else
      rows.sortBy(_.mkString("\n"))

  private lazy val conn = DuckDB.connect()

  override def afterAll: Unit = conn.close()

  private def duckdb(sql: String): Rows =
    DifferentialRunner.duckdb(conn, sql, 10000) match
      case Ran.Ok(r) =>
        r
      case other =>
        throw IllegalStateException(s"${other}: ${sql}")

  private def compiled[A](unit: CompilationUnit, db: DBType)(body: Context => A): A =
    val r = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(r.context)

  private def onEngine(unit: CompilationUnit): Rows =
    compiled(unit, DBType.Wvlet) { ctx =>
      val rel = GenSQL.expand(EngineTPCHBench.queryOf(unit).get, ctx)
      DifferentialRunner.engineRows(WvletEngine().execute(rel)(using ctx))
    }

  private def generated(unit: CompilationUnit, db: DBType): String =
    compiled(unit, db)(ctx => GenSQL.generateSQL(unit)(using ctx))

  private def check(query: String): Unit =
    val sql      = query.replace("FROM t", s"FROM ${t}").replace("JOIN u", s"JOIN ${u}")
    val ordered  = "ORDER BY [^)]*$".r.findFirstIn(sql).isDefined
    val expected = show(duckdb(sql), ordered)
    def flow     = WvletGenerator().print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
    def same(route: String, text: => String)(rows: => Rows): Unit =
      val actual =
        try
          show(rows, ordered)
        catch
          case e: Exception =>
            throw IllegalStateException(s"${route} failed: ${query}\n${text}\n${e.getMessage}", e)
      if actual != expected then
        fail(s"${route}: ${query}\n${text}\n${actual}\nexpected ${expected}")

    same("engine", sql)(onEngine(CompilationUnit.fromSqlString(sql)))
    Seq(DBType.DuckDB, DBType.PostgreSQL).foreach { db =>
      val text = generated(CompilationUnit.fromSqlString(sql), db)
      "(?<!_)qualify".r.findFirstIn(text).isDefined shouldBe db == DBType.DuckDB
      same(s"SQL for ${db}", text)(duckdb(text))
    }
    same("flow on the engine", flow)(onEngine(CompilationUnit.fromWvletString(flow)))
    same("flow on DuckDB", flow)(
      duckdb(generated(CompilationUnit.fromWvletString(flow), DBType.DuckDB))
    )

  end check

  private val queries = List(
    "SELECT id, k FROM t QUALIFY row_number() OVER (PARTITION BY k ORDER BY id) = 1",
    // The condition reads an alias of the select list
    "SELECT id, row_number() OVER (ORDER BY id DESC) AS rn FROM t QUALIFY rn <= 3 ORDER BY id",
    // or the input's column of the same name
    "SELECT id + 100 AS x, x AS y FROM t QUALIFY x > 15 AND row_number() OVER (ORDER BY id) > 1",
    "SELECT id AS x, count(*) OVER (PARTITION BY x) AS c FROM t QUALIFY c = 2",
    // ORDER BY reads a column that isn't selected
    "SELECT id, k FROM t QUALIFY row_number() OVER (PARTITION BY k ORDER BY id) = 1 ORDER BY x DESC NULLS LAST, id",
    "SELECT id FROM t QUALIFY row_number() OVER (PARTITION BY k ORDER BY id) = 1 ORDER BY x + y NULLS FIRST, id LIMIT 2",
    "SELECT id FROM t QUALIFY count(*) OVER (PARTITION BY k) > 1 ORDER BY 1 DESC LIMIT 2",
    // WHERE filters before the window
    "SELECT id FROM t WHERE x > 5 QUALIFY row_number() OVER (ORDER BY id) = 3",
    // The windows of the select list read the rows before QUALIFY
    "SELECT id, sum(id) OVER (ORDER BY id) AS s FROM t QUALIFY id % 2 = 0 ORDER BY id",
    "SELECT k, sum(x) AS s FROM t GROUP BY k QUALIFY rank() OVER (ORDER BY sum(x) DESC, k) <= 2",
    "SELECT k, sum(x) AS s FROM t GROUP BY k HAVING count(*) > 1 QUALIFY rank() OVER (ORDER BY s DESC, k) = 1",
    "SELECT sum(x) AS s FROM t QUALIFY count(*) OVER () = 1",
    "SELECT DISTINCT k FROM t QUALIFY count(*) OVER (PARTITION BY k) > 1 ORDER BY k",
    "SELECT DISTINCT t.k FROM t QUALIFY count(*) OVER (PARTITION BY t.k) > 1 ORDER BY t.k DESC NULLS LAST",
    "SELECT DISTINCT k AS g, x + 1 AS n FROM t QUALIFY count(*) OVER () > 1 ORDER BY x + 1 NULLS LAST, k NULLS LAST",
    "SELECT id, x * 2 AS d, -id AS x FROM t QUALIFY count(*) OVER () > 1 ORDER BY d + 1 NULLS LAST, x + 0, id",
    "SELECT t.id, u.z FROM t JOIN u ON t.id = u.id QUALIFY row_number() OVER (PARTITION BY u.z ORDER BY t.id DESC) = 1 ORDER BY t.x, t.id",
    // Unknown is not true
    "SELECT id FROM t QUALIFY lag(x) OVER (ORDER BY id) > 10",
    "SELECT max(id) AS m FROM (SELECT id FROM t QUALIFY row_number() OVER (PARTITION BY k ORDER BY id) = 1) s",
    "SELECT id FROM (SELECT id, k FROM t ORDER BY id LIMIT 4) s QUALIFY row_number() OVER (PARTITION BY k ORDER BY id) = 1",
    "SELECT id FROM t QUALIFY row_number() OVER (ORDER BY id) = 1 UNION ALL SELECT id FROM t QUALIFY row_number() OVER (ORDER BY id DESC) = 1"
  )

  test("return DuckDB's rows") {
    val failures = queries.flatMap(q => scala.util.Try(check(q)).failed.toOption.map(_.getMessage))
    if failures.nonEmpty then
      fail(failures.mkString("\n\n"))
  }

  test("return DuckDB's rows for select *") {
    val sql =
      s"select * from ${t} qualify row_number() over (partition by k order by id) = 1 order by id"
    val unit = CompilationUnit.fromSqlString(sql)
    show(onEngine(unit), true) shouldBe show(duckdb(sql), true)
    show(duckdb(generated(unit, DBType.PostgreSQL)), true) shouldBe show(duckdb(sql), true)
  }

  test("return DuckDB's rows for random queries") {
    (0 until 25).foreach { seed =>
      val r                                      = Random(seed)
      def pick(xs: String*): String              = xs(r.nextInt(xs.size))
      def maybe(p: Double, s: => String): String =
        if r.nextDouble() < p then
          s
        else
          ""
      (0 until 4).foreach { _ =>
        val grouped = r.nextInt(4) == 0
        val query   =
          if grouped then
            val w =
              s"rank() OVER (ORDER BY ${pick("sum(x)", "count(*)", "max(id)")} ${pick(
                  "",
                  "DESC"
                )}, k)"
            s"SELECT k AS k, sum(x) AS s, ${w} AS w FROM t${maybe(
                0.4,
                " WHERE id > 2"
              )} GROUP BY k${maybe(0.4, " HAVING count(*) > 1")} QUALIFY ${pick(
                "w <= 2",
                s"${w} = 1",
                "s > 20",
                "w > 1 OR s IS NULL"
              )}${maybe(0.5, " ORDER BY k")}"
          else
            def window: String =
              val part  = maybe(0.7, s"PARTITION BY ${pick("k", "y", "k, y", "x")} ")
              val order =
                s"ORDER BY ${maybe(
                    0.5,
                    s"${pick("x", "y")} ${pick("", "DESC")} NULLS LAST, "
                  )}id ${pick("", "DESC")}"
              pick("row_number()", "sum(x)", "count(*)", "lag(x)", "max(y)") +
                s" OVER (${part}${order})"
            val items =
              s"id AS id, ${pick("x AS x", "x + 1 AS x", "y AS x", "k AS n")}, ${window} AS w"
            val cond = pick(
              s"${window} ${pick("=", "<=", ">")} ${1 + r.nextInt(3)}",
              s"w > ${r.nextInt(3)}",
              s"x > 10 AND w IS NOT NULL",
              s"(y = 1 OR ${window} > 5)"
            )
            s"SELECT ${items} FROM t${maybe(
                0.4,
                s" WHERE ${pick("x > 5", "y < 3", "id <> 3")}"
              )} QUALIFY ${cond}${maybe(
                0.6,
                s" ORDER BY ${pick(
                    "w NULLS LAST, id",
                    "y NULLS FIRST, id",
                    "id DESC",
                    "x + y NULLS LAST, id"
                  )}"
              )}"
        try
          check(query)
        catch
          case e: Throwable =>
            throw IllegalStateException(s"seed ${seed}: ${e.getMessage}", e)
      }
    }
  }

end QualifyConformanceTest

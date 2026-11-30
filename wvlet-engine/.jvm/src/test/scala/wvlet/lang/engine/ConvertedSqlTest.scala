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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.generated.Ran
import wvlet.uni.test.UniTest

/**
  * SQL converted to Wvlet returns the rows that DuckDB returns for the SQL, on the engine and as
  * the SQL generated for DuckDB
  */
class ConvertedSqlTest extends UniTest:

  private val t =
    """(values (1, 10, 'hello', 1.5::double, false, true), (2, NULL, '7', 2.5::double, true, false),
      |(3, 3, NULL, NULL, true, true), (NULL, NULL, 'a"b', 0.5::double, NULL, NULL))
      |t(a, b, s, d, p, q)""".stripMargin

  private val u = "(values (1, 10, 7), (2, 5, 8), (3, 3, 9)) u(a, b, c)"

  private def toFlow(sql: String): String = WvletGenerator().print(
    ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
  )

  private def compiled[A](flow: String, db: DBType)(body: RelationOf => A): A =
    val unit = CompilationUnit.fromWvletString(flow)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(RelationOf(unit, r.context))

  private case class RelationOf(unit: CompilationUnit, context: Context)

  private def show(rows: Seq[Seq[Any]]): List[String] = rows.map(_.mkString(",")).sorted.toList

  private def duckdb(sql: String): List[String] =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          show(r.rows)
        case other =>
          throw IllegalStateException(s"${other}: ${sql}")
    finally conn.close()

  private def check(sql0: String): Unit =
    val sql      = sql0.replace("FROM t", s"FROM ${t}").replace("JOIN u", s"JOIN ${u}")
    val expected = duckdb(sql)
    val flow     = toFlow(sql)
    val engine   =
      compiled(flow, DBType.Wvlet) { r =>
        given Context = r.context
        val rel       = GenSQL.expand(EngineTPCHBench.queryOf(r.unit).get, r.context)
        show(DifferentialRunner.engineRows(WvletEngine().execute(rel)).rows)
      }
    (sql0, flow, engine) shouldBe (sql0, flow, expected)
    val generated =
      compiled(flow, DBType.DuckDB) { r =>
        duckdb(GenSQL.generateSQL(r.unit)(using r.context))
      }
    (sql0, flow, generated) shouldBe (sql0, flow, expected)

  private val queries = List(
    "SELECT - - a FROM t",
    "SELECT CAST(a + b AS INTEGER) FROM t",
    "SELECT CASE WHEN p THEN CASE WHEN q THEN 1 END ELSE 2 END FROM t",
    "SELECT CASE CASE a WHEN 1 THEN 2 END WHEN 2 THEN 3 END FROM t",
    "SELECT a = b FROM t",
    "SELECT a = b AS c FROM t",
    "SELECT count(*) FROM t GROUP BY a = b",
    // Null-safe comparison
    "SELECT a IS DISTINCT FROM b FROM t",
    "SELECT a IS NOT DISTINCT FROM b FROM t",
    "SELECT a IS NOT DISTINCT FROM b AS x FROM t",
    "SELECT a FROM t WHERE a IS DISTINCT FROM b",
    "SELECT s FROM t WHERE a IS NOT DISTINCT FROM b",
    "SELECT s FROM t WHERE NOT (a IS DISTINCT FROM b) AND p IS NOT TRUE",
    "SELECT a IS DISTINCT FROM NULL, a IS DISTINCT FROM 1 FROM t",
    "SELECT a FROM t WHERE (a IS DISTINCT FROM b) = (p IS DISTINCT FROM q)",
    "SELECT (a IS DISTINCT FROM b) IS DISTINCT FROM p FROM t",
    "SELECT a + 1 IS DISTINCT FROM b - 1, (a > 1 OR p) IS DISTINCT FROM q FROM t",
    "SELECT s IS DISTINCT FROM 'a\"b', s IS DISTINCT FROM 'it''s' FROM t",
    "SELECT s IS DISTINCT FROM '${a}' FROM t",
    "SELECT count(*) FROM t GROUP BY a IS DISTINCT FROM b",
    "SELECT sum(a) IS DISTINCT FROM sum(b) FROM t",
    "SELECT p, sum(a) IS DISTINCT FROM 3 FROM t GROUP BY p",
    "SELECT CASE WHEN a IS DISTINCT FROM b THEN 1 ELSE 2 END FROM t",
    "SELECT a FROM t WHERE a IS DISTINCT FROM CASE WHEN p THEN CASE WHEN q THEN 3 END ELSE 1 END",
    "SELECT c FROM t JOIN u ON t.a IS NOT DISTINCT FROM u.a",
    "SELECT a FROM t ORDER BY a IS DISTINCT FROM b, a",
    "SELECT coalesce(a, 100) + coalesce(b, 1000) + coalesce(a, 10000) IS DISTINCT FROM coalesce(b, 100000) + coalesce(a, 1000000) + coalesce(b, 10000000) FROM t",
    // TRY_CAST
    "SELECT TRY_CAST(d AS INTEGER) FROM t",
    "SELECT TRY_CAST(d AS BIGINT) FROM t",
    "SELECT TRY_CAST(s AS INTEGER) FROM t",
    "SELECT TRY_CAST(s AS DOUBLE) FROM t",
    "SELECT TRY_CAST(s AS DATE) FROM t",
    "SELECT TRY_CAST(a AS VARCHAR) FROM t",
    "SELECT TRY_CAST(d AS DECIMAL(10,2)) FROM t",
    "SELECT TRY_CAST(a + b AS INTEGER) FROM t",
    "SELECT TRY_CAST(TRY_CAST(s AS DOUBLE) AS INTEGER) FROM t",
    "SELECT sum(TRY_CAST(s AS INTEGER)) FROM t",
    "SELECT TRY_CAST(sum(d) AS INTEGER) FROM t",
    "SELECT TRY_CAST(s AS INTEGER) IS DISTINCT FROM a FROM t",
    "SELECT - TRY_CAST(s AS INTEGER) + 1 FROM t",
    // USING
    "SELECT c FROM t JOIN u USING (a)",
    "SELECT c FROM t JOIN u USING (a, b)",
    "SELECT c FROM t JOIN u USING (a, b) WHERE c > 7"
  )

  queries.foreach { q =>
    test(s"convert ${q}") {
      // An error would skip the cases after it
      try
        check(q)
      catch
        case e: (WvletLangException | IllegalStateException | UnsupportedOperationException) =>
          fail(e.toString)
    }
  }

end ConvertedSqlTest

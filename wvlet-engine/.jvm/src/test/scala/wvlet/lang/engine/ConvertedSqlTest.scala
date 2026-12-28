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
import wvlet.lang.engine.generated.Rows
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

  private def toFlow(sql: String): String = WvletGenerator(fromSQL = true).print(
    ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
  )

  private def compiled[A](flow: String, db: DBType)(body: RelationOf => A): A =
    val unit = CompilationUnit.fromWvletString(flow)
    val r    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = db))
      .compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    body(RelationOf(unit, r.context))

  private case class RelationOf(unit: CompilationUnit, context: Context)

  // The rows with their values' classes, in order only when the query states one, and the types of
  // the columns, where an untyped column is of any type
  private def show(r: Rows, ordered: Boolean): (List[Seq[String]], Seq[Option[String]]) =
    val rows =
      r.rows
        .map(
          _.map {
            case null =>
              "NULL"
            case v =>
              v.toString
          }
        )
        .toList
    val shown =
      if ordered then
        rows
      else
        rows.sortBy(_.mkString("\n"))
    (shown, r.types)

  private def same(
      expected: (List[Seq[String]], Seq[Option[String]]),
      actual: (List[Seq[String]], Seq[Option[String]]),
      onEngine: Boolean
  ): Boolean =
    expected._1 == actual._1 && expected._2.size == actual._2.size &&
      expected
        ._2
        .zip(actual._2)
        .forall((e, a) =>
          e == a ||
            // The engine's sums are of 64 bits, and it has columns without a type
            (onEngine && (a.isEmpty || (e.contains("hugeint") && a.contains("integer"))))
        )

  private def duckdb(sql: String): Rows =
    val conn = DuckDB.connect()
    try
      DifferentialRunner.duckdb(conn, sql, 10000) match
        case Ran.Ok(r) =>
          r
        case other =>
          throw IllegalStateException(s"${other}: ${sql}")
    finally conn.close()

  private def check(sql0: String): Unit =
    val sql      = sql0.replace("FROM t", s"FROM ${t}").replace("JOIN u", s"JOIN ${u}")
    val ordered  = "ORDER BY [^)]*$".r.findFirstIn(sql).isDefined
    val expected = show(duckdb(sql), ordered)
    val flow     = toFlow(sql)
    val engine   =
      compiled(flow, DBType.Wvlet) { r =>
        given Context = r.context
        val rel       = GenSQL.expand(EngineTPCHBench.queryOf(r.unit).get, r.context)
        show(DifferentialRunner.engineRows(WvletEngine().execute(rel)), ordered)
      }
    if !same(expected, engine, onEngine = true) then
      fail(s"engine: ${flow}\n${engine}\nexpected ${expected}")
    val generated =
      compiled(flow, DBType.DuckDB) { r =>
        show(duckdb(GenSQL.generateSQL(r.unit)(using r.context)), ordered)
      }
    if !same(expected, generated, onEngine = false) then
      fail(s"generated: ${flow}\n${generated}\nexpected ${expected}")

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
    // An expression in ORDER BY reads the input, not the column of the same name in the SELECT
    "SELECT -b AS b, a FROM t ORDER BY t.b + 0, a",
    "SELECT sum(a) AS a, b FROM t GROUP BY b ORDER BY SUM(a) DESC, b",
    "SELECT b, sum(a) AS sum FROM t GROUP BY b ORDER BY sum(a) / b, b",
    "SELECT u.a, u.b FROM t JOIN u ON t.a = u.a ORDER BY -c",
    "SELECT u.b AS b FROM t JOIN u ON t.a = u.a ORDER BY -u.b",
    "SELECT u.b AS b, t.a FROM t JOIN u ON t.a <> u.a ORDER BY t.b + 0 NULLS LAST, t.a, u.b",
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
    // Intervals
    "SELECT date '1998-12-01' - interval '90' day FROM t",
    "SELECT date '1998-12-01' + interval '3' month, date '1998-12-01' + interval 2 weeks FROM t",
    "SELECT date '1998-12-01' + interval '-3' month, date '1998-12-01' - interval '1' quarter FROM t",
    "SELECT date '1998-12-01' + interval '1.5' day, date '1998-12-01' + interval '1.5' second FROM t",
    "SELECT date '1998-12-01' + interval '1 month 2 days' FROM t",
    "SELECT date '1998-12-01' + interval '1.5 days' FROM t",
    "SELECT date '1998-12-01' + (- interval '1 month 2 days') FROM t",
    "SELECT date '1998-12-01' + interval '2 days 03:04:05' FROM t",
    "SELECT date '1998-12-01' + CAST('1 year' AS INTERVAL) FROM t",
    "SELECT date '1998-12-01' + a * interval '2' hour FROM t",
    // Integer division
    "SELECT 7 // 2, -7 // 2, 7 // -2, (1 + 8) // 2 * 2, a // 2 FROM t",
    "SELECT CAST(b AS BIGINT) // 3 FROM t",
    // Binary literals
    "SELECT hex(X'DEADBEEF'), octet_length(x'00ff'), X'41'::VARCHAR, octet_length(X'') FROM t",
    "SELECT a FROM t WHERE encode(s) = X'37'",
    "SELECT a FROM t WHERE X'FF' = from_hex('ff')",
    "SELECT X'AA'::JSON::VARCHAR FROM t",
    // Braces inside a hole
    "SELECT a FROM t WHERE a IS DISTINCT FROM (SELECT max(w) FROM (values (3)) v(w))",
    "SELECT TRY_CAST((SELECT max(w) FROM (values ('5')) v(w)) AS INTEGER) FROM t",
    "SELECT (a IN (SELECT w FROM (values (3)) v(w))) IS DISTINCT FROM p FROM t",
    "SELECT (EXISTS (SELECT w FROM (values (3)) v(w) WHERE w > 5)) IS DISTINCT FROM p FROM t",
    "SELECT sql IS DISTINCT FROM 'x' FROM (SELECT s AS sql FROM t) v",
    // Types
    "SELECT TRY_CAST(a AS TINYINT) FROM t",
    "SELECT TRY_CAST(a AS SMALLINT) FROM t",
    "SELECT TRY_CAST(a AS FLOAT) FROM t",
    "SELECT TRY_CAST(a AS REAL) FROM t",
    "SELECT TRY_CAST(a AS BOOLEAN) FROM t",
    "SELECT TRY_CAST('2024-01-01 00:00:00' AS TIMESTAMP) FROM t",
    "SELECT TRY_CAST('2024-01-01 00:00:00+09' AS TIMESTAMPTZ) = TIMESTAMPTZ '2023-12-31 15:00:00+00' FROM t",
    // Other places
    "SELECT p IS DISTINCT FROM TRUE, p IS NOT DISTINCT FROM FALSE FROM t",
    "SELECT p, count(*) FROM t GROUP BY p HAVING p IS DISTINCT FROM TRUE",
    "SELECT p, count(*) FROM t GROUP BY p HAVING sum(a) IS DISTINCT FROM 3",
    "SELECT a, sum(a) OVER (PARTITION BY a IS DISTINCT FROM b) IS DISTINCT FROM 3 FROM t",
    // A star over the groups
    "SELECT * FROM t GROUP BY s, b, a, d, p, q",
    "SELECT * FROM t GROUP BY s, b, a, d, p, q ORDER BY a NULLS LAST",
    "SELECT DISTINCT * FROM t GROUP BY s, b, a, d, p, q",
    "SELECT *, count(*) FROM t GROUP BY s, b, a, d, p, q",
    "SELECT * FROM t GROUP BY s, b, a, d, p, q HAVING max(a) > 1",
    // USING
    "WITH k AS (SELECT 1 AS m, 7 AS c UNION ALL SELECT 3, 9), v AS (SELECT 1 AS m, 5 AS e), x AS (SELECT 100 AS w), y AS (SELECT 1 AS o UNION ALL SELECT 2) SELECT o, c, e, w FROM y, (k JOIN v USING (m)), x",
    "WITH k AS (SELECT 1 AS m, 7 AS c UNION ALL SELECT 3, 9), v AS (SELECT 1 AS m, 5 AS e), x AS (SELECT 100 AS w), y AS (SELECT 1 AS o UNION ALL SELECT 2) SELECT o, c, e, w FROM y CROSS JOIN (k JOIN v USING (m)), x",
    "WITH k AS (SELECT 1 AS m, 7 AS c UNION ALL SELECT 3, 9), v AS (SELECT 1 AS m, 5 AS e), x AS (SELECT 100 AS w), y AS (SELECT 1 AS o UNION ALL SELECT 2) SELECT c, e, w FROM k JOIN v USING (m), x",
    "SELECT c, w FROM t JOIN u USING (a, b), (values (100), (200)) v(w)",
    "SELECT c, v.w FROM t JOIN u USING (a), (values (100), (200)) v(w)",
    "SELECT c, w FROM t JOIN u USING (a, b) CROSS JOIN (values (100), (200)) v(w)",
    "SELECT c, e FROM t JOIN u USING (a, b) JOIN (values (1, 5), (3, 6)) v(a, e) USING (a)",
    "WITH v AS (SELECT 1 AS w UNION ALL SELECT 2) SELECT c, w FROM t JOIN u USING (a, b), v",
    "SELECT a, c FROM t LEFT JOIN (values (1, 10, 7), (3, 3, 9)) u(a, b, c) USING (a, b) ORDER BY a NULLS LAST",
    "SELECT c FROM t JOIN u USING (a)",
    "SELECT c FROM t JOIN u USING (a, b)",
    "SELECT c FROM t JOIN u USING (a, b) WHERE c > 7"
  )

  // Each table has a key that the others lack, so that another grouping of outer joins has other rows
  private def commaJoins: List[String] =
    val tables = List("s", "a", "n", "b", "e", "f")
      .zipWithIndex
      .map((t, i) => s"${t} AS (SELECT x, x AS ${t}x FROM (values (1), (${i + 2})) v(x))")
      .mkString("WITH ", ", ", " ")
    val outer =
      for
        first  <- List("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN")
        second <- List("JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN")
      yield s"SELECT sx, ax, nx, bx, ex FROM s ${first} a ON s.sx = a.ax, n ${second} b ON n.nx = b.bx, e"
    val others = List(
      "SELECT s.x AS c1, a.x AS c2, n.x AS c3, b.x AS c4, e.x AS c5 FROM s JOIN a ON s.x = a.x, n JOIN b ON n.x = b.x, e",
      "SELECT sx, ax, nx, bx, ex FROM s JOIN a ON (s.x = a.x), n JOIN b ON (n.x = b.x), e",
      "SELECT sx, ax, nx, bx, ex, fx FROM s JOIN a ON s.x = a.x, n JOIN b ON n.x = b.x, e, f",
      "SELECT sx, ax, nx, bx, ex, fx FROM s JOIN a ON s.x = a.x, n JOIN b ON n.x = b.x, e LEFT JOIN f ON e.x = f.x",
      "SELECT sx, ax, nx, bx, ex, fx FROM s JOIN a ON s.x = a.x, n JOIN b ON n.x = b.x, e FULL JOIN f ON e.ex = f.fx",
      "SELECT sx, ax, nx, bx, ex FROM s JOIN a USING (x), n JOIN b USING (x), e",
      "SELECT sx, ax, nx, bx, ex FROM s JOIN a ON s.x = a.x, n JOIN b USING (x), e",
      "SELECT sx, ax, nx, bx, ex FROM s JOIN a USING (x), n LEFT JOIN b ON n.x = b.x, e",
      "SELECT sx, ax, nx, bx, ex FROM s CROSS JOIN a, n LEFT JOIN b ON n.x = b.x, e",
      "SELECT sx, ax, nx, bx, ex FROM s JOIN a ON s.x = a.x, (n LEFT JOIN b ON n.x = b.x), e",
      "SELECT sx, p.ax, q.nx, r.bx, w.y FROM s JOIN a AS p ON s.x = p.x, " +
        "(SELECT x, nx FROM n) AS q LEFT JOIN b AS r ON q.x = r.x, (SELECT x + 1 AS y FROM e) AS w"
    )
    (outer ++ others).map(tables + _)

  (queries ++ commaJoins).foreach { q =>
    test(s"convert ${q}") {
      // An error would skip the cases after it
      try
        check(q)
      catch
        case e: (
              WvletLangException | IllegalStateException | UnsupportedOperationException |
                wvlet.lang.engine.plan.ColumnNotFound
            ) =>
          fail(e.toString)
    }
  }

end ConvertedSqlTest

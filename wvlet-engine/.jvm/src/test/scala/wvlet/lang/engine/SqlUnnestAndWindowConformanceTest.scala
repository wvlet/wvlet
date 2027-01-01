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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.DBType
import wvlet.uni.test.UniTest

/** `unnest` in SQL's select list and the WINDOW clause return the rows that DuckDB returns */
class SqlUnnestAndWindowConformanceTest extends UniTest with SqlRoutesConformance:

  override def afterAll: Unit = closeDuckDB()

  private val lists =
    """(values (1, [1, 2], ['a']), (2, [], ['b', 'c', 'd']), (3, NULL, []),
      |(4, [NULL, 5], NULL)) t(id, l, m)""".stripMargin

  private val rows =
    """(values (1, 'a', 10), (2, 'a', 30), (3, 'b', 20), (4, 'b', NULL), (5, 'b', 5),
      |(6, NULL, 20)) t(id, k, x)""".stripMargin

  private def checkAll(
      table: String,
      targets: Seq[DBType],
      queries: List[String],
      isConvertible: Boolean = true
  ): Unit =
    val failures = queries.flatMap { q =>
      scala
        .util
        .Try(
          checkRoutes(q.replace("FROM t", s"FROM ${table}"), q, targets, isConvertible)((_, _) =>
            ()
          )
        )
        .failed
        .toOption
        .map(_.getMessage)
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n\n"))

  test("unnest in a select list") {
    checkAll(
      lists,
      Seq(DBType.DuckDB),
      List(
        // An empty or NULL list gives no row
        "SELECT id, unnest(l) AS e FROM t",
        // The shorter list is padded with NULL
        "SELECT id, unnest(l) AS e, unnest(m) AS f FROM t",
        "SELECT unnest(l) FROM t",
        "SELECT *, UNNEST(l) AS e FROM t",
        "SELECT id, unnest(l) AS e FROM t WHERE id > 1 LIMIT 1",
        "SELECT id, unnest(l) AS e FROM t ORDER BY e DESC NULLS LAST",
        "SELECT unnest(l) AS e FROM t ORDER BY id DESC, e NULLS LAST",
        "SELECT DISTINCT unnest([1, 1, id]) AS e FROM t ORDER BY e",
        "SELECT max(e) AS m FROM (SELECT unnest(l) AS e FROM t) s",
        "SELECT unnest(l) AS e FROM t UNION ALL SELECT 9",
        "SELECT unnest(range(100)) AS n",
        "SELECT unnest([[1, 2], [3]]) AS n",
        "SELECT id FROM (SELECT 2 AS id) s WHERE id IN (SELECT unnest(l) FROM t)"
      )
    )
  }

  // DuckDB gives a column per field
  test("report an error for unnest of a struct") {
    List(
      "SELECT unnest(s) FROM (SELECT struct_pack(a := 1, b := 'x') AS s) t",
      "SELECT unnest(struct_pack(a := 1, b := 'x'))",
      "SELECT unnest(s), s.a FROM (SELECT struct_pack(a := 1, b := 'x') AS s UNION ALL SELECT struct_pack(a := 2, b := 'y')) t"
    ).foreach { sql =>
      val e = intercept[Exception](onEngine(CompilationUnit.fromSqlString(sql)))
      e.getMessage shouldContain "unnest of a struct"
    }
  }

  test("a WINDOW clause") {
    checkAll(
      rows,
      Seq(DBType.DuckDB, DBType.PostgreSQL),
      List(
        "SELECT id, sum(x) OVER w AS s FROM t WINDOW w AS (PARTITION BY k ORDER BY id)",
        "SELECT id, sum(x) OVER w AS s, count(*) OVER w AS c, max(x) OVER () AS m FROM t WINDOW w AS (PARTITION BY k)",
        "SELECT id, sum(x) OVER (w) AS s FROM t WINDOW w AS (ORDER BY id)",
        "SELECT id, sum(x) OVER (w ORDER BY id DESC) AS s FROM t WINDOW w AS (PARTITION BY k)",
        "SELECT id, sum(x) OVER (w PARTITION BY k) AS s FROM t WINDOW w AS (ORDER BY id)",
        "SELECT id, sum(x) OVER (w ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS s FROM t WINDOW w AS (ORDER BY id)",
        "SELECT id, sum(x) OVER w AS s FROM t WINDOW w AS (ORDER BY id ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)",
        "SELECT id, sum(x) OVER v AS s FROM t WINDOW w AS (PARTITION BY k), v AS (w ORDER BY id)",
        "SELECT id, sum(x) OVER W AS s, max(x) OVER \"W\" AS m FROM t WINDOW w AS (ORDER BY id)",
        "SELECT id, sum(x) OVER rows + 1 AS s FROM t WHERE id > 1 WINDOW rows AS (ORDER BY id) ORDER BY s LIMIT 2",
        "SELECT k, sum(sum(x)) OVER w AS s FROM t GROUP BY k HAVING count(*) > 1 WINDOW w AS (ORDER BY k)",
        "SELECT DISTINCT sum(x) OVER w AS s FROM t WINDOW w AS (PARTITION BY k)",
        "SELECT id AS id FROM t WINDOW w AS (PARTITION BY k ORDER BY id) QUALIFY row_number() OVER w = 1",
        // A window that nothing uses isn't read
        "SELECT id FROM t WINDOW w AS (ORDER BY nope)",
        // Each SELECT has its own windows
        "SELECT id, sum(s) OVER w AS s FROM (SELECT id, sum(x) OVER w AS s FROM t WINDOW w AS (ORDER BY id)) q WINDOW w AS (ORDER BY id DESC)",
        // but, as in DuckDB, a nested ORDER BY sees those of the enclosing SELECT
        "SELECT id FROM (SELECT id FROM t ORDER BY sum(id) OVER w DESC LIMIT 2) q WINDOW w AS (ORDER BY id)",
        "SELECT id, sum(x) OVER groups AS s FROM t WINDOW groups AS (ORDER BY id)",
        "SELECT id, sum(x) OVER (\"rows\") AS s FROM t WINDOW \"rows\" AS (ORDER BY id)",
        "SELECT sum(1) OVER w AS s WINDOW w AS ()"
      )
    )
    checkAll(
      rows,
      Seq(DBType.DuckDB),
      List(
        "SELECT id, first_value(x IGNORE NULLS) OVER w AS s FROM t WINDOW w AS (ORDER BY id DESC)"
      ),
      // Wvlet has no syntax for IGNORE NULLS
      isConvertible = false
    )
  }

  test("reject what DuckDB rejects") {
    val window = List(
      "SELECT sum(x) OVER w FROM t"                                        -> "is not defined",
      "SELECT sum(x) OVER v FROM t WINDOW w AS ()"                         -> "is not defined",
      "SELECT sum(x) OVER v FROM t WINDOW v AS (w), w AS ()"               -> "is not defined",
      "SELECT id FROM t WINDOW w AS () ORDER BY sum(x) OVER w"             -> "is not defined",
      "SELECT * FROM (SELECT sum(x) OVER w FROM t) q WINDOW w AS ()"       -> "is not defined",
      "SELECT (SELECT sum(x) OVER w) FROM t WINDOW w AS ()"                -> "is not defined",
      "SELECT sum(x) OVER w FROM t UNION SELECT 1 FROM t WINDOW w AS ()"   -> "is not defined",
      "SELECT id FROM t WINDOW w AS (), W AS ()"                           -> "already defined",
      "SELECT sum(x) OVER (w ORDER BY x) FROM t WINDOW w AS (ORDER BY id)" ->
        "ORDER BY is given twice",
      "SELECT sum(x) OVER (w PARTITION BY x) FROM t WINDOW w AS (PARTITION BY id)" ->
        "PARTITION BY is given twice",
      "SELECT sum(x) OVER (w) FROM t WINDOW w AS (ROWS UNBOUNDED PRECEDING)" -> "has a frame",
      "SELECT sum(x) OVER w FROM t WINDOW w (ORDER BY id)"                   -> "Expected 'AS'",
      "SELECT sum(x) OVER w FROM t WINDOW w AS w"                            -> "Expected '('",
      "SELECT id FROM t QUALIFY row_number() OVER w = 1 WINDOW w AS ()"      -> "is not defined",
      "SELECT sum(x) OVER (GROUPS ROWS UNBOUNDED PRECEDING) FROM t WINDOW GROUPS AS (ORDER BY id)" ->
        "Invalid window name",
      "SELECT sum(x) OVER (\"rows\" ORDER BY id) FROM t WINDOW \"rows\" AS ()" ->
        "Invalid window name",
      "SELECT sum(x) OVER v FROM t WINDOW groups AS (ORDER BY id), v AS (groups)" ->
        "Invalid window name"
    ).map((q, e) => (q.replace("FROM t", s"FROM ${rows}"), e))
    val unnest = List(
      "SELECT id FROM t WHERE unnest(l) = 1" -> "Unsupported function in the engine: unnest",
      "SELECT sum(unnest(l)) FROM t"         -> "Unsupported function in the engine: unnest",
      "SELECT unnest(unnest([[1]])) FROM t"  -> "Unsupported function in the engine: unnest",
      "SELECT unnest(l, m) FROM t"           -> "unnest expects a single list argument",
      "SELECT unnest(DISTINCT l) FROM t"     -> "unnest expects a single list argument",
      "SELECT unnest(l) FILTER (WHERE id = 1) FROM t" -> "unnest expects a single list argument",
      "SELECT unnest(l) AS (a) FROM t"                -> "unnest expects a single list argument",
      "SELECT unnest(l) OVER () FROM t"               -> "Unsupported aggregate function: unnest",
      "SELECT unnest(1) FROM t"                       -> "unnest expects a list, but got 1"
    ).map((q, e) => (q.replace("FROM t", s"FROM ${lists}"), e))
    (window ++ unnest).foreach { (sql, message) =>
      intercept[IllegalStateException](duckdb(sql))
      val e = intercept[Exception](onEngine(CompilationUnit.fromSqlString(sql)))
      if !e.getMessage.contains(message) then
        fail(s"${sql}\n${e.getMessage}\ndoesn't contain ${message}")
    }
  }

end SqlUnnestAndWindowConformanceTest

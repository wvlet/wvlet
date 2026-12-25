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

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** Column types of set operations whose branches mix text with other types, compared with DuckDB */
class EngineSetOperationTypesTest extends UniTest:
  private val runner          = DifferentialRunner()
  override def afterAll: Unit = runner.close()

  private def check(entries: KnownDifferences.Entry*): Unit =
    val failures = entries.flatMap { e =>
      val (d, g) = runner.results(e)
      def same   =
        if d.startsWith("error:") then
          g.startsWith("error:")
        else
          d == g
      Option.when(!same)(s"${e.query}\n  duckdb: ${d}\n  engine: ${g}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  private def sql(q: String) = KnownDifferences.Entry(
    q,
    "",
    KnownDifferences.Language.Sql,
    q,
    "",
    ""
  )

  private def flow(q: String, oracle: String) = KnownDifferences.Entry(
    q,
    "",
    KnownDifferences.Language.Flow,
    q,
    "",
    "",
    Some(oracle)
  )

  test("should make a column text when a branch is text, casting every branch to it at once") {
    check(
      Seq(
        "SELECT 1 UNION ALL SELECT 'x'::VARCHAR",
        "SELECT 1 UNION ALL SELECT 'x'",
        "SELECT '1' UNION ALL SELECT 1",
        "SELECT 1 UNION SELECT '1'",
        "SELECT typeof(x) FROM (SELECT 1 AS x UNION ALL SELECT '1') t",
        "SELECT DATE '2020-01-01' UNION ALL SELECT 'x'::VARCHAR",
        "SELECT TIMESTAMP '2020-01-01 01:02:03' UNION ALL SELECT 'x'::VARCHAR",
        "SELECT INTERVAL 1 DAY UNION ALL SELECT 'x'::VARCHAR",
        "SELECT true UNION ALL SELECT 'x'::VARCHAR",
        "SELECT 1.5::DECIMAL(4,2) UNION ALL SELECT 'x'::VARCHAR",
        "SELECT 1 UNION ALL SELECT NULL UNION ALL SELECT 'x'::VARCHAR",
        // The chain is typed at once: true prints as true, not as 1
        "SELECT true UNION ALL SELECT 1 UNION ALL SELECT 'x'::VARCHAR",
        "SELECT 1 UNION ALL SELECT '1'::VARCHAR UNION ALL SELECT DATE '2020-01-01'",
        "SELECT 1 UNION (SELECT '1' UNION SELECT '1' UNION SELECT '1') UNION SELECT 1",
        "SELECT 1 UNION ALL (SELECT '1' UNION ALL SELECT '2')",
        // Only consecutive unions of one kind form a chain; others are typed on their own first
        "SELECT true UNION SELECT 1 UNION ALL SELECT 'x'::VARCHAR",
        "SELECT true UNION ALL SELECT 1 UNION SELECT 'x'::VARCHAR",
        "SELECT true UNION SELECT 1 UNION SELECT 'x'::VARCHAR",
        "SELECT 1.5::DOUBLE INTERSECT SELECT 87 UNION ALL SELECT 'x'",
        "SELECT 1.5::DOUBLE EXCEPT SELECT 87 UNION ALL SELECT 'x'",
        "SELECT true UNION ALL SELECT 1 EXCEPT SELECT 'x'",
        // A set operation in parentheses is typed on its own first
        "(SELECT 1.5::DOUBLE AS x UNION ALL SELECT 87) UNION ALL SELECT 'text'::VARCHAR",
        "SELECT 'text'::VARCHAR AS x UNION (SELECT 1.5::DOUBLE UNION SELECT 87)",
        "SELECT 1 INTERSECT SELECT '1'::VARCHAR",
        "SELECT 1 EXCEPT SELECT '1'::VARCHAR",
        // A subquery or CTE in between is typed on its own
        "SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2) UNION ALL SELECT 'a'",
        "WITH t AS (SELECT 1 AS x UNION ALL SELECT 2) SELECT x FROM t UNION ALL SELECT 'a'",
        "SELECT 'a' UNION ALL SELECT x FROM (SELECT 1 AS x UNION ALL SELECT 2) s UNION ALL SELECT 3"
      ).map(sql)*
    )
  }

  test("should reject + and sum over a text column in SQL, and concatenate in flow") {
    check(
      sql("SELECT x + 1 FROM (SELECT 1 AS x UNION ALL SELECT '2'::VARCHAR) s"),
      sql("SELECT sum(x) FROM (SELECT 1 AS x UNION ALL SELECT '2'::VARCHAR) s"),
      sql("SELECT '1' + 1"),
      sql("SELECT 1 + '1'::VARCHAR"),
      sql("SELECT '1'::VARCHAR + 1"),
      sql("SELECT 'a' + 'b'"),
      sql("SELECT x + 1 FROM (SELECT '1' AS x) t"),
      flow(
        "from [[1]] as t(x) concat { from [['x']] as t(x) }",
        "SELECT 1 AS x UNION ALL SELECT 'x'"
      ),
      flow(
        "from [[1]] as t(x) concat { from [['2']] as t(x) } select x + 1 as y",
        "SELECT x || 1 AS y FROM (SELECT 1 AS x UNION ALL SELECT '2') t"
      ),
      flow(
        "from [[true]] as t(x) concat { from [[1]] as t(x) } concat { from [['x']] as t(x) }",
        "SELECT true AS x UNION ALL SELECT 1 UNION ALL SELECT 'x'"
      ),
      flow("select '1' + 1 as y", "SELECT '1' || 1 AS y"),
      flow(
        "from [[1]] as t(x) concat { from [[1]] as t(x) } concat { from [['x']] as t(x) }",
        "SELECT 1 AS x UNION ALL SELECT 1 UNION ALL SELECT 'x'"
      )
    )
  }

end EngineSetOperationTypesTest

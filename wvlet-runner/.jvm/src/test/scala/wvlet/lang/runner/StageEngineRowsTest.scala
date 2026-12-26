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
package wvlet.lang.runner

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.analyzer.duckdb.DuckDBSqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.DBConnector
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.test.UniTest

/** An activation sends the same rows with and without JDBC */
class StageEngineRowsTest extends UniTest:

  test("should read the same JSON rows of DuckDB with and without JDBC") {
    val provider  = ConnectorProvider(WorkEnv("."))
    val db        = provider.getConnector(Profile.defaultDuckDBProfile)
    val connector = DuckDBSqlConnector.withNewSession()
    try
      given Context = Context.NoContext
      val values    = List(
        "true",
        "1::tinyint",
        "300::smallint",
        "7",
        "9007199254740993",
        "200::utinyint",
        "4000000000::uinteger",
        "1.5",
        "0.1::double",
        "1e30::double",
        "0.1::real",
        "12.30::decimal(10,2)",
        "170141183460469231731687303715884105727::hugeint",
        "'it''s \"x\"'",
        "date '2026-01-02'",
        "time '03:04:05'",
        "timestamp '2026-01-02 03:04:05'",
        "timestamp '2026-01-02 03:04:05.120'",
        "[1, 2, null]",
        "['a', null]",
        "map { 'k': 1 }",
        "null::integer",
        "18446744073709551615::ubigint",
        "time '03:04:05.12'",
        "timestamptz '2026-01-02 03:04:05+00'",
        "timestamptz '2026-07-02 03:04:05.5+00'",
        "timestamp_s '2026-01-02 03:04:05'",
        "timestamp_ms '2026-01-02 03:04:05.12'",
        "timestamp_ns '2026-01-02 03:04:05.123456789'",
        "[0.1::real]",
        "[0.1::double]",
        "[date '2026-01-02']",
        "[timestamp '2026-01-02 03:04:05', timestamp '2026-01-02 03:04:05.12']",
        "[9007199254740993, 1]",
        "[170141183460469231731687303715884105727::hugeint]",
        "map { 'a': 1.50 }",
        "map { 'a': [timestamp '2026-01-02 03:04:05'] }"
      )
      val columns = values.zipWithIndex.map((v, i) => s"${v} as \"c ${i}\"").mkString(", ")
      val ddl     = s"create table __rows as select ${columns}"
      db.execute(ddl)
      connector.execute(ddl)(using QueryProgressMonitor.noOp)
      val expected = DBStageEngine(db).activationSource.jsonRows("__rows", 10)
      val actual   = SqlConnectorStageEngine(DBType.DuckDB, connector)
        .activationSource
        .jsonRows("__rows", 10)
      actual shouldBe expected

      val query = "select * from __rows"
      val typed = SqlTableRows.query(db, query, 10)(using QueryProgressMonitor.noOp)
      val rows  =
        SqlConnectorStageEngine(DBType.DuckDB, connector).queryRows(query, 10)(using
          QueryProgressMonitor.noOp
        )
      rows.valueRows shouldBe typed.valueRows
      rows.schema shouldBe typed.schema
      rows.totalRows shouldBe typed.totalRows

      // JDBCCodec can't read a list of decimals
      SqlConnectorStageEngine(DBType.DuckDB, connector)
        .queryRows("select [1.5, 2.50, null] as xs", 10)(using QueryProgressMonitor.noOp)
        .valueRows shouldBe Seq(IndexedSeq(Seq("1.50", "2.50", null)))
    finally
      connector.close()
      provider.close()
    end try
  }

end StageEngineRowsTest

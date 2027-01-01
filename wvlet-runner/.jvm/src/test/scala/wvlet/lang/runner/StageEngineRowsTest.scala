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
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.ResultSetBatches
import wvlet.uni.test.UniTest

import java.util.TimeZone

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
        "map { 'a': [timestamp '2026-01-02 03:04:05'] }",
        "[1.5, 2.50, null]",
        "[[1.5], [2.5]]",
        "timetz '03:04:05.12+05:30'",
        "timetz '03:04:05+09'",
        "[time '03:04:00', time '03:04:05.12']",
        "date '12024-03-15'",
        "date '0044-03-15 (BC)'",
        "date 'infinity'",
        "date '-infinity'",
        "timestamp 'infinity'",
        "timestamp '-infinity'",
        "timestamp '12024-01-02 03:04:05'",
        "time '24:00:00'",
        "'10101'::bit"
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
      val row                       = typed.valueRows.head
      def valueOf(sql: String): Any = row(values.indexOf(sql))
      valueOf("[1.5, 2.50, null]") shouldBe Seq("1.50", "2.50", null)
      valueOf("time '03:04:05.12'") shouldBe "03:04:05.12"
      valueOf("timetz '03:04:05+09'") shouldBe "03:04:05+09"
      valueOf("date '0044-03-15 (BC)'") shouldBe "0044-03-15 (BC)"
      valueOf("date 'infinity'") shouldBe "infinity"
      valueOf("'10101'::bit") shouldBe "10101"
    finally
      connector.close()
      provider.close()
    end try
  }

  test("keep a timestamp that the zone of the JVM skips") {
    val zone     = TimeZone.getDefault
    val provider = ConnectorProvider(WorkEnv("."))
    try
      TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"))
      val db   = provider.getConnector(Profile.defaultDuckDBProfile)
      val text = "2024-03-10 02:30:00"
      val sql  = Seq("timestamp", "timestamp_s", "timestamp_ns")
        .zipWithIndex
        .map((t, i) => s"${t} '${text}' as c${i}")
        .mkString("select ", ", ", "")
      SqlTableRows.query(db, sql, 10)(using QueryProgressMonitor.noOp).valueRows shouldBe
        Seq(IndexedSeq.fill(3)(s"${text}.0"))
      // As a part of a federated query reads it
      val (schema, values) =
        db.runQuery(sql) { rs =>
          val schema = ResultSetBatches.schemaOf(rs)
          (schema, ResultSetBatches.batchesOf(rs, schema).map(_.row(0).toSeq).toList)
        }
      val expected = StringRows.toBatch(schema, IndexedSeq(Seq.fill(3)(Some(s"${text}.0"))))
      values shouldBe List(expected.row(0).toSeq)
    finally
      TimeZone.setDefault(zone)
      provider.close()
  }

  test("should read the times, dates, and bits of DuckDB in a part of a federated query") {
    val values = List(
      "time '24:00:00'"              -> "24:00:00",
      "time '03:04:05.12'"           -> "03:04:05.12",
      "timetz '03:04:05+09'"         -> "03:04:05+09",
      "date '2026-01-02'"            -> "2026-01-02",
      "date '12024-03-15'"           -> "12024-03-15",
      "date 'infinity'"              -> "infinity",
      "date '-infinity'"             -> "-infinity",
      "timestamp 'infinity'"         -> "infinity",
      "timestamp '-infinity'"        -> "-infinity",
      "timestamp '2026-01-02 03:04'" -> "2026-01-02 03:04:00",
      "'1'::bit"                     -> "1",
      "'0101'::bit"                  -> "0101",
      "null::bit"                    -> null,
      "null::time"                   -> null,
      "true"                         -> "true"
    )
    val provider = ConnectorProvider(WorkEnv("."))
    try
      val db   = provider.getConnector(Profile.defaultDuckDBProfile)
      val rows = values.map { (sql, _) =>
        db.runQuery(s"select ${sql} as c") { rs =>
          val schema = ResultSetBatches.schemaOf(rs)
          val batch  = ResultSetBatches.batchesOf(rs, schema).next()
          batch.column(0).get(0) match
            case _ if batch.column(0).isNull(0) =>
              null
            case v =>
              ValueOps.cast(v, schema(0).ptype, PType.Str).toString
        }
      }
      rows shouldBe values.map(_._2)
    finally
      provider.close()
  }

end StageEngineRowsTest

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
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** SQL joins on inequalities return DuckDB's rows (`range_join_index`) */
class EngineRangeJoinTest extends UniTest:
  private val dir = Files.createTempDirectory("wvlet-range-join-test").toFile

  // Points, some without a value, and intervals, some of them empty: a few, and 100K of each
  private val tables = Seq(
    "events" -> """select i as id, case when i % 13 = 0 then null else (i * 7919) % 1000 end as ts
        |from range(300) t(i)""",
    "spans" -> """select i as sid, (i * 104729) % 1000 as lo, (i * 104729) % 1000 + i % 40 as hi
        |from range(200) t(i)""",
    "many_events" -> "select i as id, (i * 7919) % 1000003 as ts from range(100000) t(i)",
    "many_spans"  ->
      """select i as sid, (i * 104729) % 1000003 as lo, (i * 104729) % 1000003 + 60 as hi
        |from range(100000) t(i)"""
  ).map((t, q) => t -> q.stripMargin)

  private def conformance(options: OptimizerOptions, name: String) =
    def path(t: String) = s"${dir.getPath}/${name}-${t}.parquet"
    EngineConformance(
      "spec/basic",
      tables.flatMap { (t, q) =>
        Seq(
          s"copy (${q}) to '${path(t)}' (format parquet)",
          s"create view ${t} as select * from '${path(t)}'"
        )
      },
      e => tables.foreach((t, _) => e.catalog.registerParquet(t, path(t))),
      optimizer = options
    )

  private val on    = conformance(OptimizerOptions(), "on")
  private val every = conformance(
    OptimizerOptions().withDisabled(Optimization.RangeJoinIndex),
    "off"
  )

  override def afterAll: Unit =
    on.close()
    every.close()
    dir.listFiles().foreach(_.delete())
    dir.delete()

  for (name, sql) <- Seq(
      "points in intervals"   -> "select id, sid from events join spans on ts >= lo and ts < hi",
      "intervals over points" -> "select id, sid from spans join events on ts >= lo and ts < hi",
      "between"               -> "select id, sid from events join spans on ts between lo and hi",
      "more conditions"       ->
        "select id, sid from events join spans on ts >= lo and (id + sid) % 3 = 0 and ts < hi",
      "a left join"      -> "select id, sid from events left join spans on ts >= lo and ts < hi",
      "a full join"      -> "select id, sid from events full join spans on ts >= lo and ts < hi",
      "a computed bound" -> "select id, sid from events join spans on ts >= lo and ts < lo + 25",
      "computed bounds of a left join" ->
        "select id, sid from events left join spans on ts + 3 between lo - 5 and hi * 1",
      "computed bounds of exists" ->
        "select id from events where exists (select 1 from spans where ts >= lo - 2 and ts < lo + 9)",
      "a computed bound after another condition" ->
        "select id, sid from events join spans on id <> sid and ts >= lo and ts < lo + 25",
      "a guarded bound" ->
        """select id, sid from events join spans on
          |case when ts > 2000 then 9223372036854775807 else ts end + 1 >= lo and ts < hi"""
          .stripMargin,
      "timestamps in windows" ->
        """select id, sid from
          |(select id, timestamp '2026-01-01 00:00:00' + ts * interval '1' second as t from events)
          |join (select sid, timestamp '2026-01-01 00:00:00' + lo * interval '1' second as s from spans)
          |on t >= s and t < s + interval '20' second""".stripMargin,
      "one inequality" -> "select id, sid from events join spans on ts < lo - 950",
      "exists"         ->
        "select id from events where exists (select 1 from spans where ts > lo and ts <= hi)",
      "not exists" ->
        "select id from events where not exists (select 1 from spans where ts > lo and ts <= hi)"
    )
  do
    test(s"should return DuckDB's rows for ${name}") {
      on.assertSqlMatches(sql)
      every.assertSqlMatches(sql)
    }

  end for

  private def explain(sql: String): String = on
    .explain(CompilationUnit.fromSqlString(sql))
    .mkString("\n")

  test("should show the inequalities the join searches by") {
    val plan = explain("select id, sid from many_events join many_spans on ts >= lo and ts < hi")
    plan shouldContain "range_index=["
    plan.contains("Filter") shouldBe false
    explain(
      "select id, sid from many_events join many_spans on ts >= lo and ts < lo + 60"
    ) shouldContain "range_index=[(#1>=#3), (#1<(#3+"
    // The filter keeps what the join doesn't search by
    explain(
      "select id, sid from events join spans on ts >= lo and ts < hi and (id + sid) % 3 = 0"
    ) shouldContain "Filter"
  }

  test("should fail on an overflowing bound only for the pairs that a filter computes it for") {
    val noExpressions = conformance(
      OptimizerOptions().withDisabled(Optimization.RangeJoinExpressions),
      "no-expressions"
    )
    try
      // Only the span with an overflowing bound has no g, and an unknown g <> h drops its pairs
      val spans =
        "(select sid, lo, case when sid = 7 then null else -1 end as g, " +
          "case when sid = 7 then 9223372036854775807 else 20 end as n from spans)"
      val guarded = Seq("ts < lo + n", "ts < abs(lo + n) + 0 * length(cast(lo as varchar))").map(
        b => s"select id, sid from events join ${spans} s on id <> g and ts >= lo and ${b}"
      )
      def outcome(c: EngineConformance, sql: String): Either[String, Seq[String]] =
        try
          Right(c.engineSqlRows(sql).map(_.mkString("|")).sorted)
        catch
          case e: Exception =>
            Left(e.getClass.getName)
      val expected = guarded.map(outcome(noExpressions, _))
      expected.exists(_.isRight) shouldBe true
      guarded.map(outcome(on, _)) shouldBe expected
    finally
      noExpressions.close()
  }

  test(
    "should return DuckDB's rows when most pairs match, with and without row ranges of the probe"
  ) {
    val whole = conformance(
      OptimizerOptions().withDisabled(Optimization.SliceRangeJoinProbes),
      "whole-probe"
    )
    try
      val sql =
        """select count(*) as c, sum(id) as a, sum(sid) as b
          |from (select * from many_events where id < 5000) e
          |join (select * from many_spans where sid < 5000) s on ts >= lo - 900000 and ts < hi + 900000"""
          .stripMargin
      on.assertSqlMatches(sql)
      whole.assertSqlMatches(sql)
    finally
      whole.close()
  }

  test("should join 100K points with 100K intervals without testing every pair") {
    // 10 billion pairs would take minutes
    on.assertSqlMatches("""select count(*) as c, sum(id) as a, sum(sid) as b
        |from many_events join many_spans on ts >= lo and ts < hi""".stripMargin)
  }

end EngineRangeJoinTest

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
import wvlet.lang.engine.exec.AggSpill
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * Intervals computed per row flow through columns, compare, sort, group, and print as DuckDB's
  * INTERVAL values do
  */
class EngineIntervalTest extends UniTest:
  private val dir = Paths.get("target/engine-test/interval").toAbsolutePath
  Files.createDirectories(dir)

  private val texts = Seq(
    "1 month",
    "30 days",
    "720 hours",
    "1 day",
    "24 hours",
    "36 hours",
    "1 month -1 hour",
    "29 days 23 hours",
    "-1 day 02:00:00",
    "1 year 2 months 3 days 04:05:06.5",
    "00:00:01.5",
    "-00:00:00.000001",
    "2 weeks",
    "1.5 days"
  )

  private val tables = Seq(
    "t" -> s"""select i as k, i % 4 as g, i * 1.25e0 - 3e0 as x, i - 5 as n,
         |timestamp '2024-01-31 10:00:00' + to_seconds(i * 3600.5e0) as ts,
         |date '2024-01-31' + (i * 3)::int as d,
         |case when i % 7 = 6 then null else
         |  (${texts.map(t => s"'${t}'").mkString("[", ",", "]")})[i % ${texts.size} + 1] end as s
         |from range(${texts.size * 2}) r(i)""".stripMargin,
    // Enough rows for parallel partial aggregates
    "big" -> """select i as k, i % 13 as g, (i % 997) * 0.37e0 as sec, i % 40 as n
         |from range(60000) r(i)""".stripMargin
  )

  private val conformance = EngineConformance(
    dir.toString,
    tables.flatMap { (name, sql) =>
      val path = dir.resolve(s"${name}.parquet")
      Seq(
        s"copy (${sql}) to '${path}' (format parquet)",
        s"create view ${name} as select * from '${path}'"
      )
    },
    e =>
      tables.foreach((t, _) => e.catalog.registerParquet(t, dir.resolve(s"${t}.parquet").toString)),
    OptimizerOptions().withValidatePlans(true)
  )

  override def afterAll: Unit = conformance.close()

  private val engine  = conformance.engine
  private val spilled = engine.withSpillThreshold(20000)
  private val plain   = engine.withOptimizer(
    OptimizerOptions().withDisabled(wvlet.lang.engine.plan.Optimization.values.toSeq*)
  )

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def check(queries: String*): Unit = checkOn(queries, ordered = false)

  private def checkOrder(queries: String*): Unit = checkOn(queries, ordered = true)

  private def checkOn(queries: Seq[String], ordered: Boolean): Unit =
    val failures = queries.flatMap { query =>
      val unit      = CompilationUnit.fromSqlString(query)
      val r         = compiler.compileSingleUnit(unit)
      given Context = r.context
      val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
      val e         = GenSQL.expand(q, summon[Context])
      Seq("default" -> engine, "spilled" -> spilled, "no optimization" -> plain).flatMap { (n, t) =>
        val r = conformance.compare(query, e, target = t, ordered = ordered)
        // DuckDB must run the query, or nothing was compared
        Option.when(!r.matched || r.message.startsWith("skipped"))(s"${n}: ${query}\n${r.message}")
      }
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("intervals print as DuckDB's text") {
    check(
      "select k, s::interval as v from t",
      "select k, cast(s::interval as varchar) as v from t",
      "select k, to_seconds(x) as a, to_milliseconds(x * 1000) as b, to_microseconds(n) as c from t",
      "select k, to_minutes(n) as a, to_hours(n) as b, to_days(n) as c, to_weeks(n) as d from t",
      "select k, to_months(n) as a, to_years(n) as b, to_quarters(n) as c from t",
      "select k, ts - timestamp '2024-01-31 10:00:00' as a, timestamp '2024-01-01' - ts as b from t"
    )
  }

  test("intervals compare as DuckDB normalizes them") {
    check(
      "select a.k, b.k as k2 from t a join t b on cast(a.s as interval) = cast(b.s as interval)",
      "select k from t where cast(s as interval) > interval '1' day",
      "select k from t where cast(s as interval) <= to_seconds(x * 86400)",
      "select k, cast(s as interval) = interval '30' day as e, cast(s as interval) < '25 hours' as l from t",
      "select k from t where cast(s as interval) between interval '23' hour and interval '31' day",
      "select k, greatest(cast(s as interval), to_hours(n)) as m from t"
    )
    checkOrder(
      "select k, cast(s as interval) as v from t order by cast(s as interval), k",
      "select k, cast(s as interval) as v from t order by cast(s as interval) desc nulls last, k",
      "select k, to_seconds(sec) as v from big order by to_seconds(sec), k"
    )
  }

  test("intervals group and aggregate") {
    check(
      "select count(distinct cast(s as interval)) as n from t",
      // Equal intervals may print differently (1 month, 720:00:00): compare min and max as seconds
      "select epoch(min(cast(s as interval))) as a, epoch(max(cast(s as interval))) as b, avg(cast(s as interval)) as c from t",
      "select g, epoch(min(cast(s as interval))) as a, epoch(max(cast(s as interval))) as b, avg(cast(s as interval)) as c from t group by g",
      "select g, min(to_seconds(x)) as a, max(to_hours(n)) as b from t group by g",
      "select cast(s as interval) as v, count(*) as n from t where s in ('1 day', '24 hours', '36 hours') group by cast(s as interval)",
      "select avg(to_seconds(x)) as a, avg(ts - timestamp '2024-01-01') as b from t",
      "select sum(epoch(cast(s as interval))) as a from t",
      "select g, avg(to_seconds(sec)) as a, avg(to_days(n) + to_seconds(sec)) as b from big group by g",
      "select avg(to_months(n) + to_hours(n)) as a, count(distinct to_seconds(sec)) as c from big",
      "select to_hours(n % 3 * 24) as v, count(*) as c from big group by to_hours(n % 3 * 24)",
      // Equal intervals written differently group together
      """select epoch(v) as e, count(*) as c from (
        |  select case when k % 2 = 0 then to_days(n % 3) else to_hours(n % 3 * 24) end as v from big
        |) group by v""".stripMargin,
      "select g, count(*) as c from big b join (select to_days(n) as v from big where k < 5) s on to_hours(b.n * 24) = s.v group by g"
    )
  }

  test("equal intervals written differently group together in spilled partitions") {
    val files = AggSpill.filesWritten.get()
    check("""select epoch(v) as e, count(*) as c from (
        |  select case when k // 5000 % 2 = 0 then to_days(k % 5000) else to_hours(k % 5000 * 24) end as v
        |  from big
        |) group by v""".stripMargin)
    (AggSpill.filesWritten.get() > files) shouldBe true
  }

  test("interval arithmetic") {
    check(
      "select k, cast(s as interval) + to_hours(n) as a, cast(s as interval) - to_days(n) as b, -cast(s as interval) as c from t",
      "select k, cast(s as interval) * n as a, n * cast(s as interval) as b, cast(s as interval) * x as c from t",
      "select k, cast(s as interval) * 1.5 as a, cast(s as interval) / 2 as b, cast(s as interval) / 7 as c from t",
      "select k, epoch(cast(s as interval)) as a, epoch(to_seconds(x)) as b from t",
      "select k, ts + cast(s as interval) as a, ts - cast(s as interval) as b, cast(s as interval) + ts as c from t",
      "select k, d + cast(s as interval) as a, d - cast(s as interval) as b from t",
      "select k, ts + '1 month 2 days 03:00:00'::interval as a, ts - interval '36' hour as b from t"
    )
  }

end EngineIntervalTest

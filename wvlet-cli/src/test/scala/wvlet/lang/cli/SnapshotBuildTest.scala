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
package wvlet.lang.cli

import wvlet.lang.api.Span
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.expr.DoubleQuotedIdentifier
import wvlet.lang.model.plan.TableRef
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.ModelBuildLauncher
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.control.Control
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.time.Instant
import java.time.LocalDateTime
import java.time.ZoneOffset

/**
  * `materialized: 'snapshot'` models on the wvlet engine and DuckDB, built by the flow executor and
  * the sequential builder of the npm and Native CLIs. The expected histories in `spec/snapshots`
  * are dbt's
  */
class SnapshotBuildTest extends UniTest:

  private val columns = List(
    "id",
    "email",
    "name",
    "country",
    "updated_at",
    "valid_from",
    "valid_to"
  )

  /** A project whose source is the file customers.csv, built on one engine by one builder */
  private class Project(onDuckDB: Boolean, sequential: Boolean, models: String):
    val dir: Path = Files.createTempDirectory("wvlet-snapshot-test")
    // Before the profile: a folder without .wv files builds into the shared cache folder
    write(s"""type customer_key = { id: int primary key }
         |
         |model customers = {
         |  from raw_customers
         |  select cast(id as int) as id, cast(email as string) as email, name, country,
         |    cast(updated_at as timestamp) as updated_at
         |}
         |
         |${models}
         |""".stripMargin)

    private val workEnv          = WorkEnv(dir.toString)
    private val profile: Profile =
      if onDuckDB then
        Profile.defaultDuckDBProfile.withProperty("path", dir.resolve("history.duckdb").toString)
      else
        WvletBuildOption(workFolder = dir.toString).resolveProfile

    def write(models: String): Unit = Files.writeString(dir.resolve("models.wv"), models)

    /**
      * Sets the source rows, as constants: a server test in the same JVM can lock files to DuckDB
      */
    def source(csv: String): Unit =
      val header :: rows = csv.linesIterator.toList: @unchecked
      val values         = rows.map(
        _.split(",", -1)
          .map(v =>
            if v.isEmpty then
              "null"
            else
              s"'${v}'"
          )
          .mkString("[", ", ", "]")
      )
      Files.writeString(
        dir.resolve("source.wv"),
        s"model raw_customers = { from [${values.mkString(", ")}] as t(${header}) }"
      )

    def plan(): ModelBuildPlan = ModelBuildPlan.plan(
      dir.toString,
      workEnv,
      Nil,
      if onDuckDB then
        DBType.DuckDB
      else
        DBType.Wvlet
    )

    def tryBuild(fullRefresh: Boolean = false): FlowExecutionResult =
      if sequential then
        Control.withResource(ModelBuilder(profile, workEnv))(_.build(plan(), fullRefresh))
      else
        Control.withResource(FlowRunStore.forWorkEnv(workEnv)) { store =>
          ModelBuildLauncher.execute(plan(), profile, workEnv, store, fullRefresh)
        }

    def build(fullRefresh: Boolean = false): FlowExecutionResult =
      val result = tryBuild(fullRefresh)
      result.stageResults.flatMap(_.error).foreach(e => throw e)
      result.hasError shouldBe false
      result

    def failure(): String = tryBuild().stageResults.flatMap(_.error).map(_.getMessage).mkString

    /** The rows of a table, with timestamps as text and NULL as an empty string */
    def rows(
        table: String,
        columns: List[String] = SnapshotBuildTest.this.columns
    ): List[List[String]] =
      def text(v: Any): String =
        v match
          case null =>
            ""
          case v =>
            v.toString.replace('T', ' ').stripSuffix(".0")
      val found =
        if onDuckDB then
          Control.withResource(ConnectorProvider(workEnv)) { provider =>
            provider
              .getConnector(profile)
              .runQuery(s"select ${columns.mkString(", ")} from ${table}") { rs =>
                val out = List.newBuilder[List[String]]
                while rs.next() do
                  out += (1 to columns.size).map(i => text(rs.getString(i))).toList
                out.result()
              }
          }
        else
          val session = WvletEngineSession(profile.defaultEngine, dir.toString)
          try
            val ref = TableRef(DoubleQuotedIdentifier(table, Span.NoSpan), Span.NoSpan)
            session
              .execute(ref, rowLimit = 1000)(using plan().context)
              .rows
              .map(r => columns.map(c => text(r(c))))
              .toList
          finally
            session.close()
      found.sortBy(_.mkString("|"))

    end rows

  end Project

  private val strategies =
    """model updated_at extends customer_key with {
      |  materialized: 'snapshot', updated_at: updated_at
      |} = { from customers }
      |
      |model updated_at_ignore extends customer_key with {
      |  materialized: 'snapshot', updated_at: 'updated_at', deleted_rows: 'ignore'
      |} = { from customers }
      |
      |model compare_all extends customer_key with { materialized: 'snapshot' } = { from customers }
      |
      |model compare_country extends customer_key with {
      |  materialized: 'snapshot', compare: [country]
      |} = { from customers }
      |
      |model current_countries with { materialized: 'table' } = {
      |  from updated_at
      |  where valid_to is null
      |  select id, country, valid_from
      |}
      |""".stripMargin

  private val one =
    """model history extends customer_key with {
      |  materialized: 'snapshot', updated_at: updated_at
      |} = { from customers }
      |""".stripMargin

  private def spec(path: String): String = Files.readString(Path.of("spec/snapshots", path))

  private val header = "id,email,name,country,updated_at\n"

  for
    onDuckDB   <- List(false, true)
    sequential <- List(false, true)
  do
    val name =
      s"on ${
          if onDuckDB then
            "DuckDB"
          else
            "the wvlet engine"
        } with the ${
          if sequential then
            "sequential builder"
          else
            "flow executor"
        }"
    def project(models: String) = Project(onDuckDB, sequential, models)

    test(s"keep the same history as dbt's snapshots over three days ${name}") {
      val p      = project(strategies)
      val starts = List.newBuilder[LocalDateTime]
      // A time taken from the clock as the day of its build
      def dayOf(time: String): String =
        if time.isEmpty then
          ""
        else
          val t = LocalDateTime.parse(time.replace(' ', 'T'))
          starts.result().count(!_.isAfter(t)) match
            case 0 =>
              time
            case day =>
              s"day${day}"
      for day <- 1 to 3 do
        p.source(spec(s"source/day${day}.csv"))
        starts +=
          LocalDateTime.ofInstant(Instant.ofEpochMilli(System.currentTimeMillis()), ZoneOffset.UTC)
        p.build()
        def histories = List("updated_at", "updated_at_ignore", "compare_all", "compare_country")
          .map(m => m -> p.rows(m))
        val built = histories
        built.foreach { (model, rows) =>
          val expected = spec(s"expected/${model}-day${day}.csv")
            .linesIterator
            .drop(1)
            .map(_.split(",", -1).toList)
            .toList
            .sortBy(_.mkString("|"))
          val actual = rows.map(r => r.take(5) ++ r.drop(5).map(dayOf)).sortBy(_.mkString("|"))
          (model, day, actual) shouldBe (model, day, expected)
        }
        // Another build, also a full refresh, changes nothing
        p.build(fullRefresh = true)
        histories shouldBe built
        p.rows("current_countries", List("id", "country", "valid_from")) shouldBe
          p.rows("updated_at")
            .filter(_.last.isEmpty)
            .map(r => List(r(0), r(3), r(5)))
            .sortBy(_.mkString("|"))
      end for
    }

    // Also when some models are pinned to the connector of the build
    val connector =
      if onDuckDB then
        "duckdb"
      else
        "wvlet"
    for (pin, pinned) <- List("" -> "", s" in ${connector}" -> "pinned ") do
      test(s"read the history through a ${pinned}model with arguments ${name}") {
        val p = project(s"""${one.replace("model history with", s"model history${pin} with")}
           |
           |model as_of(at: timestamp, c: string = 'US')${pin} = {
           |  from history
           |  where valid_from <= at and (valid_to is null or valid_to > at)
           |  where country = c
           |}
           |
           |model through(at: timestamp) = { from as_of(at) select id, country }
           |
           |model first_day with { materialized: 'table' } = {
           |  from as_of('2026-01-01 12:00:00'::timestamp)
           |  select as_of.id, as_of.country
           |}
           |
           |model nested with { materialized: 'table' } = {
           |  from through('2026-01-01 12:00:00'::timestamp)
           |}
           |
           |model in_subquery${pin} with { materialized: 'table' } = {
           |  from customers
           |  where id in (from as_of('2026-01-01 12:00:00'::timestamp) select id)
           |  select id, country
           |}
           |""".stripMargin)
        def day(country: String, at: String): Unit =
          p.source(s"${header}1,a@x.com,Ann,${country},${at}\n")
          p.build()
        day("US", "2026-01-01 00:00:00")
        day("CA", "2026-01-02 00:00:00")
        p.rows("first_day", List("id", "country")) shouldBe List(List("1", "US"))
        p.rows("nested", List("id", "country")) shouldBe List(List("1", "US"))
        p.rows("in_subquery", List("id", "country")) shouldBe List(List("1", "CA"))
      }
    end for

    test(s"start a new version when a deleted row returns ${name}") {
      val p   = project(one)
      val row = "1,a@x.com,Ann,US,2026-01-01 00:00:00\n"
      p.source(header + row + "2,b@x.com,Bob,JP,2026-01-01 00:00:00\n")
      p.build()
      p.source(header + "2,b@x.com,Bob,JP,2026-01-01 00:00:00\n")
      p.build()
      val deletedAt = p.rows("history").filter(_.head == "1").map(_.last)
      deletedAt.size shouldBe 1
      p.source(header + row + "2,b@x.com,Bob,JP,2026-01-01 00:00:00\n")
      p.build()
      val restored = p.rows("history")
      p.build()
      p.rows("history") shouldBe restored
      // The periods don't overlap, although updated_at is the one of the first version
      restored.filter(_.head == "1").map(_.drop(5)) shouldBe
        List(List("2026-01-01 00:00:00", deletedAt.head), List(deletedAt.head, ""))
    }

    test(s"record an update that is older than the last delete ${name}") {
      val p                                = project(one)
      def row(country: String, at: String) = s"1,a@x.com,Ann,${country},${at}\n"
      val other                            = "2,b@x.com,Bob,JP,2026-01-01 00:00:00\n"
      def day(rows: String): Unit          =
        p.source(header + rows + other)
        p.build()
      day(row("US", "2026-01-01 00:00:00"))
      day("")
      day(row("US", "2026-01-02 00:00:00"))
      day(row("CA", "2026-01-03 00:00:00"))
      val ann = p.rows("history").filter(_.head == "1").sortBy(_(5))
      ann.map(_(3)) shouldBe List("US", "US", "CA")
      ann.map(_(4)) shouldBe
        List("2026-01-01 00:00:00", "2026-01-02 00:00:00", "2026-01-03 00:00:00")
      // Each version starts where the one before it ends
      ann.map(_(6)) shouldBe ann.map(_(5)).drop(1) :+ ""
      p.build()
      p.rows("history").filter(_.head == "1").sortBy(_(5)) shouldBe ann
    }

    test(s"keep a deleted version whose updated_at is in the future ${name}") {
      val p                    = project(one)
      val other                = "2,b@x.com,Bob,JP,2026-01-01 00:00:00\n"
      def ann(country: String) = s"1,a@x.com,Ann,${country},2999-01-01 00:00:00\n"
      p.source(header + ann("US") + other)
      p.build()
      p.source(header + other)
      p.build()
      p.source(header + ann("CA") + other)
      p.build()
      val versions = p.rows("history").filter(_.head == "1").sortBy(_(5))
      versions.map(_(3)) shouldBe List("US", "CA")
      versions.map(_(6)) shouldBe versions.map(_(5)).drop(1) :+ ""
    }

    test(s"leave no table when the first build fails ${name}") {
      val p  = project(one)
      val ok = "1,a@x.com,Ann,US,2026-01-01 00:00:00\n"
      p.source(header + ok + ok)
      p.failure() shouldContain "more than one row has the same key"
      intercept[Exception](p.rows("history"))
      p.source(header + ok)
      p.build()
      p.rows("history").size shouldBe 1
    }

    test(s"add nothing when a build fails ${name}") {
      val p  = project(one)
      val ok = "1,a@x.com,Ann,US,2026-01-01 00:00:00\n"
      p.source(header + ok)
      p.build()
      val before  = p.rows("history")
      val changed = "1,a@x.com,Ann,CA,2026-02-01 00:00:00\n"
      for (bad, message) <- List(
          "1,b@x.com,Bob,JP,2026-02-02 00:00:00\n" -> "more than one row has the same key",
          ",b@x.com,Bob,JP,2026-02-02 00:00:00\n"  -> "no value in a key column",
          "2,b@x.com,Bob,JP,\n"                    -> "updated_at column of a row is NULL"
        )
      do
        p.source(header + changed + bad)
        p.failure() shouldContain message
        p.rows("history") shouldBe before
      p.source(header + changed)
      p.build()
      p.rows("history").size shouldBe 2
    }

    test(s"reject a query whose columns or types differ from the history ${name}") {
      val p = project(one)
      p.source(header + "1,a@x.com,Ann,US,2026-01-01 00:00:00\n")
      p.build()
      val before = p.rows("history")
      val models = Files.readString(p.dir.resolve("models.wv"))
      p.source(header + "1,a@x.com,Ann,CA,2026-02-01 00:00:00\n")
      p.write(models.replace("name, country,", "name, country as nation,"))
      val error = p.failure()
      error shouldContain "has no column nation"
      error shouldContain "no longer has column country"
      p.write(models.replace("cast(id as int) as id", "cast(id as bigint) as id"))
      p.failure() shouldContain "Cast it in the model"
      p.rows("history") shouldBe before
    }

    test(s"continue a history copied from a table of dbt ${name}") {
      val copy =
        """model history with { materialized: 'table' } = {
          |  from customers
          |  add updated_at as valid_from, cast(null as timestamp) as valid_to
          |}
          |""".stripMargin
      val p = project(copy)
      p.source(header + "1,a@x.com,Ann,US,2026-01-01 00:00:00\n")
      p.build()
      p.write(Files.readString(p.dir.resolve("models.wv")).replace(copy, one))
      p.source(header + "1,a@x.com,Ann,CA,2026-02-01 00:00:00\n")
      p.build()
      p.rows("history").map(_.drop(5)) shouldBe
        List(List("2026-02-01 00:00:00", ""), List("2026-01-01 00:00:00", "2026-02-01 00:00:00"))
    }

    test(s"not turn a table that isn't a snapshot into one ${name}") {
      val p = project("model history with { materialized: 'table' } = { from customers }")
      p.source(header + "1,a@x.com,Ann,US,2026-01-01 00:00:00\n")
      p.build()
      val models = Files.readString(p.dir.resolve("models.wv"))
      p.write(
        models.replace(
          "model history with { materialized: 'table' }",
          "model history extends customer_key with { materialized: 'snapshot' }"
        )
      )
      p.failure() shouldContain "isn't a snapshot"
    }

    test(s"read the history from other models of the build ${name}") {
      val p = project(one + """
            |model changes_per_customer with { materialized: 'incremental' } = {
            |  from history
            |  group by id
            |  agg _.count as versions, valid_to.max as last_end
            |}
            |""".stripMargin)
      p.source(spec("source/day1.csv"))
      p.build()
      p.source(spec("source/day2.csv"))
      p.build()
      p.rows("changes_per_customer", List("id", "versions")) shouldBe
        List(List("1", "2"), List("2", "1"), List("3", "1"), List("4", "1"), List("5", "1"))
      val again = p.build().stageResult("changes_per_customer").flatMap(_.action)
      if !onDuckDB then
        // An unchanged history isn't written, so the models reading it have nothing to do
        again shouldBe Some("no data")
    }

    test(s"read the history from the subqueries of other models ${name}") {
      val p = project(one + """
            |model ids_of_history = { from history select id }
            |
            |model seen with { materialized: 'table' } = {
            |  from [[1], [2], [3]] as t(id)
            |  where id in (from history select id)
            |    and id not in (from [[3]] as x(id) where id not in (from ids_of_history))
            |}
            |""".stripMargin)
      val ann = "1,a@x.com,Ann,US,2026-01-01 00:00:00\n"
      p.source(s"${header}${ann}2,b@x.com,Bob,JP,2026-01-02 00:00:00\n")
      p.build()
      p.rows("seen", List("id")).toSet shouldBe Set(List("1"), List("2"))
      // The deleted row is only in the history
      p.source(s"${header}${ann}")
      p.build()
      p.rows("seen", List("id")).toSet shouldBe Set(List("1"), List("2"))
    }
  end for

  test("warn when a history is kept where it gets lost") {
    val p = Project(onDuckDB = false, sequential = true, one)
    p.source(spec("source/day1.csv"))
    val workEnv = WorkEnv(p.dir.toString)
    val default = WvletBuildOption(workFolder = p.dir.toString).resolveProfile
    val warning = p.plan().snapshotStorageWarning(default, workEnv)
    warning.getOrElse("") shouldContain "target/lstore"
    warning.getOrElse("") shouldContain "history"
    val kept = Profile.defaultWvletProfile.withProperty("lstoreSchemas", s"${p.dir}/kept")
    p.plan().snapshotStorageWarning(kept, workEnv) shouldBe None
    p.plan()
      .snapshotStorageWarning(Profile.defaultDuckDBProfile, workEnv)
      .getOrElse("") shouldContain "in-memory"
  }

end SnapshotBuildTest

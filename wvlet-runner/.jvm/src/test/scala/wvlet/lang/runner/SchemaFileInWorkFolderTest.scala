/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** An OLTP connector's schema file next to the queries, as the connector's docs show it */
class SchemaFileInWorkFolderTest extends UniTest:
  private val folder =
    Files.createDirectories(Path.of("target"))
    val dir = Files.createTempDirectory(Path.of("target"), "schema-file-test")
    Files.writeString(
      dir.resolve("schema.sql"),
      """create table accounts (id bigint primary key, balance bigint);
        |create index on accounts (balance);""".stripMargin
    )
    Files.writeString(
      dir.resolve("answer.wv"),
      "model answer with { materialized: 'table' } = { select 42 as n }"
    )
    // Only the file that the connector names is left out
    Files.writeString(dir.resolve("other.sql"), "select 1 as x")
    dir.toString

  private val workEnv = WorkEnv(path = folder, logLevel = LogLevel.WARN)

  private def profileWith(schemaFile: String): Profile = Profile(
    "dev",
    Seq(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      ConnectorConfig(name = "app", `type` = "oltp", properties = Map("schema" -> schemaFile))
    )
  )

  Seq(
    "relative" -> s"${folder}/schema.sql",
    "dotted"   -> s"./${folder}/../${Path.of(folder).getFileName}/schema.sql",
    "absolute" -> SourceIO.absolutePath(s"${folder}/schema.sql")
  ).foreach { (kind, path) =>
    test(s"should run queries in a folder with the schema file, by its ${kind} path") {
      val profile  = profileWith(path)
      val provider = ConnectorProvider(workEnv)
      val threads  = ThreadManager()
      val runner   = WvletScriptRunner(
        workEnv,
        WvletScriptRunnerConfig(
          interactive = false,
          profile = profile,
          catalog = None,
          schema = None
        ),
        QueryExecutor(provider, profile, workEnv),
        threads
      )
      def run(q: String): Seq[String] =
        val r = runner.runStatement(QueryRequest(query = q))(using QueryProgressMonitor.noOp)
        r.getError.foreach(e => throw e)
        r.toTSV.linesIterator.filter(_.nonEmpty).drop(1).toSeq
      try
        run("append to app.accounts { from [[1, 10]] as t(id, balance) }")
        run("from app.accounts select balance") shouldBe Seq("10")
        run("from answer") shouldBe Seq("42")
      finally
        runner.close()
        threads.close()
        provider.close()
    }
  }

  test("should plan a build in a folder with the schema file") {
    val plan = ModelBuildPlan.plan(
      folder,
      workEnv,
      Nil,
      DBType.Wvlet,
      schemaFiles = profileWith(s"${folder}/schema.sql").schemaFiles
    )
    plan.selected.map(_.name) shouldBe List("answer")
  }

  test("should load the flows of a folder with the schema file") {
    val profile = profileWith(s"${folder}/schema.sql")
    val loaded  = FlowRunLauncher.loadFlows(folder, workEnv, Some(profile))
    loaded.compileResult.failureReport shouldBe Map.empty
    FlowRunLauncher.loadFlows(folder, workEnv).compileResult.failureReport.size shouldBe 1
  }

  test("should take schema files from OLTP connectors only") {
    val profile = Profile(
      "dev",
      Seq(
        ConnectorConfig(name = "app", `type` = "OLTP", properties = Map("schema" -> "a.sql")),
        ConnectorConfig(name = "mem", `type` = "oltp", properties = Map("ddl" -> "…")),
        ConnectorConfig(name = "sf", `type` = "snowflake", properties = Map("schema" -> "public"))
      )
    )
    profile.schemaFiles shouldBe Seq("a.sql")
  }

end SchemaFileInWorkFolderTest

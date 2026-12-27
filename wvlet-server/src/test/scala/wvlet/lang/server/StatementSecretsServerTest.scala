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
package wvlet.lang.server

import wvlet.lang.api.v1.flow.FlowApi.FlowGraphRequest
import wvlet.lang.api.v1.flow.FlowApi.FlowRunListRequest
import wvlet.lang.api.v1.flow.FlowApi.FlowRunRequest
import wvlet.lang.api.v1.flow.FlowApi.FlowStartRequest
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.SharedAppendLogHandler
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.uni.http.HttpServer
import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter.BareFormatter
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets.ISO_8859_1
import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Statements that hold a secret, on a server that logs, answers, and records what they did */
class StatementSecretsServerTest extends UniTest:
  private val secret = "Zq7-kept-Secret-93"

  private val duckdb = Profile(
    name = "test",
    connectors = Seq(
      ConnectorConfig(
        name = "duckdb",
        `type` = "duckdb",
        default = true,
        catalog = Some("memory"),
        schema = Some("main")
      )
    )
  )

  // How each ends, and its text as others see it. DuckDB quotes a part of the failing ones
  private val statements = Seq(
    ("sql", s"create secret s1 (type http, bearer_token '${secret}')", "create secret s1 (***)"),
    (
      "sql",
      s"create secrt s2 (type s3, secret '${secret}')",
      "create secrt s2 (type s3, secret '***')"
    ),
    ("sql", s"select password: '${secret}'::int", "select password: '***'::int"),
    (
      "sql",
      s"select 1 as one where 'a' <> 'x' -- password '${secret}'",
      "select 1 as one where 'a' <> 'x' -- password '***'"
    ),
    (
      "wvlet",
      s"""execute sql"create secret s3 (type s3, secret '${secret}')"""",
      "execute sql\"create secret s3 (***)\""
    ),
    (
      "wvlet",
      s"""from [["a"]] as t(token) where token = '${secret}' select 1 as one""",
      """from [["a"]] as t(token) where token = '***' select 1 as one"""
    )
  )

  // Log lines of the server, the runner, and the compiler as `body` runs, at every level
  private def logged(file: Path)(body: => Unit): String =
    val handler = SharedAppendLogHandler(
      FileLogHandlerConfig(file.toString).withFormatter(BareFormatter).noRotation
    )
    val loggers = Seq("server", "runner", "compiler", "engine").map(m => Logger(s"wvlet.lang.${m}"))
    val levels  = loggers.map(_.getLogLevel)
    loggers.foreach { l =>
      l.addHandler(handler)
      l.setLogLevel(LogLevel.TRACE)
    }
    try
      body
      Files.readString(file)
    finally
      loggers
        .zip(levels)
        .foreach { (l, level) =>
          l.clearHandlers
          l.setLogLevel(level)
        }
      handler.close()

  test("should show, log, and record no secret of a statement") {
    val dir = Files.createTempDirectory("statement-secrets").toRealPath()
    // The server's own logs go to the folder of a project
    Files.writeString(dir.resolve("q.wv"), "select 1")
    val harmless = "select count(*) from no_such_table_here"
    val log      =
      logged(dir.resolve("captured.log")) {
        WvletServer
          .testDesign(
            WvletServerConfig(workDir = dir.toString, jobsDir = Some(dir.resolve("jobs").toString))
          )
          .bindInstance[Profile](duckdb)
          .withSession { session =>
            val uri = s"http://localhost:${session.build[HttpServer].localPort}"
            val rpc = WvletServerClient.newRPCClient(uri, None)
            try
              val plain = run(rpc, uri, harmless, "sql")
              plain.spec.statement shouldBe Some(harmless)
              plain.spec.language shouldBe Some("sql")
              val jobs = statements.map { (language, statement, shown) =>
                val job = run(rpc, uri, statement, language)
                job.spec.statement shouldBe Some(shown)
                // Its text isn't the one that ran
                job.spec.language shouldBe None
                if job.state == JobState.FAILED then
                  intercept[Exception](rpc.JobApi.retryJob(JobRetryRequest(job.jobId)))
                    .getMessage shouldContain "full statement"
                job
              }
              // Both kinds are covered
              jobs.map(_.state).toSet shouldBe Set(JobState.FAILED, JobState.FINISHED)
              checkHidden("list of queries", rpc.FrontendApi.listQueries(QueryListRequest()))
              checkHidden("list of jobs", rpc.JobApi.listJobs(JobListRequest()))
              // Without a secret, the same retry is allowed
              rpc.JobApi.retryJob(JobRetryRequest(plain.jobId)).state shouldBe JobState.QUEUED
            finally
              rpc.close()
            end try
          }
      }
    // What it logs isn't empty at these levels
    log shouldContain "no_such_table_here"
    checkHidden("log", log)
    val files = Files.walk(dir).filter(Files.isRegularFile(_)).toList.asScala.toSeq
    files.exists(f =>
      String(Files.readAllBytes(f), ISO_8859_1).contains("no_such_table_here")
    ) shouldBe true
    files.foreach(f => checkHidden(f.toString, String(Files.readAllBytes(f), ISO_8859_1)))
  }

  test("should log no secret of a statement on the wvlet engine") {
    val dir    = Files.createTempDirectory("engine-secrets").toRealPath()
    val engine = Profile(
      name = "test",
      connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true))
    )
    val log =
      logged(dir.resolve("captured.log")) {
        WvletServer
          .testDesign(
            WvletServerConfig(workDir = dir.toString, jobsDir = Some(dir.resolve("jobs").toString))
          )
          .bindInstance[Profile](engine)
          .withSession { session =>
            val uri = s"http://localhost:${session.build[HttpServer].localPort}"
            val rpc = WvletServerClient.newRPCClient(uri, None)
            try Seq(
                s"""from [["a"]] as t(token) where token = '${secret}' select 1 as one""",
                s"""from [["a"]] as t(password) where password = '${secret}'
                   |select password, '${secret}'::int as n""".stripMargin,
                """from [["a"]] as t(word) where word = 'harmless-word'"""
              ).foreach(run(rpc, uri, _, "wvlet"))
            finally rpc.close()
          }
      }
    log shouldContain "[physical plan]"
    log shouldContain "harmless-word"
    checkHidden("log", log)
  }

  test("should show, log, and record no secret of a flow whose stages fail") {
    val dir      = Files.createTempDirectory("flow-secrets").toRealPath()
    val harmless = "Hm4-harmless-Value-17"
    // DuckDB quotes the value, without the name before it, in the error of each
    def flowOf(name: String, column: String, value: String) =
      s"""flow ${name} = {
         |  stage cast_error = from sql"select ${column}: '${value}'::int"
         |  stage syntax_error = from sql"select 1 as ${column} '${value}' 2"
         |  stage by_model = from ${name}_model
         |}
         |model ${name}_model = {
         |  from sql"select ${column}: '${value}'::int"
         |}
         |""".stripMargin
    Files.writeString(dir.resolve("a.wv"), flowOf("hidden", "password", secret))
    Files.writeString(dir.resolve("b.wv"), flowOf("control", "word", harmless))
    val log =
      logged(dir.resolve("captured.log")) {
        WvletServer
          .testDesign(
            WvletServerConfig(workDir = dir.toString, jobsDir = Some(dir.resolve("jobs").toString))
          )
          .bindInstance[Profile](duckdb)
          .withSession { session =>
            val uri = s"http://localhost:${session.build[HttpServer].localPort}"
            val rpc = WvletServerClient.newRPCClient(uri, None)
            try
              def runFlow(flow: String): String =
                val id      = rpc.FlowApi.startRun(FlowStartRequest(flow)).runId
                def ended() = Try(rpc.FlowApi.getRun(FlowRunRequest(id)))
                  .toOption
                  .filter(_.run.state == "failed")
                val deadline = System.currentTimeMillis() + 60000
                var run      = ended()
                while run.isEmpty && System.currentTimeMillis() < deadline do
                  Thread.sleep(50)
                  run = ended()
                val stages = run.getOrElse(fail(s"${flow} didn't fail")).stages
                stages.map(_.state) shouldBe List("failed", "failed", "failed")
                stages.map(s => s"${s.name}: ${s.error}").mkString("\n")
              val shown = runFlow("control")
              // The errors do quote the value
              (shown.split(harmless, -1).length > 3) shouldBe true
              checkHidden("run", runFlow("hidden"))
              checkHidden("runs", rpc.FlowApi.listRuns(FlowRunListRequest(stageRunsPerFlow = 9)))
              checkHidden("graph", rpc.FlowApi.getFlowGraph(FlowGraphRequest()))
              checkHidden("jobs", rpc.JobApi.listJobs(JobListRequest()))
            finally
              rpc.close()
          }
      }
    log shouldContain harmless
    checkHidden("log", log)
    val files =
      Files
        .walk(dir)
        .filter(f => Files.isRegularFile(f) && !f.toString.endsWith(".wv"))
        .toList
        .asScala
        .toSeq
    def textOf(f: Path) = String(Files.readAllBytes(f), ISO_8859_1)
    files.exists(f =>
      f.getFileName.toString != "captured.log" && textOf(f).contains(harmless)
    ) shouldBe true
    files.foreach(f => checkHidden(f.toString, textOf(f)))
  }

  Seq("duckdb", "wvlet").foreach { engine =>
    test(s"should show and log no secret argument of a flow run on ${engine}") {
      val dir      = Files.createTempDirectory("argument-secrets").toRealPath()
      val harmless = "Hm4-harmless-Value-17"
      val number   = "9372184655"
      // A plan has the values without their names, and the engine quotes them in the errors
      Files.writeString(
        dir.resolve("a.wv"),
        """flow daily(token: string, api_key: long, word: string) = {
          |  stage plain = from [["a"]] as t(x) select token as v, api_key as n, word as w
          |  stage bad_token = from [["a"]] as t(x) select token::int as v
          |  stage bad_word = from [["a"]] as t(x) select word::int as v
          |}
          |""".stripMargin
      )
      def check(what: String, answer: Any): Unit =
        checkHidden(what, answer)
        checkHidden(what, answer, number)
      val profile =
        if engine == "duckdb" then
          duckdb
        else
          Profile(
            name = "test",
            connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true))
          )
      val log =
        logged(dir.resolve("captured.log")) {
          WvletServer
            .testDesign(
              WvletServerConfig(
                workDir = dir.toString,
                jobsDir = Some(dir.resolve("jobs").toString)
              )
            )
            .bindInstance[Profile](profile)
            .withSession { session =>
              val uri = s"http://localhost:${session.build[HttpServer].localPort}"
              val rpc = WvletServerClient.newRPCClient(uri, None)
              try
                def awaitFailed(runId: String, jobId: String): Unit =
                  val deadline     = System.currentTimeMillis() + 60000
                  def job: JobInfo = rpc.JobApi.getJob(JobRequest(jobId))
                  while !job.state.isFinished && System.currentTimeMillis() < deadline do
                    Thread.sleep(50)
                  job.state shouldBe JobState.FAILED
                  job.toString shouldContain harmless
                  check("job", job)
                  val run = rpc.FlowApi.getRun(FlowRunRequest(runId))
                  run.run.flowCall shouldContain s"word = '${harmless}'"
                  run.run.flowCall shouldContain "token = ***"
                  check("run", run)
                  run.stages.map(s => s.name -> s.state).toMap shouldBe
                    Map("plain" -> "success", "bad_token" -> "failed", "bad_word" -> "failed")

                Seq(
                  s"daily(token = '${secret}', api_key = ${number}, word = '${harmless}')",
                  s"daily('${secret}', ${number}, '${harmless}')"
                ).foreach { call =>
                  val started = rpc.FlowApi.startRun(FlowStartRequest(call))
                  check("answer", started)
                  awaitFailed(started.runId, started.jobId.get)
                  val resumed = rpc.JobApi.retryJob(JobRetryRequest(started.jobId.get))
                  awaitFailed(started.runId, resumed.jobId)
                }
                // Calls that no flow accepts
                Seq(
                  s"daily(token = '${secret}', other = 1)",
                  s"daily(token = '${secret}' 1)",
                  s"nightly(token = '${secret}')",
                  s"from x where token = '${secret}'"
                ).foreach { call =>
                  val e = intercept[Exception](rpc.FlowApi.startRun(FlowStartRequest(call)))
                  check("refusal", e)
                }
                check("runs", rpc.FlowApi.listRuns(FlowRunListRequest(stageRunsPerFlow = 9)))
                check("jobs", rpc.JobApi.listJobs(JobListRequest()))
              finally
                rpc.close()
              end try
            }
        }
      log shouldContain harmless
      check("log", log)
    }
  }

  private def checkHidden(what: String, answer: Any, secret: String = secret): Unit =
    val text = answer.toString
    // Also a part of it
    val parts = secret.sliding(8).toSeq
    val lines =
      text
        .linesIterator
        .filter(line => parts.exists(line.contains(_)))
        .map { line =>
          val at = parts.map(line.indexOf(_)).filter(_ >= 0).min
          line.substring((at - 200).max(0), (at + 20).min(line.length))
        }
        .distinctBy(_.take(60))
        .toSeq
    if lines.nonEmpty then
      fail(s"The ${what} has the secret:\n${lines.mkString("\n")}")

  /** Runs a statement as a client does, and checks all that the server says about it */
  private def run(
      rpc: FrontendRPC.RPCSyncClient,
      uri: String,
      statement: String,
      language: String
  ): JobInfo =
    val client = WvletStatementClient(uri, source = Some("test"))
    val before = rpc.JobApi.listJobs(JobListRequest()).jobs.map(_.jobId).toSet
    val result =
      try Try {
          val r = client.execute(statement, Some(language))
          try r.rows.toList
          finally r.close()
        }
      finally client.close()
    checkHidden("result", result.fold(e => s"${e}", _.toString))
    def find() = rpc
      .JobApi
      .listJobs(JobListRequest())
      .jobs
      .find(j => j.state.isFinished && !before.contains(j.jobId))
    val deadline = System.currentTimeMillis() + 30000
    var job      = find()
    while job.isEmpty && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
      job = find()
    val done = job.getOrElse(fail(s"No finished job: ${statement}"))
    checkHidden("job", rpc.JobApi.getJob(JobRequest(done.jobId)))
    checkHidden("details", rpc.FrontendApi.getQueryDetail(QueryDetailRequest(done.jobId)))
    checkHidden("answer", rpc.FrontendApi.getQueryInfo(QueryInfoRequest(done.jobId, "0")))
    done

  end run

end StatementSecretsServerTest

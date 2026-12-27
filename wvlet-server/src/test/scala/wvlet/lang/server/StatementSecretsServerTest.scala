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

  // Log lines of the server and the runner as `body` runs, below the level that is on by default
  private def logged(file: Path)(body: => Unit): String =
    val handler = SharedAppendLogHandler(
      FileLogHandlerConfig(file.toString).withFormatter(BareFormatter).noRotation
    )
    val loggers = Seq("wvlet.lang.server", "wvlet.lang.runner").map(Logger(_))
    val levels  = loggers.map(_.getLogLevel)
    loggers.foreach { l =>
      l.addHandler(handler)
      l.setLogLevel(LogLevel.DEBUG)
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

  private def checkHidden(what: String, answer: Any): Unit =
    val text = answer.toString
    // Also a part of it
    secret
      .sliding(8)
      .find(text.contains(_))
      .foreach { part =>
        val at = text.indexOf(part)
        fail(s"The ${what} has the secret: ${text.substring((at - 200).max(0), at + 20)}")
      }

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

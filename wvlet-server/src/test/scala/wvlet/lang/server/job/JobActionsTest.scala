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
package wvlet.lang.server.job

import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.QueueLimitsRequest
import wvlet.lang.api.v1.job.QueueRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.server.WvletServer
import wvlet.lang.server.WvletServerConfig
import wvlet.lang.server.WvletServerIdentityTest.*
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer

import scala.util.Try

/** Cancelling and retrying jobs, and listing queues, over RPC as several users */
class JobActionsTest extends WvletDITest:

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(apiKeys = Some(apiKeyFile), accessPolicy = Some(policyFile))
      )
    )

  private def baseUri = s"http://localhost:${dep[HttpServer].localPort}"

  private def withRpc[U](key: String)(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(baseUri, Some(key))
    try body(rpc)
    finally rpc.close()

  /** Runs a statement to its end, and returns its job once the history has its end */
  private def jobOfStatement(
      key: String,
      statement: String,
      language: Option[String] = None
  ): JobInfo =
    val client = WvletStatementClient(baseUri, token = Some(key), source = Some("test"))
    // Closing a statement that still runs would cancel it
    try Try {
        val r = client.execute(statement, language)
        try r.rows.foreach(_ => ())
        finally r.close()
      }
    finally client.close()
    awaitJob(key)(_.spec.statement.contains(statement))

  private def awaitJob(key: String)(cond: JobInfo => Boolean): JobInfo =
    withRpc(key) { rpc =>
      def find() = rpc
        .JobApi
        .listJobs(JobListRequest())
        .jobs
        .find(j => j.state.isFinished && cond(j))
      val deadline = System.currentTimeMillis() + 30000
      var job      = find()
      while job.isEmpty && System.currentTimeMillis() < deadline do
        Thread.sleep(50)
        job = find()
      job.getOrElse(fail("The job didn't finish in the job history"))
    }

  test("should run a failed statement again in its own language, as the caller") {
    // Valid only as SQL, up to the missing table
    val sql = "select count(*) from no_such_table_retry"
    val job = jobOfStatement(aliceKey, sql, Some("sql"))
    job.state shouldBe JobState.FAILED
    job.spec.language shouldBe Some("sql")

    // Carol is the admin of alice's org
    val retried = withRpc(carolKey)(_.JobApi.retryJob(JobRetryRequest(job.jobId)))
    retried.state shouldBe JobState.QUEUED
    (retried.jobId == job.jobId) shouldBe false
    val again = awaitJob(carolKey)(_.jobId == retried.jobId)
    again.ownerUser shouldBe "carol@example.com"
    again.spec.statement shouldBe Some(sql)
    again.state shouldBe JobState.FAILED
    again.statusCode shouldBe job.statusCode

    // A retry can be retried, and resending a request starts no second job
    val request = JobRetryRequest(again.jobId)
    val first   = withRpc(carolKey)(_.JobApi.retryJob(request))
    withRpc(carolKey)(_.JobApi.retryJob(request)).jobId shouldBe first.jobId
  }

  test("should refuse to retry a job whose full text isn't known or that finished") {
    def refused(key: String, id: String): String =
      intercept[Exception](withRpc(key)(_.JobApi.retryJob(JobRetryRequest(id)))).getMessage

    // An RPC query may have run a part of its text only
    val query =
      withRpc(aliceKey)(
        _.FrontendApi.submitQuery(QueryRequest(query = "from no_such_table_ui")).queryId
      )
    awaitJob(aliceKey)(_.jobId == query)
    refused(aliceKey, query) shouldContain "full statement"

    val done = jobOfStatement(aliceKey, "from [[42]] as t(a) select a")
    done.state shouldBe JobState.FINISHED
    refused(aliceKey, done.jobId) shouldContain "FINISHED"
    // Another user learns nothing about the job
    refused(bobKey, done.jobId).toLowerCase shouldContain "not found"
  }

  test("should cancel only a visible job, and leave a finished one as it is") {
    val done = jobOfStatement(aliceKey, "from [[43]] as t(a) select a")
    withRpc(aliceKey)(_.JobApi.cancelJob(JobRequest(done.jobId))).state shouldBe JobState.FINISHED
    intercept[Exception](withRpc(bobKey)(_.JobApi.cancelJob(JobRequest(done.jobId))))
      .getMessage
      .toLowerCase shouldContain "not found"
  }

  test("should let only a server admin change the limits of queues") {
    val more = QueueLimitsRequest("default", maxRunning = Some(7), maxQueued = Some(50))
    Seq(aliceKey, carolKey).foreach { key =>
      intercept[Exception](withRpc(key)(_.QueueApi.setLimits(more))).getMessage shouldContain
        "Only server admins"
    }
    withRpc(rootKey) { rpc =>
      val q = rpc.QueueApi.setLimits(more)
      (q.maxRunning, q.maxQueued, q.isChanged) shouldBe (Some(7), Some(50), true)
      rpc.QueueApi.getQueue(QueueRequest("default")).maxRunning shouldBe Some(7)
      def refused(r: QueueLimitsRequest) =
        intercept[Exception](rpc.QueueApi.setLimits(r)).getMessage.toLowerCase
      refused(QueueLimitsRequest("no_such_queue", maxRunning = Some(1))) shouldContain "not found"
      refused(QueueLimitsRequest("default", weight = Some(0))) shouldContain "at least 1"
      refused(QueueLimitsRequest("default", maxQueued = Some(0))) shouldContain "at least 1"
      refused(QueueLimitsRequest("default")) shouldContain "no setting"
      refused(QueueLimitsRequest("/", priority = Some(1))) shouldContain "whole server"
      val before = rpc.FrontendApi.getClusterInfo.queries.maxRunning
      rpc.QueueApi.setLimits(QueueLimitsRequest("/", maxRunning = Some(before + 1)))
      rpc.FrontendApi.getClusterInfo.queries.maxRunning shouldBe before + 1
      Seq("/", "default").foreach { q =>
        rpc.QueueApi.setLimits(QueueLimitsRequest(q, reset = true)).isChanged shouldBe false
      }
      rpc.FrontendApi.getClusterInfo.queries.maxRunning shouldBe before
    }
  }

  test("should list the queues over RPC") {
    val queues = withRpc(aliceKey)(_.QueueApi.listQueues).queues
    queues.map(_.path) shouldBe Seq("", "default")
    queues.head.maxRunning.isDefined shouldBe true
  }

end JobActionsTest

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
package wvlet.lang.server.monitor

import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.api.v1.monitor.MonitorLogRequest
import wvlet.lang.api.v1.monitor.MonitorRequest
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.WvletServer
import wvlet.lang.server.WvletServerConfig
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/** The monitor's page over HTTP, on the tables that scripts/monitor/schema.sql declares */
class MonitorApiTest extends WvletDITest:
  import MonitorApiTest.*

  initDesign:
    _.add(
        WvletServer.testDesign(
          WvletServerConfig(apiKeys = Some(apiKeyFile), accessPolicy = Some(policyFile))
        )
      )
      .bindInstance[Profile](profile)

  private def withRpc[U](key: String)(body: FrontendRPC.RPCSyncClient => U): U =
    val rpc = WvletServerClient.newRPCClient(
      s"http://localhost:${dep[HttpServer].localPort}",
      Some(key)
    )
    try body(rpc)
    finally rpc.close()

  private def run(rpc: FrontendRPC.RPCSyncClient, statement: String): Unit =
    val id =
      rpc
        .FrontendApi
        .submitQuery(
          QueryRequest(statement, querySelection = QuerySelection.All, isDebugRun = false)
        )
        .queryId
    var info     = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, "0"))
    val deadline = System.currentTimeMillis() + 60_000
    while !info.status.isFinished && System.currentTimeMillis() < deadline do
      Thread.sleep(20)
      info = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, "0"))
    if info.status != QueryStatus.FINISHED then
      throw IllegalStateException(s"${info.errors.map(_.message).mkString(", ")}: ${statement}")

  // Read once the server runs, since the latest load is that of the last minute
  private lazy val now      = System.currentTimeMillis()
  private lazy val lastHour = MonitorRequest(now - 3_600_000L)
  private def ago(s: Int)   = now - s * 1000L
  private lazy val recorded = withRpc(rootKey)(rpc => rows.foreach(run(rpc, _)))

  private def append(table: String, key: String, columns: String)(rows: String*): String =
    s"append to monitor.${table} on ${key} { from ${rows.mkString(
        "[",
        ", ",
        "]"
      )} as t(${columns}) }"

  // Times are given in seconds before now, as <s>
  private def rows: Seq[String] = Seq(
    append(
      "sources",
      "name",
      "name, kind, reachable, checked_at, last_seen_at, error, synced_at, cpus"
    )(
      "['m1', 'machine', true, <5>, <5>, '', null, 20]",
      "['m2', 'machine', false, <5>, <900>, 'no route to host', null, 20]",
      "['github', 'ci', true, <30>, <30>, '', <60>, null]"
    ),
    append("host_samples", "sampled_at, host", "sampled_at, host, cpu_percent, load1")(
      "[<20>, 'm1', 10.0, 2.5]",
      "[<5>, 'm1', 30.0, 3.5]",
      "[<9000>, 'm1', 90.0, 9.5]"
    ),
    append("tasks", "id", "id, host, kind, state, mode, command, queued_at, started_at, ended_at")(
      "['m1/1', 'm1', 'lock', 'running', 'exclusive', 'bench ''x'' <b>', <900>, <600>, null]",
      "['m1/2', 'm1', 'remote-test', 'waiting', 'shared', 'remote-test', <500>, null, null]",
      "['m1/3', 'm1', 'lock', 'ended', 'exclusive', 'recent', <990>, <980>, <900>]",
      "['m1/4', 'm1', 'lock', 'ended', 'exclusive', 'old', <9900>, <9800>, <9000>]"
    ),
    append("containers", "host, container_id", "host, container_id, name, ended_at")(
      "['m1', 'c1', 'db', null]",
      "['m1', 'c2', 'gone', <90>]"
    ),
    append("ci_runs", "run_id", "run_id, workflow, state, conclusion, updated_at, pr")(
      "[1, 'CI', 'running', '', <100>, 7]",
      "[2, 'CI', 'ended', 'failure', <200>, null]",
      "[3, 'CI', 'ended', 'skipped', <200>, null]",
      "[4, 'CI', 'ended', 'success', <9000>, null]"
    ),
    append(
      "ci_jobs",
      "job_id",
      "job_id, run_id, name, state, conclusion, queued_at, started_at, ended_at"
    )(
      "[10, 1, 'test', 'waiting', null, <100>, null, null]",
      "[20, 2, 'lint', 'ended', 'failure', <400>, <300>, <200>]",
      "[21, 2, 'docs', 'ended', 'skipped', <400>, <400>, <400>]"
    ),
    append("ci_steps", "job_id, number", "job_id, number, name, state, conclusion")(
      "[20, 2, 'Run it', 'ended', 'failure']",
      "[20, 1, 'Set up', 'ended', 'success']"
    ),
    append("ci_logs", "job_id", "job_id, state, parts, truncated")("[20, 'stored', 2, true]"),
    // Part 2 is left from an earlier, longer log
    append("ci_log_parts", "job_id, part", "job_id, part, text")(
      "[20, 0, 'one\n']",
      "[20, 1, 'two\n']",
      "[20, 2, 'stale']"
    ),
    append("task_logs", "task_id", "task_id, state, parts, error")(
      "['m1/3', 'missing', 0, 'no output is recorded']"
    )
  ).map(s => "<(\\d+)>".r.replaceAllIn(s, m => ago(m.group(1).toInt).toString))

  test("should tell what runs, waits, and ended on the machines") {
    recorded
    val m = withRpc(rootKey)(_.MonitorApi.getMachines(lastHour))
    m.missing shouldBe Nil
    m.sources.map(s => (s.name, s.reachable, s.error)) shouldBe
      Seq(("m1", true, None), ("m2", false, Some("no route to host")))
    m.sources.last.lastSeenAt shouldBe Some(ago(900))
    m.tasks.map(t => t.id -> t.state).toSet shouldBe
      Set("m1/1" -> "running", "m1/2" -> "waiting", "m1/3" -> "ended")
    val running = m.tasks.find(_.id == "m1/1").get
    running.command shouldBe "bench 'x' <b>"
    (running.queuedAt, running.startedAt, running.endedAt) shouldBe
      (Some(ago(900)), Some(ago(600)), None)
    m.containers.map(_.name) shouldBe Seq("db")
    m.loads.map(l => (l.host, l.cpuPercent, l.load1)) shouldBe Seq(("m1", Some(30.0), Some(3.5)))
    m.points.flatMap(_.cpuPercent).sum shouldBe 40.0
    m.points.forall(p => p.at >= m.sinceMillis - m.pointMillis) shouldBe true
    m.truncated shouldBe false
  }

  test("should average the load over longer points in a long window") {
    recorded
    val m = withRpc(rootKey)(_.MonitorApi.getMachines(MonitorRequest(0L)))
    (m.nowMillis - m.sinceMillis) shouldBe MonitorApi.MaxWindowMillis
    // The two latest samples share a point, unless a new one starts between them
    m.points.map(p => p.at -> p.cpuPercent.get) shouldBe
      Seq(9000 -> 90.0, 20 -> 10.0, 5 -> 30.0)
        .groupMap((s, _) => ago(s) / m.pointMillis * m.pointMillis)(_._2)
        .toSeq
        .sortBy(_._1)
        .map((at, loads) => at -> loads.sum / loads.size)
    m.points.last.at + m.pointMillis > ago(5) shouldBe true
    m.tasks.size shouldBe 4
  }

  test("should list CI runs and jobs without the skipped ones") {
    recorded
    val ci = withRpc(rootKey)(_.MonitorApi.getCi(lastHour))
    ci.sources.map(s => (s.name, s.syncedAt)) shouldBe Seq(("github", Some(ago(60))))
    ci.runs.map(r => (r.runId, r.state, r.conclusion, r.pr)) shouldBe
      Seq((2L, "ended", "failure", None), (1L, "running", "", Some(7)))
    ci.jobs.map(j => (j.jobId, j.state, j.logState)) shouldBe
      Seq((20L, "ended", Some("stored")), (10L, "waiting", None))
  }

  test("should read a log with the steps of its job") {
    recorded
    withRpc(rootKey) { rpc =>
      val log = rpc.MonitorApi.getLog(MonitorLogRequest(jobId = Some(20L)))
      (log.state, log.text, log.truncated) shouldBe ("stored", "one\ntwo\n", true)
      log.steps.map(_.name) shouldBe Seq("Set up", "Run it")
      rpc.MonitorApi.getLog(MonitorLogRequest(jobId = Some(10L))).state shouldBe "none"
      val task = rpc.MonitorApi.getLog(MonitorLogRequest(taskId = Some("m1/3")))
      (task.state, task.error) shouldBe ("missing", Some("no output is recorded"))
      // A task's id is text, not a part of the query
      rpc.MonitorApi.getLog(MonitorLogRequest(taskId = Some("x' or 'a' = 'a"))).state shouldBe
        "none"
      intercept[Exception](rpc.MonitorApi.getLog(MonitorLogRequest())).getMessage shouldContain
        "either"
    }
  }

  test("should not mix the parts of a log that is being replaced with older ones") {
    def part(n: Int, at: Long, text: String) =
      append("ci_log_parts", "job_id, part", "job_id, part, fetched_at, text")(
        s"[30, ${n}, ${at}, '${text}']"
      )
    def header(at: Long) =
      append("ci_logs", "job_id", "job_id, state, parts, fetched_at")(s"[30, 'stored', 2, ${at}]")
    recorded
    withRpc(rootKey) { rpc =>
      Seq(part(0, 10, "a"), part(1, 11, "b"), header(12), part(0, 20, "A")).foreach(run(rpc, _))
      val writer = Thread(() =>
        Thread.sleep(200)
        Seq(part(1, 21, "B"), header(22)).foreach(run(rpc, _))
      )
      writer.start()
      val log =
        try rpc.MonitorApi.getLog(MonitorLogRequest(jobId = Some(30L)))
        finally writer.join()
      (log.text, log.fetchedAt) shouldBe ("AB", Some(22L))
    }
  }

  test("should show a caller who isn't an admin the tables it may read") {
    recorded
    withRpc(aliceKey) { rpc =>
      val m = rpc.MonitorApi.getMachines(lastHour)
      m.tasks.map(_.id).toSet shouldBe Set("m1/1", "m1/2", "m1/3")
      m.missing.toSet shouldBe Set("sources", "host_samples", "containers")
    }
  }

  test("should name what a caller may not see instead of showing it as empty") {
    recorded
    withRpc(bobKey) { rpc =>
      rpc.MonitorApi.listSources shouldBe Nil
      val m = rpc.MonitorApi.getMachines(lastHour)
      m.tasks shouldBe Nil
      m.missing.toSet shouldBe Set("tasks", "sources", "host_samples", "containers")
      val log = rpc.MonitorApi.getLog(MonitorLogRequest(jobId = Some(20L)))
      log.text shouldBe ""
      log.missing.toSet shouldBe Set("ci_logs", "ci_steps")
    }
  }

  test("should not show its reads as queries, and audit them once") {
    recorded
    withRpc(rootKey) { rpc =>
      def queries = rpc.FrontendApi.listQueries(QueryListRequest(limit = 1000)).queries.size
      def reads   = rpc
        .AccessApi
        .listAuditEvents(AuditEventListRequest(limit = 1000))
        .events
        .count(e => e.user == "alice@example.com" && e.objectName.endsWith(".tasks"))
      withRpc(aliceKey)(_.MonitorApi.getMachines(lastHour))
      val (before, audited) = (queries, reads)
      audited > 0 shouldBe true
      withRpc(aliceKey)(_.MonitorApi.getMachines(lastHour))
      (queries, reads) shouldBe (before, audited)
    }
  }

  // The last test, since the others would see its tasks
  test("should keep the newest of too many tasks, and the end of a long log") {
    recorded
    withRpc(rootKey) { rpc =>
      run(
        rpc,
        s"""append to monitor.tasks on id {
           |  from unnest(range(0, 2001)) as t(i)
           |  select concat('many/', i::string) as id, 'm3' as host, 'ended' as state,
           |    ${ago(50)} - i as ended_at
           |}""".stripMargin
      )
      val m     = rpc.MonitorApi.getMachines(lastHour)
      val ended = m.tasks.filter(_.state == "ended").map(_.id)
      (ended.size, m.truncated) shouldBe (2000, true)
      ended.contains("many/0") shouldBe true
      ended.contains("many/2000") shouldBe false

      run(
        rpc,
        append("ci_logs", "job_id", "job_id, state, parts, truncated")("[40, 'stored', 2, false]")
      )
      run(
        rpc,
        s"""append to monitor.ci_log_parts on job_id, part {
           |  from [[40, 0, 'a'], [40, 1, 'z']] as t(job_id, part, c)
           |  select job_id, part, repeat(c, ${MonitorApi.MaxLogChars / 2 + 1}) as text
           |}""".stripMargin
      )
      val log = rpc.MonitorApi.getLog(MonitorLogRequest(jobId = Some(40L)))
      (log.text.length, log.truncated) shouldBe (MonitorApi.MaxLogChars, true)
      log.text.count(_ == 'z') shouldBe MonitorApi.MaxLogChars / 2 + 1
    }
  }

end MonitorApiTest

object MonitorApiTest:
  private val rootKey  = "root-key-0123456789"
  private val aliceKey = "alice-key-0123456789"
  private val bobKey   = "bob-key-0123456789"

  private val dir: IOPath = IOPath.parse(
    FileSystem.createTempDirectory("wvlet-monitor-test").toString
  )

  private def write(name: String, content: String): String =
    val path = dir.resolve(name)
    FileSystem.writeString(path, content)
    path.toString

  private def key(k: String, user: String, admin: Boolean = false): String =
    s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(
        k
      )}", "user": "${user}", "org": "acme", "admin": ${admin}}"""

  private val apiKeyFile = write(
    "api-keys.json",
    Seq(
      key(rootKey, "root", admin = true),
      key(aliceKey, "alice@example.com"),
      key(bobKey, "bob@example.com")
    ).mkString("""{"keys": [""", ", ", "]}")
  )

  // Both may run queries. Alice may read a table of the monitor, Bob none
  private val policyFile = write(
    "access.json",
    """{"grants": [
      {"privilege": "run_job", "on": "org acme", "to": "org acme"},
      {"privilege": "usage", "on": "catalog monitor", "to": "user alice@example.com"},
      {"privilege": "usage", "on": "schema monitor.main", "to": "user alice@example.com"},
      {"privilege": "read", "on": "table monitor.main.tasks", "to": "user alice@example.com"}
    ]}"""
  )

  private val profile = Profile(
    "monitor-test",
    Seq(
      ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true),
      ConnectorConfig(
        name = "monitor",
        `type` = "oltp",
        properties = Map("ddl" -> FileSystem.readString(IOPath.parse("scripts/monitor/schema.sql")))
      )
    )
  )

end MonitorApiTest

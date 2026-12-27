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
package wvlet.lang.embedded

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Runs what scripts/monitor writes and reads on a real store. scripts/monitor/test/test_monitor.py
  * keeps samples.wv equal to the statements of the collector
  */
class MonitorScriptsTest extends UniTest:
  private def script(name: String): String = FileSystem.readString(
    IOPath.parse(s"scripts/monitor/${name}")
  )

  private val monitor = ConnectorConfig(
    name = "monitor",
    `type` = "oltp",
    properties = Map("ddl" -> script("schema.sql"))
  )

  private val engine = WvletEmbed.open("target/monitor-test", Profile("monitor", Seq(monitor)))

  override def afterAll: Unit = engine.close()

  private def rows(q: String): IndexedSeq[IndexedSeq[Any]] = engine.query(q).rows

  private def tasks: IndexedSeq[IndexedSeq[Any]] = rows(
    "from monitor.tasks order by id select id, state, queued_at, started_at, ended_at"
  )

  private val samples = script("test/samples.wv").split("\n---\n").toIndexedSeq
  private val run     = IndexedSeq[Any]("m1/test-3-9", "ended", 1000L, 2000L, 9000L)
  // A task whose times its machine couldn't tell has those of the sample
  private val otherHost = IndexedSeq[Any]("m2/2-1", "running", 10000L, 10000L, null)

  test("should follow tasks from waiting to running to ended") {
    samples.size shouldBe 5
    samples.take(2).foreach(engine.query(_))
    tasks shouldBe
      IndexedSeq(
        IndexedSeq("m1/1-1", "running", 1000L, 4000L, null),
        IndexedSeq("m1/2-1", "waiting", 5000L, null, null),
        run,
        otherHost
      )
    rows("from monitor.tasks where id = 'm1/1-1' select command") shouldBe
      IndexedSeq(IndexedSeq("bench 'it''s' \\n ${x} `y`"))

    // Written twice, as after a lost answer
    engine.query(samples(2))
    engine.query(samples(2))
    val afterwards = IndexedSeq(
      IndexedSeq("m1/1-1", "ended", 1000L, 4000L, 10000L),
      IndexedSeq("m1/2-1", "running", 5000L, 20000L, null),
      run,
      otherHost
    )
    tasks shouldBe afterwards
    val containers = "from monitor.containers select container_id, ended_at"
    rows(containers) shouldBe IndexedSeq(IndexedSeq("c1", 10000L))

    samples.drop(3).foreach(engine.query(_))
    // An unreachable machine's tasks haven't ended
    tasks shouldBe afterwards
    rows("from monitor.sources order by name select name, reachable, last_seen_at, error") shouldBe
      IndexedSeq(
        IndexedSeq("m1", true, 30100L, ""),
        IndexedSeq("m2", false, 10100L, "ssh: can't connect")
      )
  }

  test("should answer who holds each machine, who waited, and how busy it was") {
    engine.query(script("queries.wv"))
    rows(
      "from machine_tasks order by host select host, reachable, state, waited_seconds, ran_seconds"
    ) shouldBe
      IndexedSeq(
        IndexedSeq("m1", true, "running", 15.0, 10.0),
        IndexedSeq("m2", false, "running", 0.0, 0.0)
      )
    rows("from machine_use where id = 'm1/2-1' select cpu_percent, samples") shouldBe
      IndexedSeq(IndexedSeq(50.0, 2L))
  }

  test("should record CI runs, their jobs, and the logs of failed jobs") {
    val statements = script("test/ci.wv").split("\n---\n")
    statements.foreach(engine.query(_))
    rows(
      "from monitor.ci_runs order by run_id select run_id, state, conclusion, pr, jobs_recorded_at"
    ) shouldBe
      IndexedSeq(
        IndexedSeq(1L, "ended", "success", null, 8640030000L),
        IndexedSeq(2L, "waiting", "", 7, null),
        IndexedSeq(3L, "ended", "failure", null, 8640000000L),
        IndexedSeq(4L, "ended", "skipped", null, null)
      )
    rows("from monitor.ci_logs order by job_id select job_id, state") shouldBe
      IndexedSeq(IndexedSeq(30L, "stored"))
    // Only failed jobs without a log are asked for
    val request = statements.find(_.contains("not in (from monitor.ci_logs")).get
    engine.query(request)
    rows("from monitor.ci_logs select state") shouldBe IndexedSeq(IndexedSeq("stored"))
    engine.query("from monitor.ci_logs where job_id = 30 delete")
    engine.query(request)
    rows("from monitor.ci_logs select job_id, state, requested_at") shouldBe
      IndexedSeq(IndexedSeq(30L, "requested", 8640000000L))
    rows("from monitor.ci_log_parts select job_id, part, text") shouldBe
      IndexedSeq(IndexedSeq(30L, 0, "\u001b[31merror\u001b[0m: it's broken\n"))
    engine.query(script("queries.wv"))
    rows(
      "from ci_job_times order by name select workflow, name, jobs, failed, wait_p50, run_p50"
    ) shouldBe
      IndexedSeq(
        IndexedSeq("CI", "late", 1L, 0L, 60.0, 400.0),
        IndexedSeq("CI", "lint", 1L, 0L, 60.0, 400.0),
        IndexedSeq("CI", "test", 2L, 1L, 60.0, 400.0)
      )
  }

  test("should record the logs of tasks") {
    engine.query("""append to monitor.task_logs on task_id {
      |  from [['m1/test-3-9', 'requested', 1000000], ['m1/1-1', 'requested', 1000000],
      |    ['m1/test-8-7', 'stored', 899000], ['m1/test-8-6', 'missing', 950000]] as t(task_id, state, requested_at)
      |}""".stripMargin)
    engine.query("""append to monitor.tasks on id {
      |  from [['m1/test-8-8', 'm1', 'failed', 900000], ['m1/test-8-9', 'm1', 'ok', 900000],
      |    ['m1/test-8-7', 'm1', 'failed', 900000], ['m1/test-8-6', 'm1', 'failed', 900000]] as t(id, host, result, ended_at)
      |}""".stripMargin)
    val statements = script("test/task_logs.wv").split("\n---\n")
    statements.foreach(engine.query(_))
    rows("from monitor.task_logs order by task_id select task_id, state, parts, error") shouldBe
      IndexedSeq(
        IndexedSeq("m1/1-1", "missing", null, "no log is recorded for this task"),
        IndexedSeq("m1/test-3-9", "stored", 1, ""),
        IndexedSeq("m1/test-8-6", "missing", null, null),
        // Asked for before the run ended
        IndexedSeq("m1/test-8-7", "requested", null, null),
        IndexedSeq("m1/test-8-8", "requested", null, null),
        IndexedSeq("m2/test-1-1", null, null, "ssh: can't connect")
      )
    rows("from monitor.task_log_parts select task_id, part, text") shouldBe
      IndexedSeq(IndexedSeq("m1/test-3-9", 0, "it's ✓\n"))

    // Asked for again while the log was read: the text is there, and the request stays
    engine.query("""append to monitor.task_logs on task_id {
      |  from [['m1/test-3-9', 'requested', 1000001]] as t(task_id, state, requested_at)
      |}""".stripMargin)
    statements.filter(_.contains("append to monitor.task_logs")).foreach(engine.query(_))
    rows("from monitor.task_logs where task_id = 'm1/test-3-9' select state, parts") shouldBe
      IndexedSeq(IndexedSeq("requested", 1))
  }

end MonitorScriptsTest

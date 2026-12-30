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

import wvlet.lang.server.job.JobRecorder
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryEngine
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QueryUsage
import wvlet.lang.api.v1.query.ResourceUsage
import wvlet.lang.compiler.connector.QueryState
import wvlet.lang.compiler.connector.QueryStats
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.time.Duration
import java.time.Instant
import java.time.LocalDate

class UsageTrackerTest extends UniTest:
  private val alice = Principal("alice", org = Some("Acme"))
  private val bob   = Principal("bob", org = Some("acme"))
  private val dave  = Principal("dave", org = Some("globex"))

  private def ended(
      user: Principal,
      bytes: Option[Long],
      engines: Seq[QueryEngine] = Seq(QueryEngine.Local),
      earlier: Seq[QueryUsage] = Nil
  ): QueryEvent = QueryEvent(
    QueryEventType.COMPLETED,
    "q",
    "r",
    None,
    None,
    QueryStatus.FINISHED,
    StatusCode.OK,
    Instant.parse("2027-01-31T10:00:00Z"),
    user = Some(user.user),
    org = user.org,
    usage = Some(
      QueryUsage(
        engines,
        QueryOutcome.FINISHED,
        resources = ResourceUsage(cpuNanos = bytes.map(_ => 2000000L), inputBytes = bytes)
      )
    ),
    earlierUsage = earlier
  )

  private def codeOf(body: => Any): StatusCode = intercept[WvletLangException](body).statusCode

  private val day = LocalDate.parse("2027-01-31")

  test("add up what each user used, and keep unknown numbers apart") {
    val t = UsageTracker(now = () => Instant.parse("2027-01-31T10:00:00Z"))
    t.onEvent(ended(alice, Some(10)))
    t.onEvent(ended(alice, None))
    t.onEvent(ended(alice, Some(5)))
    t.onEvent(ended(dave, None))
    // It ran on no engine, so nothing is missing
    t.onEvent(ended(dave, None, engines = Nil))
    val Seq((_, _, a), (_, _, d)) = t.usage(day, day): @unchecked
    a shouldBe UsageTotal(3, PartialSum(Some(15), 1), PartialSum(Some(4000000), 1))
    d shouldBe UsageTotal(2, PartialSum(None, 1), PartialSum(None, 1))
  }

  test("count the runs of a query on two engines") {
    val t = UsageTracker(now = () => Instant.parse("2027-01-31T10:00:00Z"))
    t.onEvent(ended(alice, Some(10), earlier = ended(alice, Some(7)).usage.toSeq))
    t.usage(day, day).map(_._3.inputBytes) shouldBe Seq(PartialSum(Some(17), 0))
  }

  test("stop a query over its own limit, and tell only once") {
    val t       = UsageTracker(maxQueryInput = Some(100))
    var stopped = 0
    val m       = t.meter(alice)(_ => stopped += 1)
    m.read(100)
    m.check()
    m.read(1)
    m.read(1)
    stopped shouldBe 1
    val e = intercept[WvletLangException](m.check())
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "100 bytes"
    e.getMessage shouldContain "maxQueryInput"
    // A limit isn't a lack of memory, so the query must not run on another engine
    QueryOutcome.isOutOfMemory(e.statusCode, Some(e.getMessage)) shouldBe false
    QueryOutcome.isInputLimit(e.statusCode, Some(e.getMessage)) shouldBe true
    // Each query has a limit of its own
    val next = t.meter(alice)(_ => ())
    next.read(100)
    next.check()
  }

  test("share the limit of a day in an org, also with running queries, until the next day") {
    var now   = Instant.parse("2027-01-31T23:59:00Z")
    val t     = UsageTracker(maxOrgInputPerDay = Some(1L << 20), now = () => now)
    val first = t.meter(alice)(_ => ())
    first.read(1 << 19)
    t.checkOrg(bob)
    val second = t.meter(bob)(_ => ())
    second.read(1 << 19)
    // All that the org may read is read, but nothing over it
    second.check()
    val e = intercept[WvletLangException](t.checkOrg(alice))
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "Org 'acme'"
    e.getMessage shouldContain "1MB"
    e.getMessage shouldContain "maxOrgInputPerDay"
    first.read(1)
    codeOf(first.check()) shouldBe StatusCode.RESOURCE_EXHAUSTED
    // The control: another org, and a user without one
    t.checkOrg(dave)
    t.checkOrg(Principal("alice"))
    now = now.plus(Duration.ofMinutes(1))
    t.checkOrg(alice)
  }

  test("limit each user without an org alone") {
    val t = UsageTracker(maxOrgInputPerDay = Some(10))
    t.meter(Principal("erin"))(_ => ()).read(10)
    codeOf(t.checkOrg(Principal("erin"))) shouldBe StatusCode.RESOURCE_EXHAUSTED
    t.checkOrg(Principal("frank"))
  }

  test("read the usage of today at the start, and of older days when asked") {
    val store = JobStore.open(JobStoreConfig(Files.createTempDirectory("usage-jobs").toString))
    try
      val recorder                                                     = JobRecorder(store)
      def record(id: String, user: Principal, bytes: Long, at: String) =
        val e = ended(user, Some(bytes)).copy(
          queryId = id,
          createdAt = Instant.parse(at),
          completedAt = Some(Instant.parse(at))
        )
        recorder.onEvent(e.copy(eventType = QueryEventType.CREATED, usage = None))
        recorder.onEvent(e)
      record("q1", alice, 5, "2027-01-29T00:00:00Z")
      record("q2", alice, 5, "2027-01-29T23:59:59.999Z")
      record("q3", alice, 10, "2027-01-31T00:00:00Z")
      record("q4", bob, 20, "2027-01-31T09:00:00Z")
      recorder.flush()
      val t = UsageTracker(
        maxOrgInputPerDay = Some(30),
        history = store,
        now = () => Instant.parse("2027-01-31T10:00:00Z")
      )
      codeOf(t.checkOrg(alice)) shouldBe StatusCode.RESOURCE_EXHAUSTED
      t.checkOrg(dave)
      def rows = t
        .usage(day.minusDays(3), day)
        .map((d, o, u) => (d, o.user, u.queries, u.inputBytes.known))
      val expected = Seq(
        (day.minusDays(2), "alice", 2L, Some(10L)),
        (day, "alice", 1L, Some(10L)),
        (day, "bob", 1L, Some(20L))
      )
      rows shouldBe expected
      // What the store gets from now on is counted from the events alone
      record("q5", bob, 20, "2027-01-31T10:00:00Z")
      recorder.close()
      rows shouldBe expected
    finally
      store.close()
    end try
  }

  test("count a query on the day that it ended, as the job store does") {
    val t = UsageTracker(now = () => Instant.parse("2027-02-01T00:00:00.001Z"))
    t.onEvent(
      ended(alice, Some(10)).copy(completedAt = Some(Instant.parse("2027-01-31T23:59:59.999Z")))
    )
    t.usage(day, day.plusDays(1)).map(_._1) shouldBe Seq(day)
  }

  test("count what a SQL engine reports while its statements run") {
    val t                     = UsageTracker(maxQueryInput = Some(100))
    val m                     = t.meter(alice)(_ => ())
    val r                     = QueryRecorder(meter = m)
    def progress(bytes: Long) = r.reportProgress(
      QueryStats(QueryState.Running, bytesProcessed = Some(bytes))
    )
    r.statementSent(QueryEngine.sql("trino", "t"))
    progress(30)
    progress(50)
    r.statementEnded(ResourceUsage(inputBytes = Some(60)))
    r.statementSent(QueryEngine.sql("trino", "t"))
    progress(40)
    m.check()
    progress(41)
    codeOf(m.check()) shouldBe StatusCode.RESOURCE_EXHAUSTED
    // The statement still runs, and can be stopped
    r.isBetweenStatements shouldBe false
    r.reportProgress(QueryStats(QueryState.Finished, bytesProcessed = Some(41)))
    r.isBetweenStatements shouldBe true
    codeOf(r.statementSent(QueryEngine.sql("trino", "t"))) shouldBe StatusCode.RESOURCE_EXHAUSTED
  }

end UsageTrackerTest

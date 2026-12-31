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
package wvlet.lang.ui.server

import org.scalajs.dom
import wvlet.lang.api.v1.access.AccessApi.AuditEvent
import wvlet.lang.api.v1.access.AccessApi.AuditEventList
import wvlet.lang.api.v1.flow.FlowApi.FlowRunDetail
import wvlet.lang.api.v1.flow.FlowApi.FlowRunSummary
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobList
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.MachineList
import wvlet.lang.api.v1.monitor.MonitoredCi
import wvlet.lang.api.v1.monitor.MonitoredMachines
import wvlet.uni.dom.DomRenderer
import wvlet.uni.dom.RxElement
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.time.Instant
import scala.concurrent.Future
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue

/** What pages do with answers that come late, or that say little */
class LateAnswersTest extends UniTest:
  import FakeServer.afterMillis

  private inline def json[A](a: A): Future[String | Int] = Future.successful(Weaver.of[A].toJson(a))

  private def job(id: String, state: JobState, sent: Instant = Instant.now()) = JobInfo(
    jobId = id,
    kind = JobKind.TASK,
    state = state,
    queue = "q",
    target = "local",
    attemptId = id,
    ownerUser = "ann",
    createdAt = sent
  )

  private def shown[A](e: RxElement)(body: dom.Element => Future[A]): Future[A] =
    val (node, unmount) = DomRenderer.renderToNode("late-answers", e)
    body(node.asInstanceOf[dom.Element]).andThen { case _ =>
      unmount.cancel
      node.parentNode.removeChild(node)
    }

  test("should read the flows when the first page that shows them opens") {
    var graphs = 0
    var runs   = 0
    FakeServer.use {
      case FakeCall("getFlowGraph", _) =>
        graphs += 1
        Future.successful(500)
      case FakeCall("listRuns", _) =>
        runs += 1
        Future.successful(500)
    } {
      val live = LiveData(ServerConnection())
      (1 to 7).foreach(_ => live.refresh(full = false))
      live.refresh()
      live.refresh()
      afterMillis(50).map { _ =>
        graphs shouldBe 1
        runs shouldBe 1
      }
    }
  }

  test("should say that a task isn't in the range, whenever the CI answers") {
    val now = System.currentTimeMillis()
    FakeServer.use {
      case FakeCall("getMachines", _) =>
        json(MonitoredMachines(now, now - 1000, 1000))
      case FakeCall("listMachines", _) =>
        json(MachineList())
      case FakeCall("getCi", _) =>
        afterMillis(200).flatMap(_ => json(MonitoredCi(now, now - 1000)))
    } {
      val conn = ServerConnection()
      val live = LiveData(conn)
      live.monitored := Some(MonitorSelection.Task("gone"))
      shown(MachinesView(conn, live)) { node =>
        def sheet = node.querySelector(".wv-sheet").textContent
        for
          _ <- afterMillis(100)
          _ = sheet shouldContain "Not in this time range"
          _ <- afterMillis(250)
        yield sheet shouldContain "Not in this time range"
      }
    }
  }

  test("should stay on the page that the user opened while a task was sent again") {
    val now = System.currentTimeMillis()
    val old = job("t1", JobState.FAILED).copy(finishedAt = Some(Instant.now()))
    FakeServer.use {
      case FakeCall("listQueues", _) =>
        Future.successful("""{"queues":[]}""")
      case FakeCall("listJobs", _) =>
        json(JobList(Nil))
      case FakeCall("getJob", _) =>
        json(old)
      case FakeCall("retryJob", _) =>
        afterMillis(100).flatMap(_ => json(job("t2", JobState.QUEUED)))
    } {
      val conn = ServerConnection()
      val live = LiveData(conn)
      live.job := Some("t1")
      Page.go(Page.Queues(Some("t1")))
      shown(QueuesView(conn, live)) { node =>
        afterMillis(50).map { _ =>
          click(node, "Run again")
          Page.go(Page.Audit)
        }
      }.flatMap(_ => afterMillis(150))
        .map { _ =>
          Page.current.get shouldBe Page.Audit
          live.job.get shouldBe Some("t1")
        }
        .andThen { case _ =>
          Page.go(Page.Pulse)
        }
    }
  }

  test("should not read the history again and again when others send many jobs") {
    val start    = Instant.now()
    var requests = Seq.empty[JobListRequest]
    FakeServer.use { case FakeCall("listJobs", body) =>
      val r = Weaver
        .of[JobListRequest]
        .fromJson(body.stripPrefix("""{"request":{"request":""").stripSuffix("}}"))
      requests :+= r
      // More than the server reads at once were sent in the last hour, none by the caller
      val isCut = r.createdAfter.exists(_.isBefore(start.minusSeconds(60)))
      json(JobList(Nil, Option.when(isCut)(s"page-${requests.size}")))
    } {
      val timeline = QueueTimeline(
        ServerConnection(),
        _ => Rx.single(false),
        _ => (),
        change => change,
        () => Some(System.currentTimeMillis())
      )
      timeline.refresh(Nil, Nil)
      afterMillis(100)
        .flatMap { _ =>
          requests.head.pageToken shouldBe None
          requests = Nil
          (1 to 10).foreach(_ => timeline.refresh(Nil, Nil))
          afterMillis(100)
        }
        .map { _ =>
          requests.size shouldBe 2
          requests.foreach { r =>
            r.pageToken shouldBe None
            r.createdAfter.get.isAfter(start.minusSeconds(60)) shouldBe true
          }
        }
    }
  }

  private def click(node: dom.Element, text: String): Unit = node
    .querySelectorAll("button")
    .toSeq
    .find(_.textContent.contains(text))
    .get
    .asInstanceOf[dom.HTMLElement]
    .click()

  private def event(seq: Long, on: String) = AuditEvent(
    seq,
    Instant.now().toEpochMilli,
    "ann",
    None,
    "decision",
    "read",
    "table",
    on,
    allowed = true
  )

  test("should read older events once, and drop them when the filter changes meanwhile") {
    var older = 0
    FakeServer.use { case FakeCall("listAuditEvents", body) =>
      if body.contains("\"before\":7") then
        older += 1
        afterMillis(80).flatMap(_ => json(AuditEventList(List(event(6, "old")), hasMore = false)))
      else if body.contains("\"deniedOnly\":true") then
        json(AuditEventList(List(event(9, "denied")), hasMore = false))
      else
        json(AuditEventList(List(event(7, "first")), hasMore = true))
    } {
      shown(AuditView(ServerConnection())) { node =>
        def rows = node.querySelector(".wv-events").textContent
        for
          _ <- afterMillis(50)
          _ = click(node, "Older events")
          _ = click(node, "Older events")
          _ <- afterMillis(20)
          _ = older shouldBe 1
          _ = node.querySelector("input[type=checkbox]").asInstanceOf[dom.HTMLElement].click()
          _ <- afterMillis(150)
        yield
          rows shouldContain "denied"
          rows.contains("old") shouldBe false
      }
    }
  }

  test("should not ask for older events while those of a new filter load") {
    FakeServer.use { case FakeCall("listAuditEvents", body) =>
      if body.contains("\"before\":7") then
        json(AuditEventList(List(event(6, "old")), hasMore = false))
      else if body.contains("\"deniedOnly\":true") then
        afterMillis(50).flatMap(_ =>
          json(AuditEventList(List(event(9, "denied")), hasMore = false))
        )
      else
        json(AuditEventList(List(event(7, "first")), hasMore = true))
    } {
      shown(AuditView(ServerConnection())) { node =>
        for
          _ <- afterMillis(50)
          _ = node.querySelector("input[type=checkbox]").asInstanceOf[dom.HTMLElement].click()
          _ = click(node, "Older events")
          _ <- afterMillis(120)
        yield
          val rows = node.querySelector(".wv-events").textContent
          rows shouldContain "denied"
          rows.contains("first") shouldBe false
      }
    }
  }

  test("should show the decisions on the object that is open") {
    def at(name: String) = AccessObject.of("table", name)
    FakeServer.use { case FakeCall("listAuditEvents", body) =>
      if body.contains("w.s.a") then
        afterMillis(80).flatMap(_ => json(AuditEventList(List(event(1, "a")), hasMore = false)))
      else
        json(AuditEventList(List(event(2, "b")), hasMore = false))
    } {
      val state = AccessState(ServerConnection())
      state.select(Some(at("w.s.a")))
      state.select(Some(at("w.s.b")))
      afterMillis(150)
        .map(_ => state.objectEvents.get.map(_.seq) shouldBe Seq(2L))
        .andThen { case _ =>
          Page.go(Page.Pulse)
        }
    }
  }

  test("should show the run that was picked last, whatever answers come later") {
    val runs = List("r1", "r2").map(id =>
      FlowRunSummary(id, s"flow-${id}", "f()", "success", Instant.now().toEpochMilli)
    )
    FakeServer.use {
      case FakeCall("listRuns", _) =>
        Future.successful(runs.map(Weaver.of[FlowRunSummary].toJson(_)).mkString("[", ",", "]"))
      case FakeCall("getRun", body) =>
        val run  = runs.find(r => body.contains(r.runId)).get
        val wait =
          if run.runId == "r1" then
            80
          else
            0
        afterMillis(wait).flatMap(_ => json(FlowRunDetail(run, Nil)))
    } {
      shown(FlowRunsPage(ServerConnection())) { node =>
        for
          _ <- afterMillis(50)
          _ = node
            .querySelectorAll("tbody tr")
            .toSeq
            .foreach(_.asInstanceOf[dom.HTMLElement].click())
          _ <- afterMillis(150)
        yield node.querySelector(".wv-section__head").textContent shouldContain "r2"
      }
    }
  }

  test("should keep reading the run it shows when another one can't be opened") {
    var reads = 0
    val runs  = List("r1", "r2").map(id =>
      FlowRunSummary(id, s"flow-${id}", "f()", "running", Instant.now().toEpochMilli)
    )
    FakeServer.use {
      case FakeCall("listRuns", _) =>
        Future.successful(runs.map(Weaver.of[FlowRunSummary].toJson(_)).mkString("[", ",", "]"))
      case FakeCall("getRun", body) if body.contains("r1") =>
        reads += 1
        json(FlowRunDetail(runs.head, Nil))
      case FakeCall("getRun", _) =>
        // Gone since. The client calls again after a 5xx
        Future.successful(404)
    } {
      shown(FlowRunsPage(ServerConnection())) { node =>
        def rows = node.querySelectorAll("tbody tr").toSeq.map(_.asInstanceOf[dom.HTMLElement])
        for
          _ <- afterMillis(50)
          _ = rows.head.click()
          _ <- afterMillis(50)
          _ = rows(1).click()
          _ <- afterMillis(50)
          _ = reads shouldBe 1
          _ = click(node, "Refresh")
          _ <- afterMillis(50)
        yield reads shouldBe 2
      }
    }
  }

end LateAnswersTest

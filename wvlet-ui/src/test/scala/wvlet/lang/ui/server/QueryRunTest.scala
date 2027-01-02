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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.frontend.FrontendApi.QueryResponse
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import java.time.Instant
import scala.concurrent.Future
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue

/**
  * The run of a query from the editor or a notebook cell. The fakes answer only the queries of
  * these tests, since pages of earlier tests may still send some
  */
class QueryRunTest extends UniTest:
  import FakeServer.afterMillis

  private def submitted(id: String): String = Weaver
    .of[QueryResponse]
    .toJson(QueryResponse(id, ULID.newULID))

  private def info(id: String, status: QueryStatus): String = Weaver
    .of[QueryInfo]
    .toJson(QueryInfo(id, "1", status, StatusCode.OK, createdAt = Instant.now()))

  test("should show only the latest run, whenever the server answers") {
    var asked = Seq.empty[String]
    FakeServer.use {
      // The first query's id comes after the second's
      case FakeCall("submitQuery", body) if body.contains("first") =>
        afterMillis(100).map(_ => submitted("q1"))
      case FakeCall("submitQuery", body) if body.contains("second") =>
        Future.successful(submitted("q2"))
      case FakeCall("getQueryInfo", body) =>
        val id = Seq("q1", "q2").find(body.contains).get
        asked = asked :+ id
        Future.successful(info(id, QueryStatus.FINISHED))
    } {
      var taken = Seq.empty[String]
      val r     = QueryRun(ServerConnection(), "s")
      r.submit("a", "first", QuerySelection.All)(id => taken = taken :+ id)
      r.submit("b", "second", QuerySelection.All)(id => taken = taken :+ id)
      // Longer than a poll, as a finished run isn't asked for again
      afterMillis(QueryRun.PollMillis + 200).map { _ =>
        taken shouldBe Seq("q2")
        asked shouldBe Seq("q2")
        r.run.get.map(x => (x.label, x.queryId, x.status)) shouldBe
          Some(("b", Some("q2"), "finished"))
      }
    }
  }

  test("should stop asking for a run that was cleared") {
    var asked = 0
    FakeServer.use {
      case FakeCall("submitQuery", body) if body.contains("cleared") =>
        Future.successful(submitted("q1"))
      case FakeCall("getQueryInfo", _) =>
        asked += 1
        Future.successful(info("q1", QueryStatus.RUNNING))
    } {
      val r = QueryRun(ServerConnection(), "s")
      r.submit("a", "cleared", QuerySelection.All)(_ => ())
      afterMillis(100)
        .flatMap { _ =>
          r.run.get.map(_.status) shouldBe Some("running")
          r.clear()
          afterMillis(QueryRun.PollMillis + 200)
        }
        .map { _ =>
          asked shouldBe 1
          r.run.get shouldBe None
        }
    }
  }

  test("should keep the result when an earlier answer comes late") {
    var asked = 0
    FakeServer.use {
      case FakeCall("submitQuery", body) if body.contains("late") =>
        Future.successful(submitted("q-late"))
      case FakeCall("getQueryInfo", body) if body.contains("q-late") =>
        asked += 1
        if asked == 1 then
          afterMillis(QueryRun.PollMillis + 300).map(_ => info("q-late", QueryStatus.RUNNING))
        else
          Future.successful(info("q-late", QueryStatus.FINISHED))
    } {
      val r = QueryRun(ServerConnection(), "s")
      r.submit("a", "late", QuerySelection.All)(_ => ())
      afterMillis(2 * QueryRun.PollMillis + 600).map { _ =>
        r.run.get.map(_.status) shouldBe Some("finished")
        asked shouldBe 2
      }
    }
  }

  test("should tell a canceled query from a finished one") {
    def endText(status: QueryStatus): String =
      EditorRun("a", info = Some(Weaver.of[QueryInfo].fromJson(info("q1", status)))).endText
    endText(QueryStatus.CANCELED) shouldBe "Canceled."
    endText(QueryStatus.FINISHED) shouldBe "Done."
  }

  test("should show why a query wasn't taken") {
    FakeServer.use { case FakeCall("submitQuery", _) =>
      // The client would call again after a 5xx
      Future.successful(404)
    } {
      val r = QueryRun(ServerConnection(), "s")
      r.submit("a", "from t", QuerySelection.All)(_ => fail("The server took no query"))
      afterMillis(100).map { _ =>
        r.run.get.map(x => (x.status, x.problems.size)) shouldBe Some(("failed", 1))
      }
    }
  }

end QueryRunTest

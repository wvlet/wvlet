package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.uni.test.UniTest

import java.time.Instant
import scala.collection.mutable

class UnrecordedUsersTest extends UniTest:
  private def eventsOf(user: Option[String], status: QueryStatus): Seq[QueryEvent] = QueryEventType
    .values
    .toSeq
    .filter(_ != QueryEventType.RESUMED)
    .map { t =>
      QueryEvent(
        eventType = t,
        queryId = s"${user}-${status}",
        requestId = "r1",
        sessionId = None,
        profile = None,
        status = status,
        statusCode = StatusCode.OK,
        createdAt = Instant.now(),
        user = user
      )
    }

  test("should drop only what an unrecorded user ran successfully") {
    val passed   = mutable.ListBuffer.empty[QueryEvent]
    val listener = UnrecordedUsers(Set("collector"), e => passed += e)
    def sent(user: Option[String], status: QueryStatus): Boolean =
      passed.clear()
      val events = eventsOf(user, status)
      events.foreach(listener.onEvent)
      passed.isEmpty || {
        // In order and complete, as the job store needs them
        passed.toSeq shouldBe events
        false
      }
    sent(Some("collector"), QueryStatus.FINISHED) shouldBe true
    sent(Some("collector"), QueryStatus.FAILED) shouldBe false
    sent(Some("collector"), QueryStatus.CANCELED) shouldBe false
    sent(Some("alice"), QueryStatus.FINISHED) shouldBe false
    sent(None, QueryStatus.FINISHED) shouldBe false
  }

  test("should pass on the end of a query that goes on after a restart") {
    val passed   = mutable.ListBuffer.empty[QueryEvent]
    val listener = UnrecordedUsers(Set("collector"), e => passed += e)
    val events   = eventsOf(Some("collector"), QueryStatus.FINISHED).filter(
      _.eventType != QueryEventType.CREATED
    )
    val all = events.head.copy(eventType = QueryEventType.RESUMED) +: events
    all.foreach(listener.onEvent)
    passed.toSeq shouldBe all
  }

end UnrecordedUsersTest

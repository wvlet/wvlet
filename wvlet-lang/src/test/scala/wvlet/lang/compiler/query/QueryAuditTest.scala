package wvlet.lang.compiler.query

import wvlet.uni.test.UniTest

class QueryAuditTest extends UniTest:

  test("should format the user and query id as a tag") {
    QueryAudit("alice", "20261214_100000_00001").text shouldBe
      "wvlet:user=alice,wvlet:query_id=20261214_100000_00001"
  }

  test("should keep e-mail style user names readable") {
    QueryAudit("alice@example.com", "q1").text shouldBe
      "wvlet:user=alice@example.com,wvlet:query_id=q1"
  }

  test("should percent-encode commas, equal signs, and percent signs in user names") {
    QueryAudit("a,b=c%d", "q1").text shouldBe "wvlet:user=a%2Cb%3Dc%25d,wvlet:query_id=q1"
  }

  test("should percent-encode spaces, control characters, and non-ASCII characters") {
    QueryAudit("a b\nc", "q1").text shouldBe "wvlet:user=a%20b%0Ac,wvlet:query_id=q1"
    QueryAudit("太郎", "q1").text shouldBe "wvlet:user=%E5%A4%AA%E9%83%8E,wvlet:query_id=q1"
  }

  test("should scope the current audit to a block and restore the outer one") {
    val outer = QueryAudit("alice", "q1")
    val inner = QueryAudit("bob", "q2")
    QueryAudit.current shouldBe None
    QueryAudit.withCurrent(Some(outer)) {
      QueryAudit.current shouldBe Some(outer)
      QueryAudit.withCurrent(Some(inner))(QueryAudit.current shouldBe Some(inner))
      QueryAudit.withCurrent(None)(QueryAudit.current shouldBe None)
      QueryAudit.current shouldBe Some(outer)
    }
    QueryAudit.current shouldBe None
  }

  test("should carry the audit into a task run outside its block") {
    val audit = QueryAudit("alice", "q1")
    val task  = QueryAudit.withCurrent(Some(audit))(QueryAudit.inherit(() => QueryAudit.current))
    QueryAudit.current shouldBe None
    task() shouldBe Some(audit)
    QueryAudit.current shouldBe None
  }

end QueryAuditTest

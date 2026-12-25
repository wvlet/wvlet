package wvlet.lang.connector.snowflake

import wvlet.lang.compiler.query.QueryAudit
import wvlet.uni.test.UniTest

/** Stands in for the driver's statement class, which exposes `setParameter` */
class StubSnowflakeStatement:
  var parameters = Map.empty[String, Object]

  def setParameter(name: String, value: Object): Unit = parameters += name -> value

class SnowflakeQueryTagTest extends UniTest:

  test("should set QUERY_TAG on the statement to the current query's audit") {
    val stmt = StubSnowflakeStatement()
    QueryAudit.withCurrent(Some(QueryAudit("alice,admin", "q1"))) {
      SnowflakeConnector.setQueryTag(stmt)
    }
    stmt.parameters shouldBe Map("QUERY_TAG" -> "wvlet:user=alice%2Cadmin,wvlet:query_id=q1")
  }

  test("should leave statements outside a server query untagged") {
    val stmt = StubSnowflakeStatement()
    SnowflakeConnector.setQueryTag(stmt)
    stmt.parameters shouldBe Map.empty
  }

  test("should not fail a statement whose class has no setParameter") {
    QueryAudit.withCurrent(Some(QueryAudit("alice", "q1"))) {
      SnowflakeConnector.setQueryTag(Object())
    }
  }

end SnowflakeQueryTagTest

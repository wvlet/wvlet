package wvlet.lang.connector.snowflake

import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.DBConnection
import wvlet.uni.test.UniTest

import java.lang.reflect.Proxy
import java.sql.Connection

class SnowflakeSessionTest extends UniTest:

  /** Connects to nothing, and tells which connections are open */
  private class Connector
      extends SnowflakeConnector(SnowflakeConfig("account", "db", "public"), WorkEnv()):
    var opened = List.empty[Connection]
    var closed = List.empty[Connection]

    override protected def connect(): Connection =
      val c = Proxy
        .newProxyInstance(
          classOf[Connection].getClassLoader,
          Array(classOf[Connection]),
          (self, method, _) =>
            if method.getName == "close" then
              closed = self.asInstanceOf[Connection] :: closed
            null
        )
        .asInstanceOf[Connection]
      opened = c :: opened
      c

    def shared: DBConnection = withConnection(identity)

  test("should give each session a connection of its own, which leaves that of statements open") {
    val connector = Connector()
    val shared    = connector.shared.jdbcConnection
    val sessions  = List.fill(2)(connector.withSession(_.jdbcConnection))
    connector.opened.size shouldBe 3
    sessions.exists(_ eq shared) shouldBe false
    connector.closed.exists(_ eq shared) shouldBe false
    connector.closed.size shouldBe 2
    // Statements go on sharing one
    (connector.shared.jdbcConnection eq shared) shouldBe true
    connector.close()
    connector.closed.exists(_ eq shared) shouldBe true
  }

  test("should not connect to close") {
    val connector = Connector()
    connector.close()
    connector.opened shouldBe Nil
  }

end SnowflakeSessionTest

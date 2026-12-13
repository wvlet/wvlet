package wvlet.lang.oltp.pg

import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.util.Properties

/** Drives the front end with the PostgreSQL JDBC driver in its simple-query mode */
class PgJdbcTest extends UniTest:
  Class.forName("org.postgresql.Driver")

  private val accounts = PgTable(
    "accounts",
    Seq(
      PgColumn("id", PgType.Int8),
      PgColumn("email", PgType.Text),
      PgColumn("balance", PgType.Int4),
      PgColumn("rate", PgType.Float8),
      PgColumn("active", PgType.Bool)
    ),
    primaryKey = "id",
    indexes = Seq("email")
  )

  private def withServer[A](auth: PgAuth = PgAuth.Trust)(body: PgServer => A): A =
    val store  = OltpStore.inMemory()
    val server = PgServer.start(
      store,
      PgServerConfig().withPort(0).withTables(Seq(accounts)).withAuth(auth)
    )
    try
      body(server)
    finally
      server.close()
      store.close()

  private def connect(
      server: PgServer,
      user: String = "app",
      password: Option[String] = None
  ): Connection =
    val p = Properties()
    p.setProperty("user", user)
    password.foreach(p.setProperty("password", _))
    p.setProperty("preferQueryMode", "simple")
    p.setProperty("sslmode", "disable")
    DriverManager.getConnection(s"jdbc:postgresql://127.0.0.1:${server.port}/oltp", p)

  private def sqlState(body: => Unit): String = intercept[SQLException](body).getSQLState

  test("should read and write rows through JDBC") {
    withServer() { server =>
      val c = connect(server)
      try
        val ins = c.prepareStatement(
          "insert into accounts (id, email, balance, rate, active) values (?, ?, ?, ?, ?)"
        )
        Seq((1L, "a@x", 10, 0.5, true), (2L, "it's@x", -3, 1e10, false)).foreach {
          (id, email, balance, rate, active) =>
            ins.setLong(1, id)
            ins.setString(2, email)
            ins.setInt(3, balance)
            ins.setDouble(4, rate)
            ins.setBoolean(5, active)
            ins.executeUpdate() shouldBe 1
        }
        val sel = c.prepareStatement("select * from accounts where id = ?")
        sel.setLong(1, 2)
        val rs = sel.executeQuery()
        rs.next() shouldBe true
        rs.getString("email") shouldBe "it's@x"
        rs.getInt("balance") shouldBe -3
        rs.getDouble("rate") shouldBe 1e10
        rs.getBoolean("active") shouldBe false
        rs.getMetaData.getColumnTypeName(1) shouldBe "int8"
        rs.next() shouldBe false

        val byEmail = c.prepareStatement("select id from accounts where email = ?")
        byEmail.setString(1, "a@x")
        val r2 = byEmail.executeQuery()
        r2.next() shouldBe true
        r2.getLong(1) shouldBe 1L

        val upd = c.prepareStatement("update accounts set balance = balance + ? where id = ?")
        upd.setInt(1, 5)
        upd.setLong(2, 1)
        upd.executeUpdate() shouldBe 1
        upd.setLong(2, 99)
        upd.executeUpdate() shouldBe 0

        val st = c.createStatement()
        val r3 = st.executeQuery("select balance, email from accounts where id = 1")
        r3.next() shouldBe true
        r3.getInt(1) shouldBe 15
        st.executeUpdate("delete from accounts where id = 2") shouldBe 1
        val r4 = st.executeQuery("select id from accounts")
        r4.next() shouldBe true
        r4.getLong(1) shouldBe 1L
        r4.next() shouldBe false
      finally
        c.close()
      end try
    }
  }

  test("should map JDBC transactions to OLTP transactions") {
    withServer() { server =>
      val a = connect(server)
      val b = connect(server)
      try
        a.createStatement().executeUpdate("insert into accounts (id, balance) values (1, 0)")
        a.setAutoCommit(false)
        b.setAutoCommit(false)
        a.createStatement().executeUpdate("update accounts set balance = balance + 1 where id = 1")
        b.createStatement().executeUpdate("update accounts set balance = balance + 1 where id = 1")
        a.commit()
        sqlState(b.commit()) shouldBe "40001"

        // Retry as a client would
        b.createStatement().executeUpdate("update accounts set balance = balance + 1 where id = 1")
        b.commit()
        val rs = b.createStatement().executeQuery("select balance from accounts where id = 1")
        rs.next() shouldBe true
        rs.getInt(1) shouldBe 2
        b.commit()

        a.createStatement().executeUpdate("insert into accounts (id) values (7)")
        a.rollback()
        val gone = a.createStatement().executeQuery("select * from accounts where id = 7")
        gone.next() shouldBe false
      finally
        a.close()
        b.close()
    }
  }

  test("should report errors with PostgreSQL's SQLSTATEs") {
    withServer() { server =>
      val c = connect(server)
      try
        val st = c.createStatement()
        st.executeUpdate("insert into accounts (id) values (1)")
        sqlState(st.executeUpdate("insert into accounts (id) values (1)")) shouldBe "23505"
        sqlState(st.executeUpdate("insert into accounts (email) values ('x')")) shouldBe "23502"
        sqlState(st.executeQuery("select * from accounts where balance = 1")) shouldBe "0A000"
        sqlState(
          st.executeQuery("select * from accounts a join accounts b on a.id = b.id")
        ) shouldBe "0A000"
        sqlState(st.executeQuery("select * from nope")) shouldBe "42P01"
        sqlState(st.executeUpdate("insert into accounts (id, balance) values (2, 'x')")) shouldBe
          "22P02"
        // The session still works
        val rs = st.executeQuery("select 1")
        rs.next() shouldBe true
        rs.getInt(1) shouldBe 1
      finally
        c.close()
    }
  }

  test("should log in with cleartext and md5 passwords") {
    val passwords = Map("alice" -> "s3cret").get
    for auth <- Seq(PgAuth.Cleartext(passwords), PgAuth.Md5(passwords)) do
      withServer(auth) { server =>
        connect(server, "alice", Some("s3cret")).close()
        sqlState(connect(server, "alice", Some("wrong"))) shouldBe "28P01"
      }
  }

end PgJdbcTest

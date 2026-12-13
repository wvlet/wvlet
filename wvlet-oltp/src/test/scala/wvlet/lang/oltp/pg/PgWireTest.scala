package wvlet.lang.oltp.pg

import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.Socket
import java.nio.charset.StandardCharsets.UTF_8

/** A bare protocol client, so the wire tests also run on Scala Native, which has no JDBC */
class RawPgClient(port: Int) extends AutoCloseable:
  private val socket = Socket("127.0.0.1", port)
  private val in     = DataInputStream(socket.getInputStream)
  private val out    = DataOutputStream(socket.getOutputStream)

  def sslRequest(): Char =
    out.writeInt(8)
    out.writeInt(80877103)
    out.flush()
    in.readByte().toChar

  def startup(user: String): Unit =
    val body = java.io.ByteArrayOutputStream()
    Seq("user" -> user, "database" -> "test").foreach { (k, v) =>
      body.write(k.getBytes(UTF_8))
      body.write(0)
      body.write(v.getBytes(UTF_8))
      body.write(0)
    }
    body.write(0)
    out.writeInt(8 + body.size())
    out.writeInt(196608)
    out.write(body.toByteArray)
    out.flush()

  def send(tag: Char, body: Array[Byte]): Unit =
    out.writeByte(tag)
    out.writeInt(4 + body.length)
    // Scala Native's socket stream fails on an empty write
    if body.nonEmpty then
      out.write(body)
    out.flush()

  def password(p: String): Unit = send('p', p.getBytes(UTF_8) :+ 0.toByte)

  private def cstr(s: String): Array[Byte] = s.getBytes(UTF_8) :+ 0.toByte
  private def int16(n: Int): Array[Byte]   = Array((n >>> 8).toByte, n.toByte)
  private def int32(n: Int): Array[Byte]   = Array(
    (n >>> 24).toByte,
    (n >>> 16).toByte,
    (n >>> 8).toByte,
    n.toByte
  )

  def parse(name: String, sql: String, oids: Seq[Int] = Nil): Unit = send(
    'P',
    cstr(name) ++ cstr(sql) ++ int16(oids.size) ++ oids.flatMap(int32)
  )

  /** Binds values (null for NULL) with one format code per value, and the result formats */
  def bind(
      portal: String,
      statement: String,
      values: Seq[Array[Byte]],
      paramFormats: Seq[Int] = Nil,
      resultFormats: Seq[Int] = Nil
  ): Unit = send(
    'B',
    cstr(portal) ++ cstr(statement) ++ int16(paramFormats.size) ++ paramFormats.flatMap(int16) ++
      int16(values.size) ++
      values.flatMap(v =>
        if v == null then
          int32(-1)
        else
          int32(v.length) ++ v
      ) ++ int16(resultFormats.size) ++ resultFormats.flatMap(int16)
  )

  def describe(kind: Char, name: String): Unit        = send('D', Array(kind.toByte) ++ cstr(name))
  def execute(portal: String, maxRows: Int = 0): Unit = send('E', cstr(portal) ++ int32(maxRows))
  def sync(): Seq[(Char, Array[Byte])]                =
    send('S', Array.emptyByteArray)
    untilReady()

  def readMessage(): (Char, Array[Byte]) =
    val tag = in.readByte().toChar
    val len = in.readInt()
    val b   = new Array[Byte](len - 4)
    in.readFully(b)
    (tag, b)

  /** Messages up to and including ReadyForQuery, or up to a fatal error */
  def untilReady(): Seq[(Char, Array[Byte])] =
    val out  = Seq.newBuilder[(Char, Array[Byte])]
    var done = false
    while !done do
      val m = readMessage()
      out += m
      done = m._1 == 'Z' || (m._1 == 'E' && RawPgClient.fields(m._2)('S') == "FATAL")
    out.result()

  def query(sql: String): Seq[(Char, Array[Byte])] =
    send('Q', sql.getBytes(UTF_8) :+ 0.toByte)
    untilReady()

  override def close(): Unit = socket.close()

end RawPgClient

object RawPgClient:
  /** The fields of an ErrorResponse or NoticeResponse */
  def fields(body: Array[Byte]): Map[Char, String] =
    val out = Map.newBuilder[Char, String]
    val m   = PgBuffer(body)
    var tag = m.bytes(1)(0)
    while tag != 0 do
      out += tag.toChar -> m.cstring()
      tag = m.bytes(1)(0)
    out.result()

  def rows(msgs: Seq[(Char, Array[Byte])]): Seq[Seq[String]] = msgs.collect { case ('D', body) =>
    val b = PgBuffer(body)
    (0 until b.int16()).map { _ =>
      val n = b.int32()
      if n < 0 then
        null
      else
        String(b.bytes(n), UTF_8)
    }
  }

  def tags(msgs: Seq[(Char, Array[Byte])]): Seq[String] = msgs.collect { case ('C', body) =>
    PgBuffer(body).cstring()
  }

  def errors(msgs: Seq[(Char, Array[Byte])]): Seq[String] = msgs.collect { case ('E', body) =>
    fields(body)('C')
  }

  def status(msgs: Seq[(Char, Array[Byte])]): Char = msgs.last._2(0).toChar

end RawPgClient

class PgWireTest extends UniTest:
  import RawPgClient.*

  private val items = PgTable(
    "items",
    Seq(PgColumn("id", PgType.Int8), PgColumn("name", PgType.Text), PgColumn("qty", PgType.Int4)),
    primaryKey = Seq("id"),
    indexes = Seq("name")
  )

  private val stock = PgTable(
    "stock",
    Seq(PgColumn("w_id", PgType.Int4), PgColumn("item", PgType.Text), PgColumn("qty", PgType.Int4)),
    primaryKey = Seq("w_id", "item")
  )

  private def withServer[A](auth: PgAuth = PgAuth.Trust)(body: PgServer => A): A =
    val store  = OltpStore.inMemory()
    val server = PgServer.start(
      store,
      PgServerConfig().withPort(0).withTables(Seq(items, stock)).withAuth(auth)
    )
    try
      body(server)
    finally
      server.close()
      store.close()

  private def connect(server: PgServer, user: String = "u"): RawPgClient =
    val c = RawPgClient(server.port)
    c.startup(user)
    val msgs = c.untilReady()
    msgs
      .collect { case ('S', b) =>
        val p = PgBuffer(b)
        p.cstring() -> p.cstring()
      }
      .toMap
      .get("client_encoding") shouldBe Some("UTF8")
    status(msgs) shouldBe 'I'
    c

  test("should refuse SSL and accept a plain startup") {
    withServer() { server =>
      val c = RawPgClient(server.port)
      try
        c.sslRequest() shouldBe 'N'
        c.startup("u")
        status(c.untilReady()) shouldBe 'I'
      finally
        c.close()
    }
  }

  test("should run simple queries in implicit transactions") {
    withServer() { server =>
      val c = connect(server)
      try
        tags(
          c.query(
            "insert into items values (1, 'a', 3), (2, 'b', 4); update items set qty = qty * 10 where id = 2"
          )
        ) shouldBe Seq("INSERT 0 2", "UPDATE 1")
        rows(c.query("select id, qty from items where name = 'b'")) shouldBe Seq(Seq("2", "40"))
        // The duplicate fails the whole query string, so its first insert is rolled back too
        val dup = c.query(
          "insert into items values (3, 'c', 1); insert into items values (1, 'x', 1)"
        )
        errors(dup) shouldBe Seq("23505")
        status(dup) shouldBe 'I'
        rows(c.query("select * from items where id = 3")) shouldBe Nil
        rows(c.query("select * from items")) shouldBe Seq(Seq("1", "a", "3"), Seq("2", "b", "40"))
        c.query(" ;  ").map(_._1) shouldBe Seq('I', 'Z')
      finally
        c.close()
    }
  }

  test("should serve a table keyed by several columns") {
    withServer() { server =>
      val c = connect(server)
      try
        tags(
          c.query(
            "insert into stock values (1, 'ab', 1), (1, 'a', 2), (2, 'a', 3); " +
              "update stock set qty = qty + 10 where w_id = 1 and item = 'a'; " +
              "delete from stock where item = 'a' and w_id = 2"
          )
        ) shouldBe Seq("INSERT 0 3", "UPDATE 1", "DELETE 1")
        rows(c.query("select qty from stock where w_id = 1 and item = 'a'")) shouldBe Seq(Seq("12"))
        rows(c.query("select * from stock")) shouldBe Seq(Seq("1", "a", "12"), Seq("1", "ab", "1"))
        errors(c.query("insert into stock values (1, 'a', 0)")) shouldBe Seq("23505")
        errors(c.query("insert into stock (w_id, qty) values (3, 0)")) shouldBe Seq("23502")
      finally
        c.close()
    }
  }

  test("should keep a transaction block until COMMIT or ROLLBACK") {
    withServer() { server =>
      val c = connect(server)
      try
        status(c.query("BEGIN")) shouldBe 'T'
        status(c.query("insert into items values (5, 'e', 1)")) shouldBe 'T'
        val bad = c.query("select * from missing")
        errors(bad) shouldBe Seq("42P01")
        status(bad) shouldBe 'E'
        errors(c.query("select 1")) shouldBe Seq("25P02")
        val end = c.query("COMMIT")
        tags(end) shouldBe Seq("ROLLBACK")
        status(end) shouldBe 'I'
        rows(c.query("select * from items where id = 5")) shouldBe Nil
        tags(c.query("begin; insert into items values (6, 'f', 1); commit")) shouldBe
          Seq("BEGIN", "INSERT 0 1", "COMMIT")
        rows(c.query("select name from items where id = 6")) shouldBe Seq(Seq("f"))
      finally
        c.close()
    }
  }

  test("should report a conflicting commit as 40001") {
    withServer() { server =>
      val a = connect(server)
      val b = connect(server)
      try
        a.query("insert into items values (1, 'a', 0)")
        a.query("begin")
        b.query("begin")
        a.query("update items set qty = qty + 1 where id = 1")
        b.query("update items set qty = qty + 1 where id = 1")
        tags(a.query("commit")) shouldBe Seq("COMMIT")
        val lost = b.query("commit")
        errors(lost) shouldBe Seq("40001")
        status(lost) shouldBe 'I'
        rows(b.query("select qty from items where id = 1")) shouldBe Seq(Seq("1"))
      finally
        a.close()
        b.close()
    }
  }

  private def text(s: String): Array[Byte] = s.getBytes(UTF_8)

  private def long8(n: Long): Array[Byte] = Array.tabulate(8)(i => (n >>> (56 - 8 * i)).toByte)

  test("should run statements through the extended protocol") {
    withServer() { server =>
      val c = connect(server)
      try
        c.parse("ins", "insert into items values ($1, $2, $3)")
        c.describe('S', "ins")
        c.bind("", "ins", Seq(text("1"), text("a"), text("5")))
        c.execute("")
        c.bind("", "ins", Seq(text("2"), null, text("6")))
        c.execute("")
        val msgs = c.sync()
        msgs.map(_._1) shouldBe Seq('1', 't', 'n', '2', 'C', '2', 'C', 'Z')
        msgs.collect { case ('t', b) =>
          val p = PgBuffer(b)
          Seq.fill(p.int16())(p.int32())
        } shouldBe Seq(Seq(20, 25, 23))
        tags(msgs) shouldBe Seq("INSERT 0 1", "INSERT 0 1")
        status(msgs) shouldBe 'I'

        // A binary bigint parameter, and binary results
        c.parse("", "select qty, name from items where id = $1", Seq(20))
        c.bind("", "", Seq(long8(1)), paramFormats = Seq(1), resultFormats = Seq(1))
        c.describe('P', "")
        c.execute("")
        val sel = c.sync()
        sel.map(_._1) shouldBe Seq('1', '2', 'T', 'D', 'C', 'Z')
        val row = sel.collect { case ('D', b) =>
          val p = PgBuffer(b)
          Seq.fill(p.int16())(p.bytes(p.int32()).toSeq)
        }
        row shouldBe Seq(Seq(Seq[Byte](0, 0, 0, 5), "a".getBytes(UTF_8).toSeq))
        tags(sel) shouldBe Seq("SELECT 1")

        // A NULL key matches no row
        c.parse("", "select * from items where id = $1")
        c.bind("", "", Seq(null))
        c.execute("")
        rows(c.sync()) shouldBe Nil
      finally
        c.close()
      end try
    }
  }

  test("should fetch rows in batches from a suspended portal") {
    withServer() { server =>
      val c = connect(server)
      try
        c.query("insert into items values (1, 'a', 1), (2, 'b', 2), (3, 'c', 3)")
        status(c.query("begin")) shouldBe 'T'
        c.parse("", "select id from items")
        c.bind("p1", "", Nil)
        c.execute("p1", 2)
        c.execute("p1", 2)
        val msgs = c.sync()
        rows(msgs) shouldBe Seq(Seq("1"), Seq("2"), Seq("3"))
        msgs.map(_._1).filter(t => t == 's' || t == 'C') shouldBe Seq('s', 'C')
        tags(msgs) shouldBe Seq("SELECT 1")
        status(msgs) shouldBe 'T'
        c.bind("p1", "", Nil)
        errors(c.sync()) shouldBe Seq("42P03")
        status(c.query("rollback")) shouldBe 'I'
      finally
        c.close()
    }
  }

  test("should skip to Sync after an extended-protocol error") {
    withServer() { server =>
      val c = connect(server)
      try
        c.parse("", "select * from missing")
        c.bind("", "", Nil)
        c.execute("")
        val msgs = c.sync()
        msgs.map(_._1) shouldBe Seq('E', 'Z')
        errors(msgs) shouldBe Seq("42P01")
        c.parse("", "select 1; select 2")
        errors(c.sync()) shouldBe Seq("42601")
        c.bind("", "nope", Nil)
        errors(c.sync()) shouldBe Seq("26000")
        c.sync().map(_._1) shouldBe Seq('Z')
        rows(c.query("select 1")) shouldBe Seq(Seq("1"))
      finally
        c.close()
    }
  }

  test("should check md5 passwords") {
    withServer(PgAuth.Md5(Map("alice" -> "secret").get)) { server =>
      def login(user: String, password: String): Seq[(Char, Array[Byte])] =
        val c = RawPgClient(server.port)
        try
          c.startup(user)
          val (tag, body) = c.readMessage()
          tag shouldBe 'R'
          PgBuffer(body).int32() shouldBe 5
          c.password(Md5.password(user, password, body.drop(4)))
          c.untilReady()
        finally
          c.close()
      status(login("alice", "secret")) shouldBe 'I'
      errors(login("alice", "wrong")) shouldBe Seq("28P01")
      errors(login("bob", "secret")) shouldBe Seq("28P01")
    }
  }

  test("should refuse connections beyond the limit with 53300") {
    val store  = OltpStore.inMemory()
    val server = PgServer.start(store, PgServerConfig().withPort(0).withMaxConnections(1))
    try
      val first = connect(server)
      val extra = RawPgClient(server.port)
      try
        extra.startup("u")
        errors(extra.untilReady()) shouldBe Seq("53300")
        rows(first.query("select 1")) shouldBe Seq(Seq("1"))
      finally
        first.close()
        extra.close()
    finally
      server.close()
      store.close()
  }

  test("should keep serving while the GC runs and sessions wait for input") {
    withServer() { server =>
      val idle = connect(server)
      val c    = connect(server)
      try
        (1 to 3).foreach { i =>
          System.gc()
          tags(c.query(s"insert into items values (${100 + i}, 'g', ${i})")) shouldBe
            Seq("INSERT 0 1")
        }
        rows(idle.query("select qty from items where name = 'g'")) shouldBe
          Seq(Seq("1"), Seq("2"), Seq("3"))
      finally
        idle.close()
        c.close()
    }
  }

end PgWireTest

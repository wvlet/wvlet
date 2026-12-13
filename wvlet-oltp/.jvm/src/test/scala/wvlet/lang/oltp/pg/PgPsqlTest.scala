package wvlet.lang.oltp.pg

import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import java.util.concurrent.TimeUnit

/** Drives the front end with psql when it is installed */
class PgPsqlTest extends UniTest:
  private val psql: Option[String] = sys
    .env
    .getOrElse("PATH", "")
    .split(java.io.File.pathSeparator)
    .map(d => java.io.File(d, "psql"))
    .find(_.canExecute)
    .map(_.getPath)

  private def run(port: Int, sql: String): (Int, String) =
    val pb = ProcessBuilder(
      psql.get,
      "-h",
      "127.0.0.1",
      "-p",
      port.toString,
      "-U",
      "agent",
      "-d",
      "oltp",
      "-X",
      "-A",
      "-t",
      "-v",
      "ON_ERROR_STOP=1",
      "-c",
      sql
    ).redirectErrorStream(true)
    pb.environment().put("PGSSLMODE", "prefer")
    pb.environment().put("PGPASSWORD", "pw")
    val p   = pb.start()
    val out = String(p.getInputStream.readAllBytes(), "UTF-8")
    p.waitFor(30, TimeUnit.SECONDS)
    (p.exitValue(), out.trim)

  test("should run psql commands") {
    if psql.isEmpty then
      skip("psql is not installed")
    val store = OltpStore.inMemory()
    val table = PgTable(
      "notes",
      Seq(PgColumn("id", PgType.Int4), PgColumn("body", PgType.Text)),
      primaryKey = Seq("id")
    )
    val server = PgServer.start(
      store,
      PgServerConfig()
        .withPort(0)
        .withTables(Seq(table))
        .withAuth(PgAuth.Md5(Map("agent" -> "pw").get))
    )
    try
      run(server.port, "insert into notes values (1, 'hello'), (2, 'world')") shouldBe
        (0, "INSERT 0 2")
      run(server.port, "select body from notes where id = 2") shouldBe (0, "world")
      run(server.port, "begin; update notes set body = 'bye' where id = 1; commit")._1 shouldBe 0
      run(server.port, "select id, body from notes") shouldBe (0, "1|bye\n2|world")
      val (code, err) = run(server.port, "select * from notes where body = 'x'")
      code shouldNotBe 0
      err shouldContain "not supported"
    finally
      server.close()
      store.close()
  }

end PgPsqlTest

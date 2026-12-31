package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** The run store contract on JSON files, plus records of older versions */
class FlowRunRegistryTest extends FlowRunStoreSuite:

  override protected def withStorage(body: (() => FlowRunStore) => Unit): Unit =
    val dir = Files.createTempDirectory("wv-flow-store-file")
    body(() => FlowRunRegistry(dir))

  // Files can't be claimed atomically across processes
  override protected def claimsAcrossStores: Boolean = false

  test("read file records written before stage timings were recorded") {
    val dir = Files.createTempDirectory("wv-flow-store-old-json")
    Files.writeString(
      dir.resolve("old1.json"),
      """{"runId":"old1","flowName":"FlowA","state":"success","startedAtMillis":100,"finishedAtMillis":200,"stages":[{"name":"src","state":"success","attempts":1,"table":"t"}]}"""
    )
    val store = FlowRunRegistry(dir)
    val old   = store.get("old1").getOrElse(fail("old1 not found"))
    old.stages.map(_.name) shouldBe List("src")
    old.stages.head.startedAtMillis shouldBe None
    old.stages.head.finishedAtMillis shouldBe None
    old.stages.head.rows shouldBe None
    old.project shouldBe None
    old.revision shouldBe None
    old.owner shouldBe None
  }

  test("fail a change of a run whose file can't be read, as it isn't a deleted run") {
    val dir   = Files.createTempDirectory("wv-flow-store-unreadable")
    val store = FlowRunRegistry(dir)
    val run   = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(owner = Some("a"))
    store.start(run, seen = None) shouldBe true
    Files.writeString(dir.resolve("run1.json"), "{")
    intercept[Exception](store.save(run))
    intercept[Exception](store.refreshLease("run1", run.owner, 1000L))
    Files.readString(dir.resolve("run1.json")) shouldBe "{"
  }

end FlowRunRegistryTest

/** The run store contract on SQLite, plus migrations of older databases */
class SQLiteFlowRunStoreTest extends FlowRunStoreSuite:

  override protected def withStorage(body: (() => FlowRunStore) => Unit): Unit =
    val dir = Files.createTempDirectory("wv-flow-store-sqlite")
    body(() => SQLiteFlowRunStore(dir.resolve("registry.db")))

  test("keep the stored run when a fatal error ends its save") {
    val dbPath = Files.createTempDirectory("wv-flow-store-fatal").resolve("registry.db")
    val store  = SQLiteFlowRunStore(dbPath)
    val db     = java.sql.DriverManager.getConnection(s"jdbc:sqlite:${dbPath}")
    // Fails after a save deleted the run's stages
    val failing =
      new SqlFlowRunStore:
        override protected val conn: java.sql.Connection = java
          .lang
          .reflect
          .Proxy
          .newProxyInstance(
            getClass.getClassLoader,
            Array(classOf[java.sql.Connection]),
            (_, method, args) =>
              if args != null && args.headOption.exists(_.toString.startsWith("insert into stages"))
              then
                throw LinkageError("planted")
              method.invoke(db, Option(args).toList.flatten*)
          )
          .asInstanceOf[java.sql.Connection]
        override protected def lock(key: String): Unit = ()
    try
      val run = record("r1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(stages =
        List(StageRunRecord("a", "running", 1), StageRunRecord("b", "queued", 0))
      )
      store.save(run) shouldBe true
      intercept[LinkageError](failing.save(run))
      store.get("r1").get.stages.map(_.name) shouldBe List("a", "b")
    finally
      failing.close()
      store.close()
  }

  test("migrate a SQLite stages table created before the sensor-liveness and timing columns") {
    val dir    = Files.createTempDirectory("wv-flow-store-migrate-stages")
    val dbPath = dir.resolve("registry.db")
    // Create a database whose stages table predates the waiting_since / last_poll_at columns
    val conn = java.sql.DriverManager.getConnection(s"jdbc:sqlite:${dbPath}")
    try
      val stmt = conn.createStatement()
      stmt.execute("""create table runs(
          |  run_id           text primary key,
          |  flow_name        text not null,
          |  state            text not null,
          |  started_at       integer not null,
          |  finished_at      integer,
          |  cancel_requested integer not null default 0,
          |  lease_expires_at integer,
          |  args             text,
          |  run_time         integer
          |)""".stripMargin)
      stmt.execute("""create table stages(
          |  run_id     text not null,
          |  ordinal    integer not null,
          |  name       text not null,
          |  state      text not null,
          |  attempts   integer not null,
          |  error      text,
          |  table_name text,
          |  primary key(run_id, ordinal)
          |)""".stripMargin)
      stmt.execute(
        "insert into runs(run_id, flow_name, state, started_at) values('old1', 'FlowA', 'success', 100)"
      )
      stmt.execute(
        "insert into stages(run_id, ordinal, name, state, attempts) values('old1', 0, 'src', 'success', 1)"
      )
      stmt.close()
    finally
      conn.close()
    end try

    val store = SQLiteFlowRunStore(dbPath)
    try
      val old = store.get("old1").getOrElse(fail("old1 not found after migration"))
      old.stages.head.waitingSinceMillis shouldBe None
      old.stages.head.startedAtMillis shouldBe None
      old.stages.head.rows shouldBe None
      // New records persist the added stage columns
      store.save(
        record("new1", "FlowA", FlowRunRecord.STATE_RUNNING, 200L).copy(stages =
          List(
            StageRunRecord(
              "gate",
              "running",
              1,
              waitingSinceMillis = Some(250L),
              startedAtMillis = Some(240L),
              rows = Some(7L)
            )
          )
        )
      )
      val gate = store.get("new1").get.stages.head
      gate.waitingSinceMillis shouldBe Some(250L)
      gate.startedAtMillis shouldBe Some(240L)
      gate.rows shouldBe Some(7L)
    finally
      store.close()
  }

  test("migrate a SQLite database created before the args and run_time columns") {
    val dir    = Files.createTempDirectory("wv-flow-store-migrate")
    val dbPath = dir.resolve("registry.db")
    // Create a database with the pre-args schema and one row
    val conn = java.sql.DriverManager.getConnection(s"jdbc:sqlite:${dbPath}")
    try
      val stmt = conn.createStatement()
      stmt.execute("""create table runs(
          |  run_id           text primary key,
          |  flow_name        text not null,
          |  state            text not null,
          |  started_at       integer not null,
          |  finished_at      integer,
          |  cancel_requested integer not null default 0,
          |  lease_expires_at integer
          |)""".stripMargin)
      stmt.execute(
        "insert into runs(run_id, flow_name, state, started_at) values('old1', 'FlowA', 'success', 100)"
      )
      stmt.close()
    finally
      conn.close()

    val store = SQLiteFlowRunStore(dbPath)
    try
      val old = store.get("old1").getOrElse(fail("old1 not found after migration"))
      old.args shouldBe Map.empty
      old.runTimeMillis shouldBe None
      old.project shouldBe None
      old.revision shouldBe None
      old.owner shouldBe None
      // An execution can take over a run recorded without an owner
      store.start(old.copy(owner = Some("exec1")), seen = Some(old)) shouldBe true
      store.save(old) shouldBe false
      // New records persist the added columns
      store.save(
        record("new1", "FlowA", FlowRunRecord.STATE_SUCCESS, 200L).copy(
          args = Map("segment" -> "'a'"),
          runTimeMillis = Some(999L)
        )
      )
      store.get("new1").get.args shouldBe Map("segment" -> "'a'")
      store.get("new1").get.runTimeMillis shouldBe Some(999L)
    finally
      store.close()
  }

end SQLiteFlowRunStoreTest

class FlowRunStoreTest extends UniTest:

  test("create stores via the factory") {
    val dir = Files.createTempDirectory("wv-flow-store-factory")
    // A .wv file makes the folder a wvlet workspace, so targetFolder stays under this temp dir
    Files.writeString(dir.resolve("dummy.wv"), "")
    val workEnv = WorkEnv(dir.toString)
    val file    = FlowRunStore.ofType(FlowRunStore.STORE_TYPE_FILE, workEnv)
    file.close()
    file.getClass shouldBe classOf[FlowRunRegistry]
    val sqlite = FlowRunStore.ofType(FlowRunStore.STORE_TYPE_SQLITE, workEnv)
    sqlite.close()
    sqlite.getClass shouldBe classOf[SQLiteFlowRunStore]
    val e = intercept[WvletLangException] {
      FlowRunStore.ofType("bogus", workEnv)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end FlowRunStoreTest

package wvlet.lang.runner

import io.zonky.test.db.postgres.embedded.EmbeddedPostgres

import scala.util.control.NonFatal

/**
  * The run store contract on PostgreSQL, plus migrations of older databases, running against an
  * in-process embedded PostgreSQL server (no Docker required; real binaries resolved as test
  * dependencies). Set WVLET_TEST_PG_URL (+ _USER/_PASSWORD) to run against an external server
  * instead. Auto-skips when the embedded server cannot start in this environment
  */
class PostgresFlowRunStoreTest extends FlowRunStoreSuite:

  private lazy val embedded: Option[EmbeddedPostgres] =
    try
      Some(EmbeddedPostgres.builder().start())
    catch
      case NonFatal(e) =>
        warn(s"Embedded PostgreSQL is not available: ${e.getMessage}")
        None

  override def afterAll: Unit = embedded.foreach(_.close())

  private def newStore(): Option[PostgresFlowRunStore] =
    sys.env.get("WVLET_TEST_PG_URL") match
      case Some(url) =>
        Some(
          PostgresFlowRunStore(
            url,
            sys.env.getOrElse("WVLET_TEST_PG_USER", "postgres"),
            sys.env.getOrElse("WVLET_TEST_PG_PASSWORD", "")
          )
        )
      case None =>
        embedded.map(pg =>
          PostgresFlowRunStore(pg.getJdbcUrl("postgres", "postgres"), "postgres", "")
        )

  /** Run the body over a clean database, skipping when PostgreSQL is absent */
  override protected def withStorage(body: (() => FlowRunStore) => Unit): Unit =
    newStore() match
      case None =>
        ignore("PostgreSQL is not available in this environment")
      case Some(store) =>
        try
          // The store constructor ensured the tables exist; empty them for test isolation
          store.list().foreach(r => store.delete(r.runId))
        finally store.close()
        body(() => newStore().get)

  test("add the project columns to a runs table created before them") {
    embedded match
      case None =>
        ignore("Embedded PostgreSQL is not available in this environment")
      case Some(pg) =>
        val url = pg.getJdbcUrl("postgres", "postgres")
        withStore(_.save(record("old1", "daily", FlowRunRecord.STATE_SUCCESS, 100L)))
        // Back to the runs table of older versions
        val conn = java.sql.DriverManager.getConnection(url, "postgres", "")
        try
          val stmt = conn.createStatement()
          stmt.execute("alter table runs drop column project, drop column revision")
          stmt.close()
        finally
          conn.close()
        val store = PostgresFlowRunStore(url, "postgres", "")
        try
          store.get("old1").map(r => (r.project, r.revision)) shouldBe Some((None, None))
          store.save(
            record("new1", "daily", FlowRunRecord.STATE_SUCCESS, 200L).copy(
              project = Some("sales"),
              revision = Some(1)
            )
          )
          store.get("new1").map(r => (r.project, r.revision)) shouldBe
            Some((Some("sales"), Some(1)))
        finally
          store.close()
  }

  test("migrate a stages table created before the stage timing columns") {
    embedded match
      case None =>
        ignore("Embedded PostgreSQL is not available in this environment")
      case Some(pg) =>
        val url = pg.getJdbcUrl("postgres", "postgres")
        // Recreate the tables with the schema of older versions
        val conn = java.sql.DriverManager.getConnection(url, "postgres", "")
        try
          val stmt = conn.createStatement()
          stmt.execute("drop table if exists stages")
          stmt.execute("""create table stages(
              |  run_id        text not null,
              |  ordinal       integer not null,
              |  name          text not null,
              |  state         text not null,
              |  attempts      integer not null,
              |  error         text,
              |  table_name    text,
              |  waiting_since bigint,
              |  last_poll_at  bigint,
              |  primary key(run_id, ordinal)
              |)""".stripMargin)
          stmt.execute("delete from runs")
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
        val store = PostgresFlowRunStore(url, "postgres", "")
        try
          val old = store.get("old1").getOrElse(fail("old1 not found after migration"))
          old.stages.head.startedAtMillis shouldBe None
          old.stages.head.rows shouldBe None
          store.save(
            record("new1", "FlowA", FlowRunRecord.STATE_SUCCESS, 200L).copy(stages =
              List(
                StageRunRecord("src", "success", 1, finishedAtMillis = Some(260L), rows = Some(3L))
              )
            )
          )
          store.get("new1").get.stages.head.finishedAtMillis shouldBe Some(260L)
          store.get("new1").get.stages.head.rows shouldBe Some(3L)
          store.list().foreach(r => store.delete(r.runId))
        finally
          store.close()
        end try
  }

  test("open a migrated database with a role that does not own the tables") {
    withStore { store =>
      embedded match
        case None =>
          ignore("Embedded PostgreSQL is not available in this environment")
        case Some(pg) =>
          val url  = pg.getJdbcUrl("postgres", "postgres")
          val conn = java.sql.DriverManager.getConnection(url, "postgres", "")
          try
            val stmt = conn.createStatement()
            stmt.execute("create role wv_writer login")
            stmt.execute("grant usage, create on schema public to wv_writer")
            stmt.execute("grant select, insert, update, delete on runs, stages to wv_writer")
            stmt.close()
          finally
            conn.close()
          val writer = PostgresFlowRunStore(url, "wv_writer", "")
          try
            writer.save(record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L))
            store.get("run1").isDefined shouldBe true
          finally
            writer.close()
    }
  }

  test("go on after the database closed the connection") {
    embedded match
      case None =>
        ignore("Embedded PostgreSQL is not available in this environment")
      case Some(pg) =>
        val url                           = pg.getJdbcUrl("postgres", "postgres")
        def closeOtherConnections(): Unit =
          val conn = java.sql.DriverManager.getConnection(url, "postgres", "")
          try
            val stmt = conn.createStatement()
            stmt.execute(
              "select pg_terminate_backend(pid) from pg_stat_activity where pid <> pg_backend_pid() and datname = current_database()"
            )
            stmt.close()
          finally
            conn.close()
        withStore { store =>
          store.save(record("lost1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L)) shouldBe true
          closeOtherConnections()
          store.save(record("lost2", "FlowA", FlowRunRecord.STATE_SUCCESS, 200L)) shouldBe true
          closeOtherConnections()
          store.list().map(_.runId) shouldBe List("lost2", "lost1")
          closeOtherConnections()
          store.requestCancel("lost2")
          store.cancelRequested("lost2") shouldBe true
          // A closed store stays closed
          store.close()
          intercept[java.sql.SQLException](store.list())
        }
  }

end PostgresFlowRunStoreTest

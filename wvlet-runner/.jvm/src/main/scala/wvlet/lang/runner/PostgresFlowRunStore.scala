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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode

import java.sql.Connection
import java.sql.DriverManager
import java.util.Properties
import scala.util.Using
import scala.util.control.NonFatal

/**
  * A PostgreSQL-backed flow run store, sharing run records across machines: flow-level
  * `concurrency:` limits, scheduler catch-up, and the web UI observe runs recorded by any process
  * pointing at the same database.
  *
  * The schema mirrors [[SQLiteFlowRunStore]] (`runs` + `stages` with a JSON `args` column). Unlike
  * SQLite, PostgreSQL does not serialize writers, so a write takes a transaction-scoped advisory
  * lock keyed on the run, and [[claimRunSlot]] one keyed on the flow name, before it reads what it
  * depends on — two concurrent claims of the same flow, or two saves of the same run, are evaluated
  * one after the other, on any number of hosts
  */
class PostgresFlowRunStore(jdbcUrl: String, user: String, password: String) extends SqlFlowRunStore:

  private var current: Connection = connect()
  private var closed              = false

  override protected def conn: Connection = current

  private def connect(): Connection =
    val props = Properties()
    props.setProperty("user", user)
    props.setProperty("password", password)
    DriverManager.getConnection(jdbcUrl, props)

  // The database may restart, and a proxy may close an idle connection. No transaction is open here
  override protected def ensureConnected(): Unit =
    if !closed && !current.isValid(PostgresFlowRunStore.ValidationTimeoutSec) then
      warn("The connection of the flow run store is lost. Connecting again")
      val next = connect()
      try
        current.close()
      catch
        case NonFatal(e) =>
          debug(e)
      current = next

  try
    inTransaction {
      // `create table if not exists` fails when two processes create the same table
      lock("schema")
      createTables()
    }
  catch
    case NonFatal(e) =>
      current.close()
      throw e

  override def close(): Unit = synchronized {
    closed = true
    super.close()
  }

  private def createTables(): Unit =
    Using.resource(conn.createStatement()) { stmt =>
      stmt.execute("""create table if not exists runs(
        |  run_id           text primary key,
        |  flow_name        text not null,
        |  state            text not null,
        |  started_at       bigint not null,
        |  finished_at      bigint,
        |  cancel_requested integer not null default 0,
        |  lease_expires_at bigint,
        |  args             text,
        |  run_time         bigint,
        |  project          text,
        |  revision         integer,
        |  owner            text
        |)""".stripMargin)
      stmt.execute("""create table if not exists stages(
        |  run_id        text not null,
        |  ordinal       integer not null,
        |  name          text not null,
        |  state         text not null,
        |  attempts      integer not null,
        |  error         text,
        |  table_name    text,
        |  waiting_since bigint,
        |  last_poll_at  bigint,
        |  started_at    bigint,
        |  finished_at   bigint,
        |  row_count     bigint,
        |  table_version bigint,
        |  request_id    text,
        |  primary key(run_id, ordinal)
        |)""".stripMargin)
      // Migrate tables created before later columns were introduced. Looked up first: even a
      // no-op `alter table` needs the table's owner and locks out other processes
      def columnsOf(table: String): Set[String] =
        Using.resource(
          conn.prepareStatement(
            "select column_name from information_schema.columns where table_schema = current_schema() and table_name = ?"
          )
        ) { ps =>
          ps.setString(1, table)
          Using.resource(ps.executeQuery()) { rs =>
            Iterator.continually(rs).takeWhile(_.next()).map(_.getString(1).toLowerCase).toSet
          }
        }
      val existingRunColumns = columnsOf("runs")
      List("project" -> "text", "revision" -> "integer", "owner" -> "text")
        .filterNot((column, _) => existingRunColumns.contains(column))
        .foreach { (column, sqlType) =>
          stmt.execute(s"alter table runs add column if not exists ${column} ${sqlType}")
        }
      val existingStageColumns = columnsOf("stages")
      SqlFlowRunStore
        .optionalStageColumns
        .filterNot(existingStageColumns.contains)
        .foreach { column =>
          stmt.execute(s"alter table stages add column if not exists ${column} bigint")
        }
      SqlFlowRunStore
        .optionalStageTexts
        .filterNot(existingStageColumns.contains)
        .foreach(column =>
          stmt.execute(s"alter table stages add column if not exists ${column} text")
        )
    }

  // PostgreSQL evaluates each read against a snapshot, so two concurrent transactions could
  // otherwise both pass a check
  override protected def lock(key: String): Unit =
    Using.resource(conn.prepareStatement("select pg_advisory_xact_lock(hashtext(?))")) { ps =>
      ps.setString(1, key)
      ps.execute()
    }

end PostgresFlowRunStore

object PostgresFlowRunStore:
  private val ValidationTimeoutSec = 5

  /** JDBC URL of the shared run-store database, e.g. jdbc:postgresql://host:5432/wvlet */
  val URL_ENV = "WVLET_FLOW_STORE_PG_URL"

  /** User of the run-store database (default: postgres) */
  val USER_ENV = "WVLET_FLOW_STORE_PG_USER"

  /** Password of the run-store database (default: empty) */
  val PASSWORD_ENV = "WVLET_FLOW_STORE_PG_PASSWORD"

  /**
    * Create a store from the WVLET_FLOW_STORE_PG_* environment variables. The connection settings
    * come from the environment only — never from CLI flags — so that credentials stay out of the
    * process list
    */
  def fromEnv(): PostgresFlowRunStore =
    val url = sys
      .env
      .getOrElse(
        URL_ENV,
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The postgres run store requires the ${URL_ENV} environment variable (e.g. jdbc:postgresql://host:5432/wvlet)"
          )
      )
    PostgresFlowRunStore(
      url,
      sys.env.getOrElse(USER_ENV, "postgres"),
      sys.env.getOrElse(PASSWORD_ENV, "")
    )

end PostgresFlowRunStore

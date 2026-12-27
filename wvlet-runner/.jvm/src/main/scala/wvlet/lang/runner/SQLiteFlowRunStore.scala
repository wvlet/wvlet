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

import java.nio.file.Path
import java.sql.Connection
import scala.util.Using

/**
  * A SQLite-backed flow run store (`<targetFolder>/flow-runs/registry.db`). Unlike the JSON file
  * store, records are transactional across processes: WAL mode supports a writer concurrent with
  * readers (e.g. a scheduler daemon plus CLI commands), and run-slot claims for `concurrency:`
  * enforcement are atomic
  */
class SQLiteFlowRunStore(dbPath: Path) extends SqlFlowRunStore:

  override protected val conn: Connection =
    SQLiteDatabase.open(dbPath) { stmt =>
      stmt.execute("""create table if not exists runs(
        |  run_id           text primary key,
        |  flow_name        text not null,
        |  state            text not null,
        |  started_at       integer not null,
        |  finished_at      integer,
        |  cancel_requested integer not null default 0,
        |  lease_expires_at integer,
        |  args             text,
        |  run_time         integer,
        |  project          text,
        |  revision         integer,
        |  owner            text
        |)""".stripMargin)
      // Migrate databases created before these columns were introduced
      val existingColumns =
        Using.resource(stmt.executeQuery("pragma table_info(runs)")) { rs =>
          Iterator.continually(rs).takeWhile(_.next()).map(_.getString("name").toLowerCase).toSet
        }
      List(
        "lease_expires_at" -> "integer",
        "args"             -> "text",
        "run_time"         -> "integer",
        "project"          -> "text",
        "revision"         -> "integer",
        "owner"            -> "text"
      ).foreach { (column, sqlType) =>
        if !existingColumns.contains(column) then
          stmt.execute(s"alter table runs add column ${column} ${sqlType}")
      }
      stmt.execute("""create table if not exists stages(
        |  run_id        text not null,
        |  ordinal       integer not null,
        |  name          text not null,
        |  state         text not null,
        |  attempts      integer not null,
        |  error         text,
        |  table_name    text,
        |  waiting_since integer,
        |  last_poll_at  integer,
        |  started_at    integer,
        |  finished_at   integer,
        |  row_count     integer,
        |  table_version integer,
        |  request_id    text,
        |  primary key(run_id, ordinal)
        |)""".stripMargin)
      // Migrate stage tables created before the sensor-liveness and stage-timing columns
      val existingStageColumns =
        Using.resource(stmt.executeQuery("pragma table_info(stages)")) { rs =>
          Iterator.continually(rs).takeWhile(_.next()).map(_.getString("name").toLowerCase).toSet
        }
      SqlFlowRunStore
        .optionalStageColumns
        .foreach { column =>
          if !existingStageColumns.contains(column) then
            stmt.execute(s"alter table stages add column ${column} integer")
        }
      SqlFlowRunStore
        .optionalStageTexts
        .filterNot(existingStageColumns.contains)
        .foreach(column => stmt.execute(s"alter table stages add column ${column} text"))
    }

  // A SQLite transaction holds the database's write lock from its first write, even one that
  // changes no row. Without it, a write after a read fails when another process wrote in between
  override protected def lock(key: String): Unit =
    Using.resource(conn.createStatement()) { stmt =>
      stmt.executeUpdate("update runs set run_id = run_id where run_id is null")
    }

end SQLiteFlowRunStore

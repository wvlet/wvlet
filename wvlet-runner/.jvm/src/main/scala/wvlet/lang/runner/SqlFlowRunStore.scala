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

import wvlet.lang.runner.FlowRunStore.SlotClaim
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import java.sql.Connection
import java.sql.ResultSet
import scala.util.Using
import scala.util.control.NonFatal

/**
  * The part of a flow run store that is the same on every SQL database: a `runs` row per run and
  * its `stages` rows. A subclass opens the connection and creates the tables.
  *
  * Every operation is one statement or one transaction, so other processes never see a run without
  * its stages, or with the stages of another save. The store keeps one connection per instance; all
  * operations are synchronized on it
  */
abstract class SqlFlowRunStore extends FlowRunStore with LogSupport:
  import SqlFlowRunStore.*

  protected def conn: Connection

  /** Called before a transaction, and before a statement outside of one: may replace [[conn]] */
  protected def ensureConnected(): Unit = ()

  private var isInTransaction = false

  // For the statements that also run in transactions
  private def connected: Connection =
    if !isInTransaction then
      ensureConnected()
    conn

  /**
    * Called in a transaction before it reads what its write depends on. Must block until other
    * transactions that locked the same key end, and keep the read up to date until the write
    */
  protected def lock(key: String): Unit

  // Taken after the lock of the run's slots, if both are
  private def lockRun(runId: String): Unit = lock(s"run:${runId.toLowerCase}")

  // Bound flow arguments are stored as a single JSON object column
  private val argsWeaver = Weaver.of[RunArgs]

  protected def inTransaction[A](body: => A): A =
    ensureConnected()
    conn.setAutoCommit(false)
    isInTransaction = true
    try
      val result = body
      conn.commit()
      result
    catch
      case e: Throwable =>
        // Changing the mode commits, so the rollback comes first. It fails too on a lost connection
        try
          conn.rollback()
        catch
          case NonFatal(r) =>
            e.addSuppressed(r)
        throw e
    finally
      isInTransaction = false
      try
        conn.setAutoCommit(true)
      catch
        case NonFatal(e) =>
          warn(s"Failed to end a transaction of the run store: ${e.getMessage}")

  override def save(record: FlowRunRecord): Boolean = synchronized {
    inTransaction {
      writeIf(record)(FlowRunStore.maySave(_, record))
    }
  }

  override def start(record: FlowRunRecord, seen: Option[FlowRunRecord]): Boolean = synchronized {
    inTransaction {
      writeIf(record)(FlowRunStore.mayStart(_, seen, record))
    }
  }

  /** Writes the record if `accepts` holds for the stored one. Runs in the caller's transaction */
  private def writeIf(record: FlowRunRecord)(accepts: Option[FlowRunRecord] => Boolean): Boolean =
    lockRun(record.runId)
    val accepted = accepts(get(record.runId))
    if accepted then
      Using.resource(
        conn.prepareStatement(
          s"insert into runs(${runColumns}) values(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ${replaceRun}"
        )
      ) { ps =>
        bindRunColumns(ps, record)
        ps.executeUpdate()
      }
      saveStages(record)
    accepted

  private def bindRunColumns(ps: java.sql.PreparedStatement, record: FlowRunRecord): Unit =
    ps.setString(1, record.runId.toLowerCase)
    ps.setString(2, record.flowName)
    ps.setString(3, record.state)
    ps.setLong(4, record.startedAtMillis)
    record.finishedAtMillis match
      case Some(f) =>
        ps.setLong(5, f)
      case None =>
        ps.setNull(5, java.sql.Types.BIGINT)
    record.leaseExpiresAtMillis match
      case Some(l) =>
        ps.setLong(6, l)
      case None =>
        ps.setNull(6, java.sql.Types.BIGINT)
    if record.args.isEmpty then
      ps.setNull(7, java.sql.Types.VARCHAR)
    else
      ps.setString(7, argsWeaver.toJson(RunArgs(record.args)))
    record.runTimeMillis match
      case Some(t) =>
        ps.setLong(8, t)
      case None =>
        ps.setNull(8, java.sql.Types.BIGINT)
    ps.setString(9, record.project.orNull)
    record.revision match
      case Some(r) =>
        ps.setInt(10, r)
      case None =>
        ps.setNull(10, java.sql.Types.INTEGER)
    ps.setString(11, record.owner.orNull)

  end bindRunColumns

  private def saveStages(record: FlowRunRecord): Unit =
    Using.resource(conn.prepareStatement("delete from stages where run_id = ?")) { ps =>
      ps.setString(1, record.runId.toLowerCase)
      ps.executeUpdate()
    }
    Using.resource(
      conn.prepareStatement(
        "insert into stages(run_id, ordinal, name, state, attempts, error, table_name, waiting_since, last_poll_at, started_at, finished_at, row_count, table_version, request_id) values(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
      )
    ) { ps =>
      def setLongOpt(index: Int, value: Option[Long]): Unit =
        value match
          case Some(v) =>
            ps.setLong(index, v)
          case None =>
            ps.setNull(index, java.sql.Types.BIGINT)
      record
        .stages
        .zipWithIndex
        .foreach { (s, i) =>
          ps.setString(1, record.runId.toLowerCase)
          ps.setInt(2, i)
          ps.setString(3, s.name)
          ps.setString(4, s.state)
          ps.setInt(5, s.attempts)
          ps.setString(6, s.error.orNull)
          ps.setString(7, s.table.orNull)
          setLongOpt(8, s.waitingSinceMillis)
          setLongOpt(9, s.lastPollAtMillis)
          setLongOpt(10, s.startedAtMillis)
          setLongOpt(11, s.finishedAtMillis)
          setLongOpt(12, s.rows)
          setLongOpt(13, s.version)
          ps.setString(14, s.request.orNull)
          ps.addBatch()
        }
      ps.executeBatch()
    }

  end saveStages

  override def get(runId: String): Option[FlowRunRecord] = synchronized {
    queryRuns("where r.run_id = ?", _.setString(1, runId.toLowerCase)).headOption
  }

  override def list(): List[FlowRunRecord] = synchronized {
    queryRuns("", _ => ())
  }

  override def claimRunSlot(
      record: FlowRunRecord,
      concurrencyLimit: Int,
      seen: Option[FlowRunRecord]
  ): SlotClaim = synchronized {
    // Running records whose liveness lease has expired belong to dead processes and do not occupy
    // a slot
    inTransaction {
      lock(FlowRunRecord.slotKey(record))
      val running =
        Using.resource(conn.prepareStatement("""select count(*) from runs
              |where flow_name = ? and coalesce(project, '') = ? and state = ? and run_id <> ?
              |  and (lease_expires_at is null or lease_expires_at >= ?)""".stripMargin)) { ps =>
          ps.setString(1, record.flowName)
          ps.setString(2, record.project.getOrElse(""))
          ps.setString(3, FlowRunRecord.STATE_RUNNING)
          ps.setString(4, record.runId.toLowerCase)
          ps.setLong(5, System.currentTimeMillis())
          Using.resource(ps.executeQuery()) { rs =>
            rs.next()
            rs.getInt(1)
          }
        }
      if running < concurrencyLimit then
        SlotClaim.started(writeIf(record)(FlowRunStore.mayStart(_, seen, record)))
      else if FlowRunStore.mayStart(get(record.runId), seen, record) then
        SlotClaim.NoFreeSlot
      else
        SlotClaim.RunLost
    }
  }

  override def refreshLease(
      runId: String,
      owner: Option[String],
      leaseExpiresAtMillis: Long
  ): Boolean = synchronized {
    inTransaction {
      // Between the check and the write of a takeover, a live run would be taken
      lockRun(runId)
      Using.resource(
        conn.prepareStatement(
          "update runs set lease_expires_at = ? where run_id = ? and coalesce(owner, '') = ?"
        )
      ) { ps =>
        ps.setLong(1, leaseExpiresAtMillis)
        ps.setString(2, runId.toLowerCase)
        ps.setString(3, owner.getOrElse(""))
        ps.executeUpdate() == 1
      }
    }
  }

  override def requestCancel(runId: String): Unit = synchronized {
    setCancelRequested(runId, requested = true)
  }

  override def cancelRequested(runId: String): Boolean = synchronized {
    Using.resource(
      connected.prepareStatement("select cancel_requested from runs where run_id = ?")
    ) { ps =>
      ps.setString(1, runId.toLowerCase)
      Using.resource(ps.executeQuery()) { rs =>
        rs.next() && rs.getInt(1) != 0
      }
    }
  }

  override def clearCancelRequest(runId: String): Unit = synchronized {
    setCancelRequested(runId, requested = false)
  }

  private def setCancelRequested(runId: String, requested: Boolean): Unit =
    Using.resource(
      connected.prepareStatement("update runs set cancel_requested = ? where run_id = ?")
    ) { ps =>
      ps.setInt(
        1,
        if requested then
          1
        else
          0
      )
      ps.setString(2, runId.toLowerCase)
      ps.executeUpdate()
    }

  override def delete(runId: String): Unit = synchronized {
    inTransaction {
      // Between the check and the write of a save, a delete would be undone
      lockRun(runId)
      List("runs", "stages").foreach { table =>
        Using.resource(conn.prepareStatement(s"delete from ${table} where run_id = ?")) { ps =>
          ps.setString(1, runId.toLowerCase)
          ps.executeUpdate()
        }
      }
    }
  }

  override def close(): Unit = synchronized {
    conn.close()
  }

  // Reads runs and their stages in one statement, so that both are of the same save
  private def queryRuns(
      where: String,
      bind: java.sql.PreparedStatement => Unit
  ): List[FlowRunRecord] =
    Using.resource(
      connected.prepareStatement(s"""select r.run_id, r.flow_name, r.state, r.started_at,
          |  r.finished_at, r.lease_expires_at, r.args, r.run_time, r.project, r.revision,
          |  s.name, s.state, s.attempts, s.error, s.table_name, s.waiting_since, s.last_poll_at,
          |  s.started_at, s.finished_at, s.row_count, r.owner, s.table_version,
          |  s.request_id
          |from runs r left join stages s on r.run_id = s.run_id
          |${where}
          |order by r.started_at desc, r.run_id desc, s.ordinal""".stripMargin)
    ) { ps =>
      bind(ps)
      Using.resource(ps.executeQuery()) { rs =>
        val runs           = List.newBuilder[FlowRunRecord]
        var run            = Option.empty[FlowRunRecord]
        val stages         = List.newBuilder[StageRunRecord]
        def endRun(): Unit =
          run.foreach(r => runs += r.copy(stages = stages.result()))
          stages.clear()
        while rs.next() do
          if !run.exists(_.runId == rs.getString(1)) then
            endRun()
            run = Some(readRun(rs))
          // A run without stages has one row, whose stage columns are null
          if rs.getString(11) != null then
            stages += readStage(rs)
        endRun()
        runs.result()
      }
    }

  private def readRun(rs: ResultSet): FlowRunRecord = FlowRunRecord(
    runId = rs.getString(1),
    flowName = rs.getString(2),
    state = rs.getString(3),
    startedAtMillis = rs.getLong(4),
    finishedAtMillis = longOpt(rs, 5),
    leaseExpiresAtMillis = longOpt(rs, 6),
    args = Option(rs.getString(7)).map(argsWeaver.fromJson(_).args).getOrElse(Map.empty),
    runTimeMillis = longOpt(rs, 8),
    project = Option(rs.getString(9)),
    revision = longOpt(rs, 10).map(_.toInt),
    owner = Option(rs.getString(21))
  )

  private def readStage(rs: ResultSet): StageRunRecord = StageRunRecord(
    name = rs.getString(11),
    state = rs.getString(12),
    attempts = rs.getInt(13),
    error = Option(rs.getString(14)),
    table = Option(rs.getString(15)),
    waitingSinceMillis = longOpt(rs, 16),
    lastPollAtMillis = longOpt(rs, 17),
    startedAtMillis = longOpt(rs, 18),
    finishedAtMillis = longOpt(rs, 19),
    rows = longOpt(rs, 20),
    version = longOpt(rs, 22),
    request = Option(rs.getString(23))
  )

end SqlFlowRunStore

object SqlFlowRunStore:
  /** JSON envelope of the bound flow arguments stored in the `args` column */
  private[runner] case class RunArgs(args: Map[String, String] = Map.empty)

  /**
    * Nullable integer columns of the `stages` table added after its first version, in the order
    * they were introduced. Both SQL stores add any missing one at startup, so databases written by
    * older versions keep working
    */
  private[runner] val optionalStageColumns: List[String] = List(
    "waiting_since",
    "last_poll_at",
    "started_at",
    "finished_at",
    "row_count",
    "table_version"
  )

  /** As [[optionalStageColumns]], but of text */
  private[runner] val optionalStageTexts: List[String] = List("request_id")

  private val runColumns =
    "run_id, flow_name, state, started_at, finished_at, lease_expires_at, args, run_time, project, revision, owner"

  // The cancellation request of a run outlives a save
  private val replaceRun =
    """on conflict(run_id) do update set
      |  flow_name = excluded.flow_name,
      |  state = excluded.state,
      |  started_at = excluded.started_at,
      |  finished_at = excluded.finished_at,
      |  lease_expires_at = excluded.lease_expires_at,
      |  args = excluded.args,
      |  run_time = excluded.run_time,
      |  project = excluded.project,
      |  revision = excluded.revision,
      |  owner = excluded.owner""".stripMargin

  private def longOpt(rs: ResultSet, column: Int): Option[Long] =
    val v = rs.getLong(column)
    // wasNull refers to the immediately preceding column read
    if rs.wasNull() then
      None
    else
      Some(v)

end SqlFlowRunStore

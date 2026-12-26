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

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.runner.compat.Heartbeat
import wvlet.uni.log.LogSupport
import wvlet.uni.util.ULID

import scala.util.control.NonFatal

/**
  * Records a build of [[ModelBuilder]] as the flow executor of the JVM does, so that `wvlet flow
  * session` shows it while it runs and afterwards
  */
private[runner] class BuildRunRecorder(
    files: FlowRunFiles,
    flowName: String,
    runId: String,
    steps: List[String]
) extends AutoCloseable
    with LogSupport:
  import BuildRunRecorder.*

  private val startedAt = System.currentTimeMillis()
  private var record    = FlowRunRecord(
    runId,
    flowName,
    FlowRunRecord.STATE_RUNNING,
    startedAt,
    stages = steps.map(StageRunRecord(_, StageState.Pending.stateName, attempts = 0)),
    runTimeMillis = Some(startedAt),
    owner = Some(ULID.newULIDString)
  )

  save()
  private val heartbeat = Heartbeat.start(LeaseMillis / 3)(save())

  private def save(): Unit = synchronized {
    if !record.isTerminal then
      record = record.copy(leaseExpiresAtMillis = Some(System.currentTimeMillis() + LeaseMillis))
    try
      files.write(record)
    catch
      // The tables matter more than the record of how they were built
      case NonFatal(e) =>
        warn(s"Failed to record the build ${runId}: ${e.getMessage}")
  }

  private def update(step: String)(f: StageRunRecord => StageRunRecord): Unit = synchronized {
    record = record.copy(stages =
      record
        .stages
        .map(s =>
          if s.name == step then
            f(s)
          else
            s
        )
    )
    save()
  }

  /** Whether `wvlet flow session cancel` asked for the end of the build */
  def isCancelRequested: Boolean = files.isCancelRequested(runId)

  /** Record that a cancel request stopped the step, or kept it from running */
  def cancelled(step: String): Unit = update(step)(_.copy(state = StageState.Cancelled.stateName))

  def started(step: String): Unit =
    update(step)(
      _.copy(
        state = StageState.Running.stateName,
        attempts = 1,
        startedAtMillis = Some(System.currentTimeMillis())
      )
    )

  def finished(r: StageResult): Unit =
    update(r.name)(s =>
      s.copy(
        state = r.state.stateName,
        attempts = r.attempts,
        error = r.error.map(_.getMessage),
        table = r.table,
        finishedAtMillis = s.startedAtMillis.map(_ => System.currentTimeMillis()),
        rows = r.rows
      )
    )

  /** End the record. A failed commit fails a build whose steps all passed */
  def finish(succeeded: Boolean): Unit =
    heartbeat.close()
    synchronized {
      record = record.copy(
        state =
          if succeeded then
            FlowRunRecord.STATE_SUCCESS
          else if record.stages.exists(_.state == StageState.Cancelled.stateName) then
            FlowRunRecord.STATE_CANCELLED
          else
            FlowRunRecord.STATE_FAILED
        ,
        finishedAtMillis = Some(System.currentTimeMillis()),
        leaseExpiresAtMillis = None
      )
      save()
    }
    try
      files.clearCancelRequest(runId)
    catch
      case NonFatal(e) =>
        warn(s"Failed to remove the cancel request of the build ${runId}: ${e.getMessage}")

  override def close(): Unit = heartbeat.close()

end BuildRunRecorder

private[runner] object BuildRunRecorder:
  // As FlowExecutorConfig.leaseTimeoutMillis
  private val LeaseMillis = 60_000L

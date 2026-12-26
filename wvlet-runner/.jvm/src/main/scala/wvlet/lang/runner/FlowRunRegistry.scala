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
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.log.LogSupport

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/**
  * A file-based flow run store. Each run is stored as a single JSON file
  * (`<registryDir>/<runId>.json`) written via an atomic rename, which keeps reads and writes safe
  * for a local setup without a database dependency. Run-slot claims and the check of a run's owner
  * are only atomic with the write within a single process; use [[SQLiteFlowRunStore]] when they
  * must be atomic across processes
  */
class FlowRunRegistry(registryDir: Path) extends FlowRunStore with LogSupport:

  private val records = FlowRunFiles(registryDir.toString)

  private def cancelMarkerFor(runId: String): Path = Path.of(records.cancelMarkerOf(runId))

  override def save(record: FlowRunRecord): Boolean = synchronized {
    writeIf(FlowRunStore.maySave(stored(record.runId), record))(record)
  }

  override def start(record: FlowRunRecord, seen: Option[FlowRunRecord]): Boolean = synchronized {
    writeIf(FlowRunStore.mayStart(stored(record.runId), seen, record))(record)
  }

  /** The record to check a change against. Fails when it can't be read: that isn't a deleted run */
  private def stored(runId: String): Option[FlowRunRecord] = records.read(runId)

  private def writeIf(accepted: Boolean)(record: FlowRunRecord): Boolean =
    if accepted then
      records.write(record)
    accepted

  override def refreshLease(
      runId: String,
      owner: Option[String],
      leaseExpiresAtMillis: Long
  ): Boolean = synchronized {
    val owned = stored(runId).filter(_.owner == owner)
    owned.foreach(r => records.write(r.copy(leaseExpiresAtMillis = Some(leaseExpiresAtMillis))))
    owned.isDefined
  }

  override def get(runId: String): Option[FlowRunRecord] = readRecord(runId)(records.read(runId))

  override def list(): List[FlowRunRecord] =
    if !Files.isDirectory(registryDir) then
      Nil
    else
      Using.resource(Files.list(registryDir)) { files =>
        files
          .iterator()
          .asScala
          .filter(_.getFileName.toString.endsWith(".json"))
          .flatMap(f => readRecord(f.toString)(Some(records.readFile(f.toString))))
          .toList
          .sortBy(r => (r.startedAtMillis, r.runId.toLowerCase))
          .reverse
      }

  override def claimRunSlot(
      record: FlowRunRecord,
      concurrencyLimit: Int,
      seen: Option[FlowRunRecord]
  ): SlotClaim =
    // File-based claims cannot be made atomic across processes without lock files; this
    // best-effort implementation is atomic within a single process only
    synchronized {
      val now     = System.currentTimeMillis()
      val running = list().count(r =>
        !r.runId.equalsIgnoreCase(record.runId) && r.flowName == record.flowName &&
          r.project == record.project && !r.isTerminal && !r.isStaleAt(now)
      )
      if running < concurrencyLimit then
        SlotClaim.started(start(record, seen))
      else if FlowRunStore.mayStart(stored(record.runId), seen, record) then
        SlotClaim.NoFreeSlot
      else
        SlotClaim.RunLost
    }

  override def requestCancel(runId: String): Unit =
    Files.createDirectories(registryDir)
    Files.writeString(cancelMarkerFor(runId), "")

  override def cancelRequested(runId: String): Boolean = Files.exists(cancelMarkerFor(runId))

  override def clearCancelRequest(runId: String): Unit = Files.deleteIfExists(
    cancelMarkerFor(runId)
  )

  override def delete(runId: String): Unit = synchronized {
    Files.deleteIfExists(Path.of(records.fileOf(runId)))
    Files.deleteIfExists(cancelMarkerFor(runId))
  }

  private def readRecord(name: String)(read: => Option[FlowRunRecord]): Option[FlowRunRecord] =
    try
      read
    catch
      case NonFatal(e) =>
        warn(s"Failed to read flow run record ${name}: ${e.getMessage}")
        None

end FlowRunRegistry

object FlowRunRegistry:
  /** The registry folder of the given work environment */
  def forWorkEnv(workEnv: WorkEnv): FlowRunRegistry = FlowRunRegistry(
    Path.of(FlowRunFiles.folderOf(workEnv))
  )

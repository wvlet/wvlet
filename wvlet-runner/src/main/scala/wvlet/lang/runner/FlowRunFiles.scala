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

import wvlet.lang.compiler.WorkEnv
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.weaver.Weaver

/**
  * The files of the default run store: one JSON file per run in `folder`. The JVM's
  * `FlowRunRegistry` and the build of the Native CLI write the same files
  */
private[runner] class FlowRunFiles(folder: String):
  private val weaver = Weaver.of[FlowRunRecord]
  private val dir    = IOPath.parse(folder)

  def fileOf(runId: String): String = dir.resolve(s"${runId.toLowerCase}.json").path

  /** A file that asks the run's executor to stop */
  def cancelMarkerOf(runId: String): String = dir.resolve(s"${runId.toLowerCase}.cancel").path

  /** The record of a run, if there is one. Fails when it can't be read */
  def read(runId: String): Option[FlowRunRecord] =
    val f = fileOf(runId)
    Option.when(FileSystem.exists(f))(readFile(f))

  def readFile(file: String): FlowRunRecord = weaver.fromJson(FileSystem.readString(file))

  /** The paths of all records */
  def list: List[String] =
    if FileSystem.isDirectory(dir) then
      FileSystem.list(dir).map(_.path).filter(_.endsWith(".json")).toList
    else
      Nil

  def delete(runId: String): Unit =
    FileSystem.deleteIfExists(fileOf(runId))
    clearCancelRequest(runId)

  def requestCancel(runId: String): Unit =
    FileSystem.createDirectoryIfNotExists(dir)
    FileSystem.writeString(cancelMarkerOf(runId), "")

  def isCancelRequested(runId: String): Boolean = FileSystem.exists(cancelMarkerOf(runId))

  def clearCancelRequest(runId: String): Unit = FileSystem.deleteIfExists(cancelMarkerOf(runId))

  /** Replace the record in one step, so that readers never see a part of it */
  def write(record: FlowRunRecord): Unit =
    FileSystem.createDirectoryIfNotExists(dir)
    val tmp = FileSystem.createTempFile(record.runId.toLowerCase, ".tmp", Some(dir))
    try
      FileSystem.writeString(tmp, weaver.toJson(record))
      FileSystem.atomicReplace(tmp, IOPath.parse(fileOf(record.runId)))
    finally
      FileSystem.deleteIfExists(tmp)

end FlowRunFiles

private[runner] object FlowRunFiles:
  def folderOf(workEnv: WorkEnv): String = s"${workEnv.targetFolder}/flow-runs"

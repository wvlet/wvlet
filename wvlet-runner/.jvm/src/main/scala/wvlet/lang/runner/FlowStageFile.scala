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
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.lstore.LogStorage
import wvlet.uni.weaver.Weaver

import java.nio.charset.StandardCharsets.UTF_8
import java.security.MessageDigest
import java.util.HexFormat

/**
  * Names the file of a [[FlowStageTask]], which is too long for a command. The file is beside the
  * L-Store database of the task, never in its folder, and is deleted when the task ended
  *
  * @param sha256
  *   The hash of the file. Whoever may write to the bucket can't give the process another task
  */
case class FlowStageFile(
    folder: String,
    name: String,
    sha256: String,
    region: Option[String] = None,
    endpoint: Option[String] = None,
    pathStyle: Boolean = false
):
  /** The text that [[FlowStageFile.fromJson]] reads */
  def toJson: String = FlowStageFile.weaver.toJson(this)

  private def storage: LogStorage = LogDatabases.operatorStorage(
    folder,
    S3Settings(region, endpoint, pathStyle = pathStyle)
  )

  /** The task, which must be the one that this was made for */
  def read(): FlowStageTask =
    val bytes = storage
      .read(name)
      .getOrElse(
        throw StatusCode
          .FILE_NOT_FOUND
          .newException(s"The task ${folder}/${name} is gone: its run has ended or was stopped")
      )
    if FlowStageFile.hashOf(bytes) != sha256 then
      throw StatusCode
        .PERMISSION_DENIED
        .newException(s"${folder}/${name} isn't the task that the server wrote")
    FlowStageTask.fromJson(String(bytes, UTF_8))

  def delete(): Unit = storage.delete(name)

end FlowStageFile

object FlowStageFile:
  private val weaver = Weaver.of[FlowStageFile]

  // Beside the database, since other builds and the format of the database know nothing of it
  private val FolderSuffix = ".stages"

  /** The file of [[FlowStageFile.toJson]] */
  def fromJson(json: String): FlowStageFile = weaver.fromJson(json)

  private def hashOf(bytes: Array[Byte]): String = HexFormat
    .of()
    .formatHex(MessageDigest.getInstance("SHA-256").digest(bytes))

  private def fileOf(task: FlowStageTask, id: String, sha256: String): FlowStageFile =
    val properties = task.engine.properties
    FlowStageFile(
      folder = s"${properties("lstore").stripSuffix("/")}${FolderSuffix}",
      name = s"${id}.json",
      sha256 = sha256,
      region = properties.get("s3Region"),
      endpoint = properties.get("s3Endpoint").map(_.stripSuffix("/")),
      pathStyle = properties.get("s3PathStyle").contains("true")
    )

  /** Write `task` to a file for `id`, which no other task has */
  def write(task: FlowStageTask, id: String): FlowStageFile =
    val bytes = task.toJson.getBytes(UTF_8)
    val file  = fileOf(task, id, hashOf(bytes))
    file.storage.put(file.name, bytes)
    file

  /** Delete the file of `id`, which has a task on the same database as `task` */
  def delete(task: FlowStageTask, id: String): Unit = fileOf(task, id, "").delete()

end FlowStageFile

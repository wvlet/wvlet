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
package wvlet.lang.server.job

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.server.QueryManagerConfig
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue

import scala.util.control.NonFatal

/**
  * The machines that may run tasks, from the file of `--machines`. Without one, the server takes no
  * tasks.
  *
  * @param machines
  *   what the tasks of each machine may use together
  * @param logs
  *   how much of their output to keep
  * @param leaseSeconds
  *   how long a runner may be silent before its tasks are given up
  */
case class MachineConfig(
    machines: Map[String, MachineCapacity] = Map.empty,
    logs: TaskLogLimits = TaskLogLimits(),
    leaseSeconds: Long = MachineConfig.DefaultLeaseSeconds
):
  def isEnabled: Boolean = machines.nonEmpty

  /** The machine names in a fixed order */
  val names: Seq[String] = machines.keys.toSeq.sorted

object MachineConfig:
  /** No machines: the server takes no tasks */
  val none: MachineConfig = MachineConfig()

  val DefaultLeaseSeconds: Long = 60

  // Names of other targets of jobs
  private val reserved = Set(JobRecorder.LocalTarget, "cluster", MachineTasks.AnyMachine)

  /** Reads a machines file (JSONC). A missing or invalid file stops the server */
  def load(path: String): MachineConfig =
    val p = IOPath.parse(path)
    if !FileSystem.exists(p) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"Machines file not found: ${path}")
    parse(FileSystem.readString(p), path)

  /** Parses the text of a machines file, naming `path` in errors */
  def parse(text: String, path: String = "machines.jsonc"): MachineConfig =
    def fail(msg: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid machines file ${path}: ${msg}")

    def fields(v: JSONValue, what: String, known: Set[String]): Map[String, JSONValue] =
      v match
        case o: JSONObject =>
          val names = o.v.map(_._1)
          names
            .find(k => known.nonEmpty && !known.contains(k))
            .foreach { k =>
              fail(s"unknown key '${k}' in ${what} (known: ${known.toSeq.sorted.mkString(", ")})")
            }
          names.diff(names.distinct).headOption.foreach(k => fail(s"'${k}' repeats in ${what}"))
          o.v.toMap
        case _ =>
          fail(s"${what} must be an object")

    val top =
      try
        fields(JSON.parse(text), "the file", Set("machines", "logs", "leaseSeconds"))
      catch
        case e: WvletLangException =>
          throw e
        case NonFatal(e) =>
          fail(s"malformed JSON (${e.getMessage})")
    def bytes(v: Option[JSONValue], what: String): Long =
      v match
        case Some(JSONString(s)) =>
          try
            QueryManagerConfig.parseBytes(s)
          catch
            case e: WvletLangException =>
              fail(s"${what}: ${e.getMessage}")
        case _ =>
          fail(s"${what} must be a size such as \"100GB\"")

    val machines = fields(
      top.getOrElse("machines", fail("it has no machines")),
      "machines",
      Set.empty
    ).map { (name, body) =>
      val what = s"machine '${name}'"
      if !name.matches("[a-z0-9][a-z0-9_-]*") || reserved.contains(name) then
        fail(
          s"invalid machine name '${name}'. Use lowercase letters, digits, '-', and '_', and " +
            s"none of ${reserved.toSeq.sorted.mkString(", ")}"
        )
      val m    = fields(body, what, Set("cpus", "memory"))
      val cpus =
        m.get("cpus") match
          case Some(JSONLong(n)) if n >= 1 && n <= Int.MaxValue =>
            n.toInt
          case _ =>
            fail(s"cpus of ${what} must be an integer of at least 1")
      name -> MachineCapacity(cpus, bytes(m.get("memory"), s"memory of ${what}"))
    }
    if machines.isEmpty then
      fail("it has no machines")
    val default                        = TaskLogLimits()
    val limits: Map[String, JSONValue] =
      top.get("logs").fold(Map.empty)(fields(_, "logs", Set("perTask", "total")))
    def limit(key: String, default: Long): Long =
      limits.get(key).fold(default)(v => bytes(Some(v), s"${key} of logs"))
    if limit("perTask", default.perTask) < TaskLogLimits.MinPerTask then
      fail("perTask of logs must be at least 1MB")
    MachineConfig(
      machines,
      TaskLogLimits(limit("perTask", default.perTask), limit("total", default.total)),
      top.get("leaseSeconds") match
        case None =>
          DefaultLeaseSeconds
        case Some(JSONLong(n)) if n >= 6 && n <= 3600 =>
          n
        case _ =>
          fail("leaseSeconds must be an integer within 6 and 3600")
    )

  end parse

end MachineConfig

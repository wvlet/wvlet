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
  */
case class MachineConfig(machines: Map[String, MachineCapacity] = Map.empty):
  def isEnabled: Boolean = machines.nonEmpty

  /** The machine names in a fixed order */
  val names: Seq[String] = machines.keys.toSeq.sorted

object MachineConfig:
  /** No machines: the server takes no tasks */
  val none: MachineConfig = MachineConfig()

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
        fields(JSON.parse(text), "the file", Set("machines"))
      catch
        case e: WvletLangException =>
          throw e
        case NonFatal(e) =>
          fail(s"malformed JSON (${e.getMessage})")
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
      val memory =
        m.get("memory") match
          case Some(JSONString(s)) =>
            try
              QueryManagerConfig.parseBytes(s)
            catch
              case e: WvletLangException =>
                fail(s"memory of ${what}: ${e.getMessage}")
          case _ =>
            fail(s"memory of ${what} must be a size such as \"100GB\"")
      name -> MachineCapacity(cpus, memory)
    }
    if machines.isEmpty then
      fail("it has no machines")
    MachineConfig(machines)

  end parse

end MachineConfig

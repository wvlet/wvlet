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
import wvlet.uni.json.JSON.JSONArray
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
  * @param pools
  *   how the queriers of the pools among `machines` are started
  * @param logs
  *   how much of their output to keep
  * @param leaseSeconds
  *   how long a runner may be silent before its tasks are given up
  * @param benchCores
  *   the benchmark cores of the machines that have some, as a list for `taskset` such as
  *   `5-9,15-19`
  */
case class MachineConfig(
    machines: Map[String, MachineCapacity] = Map.empty,
    logs: TaskLogLimits = TaskLogLimits(),
    leaseSeconds: Long = MachineConfig.DefaultLeaseSeconds,
    benchCores: Map[String, String] = Map.empty,
    pools: Map[String, PoolConfig] = Map.empty
):
  def isEnabled: Boolean = machines.nonEmpty

  /** The names of the machines and pools in a fixed order */
  val names: Seq[String] = machines.keys.toSeq.sorted

  def isPool(name: String): Boolean = machines.get(name).exists(_.isPool)

  /**
    * The machines for a task that names none. Pools aren't among them: they may cost money, and
    * lack what the machines have in their folders
    */
  val anyMachine: Seq[String] = names.filterNot(isPool)

  /**
    * The machine that a task names as `target`, and whether it names its benchmark cores; None if
    * there is no such machine
    */
  def resolve(target: String): Option[(String, Boolean)] =
    if machines.contains(target) then
      Some((target, false))
    else
      Some(target.stripSuffix(MachineConfig.BenchSuffix))
        .filter(m => m != target && benchCores.contains(m))
        .map((_, true))

end MachineConfig

/**
  * How the server starts queriers of a pool.
  *
  * @param launchSeconds
  *   how long a querier has from its launch until it starts its task
  */
case class PoolConfig(
    launcher: LauncherConfig,
    launchSeconds: Long = PoolConfig.DefaultLaunchSeconds
):
  def withLauncher(launcher: LauncherConfig): PoolConfig = copy(launcher = launcher)
  def withLaunchSeconds(seconds: Long): PoolConfig       = copy(launchSeconds = seconds)

object PoolConfig:
  val DefaultLaunchSeconds: Long = 300

/** The settings of one kind of launcher */
sealed trait LauncherConfig:
  /** Its name in the machines file */
  def kind: String

/**
  * Starts queriers as processes on the server's host.
  *
  * @param command
  *   runs `scripts/runner/runner.py` under `account`, such as `sudo -n -u <account> python3 ...`
  * @param account
  *   the account that commands run under. Not the server's own, which could read its keys
  * @param tokenFile
  *   the token of a user with `serve` on the pool
  * @param folder
  *   where commands run that name no folder
  * @param server
  *   the URL of this server; None for its port on localhost
  */
case class LocalLauncherConfig(
    command: Seq[String],
    account: String,
    tokenFile: String,
    folder: String = "~",
    server: Option[String] = None
) extends LauncherConfig:
  override def kind: String = LocalLauncherConfig.Kind

  def withCommand(command: Seq[String]): LocalLauncherConfig = copy(command = command)
  def withAccount(account: String): LocalLauncherConfig      = copy(account = account)
  def withTokenFile(path: String): LocalLauncherConfig       = copy(tokenFile = path)
  def withFolder(folder: String): LocalLauncherConfig        = copy(folder = folder)
  def withServer(url: String): LocalLauncherConfig           = copy(server = Some(url))
  def noServer(): LocalLauncherConfig                        = copy(server = None)

object LocalLauncherConfig:
  val Kind: String = "local"

object MachineConfig:
  /** No machines: the server takes no tasks */
  val none: MachineConfig = MachineConfig()

  val DefaultLeaseSeconds: Long = 60

  /** `<machine>-bench` names the benchmark cores of a machine */
  val BenchSuffix: String = "-bench"

  /** The cores in a list such as `5-9,15-19`; None if it isn't one */
  def parseCores(text: String): Option[Set[Int]] =
    val parts = text
      .split(",", -1)
      .toSeq
      .map {
        case s"${from}-${to}" =>
          from.toIntOption.zip(to.toIntOption)
        case one =>
          one.toIntOption.map(n => (n, n))
      }
    Option.when(parts.forall(_.exists((a, b) => a >= 0 && a <= b && b < MaxCores)))(
      parts.flatten.flatMap((a, b) => a to b).toSet
    )

  private val MaxCores = 4096

  private val MaxPoolSize = 10000L

  private val poolKeys = Set(
    "launcher",
    "cpus",
    "memory",
    "maxRunning",
    "launchTimeoutSeconds",
    "command",
    "account",
    "tokenFile",
    "folder",
    "server"
  )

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
        fields(JSON.parse(text), "the file", Set("machines", "pools", "logs", "leaseSeconds"))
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

    def section(key: String): Map[String, JSONValue] =
      top.get(key).fold(Map.empty)(fields(_, key, Set.empty))

    def int(v: Option[JSONValue], what: String, max: Long): Int =
      v match
        case Some(JSONLong(n)) if n >= 1 && n <= max =>
          n.toInt
        case _ =>
          fail(s"${what} must be an integer within 1 and ${max}")

    def textOf(v: JSONValue, what: String): String =
      v match
        case JSONString(s) if s.trim.nonEmpty =>
          s
        case _ =>
          fail(s"${what} must be a text")

    def checkName(name: String): Unit =
      if !name.matches("[a-z0-9][a-z0-9_-]*") || reserved.contains(name) then
        fail(
          s"invalid machine name '${name}'. Use lowercase letters, digits, '-', and '_', and " +
            s"none of ${reserved.toSeq.sorted.mkString(", ")}"
        )

    val machines = section("machines").map { (name, body) =>
      val what = s"machine '${name}'"
      checkName(name)
      val m    = fields(body, what, Set("cpus", "memory", "benchCores"))
      val cpus =
        m.get("cpus") match
          case Some(JSONLong(n)) if n >= 1 && n <= Int.MaxValue =>
            n.toInt
          case _ =>
            fail(s"cpus of ${what} must be an integer of at least 1")
      val cores = m
        .get("benchCores")
        .map {
          case JSONString(s) =>
            val n = parseCores(s).fold(0)(_.size)
            if n < 1 || n >= cpus then
              fail(
                s"benchCores of ${what} must name some of its cores, such as \"4-7\", and leave " +
                  "CPUs for other tasks"
              )
            (s, n)
          case _ =>
            fail(s"benchCores of ${what} must be a list of cores such as \"4-7\"")
        }
      name -> (
        MachineCapacity(cpus, bytes(m.get("memory"), s"memory of ${what}"), cores.fold(0)(_._2)),
        cores.map(_._1)
      )
    }
    val benchCores = machines.collect { case (name, (_, Some(cores))) =>
      name -> cores
    }
    benchCores
      .keys
      .map(_ + BenchSuffix)
      .find(machines.contains)
      .foreach { name =>
        fail(s"'${name}' is the name of another machine's benchmark cores")
      }
    def launcherOf(what: String, m: Map[String, JSONValue]): LauncherConfig =
      m.get("launcher") match
        case Some(JSONString(LocalLauncherConfig.Kind)) =>
          def need(key: String): JSONValue = m.getOrElse(key, fail(s"${what} has no ${key}"))
          val command                      =
            need("command") match
              case JSONArray(parts) if parts.nonEmpty =>
                parts.map(textOf(_, s"each part of command of ${what}"))
              case _ =>
                fail(
                  s"command of ${what} must be a list such as " +
                    "[\"sudo\", \"-n\", \"-u\", \"wvlet-task\", \"python3\", \"/opt/wvlet/runner.py\"]"
                )
          LocalLauncherConfig(
            command,
            textOf(need("account"), s"account of ${what}"),
            textOf(need("tokenFile"), s"tokenFile of ${what}"),
            m.get("folder").fold("~")(textOf(_, s"folder of ${what}")),
            m.get("server").map(textOf(_, s"server of ${what}"))
          )
        case _ =>
          fail(s"launcher of ${what} must be \"${LocalLauncherConfig.Kind}\"")

    val pools = section("pools").map { (name, body) =>
      val what = s"pool '${name}'"
      checkName(name)
      if machines.contains(name) then
        fail(s"'${name}' is both a machine and a pool")
      val m        = fields(body, what, poolKeys)
      val capacity = MachineCapacity(
        int(m.get("cpus"), s"cpus of ${what}", MaxPoolSize),
        bytes(m.get("memory"), s"memory of ${what}"),
        queriers = int(m.get("maxRunning"), s"maxRunning of ${what}", MaxPoolSize)
      )
      val seconds =
        m.get("launchTimeoutSeconds")
          .fold(PoolConfig.DefaultLaunchSeconds)(v =>
            int(Some(v), s"launchTimeoutSeconds of ${what}", 3600).toLong
          )
      name -> (capacity, PoolConfig(launcherOf(what, m), seconds))
    }
    benchCores
      .keys
      .map(_ + BenchSuffix)
      .find(pools.contains)
      .foreach { name =>
        fail(s"'${name}' is the name of a machine's benchmark cores")
      }
    if machines.isEmpty && pools.isEmpty then
      fail("it has no machines and no pools")
    val default                        = TaskLogLimits()
    val limits: Map[String, JSONValue] =
      top.get("logs").fold(Map.empty)(fields(_, "logs", Set("perTask", "total")))
    def limit(key: String, default: Long): Long =
      limits.get(key).fold(default)(v => bytes(Some(v), s"${key} of logs"))
    if limit("perTask", default.perTask) < TaskLogLimits.MinPerTask then
      fail("perTask of logs must be at least 1MB")
    MachineConfig(
      machines.map((name, m) => name -> m._1) ++ pools.map((name, p) => name -> p._1),
      TaskLogLimits(limit("perTask", default.perTask), limit("total", default.total)),
      top.get("leaseSeconds") match
        case None =>
          DefaultLeaseSeconds
        case Some(JSONLong(n)) if n >= 6 && n <= 3600 =>
          n
        case _ =>
          fail("leaseSeconds must be an integer within 6 and 3600")
      ,
      benchCores,
      pools.map((name, p) => name -> p._2)
    )

  end parse

end MachineConfig

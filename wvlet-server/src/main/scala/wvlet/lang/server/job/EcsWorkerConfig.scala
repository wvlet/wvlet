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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.net.URI
import scala.util.Try

/**
  * How the server starts its cluster workers as containers on AWS ECS, from the file of
  * `--cluster-worker-launcher`.
  *
  * @param ecs
  *   what to start and where. Its `server` is the coordinator's URL, as the containers reach it
  * @param cpus
  *   the vCPUs of the task definition
  * @param port
  *   where each worker serves its pages
  * @param drainSeconds
  *   how long a worker that ECS stops may take to finish its tasks. Shorter than the container's
  *   `stopTimeout`, so that it ends by itself
  * @param launchSeconds
  *   how long a worker may take to join
  */
case class EcsWorkerConfig(
    ecs: EcsLauncherConfig,
    cpus: Int,
    port: Int = EcsWorkerConfig.DefaultPort,
    drainSeconds: Int = EcsWorkerConfig.DefaultDrainSeconds,
    launchSeconds: Int = EcsWorkerConfig.DefaultLaunchSeconds
):
  def withEcs(ecs: EcsLauncherConfig): EcsWorkerConfig = copy(ecs = ecs)
  def withCpus(n: Int): EcsWorkerConfig                = copy(cpus = n)
  def withPort(port: Int): EcsWorkerConfig             = copy(port = port)
  def withDrainSeconds(n: Int): EcsWorkerConfig        = copy(drainSeconds = n)
  def withLaunchSeconds(n: Int): EcsWorkerConfig       = copy(launchSeconds = n)

object EcsWorkerConfig:
  val DefaultPort: Int = 9092

  /** Fargate kills a container 120 seconds after its SIGTERM at the latest */
  val DefaultDrainSeconds: Int = 110

  val DefaultLaunchSeconds: Int = 300

  private val keys = Set(
    "launcher",
    "region",
    "cluster",
    "taskDefinition",
    "container",
    "subnets",
    "securityGroups",
    "launchType",
    "capacityProvider",
    "endpoint",
    "coordinator",
    "cpus",
    "port",
    "drainSeconds",
    "launchTimeoutSeconds"
  )

  /** Reads the file (JSONC) at `path`. A missing or invalid one stops the server */
  def load(path: String): EcsWorkerConfig =
    val p = IOPath.parse(path)
    if !FileSystem.exists(p) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"Worker launcher file not found: ${path}")
    parse(FileSystem.readString(p), path)

  /** Parses the text of the file, naming `path` in errors */
  def parse(text: String, path: String = "workers.jsonc"): EcsWorkerConfig =
    val read = ConfigReader(s"worker launcher file ${path}")
    import read.*
    val m                                     = read.parse(text, keys)
    def optional(key: String): Option[String] = m.get(key).map(textOf(_, key))
    def need(key: String): String             = optional(key).getOrElse(fail(s"it has no ${key}"))
    def number(key: String, default: Int, max: Int): Int =
      m.get(key).fold(default)(v => int(Some(v), key, max))

    if need("launcher") != EcsLauncherConfig.Kind then
      fail(s"launcher must be \"${EcsLauncherConfig.Kind}\"")
    val coordinator = need("coordinator").stripSuffix("/")
    val uri         = Try(URI(coordinator)).toOption
    if !uri.exists(u =>
        Set("http", "https").contains(u.getScheme) && u.getHost != null && u.getPort > 0 &&
          u.getRawPath.isEmpty && u.getRawQuery == null && u.getRawUserInfo == null
      )
    then
      fail("coordinator must be the URL of the cluster port, such as http://10.0.1.5:9091")
    EcsWorkerConfig(
      EcsLauncherConfig(
        need("region"),
        need("cluster"),
        need("taskDefinition"),
        need("container"),
        textsOf(m.getOrElse("subnets", fail("it has no subnets")), "subnets"),
        coordinator,
        m.get("securityGroups").fold(Nil)(textsOf(_, "securityGroups")),
        optional("launchType").getOrElse("FARGATE"),
        optional("capacityProvider"),
        endpoint = optional("endpoint")
      ),
      int(m.get("cpus"), "cpus", 1024),
      number("port", DefaultPort, 65535),
      number("drainSeconds", DefaultDrainSeconds, 86400),
      number("launchTimeoutSeconds", DefaultLaunchSeconds, 3600)
    )

  end parse

end EcsWorkerConfig

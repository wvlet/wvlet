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

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.runner.engine.WvletEngineSession

import java.util.Locale

import java.lang.management.ManagementFactory

/** Where the queries of a job run, which decides what capacity it waits for */
enum JobEngine:
  /** In the server's process, on the machine's memory and CPUs */
  case Local

  /** On another system, reached through this connector */
  case Remote(connector: String)

  /** Nowhere: a flow run, whose stages wait for their engine themselves */
  case Coordinator

object JobEngine:
  private val remoteTypes = Set("trino", "snowflake")

  /** The engine that queries through `config` run on */
  def of(config: ConnectorConfig): JobEngine =
    val tpe = config.`type`.toLowerCase(Locale.ROOT)
    // Any other type runs in this process, on DuckDB if it has no connector of its own
    if remoteTypes.contains(tpe) ||
      (tpe == WvletEngineSession.connectorType && !WvletEngineSession.isInProcess(config))
    then
      Remote(config.name)
    else
      Local

/**
  * What the engines can take now.
  *
  * @param limitOf
  *   the jobs an engine may run at once; None for no limit
  * @param hasResources
  *   whether the server's machine has room (memory, CPU)
  * @param othersOn
  *   the jobs an engine runs that these queues don't hold
  */
case class EngineCapacity(
    limitOf: JobEngine => Option[Int] = _ => None,
    hasResources: Boolean = true,
    othersOn: JobEngine => Int = _ => 0
)

/** Watches the load of the machine's CPUs */
object CpuMonitor:
  /**
    * The jobs that run or wait for a CPU, per CPU, averaged over the last minute; None where the
    * operating system doesn't tell
    */
  def load: Option[Double] =
    val os = ManagementFactory.getOperatingSystemMXBean
    Some(os.getSystemLoadAverage).filter(_ >= 0).map(_ / os.getAvailableProcessors.max(1))

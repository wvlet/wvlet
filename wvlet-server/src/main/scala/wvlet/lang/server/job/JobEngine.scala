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
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.runner.engine.WvletEngineSession

import java.util.Locale

import java.lang.management.ManagementFactory

/** Where the queries of a job run, which decides what capacity it waits for */
enum JobEngine:
  /** In the server's process, on the machine's memory and CPUs */
  case Local

  /**
    * On the workers of the server's cluster. This process plans them and collects their results, so
    * they need its memory too
    */
  case Cluster

  /** On another system, reached through this connector */
  case Remote(connector: String)

  /** Nowhere: a flow run, whose stages wait for their engine themselves */
  case Coordinator

object JobEngine:
  private val remoteTypes = Set("trino", "snowflake", "hive")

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

  /** The engine of `config` for the jobs of a queue whose target is `placement` */
  def of(config: ConnectorConfig, placement: Option[QueryPlacement]): JobEngine =
    if placement.contains(QueryPlacement.Cluster) && WvletEngineSession.isInProcess(config) then
      Cluster
    else
      of(config)

/** What jobs may have to wait for although no limit holds them back */
enum JobResource:
  /** The memory of the server's process */
  case Memory

  /** The CPUs of the server's machine */
  case Cpu

  /** A worker of the cluster that takes tasks */
  case Workers

  /** The memory of the cluster's workers */
  case WorkerMemory

/**
  * What the engines can take now.
  *
  * @param limitOf
  *   the jobs an engine may run at once; None for no limit
  * @param lacks
  *   the resources in short supply
  * @param othersOn
  *   the jobs an engine runs that these queues don't hold
  */
case class EngineCapacity(
    limitOf: JobEngine => Option[Int] = _ => None,
    lacks: Set[JobResource] = Set.empty,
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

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
package wvlet.lang.api.v1.query

import wvlet.lang.api.StatusCode

/**
  * What ran a query: a kind of engine, and the connection it was reached by.
  *
  * @param kind
  *   [[QueryEngine.LocalKind]], [[QueryEngine.ClusterKind]], or the type of a connector, such as
  *   `trino`, `hive`, or `duckdb`. A string, so that a new engine doesn't change stored records
  * @param connector
  *   The name of the connection in the profile; None for this server's own engine
  */
case class QueryEngine(kind: String, connector: Option[String] = None):
  override def toString: String = connector.fold(kind)(c => s"${kind}:${c}")

object QueryEngine:
  val LocalKind: String   = "local"
  val ClusterKind: String = "cluster"

  /** The Wvlet engine in the server's process */
  val Local: QueryEngine = QueryEngine(LocalKind)

  /** The Wvlet engine on the server's cluster */
  val Cluster: QueryEngine = QueryEngine(ClusterKind)

  /** A SQL engine of connector type `kind`, connected as `connector` */
  def sql(kind: String, connector: String): QueryEngine = QueryEngine(
    kind.toLowerCase,
    Some(connector)
  )

/** How a query ended, as far as it tells whether its engine fits it */
enum QueryOutcome:
  case FINISHED,
    OUT_OF_MEMORY,
    TIMED_OUT,
    CANCELED,
    FAILED

object QueryOutcome:
  /** The server settings that limit what queries read, as the errors of these limits name them */
  val MaxQueryInput: String     = "maxQueryInput"
  val MaxOrgInputPerDay: String = "maxOrgInputPerDay"

  /** Whether an error says that the query, or its org, may not read more on any engine */
  def isInputLimit(code: StatusCode, message: Option[String]): Boolean =
    code == StatusCode.RESOURCE_EXHAUSTED &&
      message.exists(m => m.contains(MaxQueryInput) || m.contains(MaxOrgInputPerDay))

  /** Whether an error says that the engine ran out of memory */
  def isOutOfMemory(code: StatusCode, message: Option[String]): Boolean =
    // The limit of rows from a remote connector isn't about memory
    code == StatusCode.RESOURCE_EXHAUSTED &&
      !isInputLimit(code, message) && !message.exists(_.contains("maxRemoteRows")) ||
      // DuckDB's error has no code of its own
      message.exists(_.contains("Out of Memory Error"))

/**
  * What a query used on its engines. A number that an engine didn't report is None, never 0, and so
  * is a sum over parts of which one is unknown.
  *
  * @param cpuNanos
  *   CPU time of all threads
  * @param inputRows
  *   Rows of the tables' parts that the scans read, before row filters
  * @param inputBytes
  *   Bytes of the columns read of these rows. The Wvlet engine counts them decoded, and other
  *   engines as they define it, so they compare only between runs on the same kind of engine
  * @param spilledBytes
  *   Bytes written to disk for lack of memory
  * @param peakMemoryBytes
  *   The most memory held at once: in one process on Wvlet's engines, over all workers on Trino
  */
case class ResourceUsage(
    cpuNanos: Option[Long] = None,
    inputRows: Option[Long] = None,
    inputBytes: Option[Long] = None,
    spilledBytes: Option[Long] = None,
    peakMemoryBytes: Option[Long] = None
):
  /** The usage of this part and `o` of a query, which ran one after another */
  def +(o: ResourceUsage): ResourceUsage =
    def both(f: ResourceUsage => Option[Long])(g: (Long, Long) => Long): Option[Long] =
      for
        a <- f(this)
        b <- f(o)
      yield g(a, b)
    ResourceUsage(
      cpuNanos = both(_.cpuNanos)(_ + _),
      inputRows = both(_.inputRows)(_ + _),
      inputBytes = both(_.inputBytes)(_ + _),
      spilledBytes = both(_.spilledBytes)(_ + _),
      peakMemoryBytes = both(_.peakMemoryBytes)(math.max)
    )

object ResourceUsage:
  /** Of an engine that reports nothing */
  val unknown: ResourceUsage = ResourceUsage()

/**
  * The time and resources of one query that ended, without its text.
  *
  * @param engines
  *   What ran its statements, each once; empty when it ended before it ran any
  * @param queuedMillis
  *   The time it waited in its queue, and for the first worker of a cluster to start
  * @param wallMillis
  *   The time from its start to its end, without that wait; None if it never started
  * @param exchangedBytes
  *   Bytes that the stages of its cluster queries read from each other; None without any
  * @param template
  *   What it has in common with its other runs; None if it did more than run one query
  * @param features
  *   The numbers of its plan, given with `template`
  */
case class QueryUsage(
    engines: Seq[QueryEngine],
    outcome: QueryOutcome,
    queuedMillis: Option[Long] = None,
    wallMillis: Option[Long] = None,
    resources: ResourceUsage = ResourceUsage.unknown,
    exchangedBytes: Option[Long] = None,
    template: Option[QueryTemplate] = None,
    features: Option[PlanFeatures] = None
):
  /** The engine that ran all of the query; None if there were several, or none */
  def engine: Option[QueryEngine] =
    if engines.size == 1 then
      engines.headOption
    else
      None

object QueryUsage:
  /**
    * What the runs of one query used together, in their order, such as one that ran out of memory
    * and the next on another engine. It has no template, since its numbers aren't of one run
    */
  def total(runs: Seq[QueryUsage]): Option[QueryUsage] = runs
    .lastOption
    .map { last =>
      // One that ran on no engine has nothing to report
      val ran = runs.filter(_.engines.nonEmpty)
      QueryUsage(
        ran.flatMap(_.engines).distinct,
        last.outcome,
        runs.flatMap(_.queuedMillis).reduceOption(_ + _),
        Option.when(runs.forall(_.wallMillis.isDefined))(runs.flatMap(_.wallMillis).sum),
        ran.map(_.resources).reduceOption(_ + _).getOrElse(ResourceUsage.unknown),
        ran.flatMap(_.exchangedBytes).reduceOption(_ + _)
      )
    }

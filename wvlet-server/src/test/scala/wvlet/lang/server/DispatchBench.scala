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
package wvlet.lang.server

import wvlet.lang.api.v1.frontend.ClusterWorkerStatus
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QueryResult
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.api.v1.query.QueryUsage

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters.*

/**
  * Runs a list of queries on a server, one after another, and appends a [[MeasuredRun]] of each to
  * a file. `scripts/bench/dispatch.py` starts it, with the engines that the profiles connect to
  */
object DispatchBench:
  // More than any of the queries returns
  private val MaxRows = 100_000

  private object usages extends QueryCounters:
    private val byQuery                       = ConcurrentHashMap[String, QueryUsage]()
    override def onEvent(e: QueryEvent): Unit =
      e.usage.foreach(byQuery.put(e.queryId, _))
      super.onEvent(e)

    def of(id: String): QueryUsage =
      val deadline = System.currentTimeMillis() + 30_000
      while !byQuery.containsKey(id) && System.currentTimeMillis() < deadline do
        Thread.sleep(5)
      Option(byQuery.get(id)).getOrElse(throw IllegalStateException(s"No usage of query ${id}"))

  /**
    * `<dir> <list> <output> <seconds per query> <cluster port, 0 for none> <workers>`. A line of
    * the list has the template, its parameters, the engine, the round, the profile, and the query's
    * file, separated by tabs. Runs that the output has already are skipped
    */
  def main(args: Array[String]): Unit =
    val Array(folder, list, out, seconds, clusterPort, workers) = args: @unchecked

    val dir    = Path.of(folder)
    val output = Path.of(out)
    val done   =
      if Files.exists(output) then
        MeasuredRun.read(Seq(output)).map(r => (r.template, r.params, r.engine, r.round)).toSet
      else
        Set.empty
    val runs = Files.readAllLines(Path.of(list)).asScala.filter(_.nonEmpty).map(_.split("\t"))
    // The engine `auto` is the server's choice between local and cluster. It learns only from its
    // own runs, which an output file has apart from those of another
    val isAuto = runs.exists(_(2) == "auto")
    val base   = WvletServerConfig(
      port = 0,
      workDir = dir.resolve("work").toString,
      jobsDir = Some(
        dir
          .resolve(
            if isAuto then
              s"jobs-${output.getFileName}"
            else
              "jobs"
          )
          .toString
      ),
      clusterLearning =
        if isAuto then
          "trials"
        else
          "on"
    )
    val config =
      if clusterPort == "0" then
        base
      else
        base.copy(
          clusterPort = Some(clusterPort.toInt),
          clusterHost = sys.env("BENCH_CLUSTER_HOST")
        )
    WvletServer
      .design(config)
      .bindInstance[QueryCounters](usages)
      .withSession { session =>
        val service = session.build[QueryService]
        val cluster = session.build[ServerCluster]
        cluster.start()
        awaitWorkers(cluster, workers.toInt)
        runs.foreach { case Array(template, params, engine, round, profile, file) =>
          if !done((template, params, engine, round.toInt)) then
            val r = run(
              service,
              MeasuredRun(
                template,
                params,
                engine,
                round.toInt,
                QueryUsage(Nil, QueryOutcome.FAILED)
              ),
              profile,
              Files.readString(Path.of(file)),
              seconds.toInt * 1000L,
              output.resolveSibling("rows"),
              hasWorkers = workers.toInt > 0
            )
            println(
              Seq(template, params, engine, round, r.usage.outcome, r.millis.toLong).mkString("\t")
            )
            Files.writeString(
              output,
              s"${MeasuredRun.toJson(r)}\n",
              StandardOpenOption.CREATE,
              StandardOpenOption.APPEND
            )
        }
      }

  end main

  private def awaitWorkers(cluster: ServerCluster, n: Int): Unit =
    val deadline = System.currentTimeMillis() + 120_000
    def live     =
      cluster.status.fold(0)(_.workers.count(w => w.live && w.status == ClusterWorkerStatus.ACTIVE))
    while live < n do
      if System.currentTimeMillis() > deadline then
        throw IllegalStateException(s"${live} of ${n} workers joined")
      Thread.sleep(100)

  private def run(
      service: QueryService,
      r: MeasuredRun,
      profile: String,
      query: String,
      limitMillis: Long,
      rowsDir: Path,
      hasWorkers: Boolean
  ): MeasuredRun =
    // A session per engine keeps `use device` apart from the other queries
    def request(text: String) = QueryRequest(
      query = text,
      querySelection = QuerySelection.All,
      profile = Some(profile),
      maxRows = Some(MaxRows),
      sessionId = Some(s"${r.engine}-${profile}")
    )
    // Without a worker the default mode is local too, and it also estimates the input, which
    // DispatchReplay needs
    if r.engine == "cluster" || r.engine == "local" && hasWorkers then
      await(service, service.enqueue(request(s"use device ${r.engine}")).queryId, 60_000)
    val id        = service.enqueue(request(query)).queryId
    val isLimited = !await(service, id, limitMillis)
    if isLimited then
      service.cancel(id)
      await(service, id, 60_000)
    val info  = service.fetchNext(wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest(id, ""))
    val usage = usages.of(id)
    // A time of something else would look like a fast engine
    if usage.outcome == QueryOutcome.FINISHED && (
        r.engine != "auto" && usage.engines.map(_.kind) != Seq(r.engine) ||
          info.result.forall(_.isTruncated)
      )
    then
      throw IllegalStateException(s"${r.template} on ${r.engine} ran as ${usage}")
    r.copy(
      usage = usage,
      rows = info.result.filter(_ => info.status == QueryStatus.FINISHED).map(save(_, rowsDir)),
      limited = isLimited,
      error = info.errors.headOption.map(_.message.take(300))
    )

  end run

  private def await(service: QueryService, id: String, millis: Long): Boolean =
    val deadline   = System.currentTimeMillis() + millis
    def isFinished = service.detail(id).summary.status.isFinished
    while !isFinished && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    isFinished

  // Without the order, which engines may choose for equal keys, and with numbers of six digits, as
  // their decimals have other scales
  private def save(result: QueryResult, dir: Path): String =
    val rows   = result.rows.map(_.map(text).mkString("|")).sorted
    val digest = MessageDigest.getInstance("SHA-256")
    digest.update(rows.mkString("\n").getBytes(StandardCharsets.UTF_8))
    val hash = digest.digest().take(8).map(b => f"${b}%02x").mkString
    Files.createDirectories(dir)
    // To see how the rows of two engines differ
    Files.write(dir.resolve(s"${hash}.txt"), rows.asJava)
    hash

  private[server] def text(value: Any): String =
    value match
      case null =>
        "null"
      case v =>
        v.toString.toDoubleOption.filter(d => !d.isInfinite && !d.isNaN) match
          case Some(d) =>
            java.math.BigDecimal(d).round(java.math.MathContext(6)).stripTrailingZeros.toPlainString
          case None =>
            v.toString.stripTrailing

end DispatchBench

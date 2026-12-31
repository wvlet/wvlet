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

import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.Http
import wvlet.uni.http.HttpServer
import wvlet.uni.util.ULID

/**
  * Bulk transfer time of a remote result: the JSON path (`submitQuery` with `maxRows`, then
  * `getQueryInfo` polling every 100 ms, as `WvletServerClient` does, up to its limit of 100,000
  * rows) against the native protocol with and without prefetch. Runs only with
  * WVLET_NATIVE_PROTOCOL_BENCH=1; set the row counts with WVLET_NATIVE_PROTOCOL_BENCH_ROWS (default
  * `100000,1000000,10000000`)
  */
class NativeProtocolBench extends WvletDITest:

  private val enabled   = sys.env.get("WVLET_NATIVE_PROTOCOL_BENCH").contains("1")
  private val rowCounts = sys
    .env
    .get("WVLET_NATIVE_PROTOCOL_BENCH_ROWS")
    .map(_.split(",").map(_.trim.toLong).toSeq)
    .getOrElse(Seq(100000L, 1000000L, 10000000L))

  private val repeat = sys.env.get("WVLET_NATIVE_PROTOCOL_BENCH_REPEAT").map(_.toInt).getOrElse(3)

  initDesign:
    _.add(WvletServer.testDesign)

  private def baseUri = s"http://localhost:${dep[HttpServer].localPort}"

  // Four columns: two longs, a double, and a string. Only small ranges are unnested: unnesting
  // one large range is slow on the engine, which would hide the transfer time
  private def queryOf(rows: Long): String =
    s"from unnest(range(0, 1000)) as a(x) cross join unnest(range(0, 100)) as b(y) " +
      s"cross join unnest(range(0, ${rows / 100000})) as c(z) " +
      "select x, y * 1000 + z as y, x * 1.5 as d, z.to_string as s"

  private def timed[A](body: => A): (A, Long) =
    val start = System.nanoTime()
    val a     = body
    (a, (System.nanoTime() - start) / 1000000L)

  private def runJson(query: String, rows: Long): Long =
    val rpc = FrontendRPC.newRPCSyncClient(
      Http
        .client
        .withBaseUri(baseUri)
        .withRequestFilter(_.setHeader("Accept-Encoding", "identity"))
        .withReadTimeoutMillis(600000L)
        .withMaxResponseBytes(Int.MaxValue)
        .noRetry
        .newSyncClient
    )
    try
      val id =
        rpc
          .FrontendApi
          .submitQuery(
            QueryRequest(
              query = query,
              querySelection = QuerySelection.All,
              maxRows = Some(rows.toInt),
              sessionId = Some(ULID.newULIDString)
            )
          )
          .queryId
      var info = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, pageToken = "0"))
      while !info.status.isFinished do
        Thread.sleep(100)
        info = rpc.FrontendApi.getQueryInfo(QueryInfoRequest(id, pageToken = info.pageToken))
      if info.status != QueryStatus.FINISHED then
        throw IllegalStateException(s"JSON query ${id} ended as ${info.status}: ${info.errors}")
      info.result.map(_.rows.size.toLong).getOrElse(0L)
    finally
      rpc.close()

  end runJson

  private def runNative(query: String, prefetch: Int): Long =
    val client = WvletStatementClient(baseUri, prefetch = prefetch)
    try
      val r = client.execute(query)
      try r.batches.map(_.rows.size.toLong).sum
      finally r.close()
    finally
      client.close()

  private def runCountOnly(query: String): Long =
    val client = WvletStatementClient(baseUri)
    try
      val r = client.execute(s"${query}\ncount")
      try r.rows.next().head.asInstanceOf[Long]
      finally r.close()
    finally
      client.close()

  test("compare bulk transfer of the JSON and native paths") {
    if !enabled then
      ignore("Set WVLET_NATIVE_PROTOCOL_BENCH=1 to run the native protocol benchmark")
    val rt = Runtime.getRuntime
    info(
      s"host: ${java.net.InetAddress.getLocalHost.getHostName}, ${rt
          .availableProcessors()} cores, " +
        s"max heap ${rt.maxMemory() / (1L << 20)} MB, java ${System.getProperty("java.version")}"
    )
    for rows <- rowCounts do
      val query = queryOf(rows)
      // Warm up the engine and the code paths
      runNative(queryOf(100000), prefetch = 4)
      val paths: Seq[(String, () => Long)] =
        Seq(
          "query only (count)" -> (() => runCountOnly(query)),
          "native, prefetch 4" -> (() => runNative(query, 4)),
          "native, prefetch 1" -> (() => runNative(query, 1))
        ) ++
          Option.when(rows <= QueryService.MaxRows)(
            "JSON fetchNext" -> (() => runJson(query, rows))
          )
      for (name, run) <- paths do
        val times = (1 to repeat).map { _ =>
          System.gc()
          try
            val (n, ms) = timed(run())
            if name != "query only (count)" && n != rows then
              throw IllegalStateException(s"${name} read ${n} rows, expected ${rows}")
            ms.toString
          catch
            case e: Throwable =>
              s"failed (${e.getClass.getSimpleName}: ${Option(e.getMessage)
                  .getOrElse("")
                  .take(120)})"
        }
        info(f"rows=${rows}%,d ${name}%-20s ms: ${times.mkString(", ")}")
  }

end NativeProtocolBench

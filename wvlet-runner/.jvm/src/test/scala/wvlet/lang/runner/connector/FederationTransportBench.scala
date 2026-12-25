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
package wvlet.lang.runner.connector

import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.Batch
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.uni.test.UniTest

import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Paths

/**
  * Opt-in measurement of how the rows of a DuckDB part reach the wvlet engine: the text rows of
  * [[JdbcFragmentSource]] (`getString` parsed into the declared types) against DuckDB writing the
  * part with `COPY (<part>) TO '<tmp>.parquet'` and the engine reading the file with
  * [[ParquetSource]], both through [[RemoteFragmentSource.ofSQL]] (`parquet transport`, the path
  * federated statements take) and as one plain scan of the file per codec. Parts are TPC-H lineitem
  * at SF1 (orders up to `ORDERKEY_MAX` of a larger lineitem file): the whole table, a selective
  * filter, and four columns. Logs per path the median wall time, process CPU time (DuckDB's native
  * threads included), and bytes allocated on the reading thread.
  *
  * {{{
  *   WVLET_FEDERATION_TRANSPORT_BENCH=~/work/wvlet-bench-data/tpch-sf10/lineitem.parquet \
  *     ./sbt "runnerJVM/testOnly *FederationTransportBench"
  * }}}
  *
  * `WVLET_FEDERATION_TRANSPORT_BENCH_RUNS` sets the timed runs per path after one warm-up (default
  * 3), and `WVLET_FEDERATION_TRANSPORT_BENCH_ORDERKEY_MAX` the last order key loaded (default
  * 6,000,000, SF1 of an SF10 file).
  */
class FederationTransportBench extends UniTest:
  given QueryProgressMonitor = QueryProgressMonitor.noOp

  private val parts = Seq(
    "whole table"      -> "select * from lineitem",
    "selective filter" ->
      "select * from lineitem where l_shipdate >= date '1998-09-01' and l_discount >= 0.09",
    "four columns" -> "select l_orderkey, l_extendedprice, l_discount, l_shipdate from lineitem"
  )

  private case class Run(rows: Long, wallMs: Double, cpuMs: Double, allocMB: Double)

  test("measure text-row and Parquet transports of DuckDB parts") {
    sys.env.get("WVLET_FEDERATION_TRANSPORT_BENCH") match
      case None =>
        ignore(
          "Set WVLET_FEDERATION_TRANSPORT_BENCH=<lineitem parquet path> to run the transport probe"
        )
      case Some(lineitem) =>
        val runs   = sys.env.get("WVLET_FEDERATION_TRANSPORT_BENCH_RUNS").map(_.toInt).getOrElse(3)
        val maxKey = sys
          .env
          .get("WVLET_FEDERATION_TRANSPORT_BENCH_ORDERKEY_MAX")
          .map(_.toLong)
          .getOrElse(6000000L)
        val db = DuckDBConnector(WorkEnv())
        try
          db.execute(
            s"create table lineitem as select * from read_parquet('${lineitem}') " +
              s"where l_orderkey <= ${maxKey}"
          )
          measureAll(db, runs)
        finally
          db.close()
  }

  private def measureAll(db: DuckDBConnector, runs: Int): Unit =
    val mx = ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]
    val os = ManagementFactory
      .getOperatingSystemMXBean
      .asInstanceOf[com.sun.management.OperatingSystemMXBean]
    val tid = Thread.currentThread().threadId()
    val dir = Files.createDirectories(Paths.get("target/federation-transport-bench"))

    def measure(body: => Long): Run =
      val a0   = mx.getThreadAllocatedBytes(tid)
      val c0   = os.getProcessCpuTime
      val t0   = System.nanoTime()
      val rows = body
      val t1   = System.nanoTime()
      Run(
        rows,
        (t1 - t0) / 1e6,
        (os.getProcessCpuTime - c0) / 1e6,
        (mx.getThreadAllocatedBytes(tid) - a0) / 1e6
      )

    // Reads every value, as an operator over the part would
    def consume(batches: Iterator[Batch]): Long =
      var rows = 0L
      batches.foreach { b =>
        var c = 0
        while c < b.numColumns do
          val v = b.column(c)
          var i = 0
          while i < b.size do
            v.isNull(i)
            v.get(i)
            i += 1
          c += 1
        rows += b.size
      }
      rows

    // Typed by the part's column types, as federated statements declare them
    def fields(sql: String): Seq[NamedType] =
      db.runQuery(s"describe ${sql}") { rs =>
        val b = Seq.newBuilder[NamedType]
        while rs.next() do
          b += NamedType(Name.termName(rs.getString(1)), DataType.parse(rs.getString(2)))
        b.result()
      }

    def transport(sql: String, parquet: Boolean): Long =
      val source = RemoteFragmentSource
        .ofSQL(db, "part", sql, fields(sql), None, parquet = parquet)
        .asInstanceOf[JdbcFragmentSource]
      try
        val rows = consume(source.scan(ScanSpec()))
        source.readsParquet shouldBe parquet
        rows
      finally
        source.close()

    def parquet(sql: String, compression: String): Long =
      val file = dir.resolve(s"part-${System.nanoTime()}.parquet")
      try
        db.execute(s"copy (${sql}) to '${file}' (format parquet, compression ${compression})")
        consume(ParquetSource("part", file.toString).scan(ScanSpec()))
      finally
        Files.deleteIfExists(file)

    val paths: Seq[(String, String => Long)] = Seq(
      "text rows"          -> (sql => transport(sql, parquet = false)),
      "parquet transport"  -> (sql => transport(sql, parquet = true)),
      "parquet (snappy)"   -> (sql => parquet(sql, "snappy")),
      "parquet (no codec)" -> (sql => parquet(sql, "uncompressed"))
    )

    def median(xs: Seq[Double]): Double =
      val s = xs.sorted
      s(s.size / 2)

    val lines = Seq.newBuilder[String]
    lines += "| part | path | rows | wall (ms) | CPU (ms) | allocated (MB) |"
    lines += "|---|---|---|---|---|---|"
    parts.foreach { (label, sql) =>
      paths.foreach { (pathName, read) =>
        read(sql) // warm-up
        val rs = (1 to runs).map(_ => measure(read(sql)))
        rs.map(_.rows).distinct.size shouldBe 1
        lines +=
          f"| ${label} | ${pathName} | ${rs.head.rows}%,d | ${median(
              rs.map(_.wallMs)
            )}%.0f | ${median(rs.map(_.cpuMs))}%.0f | ${median(rs.map(_.allocMB))}%.0f |"
      }
    }
    val report = lines.result().mkString("\n")
    info(s"\n${report}")
    Files.writeString(dir.resolve("report.md"), report)

  end measureAll

end FederationTransportBench

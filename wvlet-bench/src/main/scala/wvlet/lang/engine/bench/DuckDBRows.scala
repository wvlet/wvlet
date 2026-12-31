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
package wvlet.lang.engine
package bench

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.plan.Relation
import wvlet.uni.cli.launcher.option
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.sql.Connection
import java.sql.DriverManager
import scala.util.control.NonFatal

/** The options of `engine-bench duckdb-rows` */
case class DuckDBRowsOption(
    @option(prefix = "--suite", description = "The queries to run: tpch or tpcds (default tpch)")
    suite: String = "tpch",
    @option(
      prefix = "--data",
      description =
        "A folder of the suite's <table>.parquet files, or <table>/ folders of Parquet files " +
          "(required)"
    )
    data: String = "",
    @option(prefix = "--sf", description = "The data's scale factor, which q11 depends on (1)")
    sf: Double = 1.0,
    @option(prefix = "--queries", description = "Comma-separated queries, e.g. q1,q6 (default all)")
    queries: String = "",
    @option(
      prefix = "--rows-dir",
      description = "The folder to write each query's rows to (required)"
    )
    rowsDir: String = "",
    @option(
      prefix = "--memory-limit",
      description = "DuckDB's memory_limit, e.g. 90GB (default DuckDB's, 80% of the memory)"
    )
    memoryLimit: String = "",
    @option(
      prefix = "--temp-dir",
      description = "DuckDB's folder for spill files (default <rows-dir>/tmp)"
    )
    tempDir: String = "",
    @option(
      prefix = "--max-temp-size",
      description = "The most DuckDB may spill, e.g. 400GB (default DuckDB's, 90% of the free disk)"
    )
    maxTempSize: String = "",
    @option(prefix = "--timeout", description = "Seconds before a query is given up (default 1200)")
    timeout: Int = 1200,
    @option(
      prefix = "--retry",
      description =
        "Run the queries that failed or timed out before again, instead of skipping them"
    )
    retry: Boolean = false
):
  /** Check the options before starting a JVM */
  def validate(): Unit =
    DistributedBench.suiteOf(suite)
    if !File(data).isDirectory then
      throw StatusCode.INVALID_ARGUMENT.newException(s"--data '${data}' is not a folder")
    if rowsDir.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException("--rows-dir is required")
    if timeout <= 0 then
      throw StatusCode.INVALID_ARGUMENT.newException(s"--timeout must be positive: ${timeout}")

end DuckDBRowsOption

/**
  * `engine-bench duckdb-rows`: DuckDB's rows of a suite, written once to `<rows-dir>/<query>.rows`
  * so that every cluster configuration is compared with the same reference. `<rows-dir>/duckdb.tsv`
  * gets a line per query run: its time, row count, and the error of a query DuckDB couldn't finish.
  */
object DuckDBRows extends LogSupport:
  private def fileOf(dir: File, query: String): File = File(dir, s"${query}.rows")

  /** Compare a query's rows with the ones DuckDB wrote to `dir` */
  def compareWith(dir: File, query: String, q: Relation, actual: File)(using
      Context
  ): ContentsCheck =
    val f = fileOf(dir, query)
    if !f.exists() then
      ContentsCheck(ContentsStatus.NotCompared, s"no DuckDB rows in ${f}")
    else
      val expected = BenchContents.read(f)
      val order    = BenchContents.orderOf(q, sqlOf(q), expected.columns)
      BenchContents.compare(expected, BenchContents.read(actual), order)

  /** Fail when `dir` holds the rows of another suite, scale factor, or data folder */
  private def checkSource(dir: File, opts: DuckDBRowsOption): Unit =
    val source = s"suite ${opts.suite}, sf ${opts.sf}, data ${File(opts.data).getCanonicalPath}\n"
    val f      = File(dir, "source.txt").toPath
    if !Files.exists(f) then
      Files.writeString(f, source)
    else if Files.readString(f) != source then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${dir} holds rows of ${Files.readString(f).trim}, not ${source.trim}")

  /** Fail when `dir` holds the rows of another suite or scale factor, or none at all */
  private[bench] def checkRowsOf(dir: File, suite: String, sf: Double): Unit =
    val f = File(dir, "source.txt").toPath
    if Files.exists(f) && !Files.readString(f).startsWith(s"suite ${suite}, sf ${sf}, ") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${dir} holds rows of ${Files.readString(f).trim}, not of ${suite} at sf ${sf}"
        )
    if !Option(dir.list()).exists(_.exists(_.endsWith(".rows"))) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${dir} holds no rows of DuckDB")

  private def failedBefore(tsv: Path): Set[String] =
    if Files.exists(tsv) then
      Files
        .readString(tsv)
        .linesIterator
        .map(_.split("\t", -1))
        .collect { case Array(q, _, "-1", _*) =>
          q
        }
        .toSet
    else
      Set.empty

  private def sqlOf(q: Relation)(using Context): String =
    GenSQL.generateSQLFromRelation(q, addHeader = false).sql

  private def connect(opts: DuckDBRowsOption, tables: Seq[String], temp: File): Connection =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn                        = DriverManager.getConnection("jdbc:duckdb:")
    def set(k: String, v: String)   = EngineBench.execute(conn, s"set ${k} = '${v}'")
    def setIf(k: String, v: String) = Option(v).filter(_.nonEmpty).foreach(set(k, _))
    temp.mkdirs()
    set("temp_directory", temp.getPath)
    setIf("memory_limit", opts.memoryLimit)
    setIf("max_temp_directory_size", opts.maxTempSize)
    EngineBench.execute(conn, "set preserve_insertion_order = false")
    EngineBench.createViews(conn, opts.data, tables)
    conn

  /** Run the queries that have no rows yet */
  def run(opts: DuckDBRowsOption): Unit =
    val suite = DistributedBench.suiteOf(opts.suite)
    val dir   = File(opts.rowsDir)
    dir.mkdirs()
    checkSource(dir, opts)
    val temp    = Option(opts.tempDir).filter(_.nonEmpty).map(File(_)).getOrElse(File(dir, "tmp"))
    val tsv     = File(dir, "duckdb.tsv").toPath
    val skipped =
      if opts.retry then
        Set.empty[String]
      else
        failedBefore(tsv)
    val conn = connect(opts, suite.tablesIn(opts.data), temp)
    try
      val todo = DistributedBench
        .queriesOf(suite, EngineBenchMain.list(opts.queries), opts.sf)
        .filterNot(q => fileOf(dir, q.name).exists() || skipped(q.name))
      for DistributedBench.SuiteQuery(name, q, context) <- todo do
        val part  = File(dir, s"${name}.rows.tmp")
        val sql   = sqlOf(q)(using context)
        val start = System.nanoTime()
        val error =
          try
            BenchContents.writeDuckDB(part, conn, sql, opts.timeout)
            Files.move(part.toPath, fileOf(dir, name).toPath, StandardCopyOption.ATOMIC_MOVE)
            ""
          catch
            case NonFatal(e) =>
              Files.deleteIfExists(part.toPath)
              s"${e.getMessage}".replaceAll("\\s+", " ").take(300)
        val ms   = (System.nanoTime() - start) / 1_000_000
        val rows =
          if error.isEmpty then
            BenchContents.read(fileOf(dir, name)).rows.size
          else
            -1
        val line = s"${name}\t${ms}\t${rows}\t${error}"
        info(line)
        Files.writeString(tsv, line + "\n", StandardOpenOption.CREATE, StandardOpenOption.APPEND)
    finally
      conn.close()

  end run

end DuckDBRows

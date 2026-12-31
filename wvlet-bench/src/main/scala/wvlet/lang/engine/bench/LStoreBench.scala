/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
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
import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.RewriteOptions
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Batch
import wvlet.lang.model.plan.Relation
import wvlet.uni.cli.launcher.option
import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.file.Files

/** What `engine-bench tpch|tpcds --lstore` compares the L-Store tables with */
enum LStoreBaseline:
  /** The tables' own data files, read as a plain folder of Parquet files */
  case Files

  /** The Parquet files the tables were loaded from */
  case Source

object LStoreBaseline:
  def parse(s: String): Option[LStoreBaseline] =
    s.trim.toLowerCase match
      case "" =>
        None
      case "files" =>
        Some(Files)
      case "source" =>
        Some(Source)
      case other =>
        throw IllegalArgumentException(s"--lstore must be files or source, but got ${other}")

/** L-Store databases loaded from Parquet files, for benchmarks */
private[bench] object LStoreBench extends LogSupport:
  /** The rows of a loaded data file: about 130 MB of TPC-H lineitem */
  val FileRows: Long = 3000000L

  /** A data file ends at this size, as on an object store */
  val DataFileBytes: Long = 128L * 1024 * 1024

  /** The settings of the S3 server at `endpoint`, or the default ones */
  def s3Settings(endpoint: Option[String]): S3Settings =
    endpoint.fold(S3Settings.default)(S3Settings.default.withPathStyle(true).withEndpoint(_))

  def open(
      root: String,
      s3: S3Settings = S3Settings.default,
      rowGroupRows: Option[Int] = None
  ): LogWarehouse =
    val w =
      new LogWarehouse(
        root,
        LogWarehouse.openOrCreate(root, s3 = s3),
        dataFileBytes = Some(DataFileBytes),
        rowGroupRows = rowGroupRows
      )
    w.refresh()
    w

  /** The table property that tells what a table was loaded from, set once it is complete */
  val LoadedProperty = "bench.loaded"

  /** Whether table `table` is complete. One loaded from something else than `from` is an error */
  def isLoaded(w: LogWarehouse, table: String, from: String): Boolean =
    w.exists(table) && (
      w.propertiesAt(table, w.catalog.latest.seq).flatMap(_.get(LoadedProperty)) match
        case Some(`from`) =>
          true
        case None | Some("") =>
          false
        case Some(other) =>
          throw BenchFailed(
            s"${table} in ${w.root} is ${other}, not ${from}: use another database folder"
          )
    )

  /** The least rows of a file when a load names the number of files */
  private val MinFileRows = 10000L

  /**
    * Loads `source` as table `table` in one commit, unless it is there, in `files` files or, when
    * 0, files of [[FileRows]] rows. `rowGroupRows` is what `w` was opened with, 0 for the default
    */
  def loadOnce(
      w: LogWarehouse,
      table: String,
      source: ParquetSource,
      sf: Double,
      files: Int = 0,
      rowGroupRows: Int = 0
  ): Unit =
    // A table of another layout is another table
    val layout =
      Option.when(files > 0)(s" in ${files} files").getOrElse("") +
        Option.when(rowGroupRows > 0)(s" with row groups of ${rowGroupRows} rows").getOrElse("")
    val from = s"${table} of ${File(source.path).getAbsolutePath} at sf ${sf}${layout}"
    if !isLoaded(w, table, from) then
      val rows =
        if files > 0 then
          (source.estimatedRows.getOrElse(0L) / files + 1).max(MinFileRows)
        else
          FileRows
      load(w, table, source, from, rows)

  // Loads the rows of `source` in their order
  private def load(
      w: LogWarehouse,
      table: String,
      source: TableSource,
      from: String,
      fileRows: Long
  ): Unit =
    val start                  = System.nanoTime()
    val splits                 = source.scanSplits(ScanSpec())
    val parts: Iterator[Batch] = splits
      .map(_.parts.iterator.flatMap(_()))
      .getOrElse(source.scan(ScanSpec()))
      .filter(_.size > 0)
    val schema        = source.schema
    var pending       = Vector.empty[Batch]
    var rows          = 0L
    var written       = false
    def flush(): Unit =
      if written then
        w.append(table, schema, pending)
      else
        w.replace(table, schema, pending)
      written = true
      pending = Vector.empty
      rows = 0L
    w.beginTransaction()
    try
      parts.foreach { b =>
        var at = 0
        while at < b.size do
          val until = (at + fileRows - rows).min(b.size).toInt
          pending :+= (
            if until - at == b.size then
              b
            else
              b.slice(at, until)
          )
          rows += until - at
          at = until
          if rows >= fileRows then
            flush()
      }
      if pending.nonEmpty || !written then
        flush()
      w.setProperties(table, Map(LoadedProperty -> from))
      w.endTransaction(publish = true)
    catch
      case e: Throwable =>
        w.endTransaction(publish = false)
        throw e
    finally
      splits.foreach(_.close())
    w.refresh()
    info(f"Loaded ${table} into ${w.root} in ${(System.nanoTime() - start) / 1e9}%.1f s")

  end load

  /**
    * The folder of `table`'s data files, which must hold no other Parquet file. On S3 it is a glob
    * of the folder's files, which aren't checked: the results of both sides are compared
    */
  def dataFolder(w: LogWarehouse, table: String): String =
    val files = dataFiles(w, table)
    if w.root.startsWith("s3://") then
      files.map(f => f.take(f.lastIndexOf('/'))).distinct match
        case Seq(folder) =>
          s"${folder}/*.parquet"
        case folders =>
          throw BenchFailed(s"The files of ${table} are in ${folders.size} folders")
    else
      localFolder(w, table, files)

  private def localFolder(w: LogWarehouse, table: String, files: Seq[String]): String =
    val folders = files.map(f => File(f).getParentFile).distinct
    val listed  = folders.flatMap(d => Option(d.listFiles()).toSeq.flatten).map(_.getName).toSet
    if folders.size != 1 || listed != files.map(f => File(f).getName).toSet then
      throw BenchFailed(
        s"The files of ${table} aren't the only ones of a folder: remove ${w.root} to load it again"
      )
    folders.head.getPath

  private def dataFiles(w: LogWarehouse, table: String): Seq[String] =
    val view = w.catalog.latest
    val id   =
      view
        .tableNamed(table, None)
        .getOrElse(
          throw BenchFailed(s"${w.root} has no table ${table}: remove it to load it again")
        )
        ._1
    view.files(id).map((_, p) => s"${w.root.stripSuffix("/")}/${p.file.path}")

end LStoreBench

/** The options of `engine-bench upserts` */
case class UpsertBenchOption(
    @option(prefix = "--sf", description = "TPC-H scale factor (default 1)")
    sf: Double = 1.0,
    @option(
      prefix = "--percents",
      description = "Comma-separated percentages of lineitem's rows to upsert (default 1,10,30)"
    )
    percents: String = "1,10,30",
    @option(
      prefix = "--pattern",
      description =
        "The rows upserted: random (all over the table) or recent (those of the last orders; " +
          "default random)"
    )
    pattern: String = "random",
    @option(prefix = "--commits", description = "Upsert the rows in this many commits (default 1)")
    commits: Int = 1,
    @option(prefix = "--queries", description = "Comma-separated queries (default all)")
    queries: String = "",
    @option(prefix = "--runs", description = "Timed runs per query and table after one (5)")
    runs: Int = 5,
    @option(
      prefix = "--ab",
      description = "Also time the upserted table with these optimizations off (comma-separated)"
    )
    ab: String = "",
    @option(
      prefix = "--db",
      description =
        "The database, a local folder or s3://, loaded once (default target/lstore-upserts-sf<sf>)"
    )
    db: String = "",
    @option(prefix = "--s3-endpoint", description = "The endpoint of the S3 server of --db")
    s3Endpoint: Option[String] = None,
    @option(prefix = "--load-only", description = "Load the tables and stop")
    loadOnly: Boolean = false,
    @option(
      prefix = "--data-dir",
      description = "A folder of the TPC-H <table>.parquet files (default: generated)"
    )
    dataDir: String = "",
    @option(
      prefix = "--out-dir",
      description = "Folder of the report (default target/engine-bench)"
    )
    outDir: String = "target/engine-bench"
):
  def percentages: Seq[Int] = EngineBenchMain.list(percents).map(_.toInt)

  /** Check the options before starting a JVM */
  def validate(): Unit =
    def require(ok: Boolean, message: String): Unit =
      if !ok then
        throw StatusCode.INVALID_ARGUMENT.newException(message)
    require(
      percentages.nonEmpty && percentages.forall(p => p > 0 && p <= 100),
      s"--percents must be from 1 to 100, but got ${percents}"
    )
    require(
      Set("random", "recent")(pattern),
      s"--pattern must be random or recent, but got ${pattern}"
    )
    require(commits >= 1, s"--commits must be at least 1, but got ${commits}")
    require(runs >= 1, s"--runs must be at least 1, but got ${runs}")
    val unknown = EngineBenchMain.list(queries).filterNot(UpsertBench.queries.map(_._1).toSet)
    require(
      unknown.isEmpty,
      s"Unknown queries ${unknown.mkString(", ")}: ${UpsertBench.queries.map(_._1).mkString(", ")}"
    )
    OptimizerOptions.parse(ab)

  private[bench] def s3Settings: S3Settings = LStoreBench.s3Settings(s3Endpoint)

end UpsertBenchOption

/**
  * `engine-bench upserts`: reads of a table with delete files. TPC-H lineitem gets a percentage of
  * its rows upserted by key, and each query runs on it (`deletes`), on a copy compacted after the
  * same upserts (`compacted`), and with `--ab` on the first with some optimizations off (`off`),
  * the arms taking turns to go first. All must return the same rows
  */
private[bench] object UpsertBench extends LogSupport:
  import EngineBench.*

  private val keys = Seq("l_orderkey", "l_linenumber")

  /** Name and SQL of each query, over table `$t` */
  val queries: Seq[(String, String)] = Seq(
    "count" -> "select count(*) as n from $t",
    "scan"  -> (
      "select sum(l_extendedprice) as p, sum(l_quantity) as q, max(l_comment) as c, " +
        "max(l_shipinstruct) as i, min(l_receiptdate) as d from $t"
    ),
    "point" -> "select l_linenumber, l_quantity, l_comment from $t where l_orderkey = $k",
    "range" -> (
      "select count(*) as n, sum(l_quantity) as q from $t " +
        "where l_orderkey between $k and $k + 20000"
    ),
    "selective" -> (
      "select count(*) as n, sum(l_extendedprice) as p, max(l_comment) as c from $t " +
        "where l_shipdate = date '1995-03-15' and l_quantity < 10"
    ),
    "aggregate" -> (
      "select l_returnflag, l_linestatus, sum(l_quantity) as q, " +
        "sum(l_extendedprice * (1 - l_discount)) as p, avg(l_discount) as d, count(*) as n " +
        "from $t where l_shipdate <= date '1998-09-02' group by l_returnflag, l_linestatus"
    ),
    "join" -> (
      "select o_orderpriority, count(*) as n, sum(l_extendedprice) as p " +
        "from orders join $t on o_orderkey = l_orderkey " +
        "where o_orderdate >= date '1995-01-01' and o_orderdate < date '1995-04-01' " +
        "group by o_orderpriority"
    )
  )

  private def compile(sql: String): (Relation, Context) = compileQuery(
    CompilationUnit.fromSqlString(sql),
    "The query"
  )

  private def rowsOf(e: WvletEngine, sql: String): Seq[String] =
    val (q, ctx) = compile(sql)
    e.execute(q)(using ctx).toExternalRows().map(_.mkString("|")).sorted

  /** The condition of the rows that commit `c` of `n` upserts, together `percent` % of the table */
  private def upserted(pattern: String, percent: Int, c: Int, n: Int, maxKey: Long): String =
    if pattern == "recent" then
      val first         = maxKey - maxKey * percent / 100
      def bound(i: Int) = first + (maxKey - first) * i / n
      s"l_orderkey > ${bound(c)} and l_orderkey <= ${bound(c + 1)}"
    else
      def bound(i: Int) = percent.toLong * 100 * i / n
      val hash          = "((l_orderkey * 7919 + l_linenumber * 104729) % 10000)"
      s"${hash} >= ${bound(c)} and ${hash} < ${bound(c + 1)}"

  private def register(e: WvletEngine, w: LogWarehouse): Unit = w.tables.foreach(e.catalog.register)

  /** The upserted table and its compacted copy, for `percent` */
  private def tableNames(o: UpsertBenchOption, percent: Int): (String, String) =
    val name = s"lineitem_${o.pattern}_${percent}_${o.commits}"
    (name, s"${name}_compacted")

  private def load(o: UpsertBenchOption, w: LogWarehouse, dataDir: String): Unit =
    def source(t: String) = ParquetSource(t, s"${dataDir}/${t}.parquet")
    val lineitem          = source("lineitem")
    Seq("orders", "lineitem").foreach(t => LStoreBench.loadOnce(w, t, source(t), o.sf))
    val e = WvletEngine()
    e.catalog.register(lineitem)
    lazy val maxKey = rowsOf(e, "select max(l_orderkey) as k from lineitem").head.toLong
    val names       = lineitem.schema.names
    val keyAt       = keys.map(names.indexOf(_)).toArray
    val columns     = names
      .map {
        case "l_quantity" =>
          "cast(l_quantity + 1 as decimal(15,2)) as l_quantity"
        case c =>
          c
      }
      .mkString(", ")
    // Makes table `t` once from a clone of table `of`, which shares its data files
    def changedClone(t: String, of: String)(change: => Unit): Unit =
      if !LStoreBench.isLoaded(w, t, t) then
        if w.exists(t) then
          w.drop(t)
        w.refresh()
        w.cloneTable(t, of, None)
        w.setProperties(t, Map(LStoreBench.LoadedProperty -> ""))
        change
        w.setProperties(t, Map(LStoreBench.LoadedProperty -> t))
        w.refresh()
        val view   = w.catalog.latest
        val id     = view.tableNamed(t, None).get._1
        val files  = view.files(id).map(_._2.file)
        val hidden = view.deleteFiles(id).map(_._2.file.rows)
        info(
          s"${t}: ${files.size} data files, ${files.map(_.bytes).sum >> 20} MB, ${hidden
              .size} delete files of ${hidden.sum} keys"
        )
    o.percentages
      .foreach { p =>
        val (deletes, compacted) = tableNames(o, p)
        changedClone(deletes, "lineitem") {
          (0 until o.commits).foreach { c =>
            val changed  = upserted(o.pattern, p, c, o.commits, maxKey)
            val (q, ctx) = compile(s"select ${columns} from lineitem where ${changed}")
            val rows     = e.execute(q)(using ctx).batches.filter(_.size > 0)
            w.upsertByKey(deletes, lineitem.schema, keys, rows.map(_.select(keyAt)), rows)
          }
        }
        changedClone(compacted, deletes) {
          w.rewriteFiles(compacted, RewriteOptions().withDeleteCoverage(0))
        }
      }

  end load

  def run(o: UpsertBenchOption, environment: Seq[String]): Unit =
    val dataDir = Option(o.dataDir).filter(_.nonEmpty).getOrElse(prepareData(o.sf))
    val root    = Option(o.db)
      .filter(_.nonEmpty)
      .getOrElse(s"target/lstore-upserts-sf${sfLabel(o.sf)}")
    val w = LStoreBench.open(root, o.s3Settings)
    load(o, w, dataDir)
    if !o.loadOnly then
      time(o, w, environment)

  // The engine over the tables of `w` with the optimizations `ab` off
  private def engineWithout(ab: String, o: UpsertBenchOption, w: LogWarehouse): WvletEngine =
    val options = OptimizerOptions
      .fromSystem()
      .withDisabled(OptimizerOptions.parse(ab).disabled.toSeq*)
    val e        = WvletEngine(optimizer = options, s3 = o.s3Settings)
    val property = OptimizerOptions.PropertyName
    val before   = sys.props.get(property)
    // A warehouse reads the system's options as it makes its tables
    sys.props(property) = options.disabled.map(_.name).mkString(",")
    try register(e, LStoreBench.open(w.root, o.s3Settings))
    finally
      before match
        case Some(v) =>
          sys.props(property) = v
        case None =>
          sys.props.remove(property)
    e

  private def time(o: UpsertBenchOption, w: LogWarehouse, environment: Seq[String]): Unit =
    val on = WvletEngine(s3 = o.s3Settings)
    register(on, w)
    val off    = Option(o.ab).filter(_.nonEmpty).map(engineWithout(_, o, w))
    val picked = EngineBenchMain.list(o.queries).toSet
    val key    = rowsOf(on, "select max(o_orderkey) as k from orders").head.toLong / 2 / 32 * 32 + 1
    val lines  = Seq.newBuilder[String]
    val report = Seq.newBuilder[String]
    val failed = Seq.newBuilder[String]
    lines += "percent\tquery\tarm\trun\tms\tcpu_ms"
    for
      p           <- o.percentages
      (name, sql) <- queries
      if picked.isEmpty || picked(name)
    do
      val (deletes, compacted) = tableNames(o, p)
      val arms                 =
        Seq(("compacted", on, compacted), ("deletes", on, deletes)) ++
          off.map(e => ("off", e, deletes))
      val times = scala.collection.mutable.Map.empty[String, Vector[Double]]
      val rows  = arms.map { (arm, e, t) =>
        val (q, ctx)                    = compile(sql.replace("$t", t).replace("$k", key.toString))
        def once(run: Int): Seq[String] =
          val cpu0  = processCpuNanos()
          val start = System.nanoTime()
          val r     = e.execute(q)(using ctx)
          readAll(r.batches)
          val ms  = (System.nanoTime() - start) / 1e6
          val cpu = (processCpuNanos() - cpu0) / 1e6
          if run > 0 then
            times(arm) = times.getOrElse(arm, Vector.empty) :+ ms
          lines += f"${p}\t${name}\t${arm}\t${run}\t${ms}%.1f\t${cpu}%.1f"
          r.toExternalRows().map(_.mkString("|")).sorted
        // Run 0 warms up: it also opens the footers and reads the delete files' keys
        (arm, once, once(0))
      }
      (1 to o.runs).foreach { r =>
        val k = r % rows.size
        (rows.drop(k) ++ rows.take(k)).foreach((_, once, _) => once(r))
      }
      val same = rows.map(_._3).distinct.size == 1
      if !same then
        failed += s"${name} at ${p}%"
      val base = median(times("compacted").sorted)
      report += s"${p}%\t${name}\t" +
        arms
          .map { (arm, _, _) =>
            val m = median(times(arm).sorted)
            f"${arm} ${m}%.1f ms (${m / base}%.2fx)"
          }
          .mkString("\t") + (
          if same then
            ""
          else
            "\tROWS DIFFER"
        )
    end for
    File(o.outDir).mkdirs()
    val name = s"upserts-${o.pattern}-${o.commits}-sf${sfLabel(o.sf)}"
    val tsv  = File(o.outDir, s"${name}.tsv").toPath
    Files.writeString(
      File(o.outDir, s"${name}.env.txt").toPath,
      (environment ++ machineLines).mkString("", "\n", "\n")
    )
    Files.writeString(tsv, lines.result().mkString("", "\n", "\n"))
    info(s"Medians of ${o.runs} runs, x compacted:\n${report.result().mkString("\n")}")
    info(s"Wrote ${tsv}")
    if failed.result().nonEmpty then
      throw BenchFailed(s"The arms' rows differ: ${failed.result().mkString(", ")}")

  end time

end UpsertBench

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

import wvlet.lang.engine.distributed.ClusterTlsConfig
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.uni.cloud.parquet.ColumnVector
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

class EngineBenchMainTest extends UniTest:
  import BenchJvms.*

  test("reject a misspelled option instead of running the defaults") {
    val e = intercept[IllegalArgumentException](
      EngineBenchMain.validate(Seq("tpch", "--pases", "10"))
    )
    e.getMessage shouldContain "--pases"
  }

  test("reject an unknown command and an extra argument") {
    intercept[IllegalArgumentException](EngineBenchMain.validate(Seq("tpc-h")))
    intercept[IllegalArgumentException](EngineBenchMain.validate(Seq("tpch", "q1")))
    intercept[IllegalArgumentException](EngineBenchMain.validate(Seq("tpch", "--sf")))
  }

  test("take the median of times in run order") {
    EngineBench.median(Seq(30.0, 10.0, 20.0)) shouldBe 20.0
    EngineBench.median(Seq(40.0, 10.0, 30.0, 20.0)) shouldBe 25.0
    EngineBench.median(Nil) shouldBe 0.0
  }

  test("accept every form of known options") {
    EngineBenchMain.validate(
      Seq(
        "tpch",
        "--sf",
        "10",
        "--queries=q1,q6",
        "--contents",
        "--time-compile=false",
        "--jvm-opt=-XX:+UseZGC",
        "--jvm-opt",
        "-Xss4m",
        "--help"
      )
    )
    EngineBenchMain.validate(Seq("mixed", "--toggles", "fair_coordinators"))
    EngineBenchMain.validate(
      Seq("dist", "--data", "d", "--workers=local@a,ssh:h@b", "--slots", "4", "--skip-local")
    )
    EngineBenchMain.validate(Seq("--help"))
  }

  test("time L-Store tables with rows upserted by key against compacted ones") {
    intercept[WvletLangException](UpsertBenchOption(percents = "0").validate())
    intercept[WvletLangException](UpsertBenchOption(queries = "q1").validate())
    val out = Files.createTempDirectory(Paths.get("target"), "upsert-bench-test").toString
    Seq("random", "recent").foreach { pattern =>
      UpsertBench.run(
        UpsertBenchOption(
          percents = "10",
          pattern = pattern,
          commits = 2,
          runs = 1,
          ab = "lstore_delete_pruning",
          db = s"${out}/db",
          dataDir = "spec/tpch/data",
          outDir = out
        ),
        Nil
      )
      // Three arms, a warm-up and one run each
      Files.readAllLines(Paths.get(out, s"upserts-${pattern}-2-sf1.tsv")).size shouldBe
        1 + UpsertBench.queries.size * 3 * 2
    }
  }

  test("compare L-Store tables with their data files and with the files they came from") {
    val out = Files.createTempDirectory(Paths.get("target"), "lstore-bench-test").toString
    LStoreBaseline.parse("") shouldBe None
    intercept[IllegalArgumentException](LStoreBaseline.parse("both"))
    Seq("files", "source").foreach { baseline =>
      val opts = EngineBenchOption(
        queries = "q1,q3",
        runs = 1,
        lstore = baseline,
        lstoreDir = s"${out}/db",
        outDir = s"${out}/${baseline}",
        contents = true
      )
      EngineBench.runBench(
        "tpch",
        "spec/tpch",
        "spec/tpch/data",
        EngineBench.tables,
        opts.benchOptions(Nil)
      )
      Files.readAllLines(Paths.get(opts.outDir, "tpch-sf1-ab.tsv")).size shouldBe 3
    }
    // Neither a database loaded at another scale nor one of another layout is taken for this one
    val nation = ParquetSource("nation", "spec/tpch/data/nation.parquet")
    intercept[BenchFailed](
      LStoreBench.loadOnce(LStoreBench.open(s"${out}/db"), "nation", nation, 10)
    )
    LStoreBench.loadOnce(LStoreBench.open(s"${out}/db"), "nation", nation, 1)
    intercept[BenchFailed](
      LStoreBench.loadOnce(LStoreBench.open(s"${out}/db"), "nation", nation, 1, files = 2)
    ).getMessage shouldContain "2 files"
    intercept[BenchFailed](
      LStoreBench.loadOnce(LStoreBench.open(s"${out}/db"), "nation", nation, 1, rowGroupRows = 10)
    ).getMessage shouldContain "10 rows"
  }

  test("write the same rows as Parquet and MPC1 files, and time them") {
    intercept[WvletLangException](FormatBenchOption(formats = "orc").validate())
    intercept[WvletLangException](FormatBenchOption(rowsPerFile = "many").validate())
    intercept[WvletLangException](FormatBenchOption(select = 0).validate())
    intercept[WvletLangException](FormatBenchOption(formats = "parquet-snappy-0mb").validate())
    intercept[WvletLangException](FormatBenchOption(formats = "mpc1-gzip-4mb").validate())
    intercept[WvletLangException](FormatBenchOption(formats = "parquet-snappy-4mb-8mb").validate())
    intercept[WvletLangException](FormatBenchOption(threads = "0").validate())
    intercept[WvletLangException](FormatBenchOption(s3Path = Some("/data")).validate())
    intercept[WvletLangException](FormatBenchOption(s3Endpoint = Some("http://h:1")).validate())
    val out  = Files.createTempDirectory(Paths.get("target"), "format-bench-test")
    val opts = FormatBenchOption(
      rows = 2500,
      // 5000 is more than the rows, so it is the 2500 of one file
      rowsPerFile = "1000,2500,5000",
      runs = 1,
      warmup = 0,
      threads = "1,2",
      dataDir = "spec/tpch/data",
      outDir = out.toString
    )
    opts.validate()
    FormatBench.run(opts, Nil)
    val times = BenchJvms.readTsv(out.resolve("formats.tsv").toFile)
    // A write for every format and one only for Parquet's four, and with each number of threads, 9
    // reads for every format and 3 only for Parquet's
    times.rows.size shouldBe 2 * (6 + 4 + 2 * (9 * 6 + 3 * 4))
    val sizes = BenchJvms.readTsv(out.resolve("formats.sizes.tsv").toFile)
    sizes.rows.size shouldBe 2 * 17 * 6
    // The files themselves are removed
    Files.list(out).filter(Files.isDirectory(_)).count() shouldBe 0L
  }

  test("time only the selected operations, on files with small row groups") {
    val out  = Files.createTempDirectory(Paths.get("target"), "format-bench-ops-test")
    val opts = FormatBenchOption(
      rows = 60000,
      rowsPerFile = "60000",
      formats = "parquet-none,parquet-none-1mb",
      ops = "read all,range",
      runs = 1,
      warmup = 0,
      threads = "3",
      dataDir = "spec/tpch/data",
      outDir = out.toString
    )
    opts.validate()
    intercept[WvletLangException](FormatBench.run(opts.copy(ops = "read-all"), Nil))
    val names = Seq("read all", "read all by column", "range")
    opts.copy(ops = "read all").selected(names) shouldBe Set("read all")
    opts.copy(ops = "read,range").selected(names) shouldBe names.toSet
    FormatBench.run(opts, Nil)
    BenchJvms.readTsv(out.resolve("formats.tsv").toFile).rows.size shouldBe 2 * 5
    val sizes  = Files.readAllLines(out.resolve("formats.sizes.tsv")).asScala.map(_.split("\t"))
    val groups = sizes.filter(_(1) == "total").map(r => r(2) -> r(4).toInt).toMap
    groups("parquet-none") shouldBe 1
    (groups("parquet-none-1mb") > 1) shouldBe true
  }

  test("compare files of data made from lineitem, with nulls, many columns, and nested values") {
    intercept[WvletLangException](FormatBenchOption(data = "nulls-0").validate())
    val lineitem            = FormatBenchData.load("spec/tpch/data/lineitem.parquet", 500)
    def shape(name: String) = FormatBenchData.shapeOf(name)(lineitem)
    def keys(name: String)  = shape(name).column("l_orderkey").rowsOf
    extension (c: ColumnVector)
      def rowsOf = (0 until c.size).map(c.getValue)
    (keys("unsorted") == keys("lineitem")) shouldBe false
    keys("unsorted").toSet shouldBe keys("lineitem").toSet
    keys("nested") shouldBe keys("lineitem").distinct
    shape("wide-20").columnNames.takeRight(4) shouldBe
      lineitem.columnNames.take(4).map(n => s"${n}_1")
    val nulls = shape("nulls-90").column("l_comment").rowsOf.count(_ == null)
    (nulls > 400 && nulls < 500) shouldBe true
    // A file names its columns even when all of their values are null
    val sparse = FormatBenchData.slice(shape("nulls-99"), 0, 5)
    val mpc1   = java.io.ByteArrayOutputStream()
    FormatBench.writeRows(FormatBench.formatOf("mpc1-gzip"), sparse, mpc1, FormatBench.Timer())
    FormatBench.verify(FormatBench.formatOf("mpc1-gzip"), mpc1.toByteArray, sparse)
    // Each run checks the files' values and the sums of its reads
    Seq("unsorted" -> 14, "nested" -> 7, "nulls-30" -> 14, "wide-20" -> 14).foreach { (data, ops) =>
      val out  = Files.createTempDirectory(Paths.get("target"), "format-bench-data-test")
      val opts = FormatBenchOption(
        rows = 500,
        rowsPerFile = "100,500",
        data = data,
        formats = "mpc1-gzip,parquet-snappy",
        runs = 1,
        warmup = 0,
        dataDir = "spec/tpch/data",
        outDir = out.toString
      )
      opts.validate()
      FormatBench.run(opts, Nil)
      val parquet = Files
        .readAllLines(out.resolve("formats.tsv"))
        .asScala
        .map(_.split("\t"))
        .count(r => r(2) == "parquet-snappy")
      parquet -> data shouldBe (2 * ops) -> data
    }
  }

  test("reject a file that doesn't hold the source's rows") {
    val source = FormatBenchData.load("spec/tpch/data/lineitem.parquet", 200)
    val other  = FormatBenchData.load("spec/tpch/data/lineitem.parquet", 199)
    source.numRows shouldBe 200
    FormatBench
      .defaultFormats
      .map(FormatBench.formatOf)
      .foreach { format =>
        val file = java.io.ByteArrayOutputStream()
        FormatBench.writeRows(format, source, file, FormatBench.Timer())
        FormatBench.verify(format, file.toByteArray, source)
        intercept[BenchFailed](FormatBench.verify(format, file.toByteArray, other))
      }
  }

  test("require dist's data folder and check its optimizations before starting a JVM") {
    intercept[WvletLangException](DistBenchOption().validate()).getMessage shouldContain "--data"
    intercept[WvletLangException](DistBenchOption(data = "no-such-dir").validate())
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", disable = "no_such_toggle").validate()
    )
    DistBenchOption(data = "spec/tpch", disable = "distributed_mode_selection").validate()
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", workers = "sh:h@a").validate()
    )
    DistBenchOption(data = "spec/tpch", workers = "local@a,ssh:h@b,ssh:h2").validate()
    intercept[WvletLangException](DistBenchOption(data = "spec/tpch", suite = "scan").validate())
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", expectedRows = "no-such-dir").validate()
    )
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", writeTo = "db", queries = "q1").validate()
    ).getMessage shouldContain "--write-to"
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", writeQuery = "from orders").validate()
    ).getMessage shouldContain "--write-to"
    DistBenchOption(data = "spec/tpch", writeTo = "db", writeQuery = "from orders").validate()
    // The distributed rows would replace the expected ones
    val out = Files.createTempDirectory(Paths.get("target"), "dist-rows-test")
    Files.createDirectory(out.resolve("rows"))
    intercept[WvletLangException](
      DistBenchOption(
        data = "spec/tpch",
        expectedRows = out.resolve("rows").toString,
        outDir = out.toString
      ).validate()
    ).getMessage shouldContain "distributed rows"
    intercept[WvletLangException](DuckDBRowsOption(data = "spec/tpch").validate())
    // Rows of another scale factor, or none, compare nothing
    val expected = Files.createDirectory(out.resolve("expected"))
    def withRows = DistBenchOption(data = "spec/tpch", expectedRows = expected.toString)
    intercept[WvletLangException](withRows.validate()).getMessage shouldContain "no rows"
    Files.writeString(expected.resolve("q1.rows"), "a\n")
    withRows.validate()
    Files.writeString(expected.resolve("source.txt"), "suite tpch, sf 10.0, data /d\n")
    intercept[WvletLangException](withRows.validate()).getMessage shouldContain "sf 10.0"
    withRows.copy(sf = 10).validate()
    intercept[WvletLangException](
      DistBenchOption(
        data = "spec/tpch",
        workers = "ssh:h@a",
        remoteCommand = "wvlet",
        workerJvmOpts = Seq("-Xmx1g")
      ).validate()
    ).getMessage shouldContain "--remote-command"
  }

  test("pass the cluster's TLS files to workers on other hosts") {
    DistributedBench.tlsEnv(None) shouldBe Nil
    DistributedBench.tlsEnv(
      Some(ClusterTlsConfig("/tls/c.pem", "/tls/k.pem").withCa("ca.pem"))
    ) shouldBe
      Seq(
        "env",
        "WVLET_CLUSTER_TLS_CERT=/tls/c.pem",
        "WVLET_CLUSTER_TLS_KEY=/tls/k.pem",
        s"WVLET_CLUSTER_TLS_CA=${Paths.get("ca.pem").toAbsolutePath}"
      )
  }

  test("compile every query of the distributed suites and reject an unknown one") {
    def names(suite: String, queries: String*) = DistributedBench
      .queriesOf(DistributedBench.suiteOf(suite), queries, 1.0)
      .map(_.name)
    names("tpch") shouldBe (1 to 22).map(i => s"q${i}")
    names("tpcds") shouldBe (1 to 99).map(i => f"q${i}%02d")
    names("tpcds", "q14", "q02") shouldBe Seq("q02", "q14")
    intercept[WvletLangException](names("tpcds", "q2"))
  }

  test("keep DuckDB's rows once and compare a cluster's rows with them") {
    val out  = Files.createTempDirectory(Paths.get("target"), "duckdb-rows-test")
    val rows = out.resolve("rows").toString
    def duckdbRows(queries: String): Unit = EngineBenchMain.run(
      Seq(
        "duckdb-rows",
        "--data",
        "spec/tpch/data",
        "--sf",
        "0.01",
        "--queries",
        queries,
        "--rows-dir",
        rows,
        "--in-process"
      )
    )
    duckdbRows("q1")
    // q1 has its rows, so only q6 runs
    duckdbRows("q1,q6")
    val tsv = Files.readAllLines(out.resolve("rows/duckdb.tsv"))
    tsv.size shouldBe 2
    tsv.get(0).split("\t", -1).toSeq.patch(1, Nil, 1) shouldBe Seq("q1", "4", "")
    // A query that DuckDB couldn't finish isn't tried again
    Files.writeString(out.resolve("rows/duckdb.tsv"), "q14\t9\t-1\tout of memory\n")
    duckdbRows("q14")
    Files.exists(out.resolve("rows/q14.rows")) shouldBe false

    def dist(outDir: String, options: String*): Unit = EngineBenchMain.run(
      Seq(
        "dist",
        "--data",
        "spec/tpch/data",
        "--sf",
        "0.01",
        "--queries",
        "q1,q3,q6",
        "--runs",
        "0",
        "--disable",
        "distributed_mode_selection,distributed_race_local",
        "--worker-jvm-opt=-Xmx1g",
        "--slots",
        "2",
        "--expected-rows",
        rows,
        "--out-dir",
        out.resolve(outDir).toString,
        "--in-process"
      ) ++ options
    )
    def column(outDir: String, name: String): Seq[String] =
      val lines = Files.readAllLines(out.resolve(s"${outDir}/tpch.tsv"))
      val index = lines.get(0).split("\t", -1).indexOf(name)
      (1 until lines.size).map(i => lines.get(i).split("\t", -1)(index))
    def contents(outDir: String): Seq[String] = column(outDir, "contents")
    dist("same")
    // One run each, so a query's list of run times is its reported time
    column("same", "run_ms") shouldBe column("same", "distributed_ms")
    contents("same") shouldBe Seq("match", "not_compared", "match")
    Files.readString(out.resolve("same/env.txt")) shouldContain "worker jvm: -Xmx32g -Xmx1g"
    column("same", "matched") shouldBe Seq("true", "true", "true")

    val q6 = out.resolve("rows/q6.rows")
    Files.writeString(q6, Files.readString(q6).replaceAll("\nn[0-9]+", "\nn7"))
    intercept[BenchFailed](dist("differ", "--skip-local")).getMessage shouldContain "q6"
    contents("differ") shouldBe Seq("match", "not_compared", "MISMATCH")
  }

  test("time writes by the workers and by this process alone, and check the tables") {
    val out = Files.createTempDirectory(Paths.get("target"), "dist-write-test")
    EngineBenchMain.run(
      Seq(
        "dist",
        "--data",
        "spec/tpch/data",
        "--write-to",
        out.resolve("db").toAbsolutePath.toString,
        "--write-query",
        "from orders where o_orderkey < 30000",
        "--disable",
        "distributed_mode_selection,distributed_race_local",
        "--runs",
        "1",
        "--worker-jvm-opt=-Xmx1g",
        "--slots",
        "2",
        "--out-dir",
        out.resolve("reports").toString,
        "--in-process"
      )
    )
    val lines = Files.readString(out.resolve("reports/write.tsv")).linesIterator.drop(1).toSeq
    lines.map(_.split("\t").take(2).toSeq) shouldBe
      Seq(Seq("cluster", "0"), Seq("local", "0"), Seq("cluster", "1"), Seq("local", "1"))
    lines.forall(_.endsWith("\ttrue")) shouldBe true
  }

  test("give up a DuckDB query at the timeout") {
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    val out  = Files.createTempFile(Paths.get("target"), "duckdb-timeout", ".rows").toFile
    try
      intercept[java.sql.SQLException](
        BenchContents.writeDuckDB(
          out,
          conn,
          "select count(*) from range(10000000) a, range(10000000) b where a.range % 7 = b.range % 5",
          timeoutSeconds = 1
        )
      )
      // The connection still runs the next query
      BenchContents.writeDuckDB(out, conn, "select 1 as x")
      BenchContents.read(out).rows shouldBe IndexedSeq(IndexedSeq("n1"))
    finally
      conn.close()
  }

  test("expand the fair preset, keeping options given on the command line") {
    val expanded = EngineBenchMain.expandPreset(Seq("tpch", "--preset", "fair", "--passes", "3"))
    expanded shouldBe
      Seq(
        "tpch",
        "--preset",
        "fair",
        "--passes",
        "3",
        "--keys=none",
        "--stats=footer_only",
        "--time-compile=true",
        "--contents=true",
        "--duckdb-defaults=false"
      )
    EngineBenchMain.expandPreset(Seq("tpch", "--preset=fair", "--contents=false")) shouldContain
      "--passes=10"
    EngineBenchMain
      .expandPreset(Seq("tpch", "--preset=fair", "--contents=false"))
      .contains("--contents=true") shouldBe false
    intercept[IllegalArgumentException](EngineBenchMain.expandPreset(Seq("tpch", "--preset", "x")))
  }

  test("merge JVMs' reports by median, recomputing the ratio and requiring equal row counts") {
    val header = Seq(
      "query",
      "duckdb_median_ms",
      "engine_median_ms",
      "ratio",
      "engine_rows",
      "contents"
    )
    def t(rows: Seq[String]*): Table = Table(header, rows)
    val merged                       = mergeTables(
      Seq(
        t(Seq("q1", "10.0", "30.0", "3.00", "4", "match")),
        t(Seq("q1", "20.0", "20.0", "1.00", "4", "match")),
        t(Seq("q1", "30.0", "50.0", "1.67", "4", "match"))
      )
    )
    merged.rows shouldBe Seq(Seq("q1", "20.0", "30.0", "1.50", "4", "match"))
    merged.mismatches shouldBe Nil

    val differ = mergeTables(
      Seq(
        t(Seq("q1", "1.0", "1.0", "1.00", "4", "match")),
        t(Seq("q1", "1.0", "1.0", "1.00", "5", "match"))
      )
    )
    differ.mismatches.size shouldBe 1
    differ.mismatches.head shouldContain "engine_rows"

    val gap = mergeTables(
      Seq(
        t(
          Seq("q1", "1.0", "1.0", "1.00", "4", "match"),
          Seq("q2", "2.0", "2.0", "1.00", "1", "match")
        ),
        t(Seq("q2", "4.0", "4.0", "1.00", "1", "match"))
      )
    )
    gap.rows shouldBe Seq(Seq("q2", "3.0", "3.0", "1.00", "1", "match"))
    gap.mismatches shouldBe Seq("not in every JVM's report: q1")
  }

  test("merge the reports of JVMs that a cluster ran in, and name a JVM without one") {
    val out                                 = Files.createTempDirectory("bench-jvms")
    val reports                             = Reports(out.toString, "tpch", 1)
    val header                              = "query\tvariant\tmin_ms\trows\tpage_rows"
    def write(jvm: Int, rows: String): Unit =
      Files.createDirectories(out.resolve(s"jvm${jvm}"))
      Files.writeString(out.resolve(s"jvm${jvm}/tpch-sf1-cluster.tsv"), s"${header}\n${rows}\n")
    def mergeAll(): Unit = merge(reports, (1 to 2).map(i => out.resolve(s"jvm${i}").toString))
    // A retry sends rows again
    write(1, "q1\tw2\t10.0\t4\t100")
    write(2, "q1\tw2\t20.0\t4\t140")
    mergeAll()
    Files.readAllLines(out.resolve("tpch-sf1-cluster.tsv")).asScala.last shouldBe
      "q1\tw2\t15.0\t4\t120"
    write(2, "q1\tw2\t20.0\t5\t100")
    intercept[BenchFailed](mergeAll()).getMessage shouldContain "q1 rows: 4, 5"
    Files.delete(out.resolve("jvm2/tpch-sf1-cluster.tsv"))
    intercept[BenchFailed](mergeAll()).getMessage shouldContain "jvm2"
  }

  test("refuse options and queries that would measure nothing") {
    def options(o: EngineBenchOption) = o.benchOptions(Nil)
    intercept[IllegalArgumentException](
      options(EngineBenchOption(ab = "fair_coordinators", cold = true))
    ).getMessage shouldContain "--cold"
    intercept[IllegalArgumentException](
      EngineBench.runBench(
        "tpch",
        "spec/tpch",
        "spec/tpch/data",
        EngineBench.tables,
        options(EngineBenchOption(queries = "q1,q99", runs = 1))
      )
    ).getMessage shouldContain "q99"
  }

  test("report a query that fails in an untimed pass, and fail after the reports") {
    val out  = Files.createTempDirectory(Paths.get("target"), "engine-bench-failed").toString
    val opts = EngineBenchOption(queries = "q6", runs = 1, passes = 2, timeout = 0, outDir = out)
      .benchOptions(Nil)
    intercept[BenchFailed](
      EngineBench.runBench("tpch", "spec/tpch", "spec/tpch/data", EngineBench.tables, opts)
    ).getMessage shouldContain "q6"
    Files.readAllLines(Paths.get(out, "tpch-sf1.tsv")).get(1) shouldContain "in untimed pass 1"
  }

  test("leave DuckDB out of the untimed passes with --engine-only") {
    val out  = Files.createTempDirectory("engine-bench")
    val opts = EngineBenchOption(
      queries = "q6",
      runs = 1,
      passes = 1,
      engineOnly = true,
      outDir = out.toString
    ).benchOptions(Nil)
    EngineBench.runBench("tpch", "spec/tpch", "spec/tpch/data", EngineBench.tables, opts)
    val pass = Files.readAllLines(out.resolve("tpch-sf1.passes.tsv")).get(1).split("\t")
    pass.slice(0, 3).toSeq shouldBe Seq("1", "q6", "0.0")
  }

  test("report a query that doesn't compile, and time the others") {
    val out  = Files.createTempDirectory("engine-bench")
    val spec = Files.createDirectory(out.resolve("queries"))
    Files.copy(Paths.get("spec/tpch/q6.wv"), spec.resolve("q6.wv"))
    Files.writeString(spec.resolve("q7.wv"), "from lineitem select no_such_column\n")
    def run(queries: String): Seq[String] =
      val opts = EngineBenchOption(queries = queries, runs = 1, outDir = out.toString).benchOptions(
        Nil
      )
      EngineBench.runBench("tpch", spec.toString, "spec/tpch/data", EngineBench.tables, opts)
      Files.readAllLines(out.resolve("tpch-sf1.tsv")).asScala.toSeq
    run("q6").count(_.startsWith("q6\t")) shouldBe 1
    intercept[BenchFailed](run("q6,q7")).getMessage shouldContain "differ: q7"
    val report = Files.readAllLines(out.resolve("tpch-sf1.tsv")).asScala.toSeq
    report.find(_.startsWith("q7\t")).get shouldContain "no_such_column"
  }

  test("report the spread across JVMs per query and for the total") {
    val header = Seq("query", "engine_median_ms", "error")
    val tables = Seq(1.0, 2.0, 3.0, 4.0, 5.0).map(x =>
      Table(header, Seq(Seq("q1", s"${x}", ""), Seq("q2", s"${x * 10}", "")))
    )
    val spread = spreadOf(tables, Seq("engine_median_ms"))
    spread.map(_.take(2)) shouldBe
      Seq(
        Seq("q1", "engine_median_ms"),
        Seq("q2", "engine_median_ms"),
        Seq("total", "engine_median_ms")
      )
    spread.head.drop(2) shouldBe Seq("5", "1.0", "2.0", "3.0", "4.0", "5.0")
    spread.last.drop(2) shouldBe Seq("5", "11.0", "22.0", "33.0", "44.0", "55.0")
    quantile(Seq(1.0, 2.0), 0.25) shouldBe 1.25
  }

  test("run the fair preset in this JVM and record the command line in the env file") {
    val out = Files.createTempDirectory(Paths.get("target"), "engine-bench-test")
    EngineBenchMain.run(
      Seq(
        "tpch",
        "--sf",
        "0.01",
        "--data-dir",
        "spec/tpch/data",
        "--queries",
        "q1,q6",
        "--runs",
        "1",
        "--preset",
        "fair",
        "--passes",
        "1",
        "--in-process",
        "--out-dir",
        out.toString
      )
    )
    val tsv = Files.readAllLines(out.resolve("tpch-sf0.01.tsv"))
    tsv.size shouldBe 3
    tsv.get(1) shouldContain "match"
    Files.exists(out.resolve("tpch-sf0.01.runs.tsv")) shouldBe true
    Files.exists(out.resolve("tpch-sf0.01.passes.tsv")) shouldBe true
    val env = Files.readString(out.resolve("tpch-sf0.01.env.txt"))
    env shouldContain "command: engine-bench tpch --sf 0.01"
    env shouldContain "--keys=none --stats=footer_only"
    env shouldContain "keys NoKeys"
  }

  test("should take data on S3 for the distributed bench") {
    DistBenchOption(data = "s3://b/tpch").validate()
    DistBenchOption(data = "s3://b/tpch", s3Endpoint = Some("http://h:7070")).validate()
    intercept[WvletLangException](
      DistBenchOption(data = "spec/tpch", s3Endpoint = Some("http://h:7070")).validate()
    ).getMessage shouldContain "--s3-endpoint"

    DistributedBench.tablesOf(
      "s3://b/d",
      Seq(
        "s3://b/d/nation.parquet",
        "s3://b/d/orders/part-1.parquet",
        "s3://b/d/orders/part-2.parquet",
        "s3://b/d/customer.keys.json",
        "s3://b/d/_tables"
      )
    ) shouldBe Seq("nation" -> "s3://b/d/nation.parquet", "orders" -> "s3://b/d/orders/*.parquet")
  }

end EngineBenchMainTest

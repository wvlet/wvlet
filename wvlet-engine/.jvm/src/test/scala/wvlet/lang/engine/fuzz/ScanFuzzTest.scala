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
package wvlet.lang.engine.fuzz

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.BenchmarkQueries
import wvlet.lang.engine.ReaderFuzzTest
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.CsvSource
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.io.Gzip

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * Queries that scan a damaged file must end in rows or in an error that names the file, within the
  * limits of [[ReaderFuzzTest]]. They filter, group, and read every column, so that pages,
  * dictionaries, statistics, and nested values are read, not only footers
  */
class ScanFuzzTest extends ReaderFuzzTest:

  private val folder = Files.createTempDirectory("wvlet-scan-fuzz").toRealPath()

  override def afterAll: Unit =
    val files = Files.walk(folder)
    try files.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
    finally files.close()

  // On the thread of the test only, whose memory is measured
  private val oneThread = OptimizerOptions().withDisabled(
    (
      Optimization.ParquetFooterCache +:
        Optimization.values.toSeq.filter(_.toString.startsWith("Parallel"))
    )*
  )

  private def engineOver(source: TableSource): WvletEngine =
    val catalog = EngineCatalog()
    catalog.register(source)
    WvletEngine(
      catalog,
      folder.toString,
      optimizer = oneThread,
      memoryPool = MemoryPool(),
      queryMemoryLimit = Some(256L << 20),
      spillDirectory = Some(folder.toString)
    )

  private val columns =
    """i % 7 as k, case when i % 5 = 0 then null else chr(cast(97 + i % 4 as int)) || i % 3 end as s,
      |i * 1.5::double as d, timestamp '2024-01-01' + to_days(cast(i as int)) as t,
      |cast(i as decimal(12, 2)) as dec, i % 2 = 0 as b""".stripMargin

  private val nested =
    "[i, null] as l, map([chr(cast(97 + i as int))], [i]) as m, {'x': i, 'y': [i::varchar]} as st"

  private lazy val queries: Seq[(Relation, Context)] =
    val compiler = Compiler(
      CompilerOptions(
        sourceFolders = Nil,
        workEnv = WorkEnv(folder.toString),
        dbType = DBType.Wvlet
      )
    )
    Seq(
      "select count(*) as n from f",
      "select * from f",
      "select count(*) as n, sum(k) as a, min(s) as x, max(d) as y from f where k > 2 and s <> 'a1'",
      "select s, max(d) as x, count(distinct k) as n from f where s >= 'b' or k = 1 group by s order by s"
    ).map { sql =>
      val unit = CompilationUnit.fromSqlString(sql)
      val r    = compiler.compileSingleUnit(unit)
      r.failureReport.headOption.foreach((_, e) => throw e)
      GenSQL.expand(BenchmarkQueries.queryOf(unit).get, r.context) -> r.context
    }

  private var opened = 0

  /** Runs the queries over a file of these bytes. A new name each time, as readers keep footers */
  private def scan(bytes: Array[Byte], extension: String)(source: String => TableSource): Unit =
    opened += 1
    val file = Files.write(folder.resolve(s"damaged-${opened}.${extension}"), bytes)
    try runOver(bytes, file.toString, source)
    finally Files.deleteIfExists(file)

  private def runOver(
      bytes: Array[Byte],
      path: String,
      source: String => TableSource,
      namesFile: Boolean = true
  ): Unit =
    val name = Path.of(path).getFileName.toString
    queries.foreach { (q, ctx) =>
      given Context = ctx
      bounded(bytes) {
        try
          engineOver(source(path)).execute(q).toExternalRows()
        catch
          case e: Throwable =>
            QuerySurvival.endingOf(e) match
              case Ending.Crashed(kind, _) =>
                throw IllegalStateException(s"${kind}: ${e.getMessage}", e)
              case _: Ending =>
                if namesFile && isAboutFile(e) && !e.getMessage.contains(name) then
                  throw IllegalStateException(s"The error doesn't name ${name}: ${e.getMessage}", e)
      }
    }

  // Damage may also give a column another name or type, which the query then doesn't fit
  private def isAboutFile(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        // The sum of large values isn't about the file
        w.getCause != null && !w.getCause.isInstanceOf[ArithmeticException]
      case _ =>
        false

  private def write(sql: String, file: String, options: String): Path =
    val path = folder.resolve(file)
    val conn = DuckDB.connect()
    try DuckDB.execute(conn, s"copy (${sql}) to '${path}' (${options})")
    finally conn.close()
    path

  private def rowsSql(columns: String, rows: Int) = s"select ${columns} from range(${rows}) as r(i)"

  private def parquetSeeds(columns: String): Seq[Array[Byte]] =
    val source = write(rowsSql(columns, 40), "seed.parquet", "format parquet")
    val result =
      given Context = queries(1)._2
      engineOver(ParquetSource("f", source.toString)).execute(queries(1)._1)
    val ours = Seq("none", "snappy", "gzip", "zstd").map { c =>
      val path = folder.resolve(s"ours-${c}.parquet")
      DataFileWriter.write(path.toString, result.schema, result.batches, Map("compression" -> c))
      path
    }
    // DuckDB writes other encodings than the engine
    val others = Seq("v1", "v2").map(v =>
      write(
        rowsSql(columns, 40),
        s"duckdb-${v}.parquet",
        s"format parquet, compression uncompressed, parquet_version ${v}"
      )
    )
    (source +: (ours ++ others)).map(Files.readAllBytes)

  private def scanParquet(target: String, columns: String): Unit =
    val seeds = parquetSeeds(columns)
    // The first queries of a process allocate more, for what they keep
    seeds.foreach(b => queries.foreach((q, ctx) => runSeed(b, q)(using ctx)))
    seeds.foreach(scanFile(_))
    fuzz(target).withMaxLength(16384).withSeedBytes(seeds*)(scanFile(_))

  private def runSeed(b: Array[Byte], q: Relation)(using Context): Unit =
    val path = Files.write(folder.resolve("warm-up.parquet"), b).toString
    (engineOver(ParquetSource("f", path)).execute(q).toExternalRows().size > 0) shouldBe true

  /**
    * A process that has just started allocates more, so a target that runs alone starts with this
    */
  private def warmUp(source: TableSource): Unit =
    for
      _        <- 1 to 20
      (q, ctx) <- queries
    do
      // Some queries don't fit the columns of some seeds
      try
        engineOver(source).execute(q)(using ctx).toExternalRows()
      catch
        case NonFatal(_) =>

  private def scanFile(b: Array[Byte]): Unit = scan(b, "parquet")(ParquetSource("f", _))

  test("should end a scan of any Parquet file in rows or an error") {
    scanParquet("scan-parquet", columns)
  }

  test("should end a scan of any Parquet file with nested columns in rows or an error") {
    scanParquet("scan-parquet-nested", s"i % 7 as k, 'b' || i % 3 as s, i * 1.5 as d, ${nested}")
  }

  private def writeIceberg(table: Path): Unit =
    val source = write(rowsSql(columns, 40), "iceberg-seed.parquet", "format parquet")
    val result =
      given Context = queries(1)._2
      engineOver(ParquetSource("f", source.toString)).execute(queries(1)._1)
    IcebergWriter.create(table.toString, result.schema, result.batches, Map("partition_by" -> "k"))

  /** An Avro file whose schema says that its entries are numbers, not records */
  private def entriesOfNumbers(avro: Array[Byte]): Option[Array[Byte]] =
    val text  = String(avro, "ISO-8859-1")
    val start = text.indexOf("{\"type\":\"record\"")
    Option.when(start >= 0) {
      // As long as the schema was, since its length comes before it
      val depths =
        text
          .drop(start)
          .scanLeft(0)((d, c) =>
            if c == '{' then
              d + 1
            else if c == '}' then
              d - 1
            else
              d
          )
      val length = depths.indexOf(0, 1)
      val schema = "{\"type\":\"long\"".padTo(length - 1, ' ') + "}"
      text.patch(start, schema, length).getBytes("ISO-8859-1")
    }

  test("should end a scan of any Iceberg metadata in rows or an error") {
    val table = folder.resolve("damaged-iceberg")
    writeIceberg(table)
    val files =
      val all = Files.list(table.resolve("metadata"))
      try all.iterator().asScala.toVector.sorted
      finally all.close()
    val metadata = files.filter(f => f.toString.matches(".*(\\.metadata\\.json|\\.avro)"))
    metadata.size shouldBe 3
    val (all, ctx) = queries(1)
    engineOver(ParquetSource("f", table.toString)).execute(all)(using ctx).numRows shouldBe 40
    warmUp(ParquetSource("f", table.toString))
    metadata.foreach { file =>
      val original = Files.readAllBytes(file)
      val kind     =
        file.getFileName.toString match
          case n if n.endsWith(".json") =>
            "metadata"
          case n if n.startsWith("snap-") =>
            "manifest-list"
          case _ =>
            "manifest"
      var inputs = 0
      var ran    = 0
      try
        fuzz(s"scan-iceberg-${kind}")
          .withMaxLength(16384)
          .withSeedBytes((original +: entriesOfNumbers(original).toSeq)*) { b =>
            inputs += 1
            // A damaged location must not open a connection. The files name each other by file://
            if !String(b, "ISO-8859-1").replace("file://", "").contains("://") then
              ran += 1
              Files.write(file, b)
              // An error names the data file that the metadata lists, whose path may be damaged
              runOver(b, table.toString, ParquetSource("f", _), namesFile = false)
          }
        (kind, ran * 2 >= inputs) shouldBe (kind, true)
      finally
        Files.write(file, original)
    }
  }

  private val textSeeds = Seq(
    "k,s,d\n1,a0,1.5\n5,\"b,\"\"1\",\n,,-2e3\n7,c2,0\n",
    "k\ts\td\r\n1\t\"line\nbreak\"\t99999999999999999999\r\n"
  )

  private val jsonSeeds = Seq(
    """{"k": 1, "s": "a0", "d": 1.5, "l": [1, {"x": null}]}
      |{"k": 5, "s": "\u00e9\n", "d": null}
      |{"k": 99999999999999999999, "d": true}""".stripMargin,
    """[{"k": 1, "s": "b"}, {"k": "x", "s": {"a": 1}, "d": []}]"""
  )

  // Read whole, and in parts as a large file is
  private def scanGzip(target: String, extension: String, seeds: Seq[String])(
      sources: (String => TableSource)*
  ): Unit =
    val zipped = seeds.map(s => Gzip.compress(s.getBytes("UTF-8")))
    zipped.foreach { b =>
      val path = Files.write(folder.resolve(s"warm-up.${extension}"), b).toString
      sources.foreach(source => warmUp(source(path)))
    }
    fuzz(target).withSeedBytes(zipped*)(b => sources.foreach(scan(b, extension)(_)))
    // A change of zipped bytes seldom passes the checksum, so change the text too
    fuzz(s"${target}-text").withSeedBytes(seeds.map(_.getBytes("UTF-8"))*)(b =>
      sources.foreach(scan(Gzip.compress(b), extension)(_))
    )

  test("should end a scan of any gzipped CSV file in rows or an error") {
    scanGzip("scan-csv-gz", "csv.gz", textSeeds)(
      CsvSource("f", _),
      CsvSource("f", _, partBytes = 40)
    )
  }

  test("should end a scan of any gzipped JSON file in rows or an error") {
    scanGzip("scan-json-gz", "jsonl.gz", jsonSeeds)(
      JsonSource("f", _),
      JsonSource("f", _, partBytes = 40)
    )
  }

  test("should name the damaged file with the default settings of the engine") {
    val seed    = parquetSeeds(columns).head
    val damaged = seed
      .zipWithIndex
      .map((b, i) =>
        if i > 3 && i < 200 then
          0.toByte
        else
          b
      )
    Seq(
      ("pages.parquet", damaged),
      ("footer.parquet", seed.take(300)),
      ("bad.json", "{\"k\": 1".getBytes),
      ("bad.jsonl.gz", Gzip.compress("[1, ".getBytes)),
      ("bad.csv.gz", Gzip.compress("k,s,d\n1,a,2\n".getBytes).dropRight(9))
    ).foreach { (name, bytes) =>
      Files.write(folder.resolve(name), bytes)
      val engine = WvletEngine(baseDir = folder.toString)
      val unit   = CompilationUnit.fromSqlString(s"select * from '${name}' where k > 0")
      val e      = intercept[WvletLangException] {
        val r = Compiler(
          CompilerOptions(
            sourceFolders = Nil,
            workEnv = WorkEnv(folder.toString),
            dbType = DBType.Wvlet
          )
        ).compileSingleUnit(unit)
        r.failureReport.headOption.foreach((_, e) => throw e)
        engine.execute(GenSQL.expand(BenchmarkQueries.queryOf(unit).get, r.context))(using
          r.context
        )
      }
      debug(e.getMessage)
      e.getMessage shouldContain name
    }
  }

  test("should name the damaged data file of a table or folder, read by one task or several") {
    val table = folder.resolve("data")
    writeIceberg(table)
    val files =
      val all = Files.walk(table)
      try all.iterator().asScala.filter(_.toString.endsWith(".parquet")).toVector.sorted
      finally all.close()
    (files.size > 1) shouldBe true
    files.foreach { file =>
      val b = Files.readAllBytes(file)
      // The pages, not the footer
      java.util.Arrays.fill(b, 4, 40, 0.toByte)
      Files.write(file, b)
    }
    given Context = queries(1)._2
    Seq(oneThread, OptimizerOptions()).foreach { options =>
      val catalog = EngineCatalog()
      catalog.register(ParquetSource("f", table.toString))
      val e = intercept[Exception] {
        WvletEngine(catalog, folder.toString, optimizer = options).execute(queries(1)._1)
      }
      debug(e.getMessage)
      e.getMessage shouldContain table.toString
    }
    // The file itself, where the reader knows it
    val e = intercept[Exception] {
      val splits = ParquetSource("f", table.toString).scanSplits(ScanSpec()).get
      try splits.parts.foreach(_().foreach(_ => ()))
      finally splits.close()
    }
    debug(e.getMessage)
    e.getMessage shouldContain ".parquet"
  }

end ScanFuzzTest

package wvlet.lang.engine.catalog

import wvlet.lang.compiler.*
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/**
  * What queries that need few rows or none request of remote files (`row_count_scans`,
  * `limit_first_parts`, `footer_min_max`)
  */
class SmallReadsTest extends UniTest:
  private val dir    = Files.createTempDirectory("wvlet-small-reads")
  private val server = RangeServer()
  private val s3     = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir.toString))
  )

  override def afterAll: Unit = server.close()

  // 10 row groups of 10,240 rows
  private def parquet(name: String, first: Int, partitionBy: String = ""): Path =
    val p = dir.resolve(name)
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(
          s"""copy (select i + ${first} as id, i % 100 as g, 'name' || (i % 1000) as s, i % 3 as p
             |  from range(100000) t(i)) to '${p}'
             |  (format parquet, row_group_size 10240${partitionBy})""".stripMargin
        )
    finally c.close()
    p

  private val files       = (0 until 3).map(i => parquet(s"f${i}.parquet", i * 100000))
  private val partitioned = parquet("by_p", 0, ", partition_by (p)")

  files
    .zipWithIndex
    .foreach { (f, i) =>
      server.put(s"/d/f${i}.parquet", Files.readAllBytes(f), Some(s"\"f${i}\""))
      server.put(s"/bucket/d/f${i}.parquet", Files.readAllBytes(f), Some(s"\"f${i}\""))
    }

  private val file = s"${server.url}/d/f0.parquet"
  private val glob = "s3://bucket/d/*.parquet"

  private def engineWith(off: Optimization*): WvletEngine = WvletEngine(
    s3 = s3,
    optimizer = OptimizerOptions().withDisabled(off*)
  )

  private def run(q: String, engine: WvletEngine): Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val query          = EngineTPCHBench
      .queryOf(unit)
      .getOrElse(throw r.failureReport.values.headOption.getOrElse(Exception("No query")))
    engine.execute(query).rows.map(_.toSeq).toSeq

  /** The rows of `q` and its reads of the files, when their versions and footers are known */
  private def reads(q: String, off: Optimization*): (Seq[Seq[Any]], Int) =
    run(q, engineWith(off*))
    server.requests.clear()
    val rows = run(q, engineWith(off*))
    (rows, server.requests.asScala.count(_.headers.contains("range")))

  test("should count the rows of remote files without reading data") {
    reads(s"from '${file}' agg _.count as c") shouldBe (Seq(Seq(100000L)), 0)
    reads(s"from '${glob}' agg _.count as c") shouldBe (Seq(Seq(300000L)), 0)
    // The row group statistics rule out every row group
    reads(s"from '${file}' where id < 0 agg _.count as c") shouldBe (Seq(Seq(0L)), 0)
  }

  test("should read a column for the row count with row_count_scans off") {
    reads(s"from '${file}' agg _.count as c", Optimization.RowCountScans) shouldBe
      (Seq(Seq(100000L)), 10)
  }

  test("should answer min and max from the footers of remote files") {
    val q = "agg id.min as a, id.max as b"
    reads(s"from '${file}' ${q}") shouldBe (Seq(Seq(0L, 99999L)), 0)
    reads(s"from '${glob}' ${q}") shouldBe (Seq(Seq(0L, 299999L)), 0)
    reads(s"from '${file}' select g + 0 as g, id as i agg i.max as b") shouldBe
      (Seq(Seq(99999L)), 0)
    // Inside other plans, and read twice
    reads(
      s"with m as { from '${file}' ${q} } from m cross join { from m select a as c } select b - c as d"
    ) shouldBe (Seq(Seq(99999L)), 0)
    reads(s"from '${file}' ${q}", Optimization.FooterMinMax) shouldBe (Seq(Seq(0L, 99999L)), 10)
  }

  test("should read the data when the footers can't tell a min or max") {
    for q <- Seq(
        "agg s.min as a",
        "agg id.min as a, id.sum as b",
        "agg (id + 1).min as a",
        "where g = 5 agg id.min as a",
        "group by g agg id.min as a"
      )
    do
      val (_, n) = reads(s"from '${file}' ${q}")
      n > 0 shouldBe true
  }

  // Integers of each width and sign, dates, and columns with NULLs or only NULLs
  private val typed =
    val p = dir.resolve("typed.parquet")
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(
          s"""copy (select (i - 128)::tinyint as i8, (i * 200 - 32768)::smallint as i16,
             |    (i * 8000000 - 1000000000)::int as i32, (i - 100)::bigint * 90000000000000000 as i64,
             |    (i % 256)::utinyint as u8, (4294967295 - i)::uinteger as u32,
             |    (18446744073709551615 - i::hugeint)::ubigint as u64,
             |    date '1969-12-01' + i::int as d,
             |    timestamp '1969-12-01 00:00:00' + to_hours(i) as ts,
             |    (i / 7.0)::decimal(9, 2) as dec, i / 3.0::double as f,
             |    case when i > 100 then i end as some_nulls, null::int as no_values
             |  from range(200) t(i)) to '${p}' (format parquet, row_group_size 2048)""".stripMargin
        )
    finally c.close()
    p

  test("should return the same min and max with and without footer_min_max") {
    val columns = "i8,i16,i32,i64,u8,u32,u64,d,ts,dec,f,some_nulls,no_values".split(",")
    val ranges  = columns.map(c => s"agg ${c}.min as a, ${c}.max as b").toSeq
    for
      (path, qs) <- Seq(
        typed.toString       -> (ranges :+ "agg i32.min as a, d.max as b, some_nulls.min as c"),
        s"${dir}/f*.parquet" -> Seq("agg id.min as a, g.max as b, s.max as c", "agg id.max as b"),
        partitioned.toString -> Seq("agg id.min as a, p.max as b", "agg id.min as a, g.max as b"),
        s"${dir}/*.parquet"  -> Seq("agg id.min as a")
      )
      q <- qs
    do
      val all = run(s"from '${path}' ${q}", engineWith())
      all.size shouldBe 1
      all shouldBe run(s"from '${path}' ${q}", engineWith(Optimization.FooterMinMax))
  }

  test("should see the min and max of a file rewritten by the same engine's user") {
    val p      = dir.resolve("again.parquet")
    val engine = engineWith()
    Files.copy(files.head, p)
    run(s"from '${p}' agg id.max as b", engine) shouldBe Seq(Seq(99999L))
    Files.copy(files.last, p, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
    run(s"from '${p}' agg id.max as b", engine) shouldBe Seq(Seq(299999L))
  }

  test("should read as many row groups as a limit needs") {
    reads(s"from '${file}' select id limit 10") shouldBe ((0L until 10L).map(Seq(_)), 1)
    reads(s"from '${glob}' select id limit 10") shouldBe ((0L until 10L).map(Seq(_)), 1)
    // The rows of three row groups
    reads(s"from '${file}' select id limit 25000") shouldBe ((0L until 25000L).map(Seq(_)), 3)
  }

  test("should read as many row groups as a limit over an unnest or an ASOF join needs") {
    reads(s"from '${file}' cross join unnest([id, id]) as t(x) select x limit 10") shouldBe
      ((0L until 10L).map(i => Seq(i / 2)), 1)
    reads(
      s"from '${file}' cross join unnest([id, -1]) as t(x) where x >= 0 select x limit 10"
    ) shouldBe ((0L until 10L).map(Seq(_)), 1)
    reads(s"""from '${file}' as a asof join { from [[0]] as s(k) } as b on a.id >= b.k
         |select a.id as id limit 10""".stripMargin) shouldBe ((0L until 10L).map(Seq(_)), 1)
    // Few rows have an element
    val (rows, n) = reads(
      s"from '${file}' cross join unnest(if id % 20000 = 19999 then [id] else []) as t(x) select x limit 4"
    )
    rows shouldBe (1L to 4L).map(i => Seq(i * 20000 - 1))
    n <= 10 shouldBe true
  }

  test("should go on reading until a filter leaves the limit's rows") {
    val (rows, n) = reads(s"from '${file}' where g = 7 and s like '%7' select id limit 950")
    rows shouldBe (0L until 950L).map(i => Seq(i * 100 + 7))
    n shouldBe 10
  }

  test("should fill the window at once with limit_first_parts off") {
    val q      = s"from '${file}' select id limit 10"
    val engine = engineWith(Optimization.LimitFirstParts)
    run(q, engine)
    // The limit cancels the reads that haven't started when the first one's rows arrive
    val two = CountDownLatch(2)
    server.beforeGet =
      _ =>
        two.countDown()
        two.await(30, TimeUnit.SECONDS)
    try
      run(q, engine) shouldBe (0L until 10L).map(Seq(_))
      two.getCount shouldBe 0L
    finally
      server.beforeGet = _ => ()
  }

  test("should return the same rows from scans of no columns with and without row_count_scans") {
    for
      q <- Seq(
        "agg _.count as c",
        "where id >= 50000 agg _.count as c",
        "where s = 'name17' agg _.count as c",
        "select 1 as x limit 3",
        "select 1 as x group by x agg _.count as c",
        "where p = 1 agg _.count as c",
        "limit 12345 agg _.count as c",
        "cross join [[1], [2]] as t(x) group by x agg _.count as c order by x"
      )
      path <- Seq(files.head.toString, s"${dir}/f*.parquet", partitioned.toString)
    do
      val all = run(s"from '${path}' ${q}", engineWith())
      all.nonEmpty shouldBe true
      all shouldBe run(s"from '${path}' ${q}", engineWith(Optimization.RowCountScans))
  }

end SmallReadsTest

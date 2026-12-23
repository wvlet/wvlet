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
import scala.jdk.CollectionConverters.*

/**
  * What queries that need few rows or none request of remote files (`row_count_scans`,
  * `limit_first_parts`)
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

  test("should read as many row groups as a limit needs") {
    reads(s"from '${file}' select id limit 10") shouldBe ((0L until 10L).map(Seq(_)), 1)
    reads(s"from '${glob}' select id limit 10") shouldBe ((0L until 10L).map(Seq(_)), 1)
    // The rows of three row groups
    reads(s"from '${file}' select id limit 25000") shouldBe ((0L until 25000L).map(Seq(_)), 3)
  }

  test("should go on reading until a filter leaves the limit's rows") {
    val (rows, n) = reads(s"from '${file}' where g = 7 and s like '%7' select id limit 950")
    rows shouldBe (0L until 950L).map(i => Seq(i * 100 + 7))
    n shouldBe 10
  }

  test("should fill the window at once with limit_first_parts off") {
    val (rows, n) = reads(s"from '${file}' select id limit 10", Optimization.LimitFirstParts)
    rows shouldBe (0L until 10L).map(Seq(_))
    n > 1 shouldBe true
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

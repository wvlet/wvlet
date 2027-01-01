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

import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.ScanOp
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Batch
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger

/**
  * `parallel_column_decode`: a scan reading a single row group decodes its columns as tasks of the
  * runner, with the same rows as one decode
  */
class EngineParallelColumnDecodeTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val on      = WvletEngine(optimizer = options)
  private val off     = on.withOptimizer(options.withDisabled(Optimization.ParallelColumnDecode))

  /** A runner over the default one that counts the tasks submitted to it */
  private class CountingRunner extends TaskRunner:
    val submitted                                      = AtomicInteger(0)
    private val base                                   = TaskRunner.default
    def parallelism: Int                               = math.max(2, base.parallelism)
    def submit[A](task: () => A): TaskRunner.Handle[A] =
      submitted.incrementAndGet()
      base.submit(task)

  private def writeParquet(name: String, rows: Int, rowGroupSize: Int): String =
    val dir = Paths.get("target/engine-test").toAbsolutePath
    Files.createDirectories(dir)
    val path = dir.resolve(name)
    Files.deleteIfExists(path)
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      try st.execute(s"""copy (
             |  select
             |    range::bigint as id,
             |    'name#' || range as name,
             |    case when range % 7 = 0 then null else 'tag' || (range % 5) end as tag,
             |    (range % 25)::integer as k,
             |    (range % 1000)::decimal(15, 2) as amount,
             |    date '2020-01-01' + (range % 365)::integer as day
             |  from range(${rows})
             |) to '${path}' (format parquet, row_group_size ${rowGroupSize})""".stripMargin)
      finally st.close()
    finally
      conn.close()
    path.toString

  // One row group of 300000 rows: names ~4.4 MB uncompressed, ids ~2.4 MB, and the other columns
  // small dictionaries (under 0.4 MB each)
  private lazy val single: String = writeParquet("parallel_column_decode.parquet", 300000, 1000000)
  private lazy val small: String  = writeParquet(
    "parallel_column_decode_small.parquet",
    1000,
    100000
  )

  private def values(it: Iterator[Batch]): Seq[Seq[Any]] =
    val out = Seq.newBuilder[Seq[Any]]
    it.foreach { b =>
      (0 until b.size).foreach(i => out += b.columns.map(_.get(i)).toSeq)
    }
    out.result()

  test("decode the columns of a single row group as tasks, with the same rows") {
    val src    = ParquetSource("t", single)
    val runner = CountingRunner()
    Seq(ScanSpec(), ScanSpec(dictionaryCodes = true, lazyStrings = true)).foreach { spec =>
      runner.submitted.set(0)
      val parallel = values(src.scan(spec.copy(decodeRunner = Some(runner))))
      // Tasks of at least 2 MB: name, and id with the small columns. The calling thread takes the
      // first
      runner.submitted.get() shouldBe 1
      parallel.size shouldBe 300000
      parallel shouldBe values(src.scan(spec))
    }
    // Only the requested columns, in their order: name, and id + tag
    runner.submitted.set(0)
    val spec = ScanSpec(columns = Some(Seq("tag", "name", "id")), decodeRunner = Some(runner))
    values(src.scan(spec)) shouldBe values(src.scan(spec.copy(decodeRunner = None)))
    runner.submitted.get() shouldBe 1
  }

  test("build the strings of PLAIN string columns by row ranges, with the same rows") {
    val src    = ParquetSource("t", single)
    val runner = CountingRunner()
    val spec   = ScanSpec(decodeRunner = Some(runner), parallelStrings = true)
    val ranges = (300000 + ParquetSource.StringRangeRows - 1) / ParquetSource.StringRangeRows
    val rows   = values(src.scan(spec))
    // One column task, then one task per range of the unique names (a PLAIN column), the calling
    // thread taking the first of each
    runner.submitted.get() shouldBe 1 + ranges - 1
    rows shouldBe values(src.scan(ScanSpec()))
    // Strings decoded from a dictionary with their codes keep their codes
    runner.submitted.set(0)
    val coded = spec.copy(dictionaryCodes = true, lazyStrings = true)
    values(src.scan(coded)) shouldBe values(src.scan(ScanSpec(dictionaryCodes = true)))
  }

  test("decode on one thread with a row filter, one column, or few bytes") {
    val runner = CountingRunner()
    val src    = ParquetSource("t", single)
    val filter = ParquetFilter.col("k").isIn(Seq(3L, 4L))
    val rf     = ScanSpec(rowFilter = Some(filter), decodeRunner = Some(runner))
    values(src.scan(rf)).size shouldBe 24000
    // id and tag together are one task of ~2.5 MB
    values(src.scan(ScanSpec(columns = Some(Seq("id", "tag")), decodeRunner = Some(runner))))
      .size shouldBe 300000
    values(src.scan(ScanSpec(columns = Some(Seq("name")), decodeRunner = Some(runner))))
      .size shouldBe 300000
    values(ParquetSource("s", small).scan(ScanSpec(decodeRunner = Some(runner)))).size shouldBe 1000
    runner.submitted.get() shouldBe 0
  }

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def scans(op: Operator): Seq[ScanOp] =
    op match
      case s: ScanOp =>
        Seq(s)
      case other =>
        other.children.flatMap(scans)

  /** The sorted rows of the query, and its scans after the run */
  private def run(e: WvletEngine, query: String): (Seq[String], Seq[ScanOp]) =
    val unit           = CompilationUnit.fromWvletString(query.replace("$d", s"'${single}'"))
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val q              = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    val op             = e.physicalPlan(q)
    val rows           = values(op.drain().iterator).map(_.mkString(",")).sorted
    op.close()
    (rows, scans(op))

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  test("decode the single row group of a query's scan as tasks, and not with the toggle off") {
    if TaskRunner.default.parallelism <= 1 then
      ignore("Nothing is decoded in parallel on one processor")
    val file  = Parquet.open(single)
    val group =
      try file.rowGroups.head
      finally file.close()
    val agg = "group by k agg id.sum as i, name.max as n, amount.sum as a, day.max as d"
    Seq(s"from $$d ${agg}", s"from $$d concat { from $$d } ${agg}").foreach { query =>
      val (rows, decoded) = run(on, query)
      rows.size shouldBe 25
      decoded.nonEmpty shouldBe true
      decoded.foreach { scan =>
        scan.spec.rowFilter shouldBe None
        scan.spec.decodeRunner.isDefined shouldBe true
        ParquetSource.decodeTasks(group, scan.spec.columns.get).size shouldBe 2
      }
      val (expected, serial) = run(off, query)
      serial.flatMap(_.spec.decodeRunner) shouldBe Nil
      rows shouldBe expected
    }
  }

end EngineParallelColumnDecodeTest

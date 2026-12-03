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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager

/**
  * A table of an explicit list of Parquet files ([[ParquetSource.ofFiles]]) reads as a folder of
  * them does: split into the files' row groups, with row filters and the files' statistics
  */
class ParquetFileListTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val on      = WvletEngine(optimizer = options)
  private val off     = on.withOptimizer(options.withDisabled(Optimization.FolderFileScans))

  private val root = Paths.get("target/engine-test/parquet_file_list").toAbsolutePath

  private def clean(p: Path): Unit =
    if Files.isDirectory(p) then
      Files.list(p).forEach(clean)
    Files.deleteIfExists(p)

  /** Write ids [from, from + rows) with a few more columns, in row groups of 2048 */
  private def write(path: Path, from: Int, rows: Int, extra: String = ""): Unit =
    Files.createDirectories(path.getParent)
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      try st.execute(s"""copy (
             |  select
             |    range::bigint as id,
             |    (range % 7)::integer as k,
             |    case when range % 11 = 0 then null else 'm' || (range % 5) end as mode${extra}
             |  from range(${from}, ${from + rows})
             |) to '${path}' (format parquet, row_group_size 2048)""".stripMargin)
      finally st.close()
    finally
      conn.close()

  /** A table folder of 3 files of 8192, 8192 and 4096 ids (4, 4 and 2 row groups) */
  private lazy val dir: Path =
    val d = root.resolve("data")
    clean(d)
    write(d.resolve("f0.parquet"), 0, 8192)
    write(d.resolve("f1.parquet"), 8192, 8192)
    write(d.resolve("f2.parquet"), 16384, 4096)
    d

  private def file(n: String): String = dir.resolve(n).toString

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def rows(e: WvletEngine, query: String): Seq[String] =
    val unit           = CompilationUnit.fromWvletString(query)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val q              = queryOf(unit.executionPlan).getOrElse(fail(s"No query in ${query}"))
    e.execute(q).rows.map(_.mkString(",")).toSeq.sorted

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  private def ids(src: ParquetSource, spec: ScanSpec): Seq[Long] =
    src
      .scan(spec)
      .flatMap(b => (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long]))
      .toSeq

  test("read a file list as the folder of the same files is read") {
    val listed = ParquetSource.ofFiles(
      "t",
      dir.toString,
      Seq("f0", "f1", "f2").map(n => file(s"${n}.parquet")).toIndexedSeq
    )
    val folder = ParquetSource("t", dir.toString)
    listed.isSingleFile shouldBe false
    listed.canSplit shouldBe true
    listed.supportsRowFilter shouldBe true
    listed.schema shouldBe folder.schema
    listed.estimatedRows shouldBe Some(20480L)
    listed.columnRange("id") shouldBe folder.columnRange("id")
    listed.partRanges("id") shouldBe folder.partRanges("id")
    listed.estimatedDistinct("mode") shouldBe folder.estimatedDistinct("mode")
    val spec   = ScanSpec(Some(Seq("id")))
    val splits = listed.scanSplits(spec).getOrElse(fail("no splits"))
    try
      splits.parts.size shouldBe 10
      splits.rows shouldBe Seq.fill(10)(2048L)
      splits.parts.flatMap(_()).map(_.size).sum shouldBe 20480
    finally
      splits.close()
    // A row-group filter skips the files' row groups as it does a folder's
    val filtered = ScanSpec(Some(Seq("id")), filter = Some(ParquetFilter.col("id") >= 18000L))
    listed.scanSplits(filtered).map(_.parts.size) shouldBe Some(2)
    ids(listed, spec) shouldBe ids(folder, spec)
    // Without folder_file_scans, uni's dataset reader reads the same files
    listed.withoutFolderFiles.canSplit shouldBe false
    ids(listed.withoutFolderFiles, spec) shouldBe ids(listed, spec)
  }

  test("read only the listed files, as a version of a table holding some of them") {
    val older = ParquetSource.ofFiles("t", dir.toString, IndexedSeq(file("f0.parquet")))
    val newer = ParquetSource.ofFiles(
      "t",
      dir.toString,
      IndexedSeq(file("f0.parquet"), file("f2.parquet"))
    )
    older.estimatedRows shouldBe Some(8192L)
    newer.estimatedRows shouldBe Some(12288L)
    newer.columnRange("id") shouldBe Some((0L, 20479L))
    // Two lists of one table are different data
    (older.key == newer.key) shouldBe false
    newer.key shouldBe
      ParquetSource
        .ofFiles("t", dir.toString, IndexedSeq(file("f0.parquet"), file("f2.parquet")))
        .key
    // A file written into the folder later isn't read
    write(dir.resolve("f3.parquet"), 20480, 2048)
    try ids(newer, ScanSpec(Some(Seq("id")))).size shouldBe 12288
    finally Files.delete(dir.resolve("f3.parquet"))
  }

  test("read the columns a listed file lacks as NULLs") {
    val d = root.resolve("evolved")
    clean(d)
    write(d.resolve("a.parquet"), 0, 4096)
    write(d.resolve("b.parquet"), 4096, 4096, extra = ", range * 2 as more")
    val src = ParquetSource.ofFiles(
      "t",
      d.toString,
      IndexedSeq(d.resolve("a.parquet").toString, d.resolve("b.parquet").toString)
    )
    src.canSplit shouldBe true
    src.estimatedRows shouldBe Some(8192L)
    src.columnRange("more") shouldBe Some((8192L, 16382L))
    val spec   = ScanSpec(Some(Seq("id", "more")))
    val splits = src.scanSplits(spec).getOrElse(fail("no splits"))
    try
      val more = splits.parts.flatMap(_()).flatMap(b => (0 until b.size).map(b.column(1).get))
      more.size shouldBe 8192
      more.count(_ == null) shouldBe 4096
    finally
      splits.close()
  }

  test("return the same rows from a file list with folder_file_scans on and off") {
    on.catalog
      .register(
        ParquetSource.ofFiles(
          "listed",
          dir.toString,
          IndexedSeq(file("f0.parquet"), file("f2.parquet"))
        )
      )
    val queries = Seq(
      "from listed where id < 100 or id >= 20400 select count(*), sum(k)",
      "from listed where mode = 'm3' group by k select k, count(*)",
      """from listed as a
        |join { from listed where id % 997 = 0 select id as bid } on a.id = bid
        |select a.id, a.mode""".stripMargin
    )
    queries.foreach { q =>
      val r = rows(on, q)
      r.nonEmpty shouldBe true
      r shouldBe rows(off, q)
    }
    rows(on, "from listed select count(*), max(id)") shouldBe Seq("12288,20479")
  }

  test("type a listed file's partition keys as a folder's") {
    val d = root.resolve("partitioned")
    clean(d)
    write(d.resolve("p=1/a.parquet"), 0, 2048)
    write(d.resolve("p=2/b.parquet"), 2048, 2048)
    val src = ParquetSource.ofFiles(
      "t",
      d.toString,
      IndexedSeq(d.resolve("p=1/a.parquet").toString, d.resolve("p=2/b.parquet").toString)
    )
    src.schema shouldBe ParquetSource("t", d.toString).schema
    src.columnRange("p") shouldBe Some((1L, 2L))
  }

  test("refuse an empty or remote file list") {
    intercept[WvletLangException] {
      ParquetSource.ofFiles("t", dir.toString, IndexedSeq.empty)
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException] {
      ParquetSource.ofFiles("t", dir.toString, IndexedSeq("https://example.com/t/a.parquet"))
    }.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
  }

end ParquetFileListTest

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
import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.VersionClock
import wvlet.lang.engine.exec.RuntimeFilter
import wvlet.lang.engine.exec.ScanOp
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.LongVec
import wvlet.lang.engine.vector.PType
import wvlet.lang.model.plan.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager

/**
  * `folder_file_scans`: a folder of plain Parquet files is read as its files, split into their row
  * groups and with their statistics, returning the rows uni's dataset reader returns
  */
class ParquetFolderTest extends UniTest:
  private val options = OptimizerOptions().withValidatePlans(true)
  private val on      = WvletEngine(optimizer = options)
  private val off     = on.withOptimizer(options.withDisabled(Optimization.FolderFileScans))

  private val root = Paths.get("target/engine-test/parquet_folder").toAbsolutePath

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

  /** 3 files of 8192, 8192 and 4096 ids: 4, 4 and 2 row groups */
  private lazy val folder: String =
    val dir = root.resolve("files")
    clean(dir)
    write(dir.resolve("part-0.parquet"), 0, 8192)
    write(dir.resolve("part-1.parquet"), 8192, 8192)
    write(dir.resolve("part-2.parquet"), 16384, 4096)
    dir.toString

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

  test("split a folder's scan into every file's row groups, with the files' statistics") {
    val src = ParquetSource("t", folder)
    src.canSplit shouldBe true
    src.supportsRowFilter shouldBe true
    src.estimatedRows shouldBe Some(20480L)
    src.columnRange("id") shouldBe Some((0L, 20479L))
    src.partRanges("id").map(_.size) shouldBe Some(10)
    src.estimatedDistinct("id") shouldBe Some(20480.0)
    src.estimatedDistinct("mode") shouldBe Some(5.0)
    src.keyRunLength("k") shouldBe Some(1.0)
    src.valueCounts("mode").isDefined shouldBe true
    val spec   = ScanSpec(Some(Seq("id")))
    val splits = src.scanSplits(spec).getOrElse(fail("no splits"))
    try
      splits.parts.size shouldBe 10
      splits.rows shouldBe Seq.fill(10)(2048L)
      // Each row group's estimated decode bytes, from its column chunks' sizes
      splits.bytes.size shouldBe 10
      splits.bytes.forall(_ > 0) shouldBe true
      splits.parts.flatMap(_()).map(_.size).sum shouldBe 20480
    finally
      splits.close()
    // The dataset reader returns the same rows, in the same order
    ids(src, spec) shouldBe ids(src.withoutFolderFiles, spec)
    src.withoutFolderFiles.canSplit shouldBe false
    src.withoutFolderFiles.estimatedRows shouldBe None
  }

  test(
    "split a schema-evolved folder into its files' row groups, reading missing columns as NULLs"
  ) {
    val differing = root.resolve("differing")
    clean(differing)
    write(differing.resolve("a.parquet"), 0, 4096)
    write(differing.resolve("b.parquet"), 4096, 4096, extra = ", range * 2 as more")
    val src = ParquetSource("t", differing.toString)
    // dataset_file_scans: a.parquet lacks `more`
    src.canSplit shouldBe true
    src.supportsRowFilter shouldBe false
    src.estimatedRows shouldBe Some(8192L)
    src.columnRange("id") shouldBe Some((0L, 8191L))
    // Only b.parquet holds `more`: a.parquet reads it as nulls
    src.columnRange("more") shouldBe Some((8192L, 16382L))
    src.partRanges("more").map(_.size) shouldBe Some(2)
    val spec   = ScanSpec(Some(Seq("id", "more")))
    val splits = src.scanSplits(spec).getOrElse(fail("no splits"))
    try
      splits.parts.size shouldBe 4
      val more = splits.parts.flatMap(_()).flatMap(b => (0 until b.size).map(b.column(1).get))
      more.size shouldBe 8192
      more.count(_ == null) shouldBe 4096
    finally
      splits.close()
    // a.parquet's row groups are kept: a filter on `more` doesn't apply to them
    val filtered = spec.copy(filter = Some(ParquetFilter.col("more") >= 16000L))
    src.scanSplits(filtered).map(_.parts.size) shouldBe Some(3)
    val reader = src.withoutDatasetFiles
    reader.canSplit shouldBe false
    reader.supportsRowFilter shouldBe false
    reader.estimatedRows shouldBe None
    ids(reader, spec) shouldBe ids(src, spec)
    rows(on, s"from '${differing}' select count(*), sum(id)") shouldBe Seq("8192,33550336")
    val q = s"from '${differing}' where more < 9000 or id < 10 select count(*), sum(more)"
    rows(on, q) shouldBe Seq("414,3472380")
    rows(on.withOptimizer(options.withDisabled(Optimization.DatasetFileScans)), q) shouldBe
      rows(on, q)
  }

  test("put a folder's batches together by name when its files order their columns differently") {
    val dir = root.resolve("reordered")
    clean(dir)
    write(dir.resolve("a.parquet"), 0, 4096)
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      try st.execute(
          s"""copy (
             |  select 'm' || (range % 5) as mode, (range % 7)::integer as k, range::bigint as id
             |  from range(4096, 8192)
             |) to '${dir.resolve("b.parquet")}' (format parquet, row_group_size 2048)"""
            .stripMargin
        )
      finally st.close()
    finally
      conn.close()
    val src = ParquetSource("t", dir.toString)
    src.schema.names shouldBe Seq("id", "k", "mode")
    src.canSplit shouldBe true
    // Every column of b.parquet's rows lands under its own name
    val all = src.scan(ScanSpec()).toSeq
    all.map(_.size).sum shouldBe 8192
    all.forall(b => b.column(0).get(0).isInstanceOf[Long]) shouldBe true
    val q = s"from '${dir}' where id >= 4090 and id < 4100 select id, k, mode"
    rows(on, q) shouldBe
      rows(on.withOptimizer(options.withDisabled(Optimization.DatasetFileScans)), q)
    rows(on, q).size shouldBe 10
  }

  /**
    * Hive partitions p=0 to p=3 (integers), each 4096 ids in 2 row groups, plus 1024 ids in the
    * default partition (NULL)
    */
  private lazy val partitioned: String =
    val dir = root.resolve("partitioned")
    clean(dir)
    (0 until 4).foreach(i => write(dir.resolve(s"p=${i}").resolve("data.parquet"), i * 4096, 4096))
    write(dir.resolve("p=__HIVE_DEFAULT_PARTITION__").resolve("data.parquet"), 16384, 1024)
    dir.toString

  test("split a partitioned folder per file, with typed partition values and their statistics") {
    val src = ParquetSource("t", partitioned)
    src.schema.fields.last.name shouldBe "p"
    src.schema.fields.last.ptype shouldBe PType.Int64
    src.canSplit shouldBe true
    // Each file decides the row filter's partition-key conjuncts (`partition_row_filters`)
    src.supportsRowFilter shouldBe true
    src.withoutPartitionRowFilters.supportsRowFilter shouldBe false
    src.estimatedRows shouldBe Some(17408L)
    src.columnRange("p") shouldBe Some((0L, 3L))
    src.partRanges("p") shouldBe Some((0 until 4).map(i => ColumnPartRange(i, i, 4096)))
    src.estimatedDistinct("p") shouldBe Some(4.0)
    src.columnRange("id") shouldBe Some((0L, 17407L))
    val splits = src.scanSplits(ScanSpec(Some(Seq("id", "p")))).getOrElse(fail("no splits"))
    try
      // One part per row group, files in path order: the default partition sorts after p=0 to p=3
      splits.parts.size shouldBe 9
      splits.rows shouldBe Seq.fill(8)(2048L) :+ 1024L
      val read = splits
        .parts
        .flatMap(_())
        .flatMap(b => (0 until b.size).map(i => b.column(1).get(i)))
      read.count(_ == null) shouldBe 1024
      read.filter(_ != null).groupBy(identity).view.mapValues(_.size).toMap shouldBe
        (0 until 4).map(i => (i.toLong: Any) -> 4096).toMap
    finally
      splits.close()
  }

  test("skip the partitions holding none of a join filter's keys") {
    val src  = ParquetSource("t", partitioned)
    val rf   = RuntimeFilter(0, "p", (_, _) => None, rows = true)
    val keys = Array(1L, 3L)
    rf.set(LongVec(PType.Int64, keys, null), keys.indices.toArray, keys.length)
    val spec   = ScanOp(src, src.schema, None, None, Seq(rf)).spec
    val splits = src.scanSplits(spec.copy(columns = Some(Seq("p")))).getOrElse(fail("no splits"))
    try
      // The 2 row groups of p=1 and of p=3
      splits.parts.size shouldBe 4
      splits
        .parts
        .flatMap(_())
        .flatMap(b => (0 until b.size).map(i => b.column(0).get(i)))
        .toSet shouldBe Set(1L, 3L)
    finally
      splits.close()
  }

  test("decide a row filter's partition-key conjuncts by each file's values") {
    val src = ParquetSource("t", partitioned)
    val p   = ParquetFilter.col("p")
    val id  = ParquetFilter.col("id")
    def read(f: ParquetFilter, cols: Seq[String] = Seq("id", "p")): Seq[(Any, Any)] =
      src
        .scan(ScanSpec(Some(cols), rowFilter = Some(f)))
        .flatMap(b =>
          (0 until b.size).map(i => (b.column(0).get(i), b.column(cols.size - 1).get(i)))
        )
        .toSeq
    // Files of other partition values are skipped, and the rest reads only the ids below 4200
    read(p === 1L && id < 4200L).map(_._1) shouldBe (4096L until 4200L)
    // A disjunction over a partition key and a file column: p = 3, or ids below 10 in any file
    read(p === 3L || id < 10L).map(_._1).sortBy(_.asInstanceOf[Long]) shouldBe
      (0L until 10L) ++
      (12288L until 16384L)
    // The default partition holds the NULL values; a key set never keeps them
    read(p.isNull && id < 16400L).map(_._2) shouldBe Seq.fill(16)(null)
    read(p.isIn(0L, 2L)).size shouldBe 8192
    // Only partition keys: the files still read the ids their row filters test
    read(p >= 2L && id < 8200L, Seq("p")).size shouldBe 8
  }

  test("type date partitions as dates and keep other strings") {
    val dir = root.resolve("typed")
    clean(dir)
    write(dir.resolve("d=2020-01-01").resolve("m=a").resolve("data.parquet"), 0, 2048)
    write(dir.resolve("d=2020-01-02").resolve("m=b1").resolve("data.parquet"), 2048, 2048)
    val src = ParquetSource("t", dir.toString)
    src.schema.fields.takeRight(2).map(f => (f.name, f.ptype)) shouldBe
      Seq("d" -> PType.Date, "m" -> PType.Str)
    src.columnRange("d") shouldBe
      Some(
        (
          java.time.LocalDate.parse("2020-01-01").toEpochDay,
          java.time.LocalDate.parse("2020-01-02").toEpochDay
        )
      )
    rows(on, s"from '${dir}' where d = '2020-01-02'::date select count(*), max(m)") shouldBe
      Seq("2048,b1")
  }

  test("list a folder again once it changes") {
    val dir = root.resolve("growing")
    clean(dir)
    write(dir.resolve("part-0.parquet"), 0, 4096)
    val src = ParquetSource("t", dir.toString)
    src.estimatedRows shouldBe Some(4096L)
    write(dir.resolve("part-1.parquet"), 4096, 4096)
    // Listed again at most every second, or 50 times as long as listing took
    VersionClock.advance(60 * ParquetSource.VersionRecheckNanos)
    src.estimatedRows shouldBe Some(8192L)
    ids(src, ScanSpec(Some(Seq("id")))).size shouldBe 8192
  }

  test("return the same rows with folder_file_scans on and off") {
    val queries = Seq(
      s"from '${folder}' where id < 100 or id >= 20400 select count(*), sum(k)",
      s"from '${folder}' where mode = 'm3' group by k select k, count(*)",
      s"""from '${folder}' as a
         |join { from '${folder}' where id % 997 = 0 select id as bid } on a.id = bid
         |select a.id, a.mode""".stripMargin
    )
    val partitionQueries = Seq(
      s"from '${partitioned}' where p = 2 or p is null select count(*), sum(id)",
      s"from '${partitioned}' group by p select p, count(*), sum(k)",
      // Only the partition key: no file column is read
      s"from '${partitioned}' where p >= 1 group by p select p, count(*)",
      s"""from '${partitioned}' as a
         |join { from '${folder}' where id % 4096 = 7 select (id / 4096)::bigint as bp } on a.p = bp
         |select count(*), sum(a.id)""".stripMargin,
      s"from '${partitioned}' where (p = 1 and id < 4200) or mode = 'm2' select count(*), sum(id)",
      s"from '${partitioned}' where p is null and k = 3 select count(*), sum(id)",
      s"from '${partitioned}' where p >= 2 and id % 3 = 0 group by p select p, count(*)"
    )
    val noRowFilters = on.withOptimizer(options.withDisabled(Optimization.PartitionRowFilters))
    (queries ++ partitionQueries).foreach { q =>
      val r = rows(on, q)
      r.nonEmpty shouldBe true
      r shouldBe rows(off, q)
      r shouldBe rows(noRowFilters, q)
    }
  }

end ParquetFolderTest

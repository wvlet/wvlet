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
package wvlet.lang.engine.distributed

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.CsvSource
import wvlet.lang.engine.catalog.CsvText
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.FileVersion
import wvlet.lang.engine.catalog.LocalVersions
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.Column
import wvlet.lang.engine.runtime.ColumnId
import wvlet.lang.engine.runtime.RuntimePlan
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.Gzip
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.attribute.FileTime
import java.sql.DriverManager
import java.time.Instant
import scala.jdk.CollectionConverters.*

case class ClusterLocalRow(id: Long, v: Long) derives Weaver

/**
  * Local Parquet files, folders, globs, and Iceberg tables read by cluster workers: a query reads
  * the version it planned with, or fails
  */
class ClusterLocalFilesTest extends UniTest:
  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("."))
  )

  // Rows written as version 0 have v = 0, and those of a replacement v = 1
  private val PerFile = 3000

  private def duckdb(sql: String): Unit =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try c.createStatement().execute(sql)
    finally c.close()

  // Several row groups, so that a file is read in several parts
  private def write(file: Path, from: Int, version: Int, rows: Int = PerFile): Unit =
    Files.createDirectories(file.getParent)
    duckdb(
      s"""copy (select i::bigint as id, ${version}::bigint as v from range(${from}, ${from +
          rows}) t(i))
         |to '${file}' (format parquet, row_group_size 2048)""".stripMargin
    )

  // Older than any write of a test, so that a rewrite always changes the time
  private def age(dir: Path): Unit = filesUnder(dir).foreach(f =>
    Files.setLastModifiedTime(f, FileTime.fromMillis(System.currentTimeMillis() - 3_600_000L))
  )

  private def filesUnder(p: Path): Seq[Path] =
    val s = Files.walk(p)
    try s.iterator().asScala.filter(Files.isRegularFile(_)).toVector.sorted
    finally s.close()

  private val base = Files.createTempDirectory("wvlet-cluster-local")

  override def afterAll: Unit = FileSystem.deleteRecursively(IOPath.parse(base.toString))

  private def newDir(): Path = Files.createTempDirectory(base, "")

  private def folder(): Path =
    val d = newDir()
    (0 until 4).foreach(i => write(d.resolve(s"part-${i}.parquet"), i * PerFile, 0))
    age(d)
    d

  private def partitions(): Path =
    val d = newDir()
    (0 until 4).foreach(i => write(d.resolve(s"dt=${i}/part.parquet"), i * PerFile, 0))
    age(d)
    d

  // Two commits, and with `deletes` a third that deletes 5 rows
  private def iceberg(deletes: Boolean): Path =
    val root    = newDir().resolve("t")
    val options = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withTableProperties(Map("format-version" -> "2"))
    appendTo(root, 0, options)
    appendTo(root, PerFile, options.withMode(ParquetWriteMode.Append))
    if deletes then
      Iceberg.deleteRows(root.toString, ParquetFilter.col("id") < 5L)
    age(root)
    root

  // Of the table's latest version
  private def metadataFile(root: Path): Path = filesUnder(root.resolve("metadata"))
    .filter(_.toString.endsWith(".metadata.json"))
    .maxBy(f => f.getFileName.toString.filter(_.isDigit).take(5).toInt)

  private def appendTo(root: Path, from: Int, options: ParquetDatasetWriteOptions): Unit = Parquet
    .writeDataset(
      root.toString,
      (from until from + PerFile).map(i => ClusterLocalRow(i.toLong, 0L)),
      options
    )

  private def commit(root: Path): Unit = appendTo(
    root,
    2 * PerFile,
    ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withMode(ParquetWriteMode.Append)
  )

  // Replaces a data file as writers do: with a new file moved over it
  private def replace(file: Path, rows: Int = PerFile): Unit =
    val next = newDir().resolve("next.parquet")
    write(next, 0, 1, rows)
    Files.move(next, file, StandardCopyOption.REPLACE_EXISTING)

  // Overwrites a file in place by bytes of the same size
  private def overwrite(file: Path): Unit =
    val bytes = Files.readAllBytes(file)
    bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 1).toByte
    Files.write(file, bytes)

  // Plans `from path` on a cluster, and passes what gives its rows
  private def withPlan[A](
      path: String,
      o: OptimizerOptions = OptimizerOptions(),
      query: String => String = p => s"from '${p}' select id, v"
  )(f: (ClusterPlan, () => Seq[(Long, Long)]) => A): A =
    val cluster = LocalCluster(
      WvletEngine(optimizer = o),
      ClusterOptions().withWorkers(2).withTasks(2)
    )
    val e = WvletEngine(optimizer = o, accelerator = Some(ClusterAccelerator(cluster)))
    try
      val unit = CompilationUnit.fromWvletString(query(path))
      val r    = compiler.compileSingleUnit(unit)
      if r.hasFailures then
        fail(r.failureReport.values.mkString("\n"))
      given Context = r.context
      val p    = e.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))
      val plan = cluster.prepare(p)
      f(
        plan,
        () =>
          cluster
            .execute(plan, ClusterCancel())
            .flatMap(b =>
              (0 until b.size).map { i =>
                val row = b.row(i).toSeq
                (row(0).asInstanceOf[Number].longValue, row(1).asInstanceOf[Number].longValue)
              }
            )
      )
    finally
      cluster.close()

  end withPlan

  private def shouldFailAsChanged(clue: String)(run: => Any): Unit =
    val message =
      try
        run
        "no error"
      catch
        case e: WvletLangException =>
          e.getMessage
    s"${clue}: ${message}" shouldContain "changed while the query was reading it"

  private def pinned(path: String): ParquetSource = ParquetSource("t", path, footerCache = true)
    .pinned()

  private def rowsOf(s: TableSource): Int = s.scan(ScanSpec()).map(_.size).sum

  // Each kind of path, with its number of rows
  private def kinds(): Seq[(String, String, Path, Int)] =
    val files = Seq(folder(), folder(), folder())
    val parts = Seq(partitions(), partitions())
    val plain = iceberg(deletes = false)
    val table = iceberg(deletes = true)
    Seq(
      ("file", files(0).resolve("part-1.parquet").toString, files(0), PerFile),
      ("folder", files(1).toString, files(1), 4 * PerFile),
      ("glob", s"${files(2)}/part-*.parquet", files(2), 4 * PerFile),
      ("partitions", parts(0).toString, parts(0), 4 * PerFile),
      ("partition glob", s"${parts(1)}/dt=[12]/*.parquet", parts(1), 2 * PerFile),
      ("Iceberg table", plain.toString, plain, 2 * PerFile),
      ("Iceberg table with deletes", table.toString, table, 2 * PerFile - 5)
    )

  // The files of the version a query planned with, metadata files included
  private def plannedFiles(path: String): Seq[Path] =
    pinned(path).descriptor match
      case Some(d: SourceDescriptor.Parquet) =>
        d.versions.get.files.map(f => Path.of(f._1))
      case other =>
        fail(s"Not a local descriptor: ${other}")

  test("should read each kind of path on workers, from the versions in its descriptor") {
    kinds().foreach { (kind, path, _, rows) =>
      withPlan(path) { (plan, run) =>
        s"${kind}: ${plan.processBound}" shouldBe s"${kind}: Map()"
        s"${kind}: ${run().size}" shouldBe s"${kind}: ${rows}"
      }
      val s = pinned(path)
      val d = s.descriptor.get
      d.asInstanceOf[SourceDescriptor.Parquet].versions.isDefined shouldBe true
      val o = SourceDescriptor.open(d)
      o.descriptor shouldBe Some(d)
      s"${kind}: ${o.schema}" shouldBe s"${kind}: ${s.schema}"
      s"${kind}: ${rowsOf(o)}" shouldBe s"${kind}: ${rows}"
    }
  }

  test("should read an Iceberg table at its metadata file") {
    val t = iceberg(deletes = true)
    withPlan(metadataFile(t).toString) { (plan, run) =>
      plan.processBound shouldBe Map.empty
      run().size shouldBe 2 * PerFile - 5
    }
    val s = pinned(metadataFile(t).toString)
    commit(t)
    val o = SourceDescriptor.open(s.descriptor.get)
    rowsOf(o) shouldBe 2 * PerFile - 5
  }

  test("should read partition keys on workers as the planner typed them") {
    val d = partitions()
    withPlan(d.toString, query = p => s"from '${p}' where dt = 2 select id, dt") { (_, run) =>
      // A partition whose value would make the key a string
      write(d.resolve("dt=x/part.parquet"), 0, 1)
      val rows = run()
      rows.size shouldBe PerFile
      rows.map(_._2).distinct shouldBe Seq(2L)
    }
    // The planned files are all of one partition
    withPlan(s"${d}/dt=1*/*.parquet", query = p => s"from '${p}' select id, dt") { (_, run) =>
      run().map(_._2).distinct shouldBe Seq(1L)
    }
  }

  test("should fail a query when any file it planned with was replaced") {
    kinds().foreach { (kind, path, dir, _) =>
      val copies = plannedFiles(path)
      copies.nonEmpty shouldBe true
      copies.foreach { file =>
        val saved = Files.readAllBytes(file)
        val time  = Files.getLastModifiedTime(file)
        val clue  = s"${kind}, ${dir.relativize(file)}"
        withPlan(path) { (_, run) =>
          overwrite(file)
          shouldFailAsChanged(s"${clue} overwritten")(run())
        }
        Files.write(file, saved)
        Files.setLastModifiedTime(file, time)
        withPlan(path) { (_, run) =>
          Files.delete(file)
          shouldFailAsChanged(s"${clue} deleted")(run())
        }
        Files.write(file, saved)
        Files.setLastModifiedTime(file, time)
        if file.toString.endsWith(".parquet") then
          Seq(PerFile, 100).foreach { rows =>
            withPlan(path) { (_, run) =>
              replace(file, rows)
              shouldFailAsChanged(s"${clue} replaced by ${rows} rows")(run())
            }
            Files.write(file, saved)
            Files.setLastModifiedTime(file, time)
          }
      }
    }
  }

  test("should tell a host's own copy with another time from the planned version") {
    val dir     = folder()
    val parquet = dir.resolve("part-1.parquet")
    val csv     = dir.resolve("t.csv")
    Files.writeString(csv, "id,v\n1,0\n")
    val planned = FileTime.from(Instant.parse("2026-01-02T03:04:05.258Z"))
    // As tools that keep whole seconds copy it
    val copied = FileTime.from(Instant.parse("2026-01-02T03:04:05Z"))
    Seq(parquet, csv).foreach { file =>
      Files.setLastModifiedTime(file, planned)
      withPlan(file.toString) { (plan, run) =>
        plan.processBound shouldBe Map.empty
        Files.setLastModifiedTime(file, copied)
        val message = intercept[WvletLangException](run()).getMessage
        val size    = Files.size(file)
        message shouldContain s"planned: ${size} bytes, modified at 2026-01-02T03:04:05.258Z"
        message shouldContain s"found: ${size} bytes, modified at 2026-01-02T03:04:05Z"
        message shouldContain "run the query again"
        message shouldContain "rsync -a or cp -p"
        Files.delete(file)
        intercept[WvletLangException](run()).getMessage shouldContain "found: no file"
      }
    }
  }

  test("should read the planned version of a Delta table") {
    val t                                     = folder()
    def add(version: Int, file: String): Unit =
      val head =
        if version > 0 then
          ""
        else
          """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}
            |{"metaData":{"id":"t","format":{"provider":"parquet","options":{}},"schemaString":"{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},{\"name\":\"v\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}","partitionColumns":[],"configuration":{}}}
            |""".stripMargin
      val size = Files.size(t.resolve(file.stripPrefix("file://")))
      val log  = t.resolve(f"_delta_log/${version}%020d.json")
      Files.createDirectories(log.getParent)
      Files.writeString(
        log,
        s"""${head}{"add":{"path":"${file}","partitionValues":{},"size":${size},"modificationTime":0,"dataChange":true}}"""
      )
    add(0, "part-0.parquet")
    add(1, "part-1.parquet")
    withPlan(t.toString) { (plan, run) =>
      plan.processBound shouldBe Map.empty
      add(2, "part-2.parquet")
      run().size shouldBe 2 * PerFile
    }
    withPlan(t.toString) { (_, run) =>
      replace(t.resolve("part-1.parquet"))
      shouldFailAsChanged("Delta data file")(run())
    }
    write(t.resolve("part-1.parquet"), PerFile, 0)
    // Without the log, the files that aren't in the table would be read too
    val log = Files.move(t.resolve("_delta_log"), newDir().resolve("log"))
    Files.createSymbolicLink(t.resolve("_delta_log"), log)
    withPlan(t.toString) { (plan, run) =>
      plan.processBound.values.mkString shouldContain "ParquetSource"
      run().size shouldBe 3 * PerFile
    }
    // As a shallow clone lists its files, which uni doesn't read from an object store
    add(3, s"file://${folder().resolve("part-3.parquet")}")
    withPlan(t.toString) { (plan, run) =>
      plan.processBound.values.mkString shouldContain "ParquetSource"
      run().size shouldBe 4 * PerFile
    }
  }

  test("should not read files added after planning") {
    Seq(folder() -> "part-9.parquet", partitions() -> "dt=9/part.parquet").foreach { (d, name) =>
      withPlan(d.toString) { (_, run) =>
        write(d.resolve(name), 0, 1)
        val rows = run()
        rows.size shouldBe 4 * PerFile
        rows.count(_._2 == 1L) shouldBe 0
      }
      withPlan(d.toString)((_, run) => run().size shouldBe 5 * PerFile)
    }
  }

  test("should read the planned snapshot of an Iceberg table after another commit") {
    Seq(false, true).foreach { deletes =>
      val t    = iceberg(deletes)
      val rows =
        if deletes then
          2 * PerFile - 5
        else
          2 * PerFile
      withPlan(t.toString) { (_, run) =>
        commit(t)
        Iceberg.deleteRows(t.toString, ParquetFilter.col("id") < 100L)
        run().size shouldBe rows
      }
      withPlan(t.toString)((_, run) => run().size shouldBe 3 * PerFile - 100)
    }
  }

  test("should never return rows of two versions when a file is replaced during a scan") {
    kinds().foreach { (kind, path, _, rows) =>
      val d    = pinned(path).descriptor.get
      val data = plannedFiles(path).filter(f =>
        f.toString.endsWith(".parquet") && !f.toString.contains("delete")
      )
      // As a worker's tasks read it: some parts, the change, then the others
      val s  = SourceDescriptor.open(d)
      val it = s
        .scanSplits(ScanSpec())
        .map(_.parts.iterator.flatMap(_()))
        .getOrElse(s.scan(ScanSpec()))
      val first = it.next()
      first.size > 0 shouldBe true
      data.foreach(replace(_))
      shouldFailAsChanged(s"${kind}, rest of a scan")(it.foreach(_ => ()))
      // Another worker, which opens it only now
      shouldFailAsChanged(s"${kind}, another worker")(rowsOf(SourceDescriptor.open(d)))
    }
  }

  test("should describe one version to every stage, and the current one to the next query") {
    val d      = folder()
    val file   = d.resolve("part-0.parquet")
    val source = ParquetSource("t", d.toString, footerCache = true)
    val first  = source.pinned()
    val before = first.descriptor
    // Reused with its footers and estimates while nothing changes
    source.pinned() shouldBeTheSameInstanceAs first
    replace(file, 100)
    first.descriptor shouldBe before
    val second = source.pinned()
    (second eq first) shouldBe false
    second.descriptor == before shouldBe false
    rowsOf(second) shouldBe 3 * PerFile + 100
    second.estimatedRows shouldBe Some(3L * PerFile + 100)
    // A file added, and a table committed to
    write(d.resolve("part-9.parquet"), 0, 1)
    rowsOf(source.pinned()) shouldBe 4 * PerFile + 100
    val t     = iceberg(deletes = false)
    val table = ParquetSource("t", t.toString)
    val v2    = table.pinned()
    rowsOf(v2) shouldBe 2 * PerFile
    table.pinned() shouldBeTheSameInstanceAs v2
    commit(t)
    rowsOf(table.pinned()) shouldBe 3 * PerFile
    rowsOf(v2) shouldBe 2 * PerFile
  }

  test("should tell when two paths of a query read a file at two versions") {
    val d    = folder()
    val all  = pinned(d.toString)
    val file = d.resolve("part-2.parquet")
    pinned(file.toString).conflict(all) shouldBe None
    replace(file)
    pinned(file.toString).conflict(all) shouldBe Some(file.toString)
    pinned(d.resolve("part-1.parquet").toString).conflict(all) shouldBe None
  }

  test("should read a path however it is spelled") {
    val d = folder()
    Seq(s"${d.getParent}//${d.getFileName}", s"${d}/./", s"${d}/../${d.getFileName}").foreach { p =>
      withPlan(p) { (plan, run) =>
        s"${p}: ${plan.processBound}" shouldBe s"${p}: Map()"
        run().size shouldBe 4 * PerFile
      }
    }
    // Two names of one file
    val file  = d.resolve("part-0.parquet")
    val first = pinned(s"${d}/.//part-0.parquet")
    replace(file)
    pinned(file.toString).conflict(first) shouldBe Some(file.toString)
  }

  test("should not mind other files that change in a folder it reads") {
    val d    = folder()
    val log  = d.resolve("app.log")
    val glob = s"${d}/part-{0,1}.parquet"
    Files.writeString(log, "a")
    age(d)
    val s     = ParquetSource("t", glob)
    val first = s.pinned()
    rowsOf(first) shouldBe 2 * PerFile
    Files.writeString(log, "ab")
    replace(d.resolve("part-3.parquet"))
    s.pinned() shouldBeTheSameInstanceAs first
    pinned(s"${d}/part-{1,2}.parquet").conflict(first) shouldBe None
    pinned(d.toString).conflict(first) shouldBe None
  }

  test("should not reuse a version pinned shortly after a file was written") {
    val d = folder()
    val s = ParquetSource("t", d.toString)
    write(d.resolve("part-0.parquet"), 0, 1)
    val first = s.pinned()
    (s.pinned() eq first) shouldBe false
  }

  test("should read a list of files, and name one that is missing") {
    val d            = folder()
    def list(n: Int) = ParquetSource(
      "t",
      d.toString,
      files = Some((0 until n).map(i => d.resolve(s"part-${i}.parquet").toString))
    )
    val s = list(3).pinned()
    rowsOf(s) shouldBe 3 * PerFile
    s.descriptor.map(o => rowsOf(SourceDescriptor.open(o))) shouldBe Some(3 * PerFile)
    val e = intercept[WvletLangException](list(5).pinned())
    e.getMessage shouldContain "No such file"
    replace(d.resolve("part-2.parquet"))
    shouldFailAsChanged("file list")(rowsOf(s))
  }

  test("should follow symbolic links to the files they name") {
    val d     = folder()
    val links = newDir()
    filesUnder(d).foreach(f => Files.createSymbolicLink(links.resolve(f.getFileName), f))
    withPlan(links.toString) { (plan, run) =>
      plan.processBound shouldBe Map.empty
      run().size shouldBe 4 * PerFile
      replace(d.resolve("part-3.parquet"))
      shouldFailAsChanged("link target")(run())
    }
  }

  test("should read a folder through a symbolic link, and a link to that link") {
    Seq(folder(), partitions()).foreach { d =>
      val link  = Files.createSymbolicLink(newDir().resolve("link"), d)
      val chain = Files.createSymbolicLink(newDir().resolve("chain"), link)
      Seq(link, chain).foreach { path =>
        rowsOf(ParquetSource("t", path.toString)) shouldBe 4 * PerFile
        withPlan(path.toString) { (plan, run) =>
          plan.processBound shouldBe Map.empty
          run().size shouldBe 4 * PerFile
        }
      }
      withPlan(link.toString) { (_, run) =>
        replace(filesUnder(d).last)
        shouldFailAsChanged("file of a linked folder")(run())
      }
    }
  }

  test("should read linked folders inside a folder as a single process does") {
    val d = folder()
    withPlan(d.toString) { (plan, run) =>
      plan.processBound shouldBe Map.empty
      run().size shouldBe 4 * PerFile
    }
    // Also when the link comes after a query has read the folder
    val source = ParquetSource("t", d.toString, footerCache = true)
    rowsOf(source.pinned()) shouldBe 4 * PerFile
    Files.createSymbolicLink(d.resolve("more"), folder())
    rowsOf(source.pinned()) shouldBe 8 * PerFile
    rowsOf(ParquetSource("t", d.toString)) shouldBe 8 * PerFile
    withPlan(d.toString) { (plan, run) =>
      plan.processBound.values.mkString shouldContain "ParquetSource"
      run().size shouldBe 8 * PerFile
    }
  }

  test("should keep an Iceberg table with files outside its location on the server") {
    val t        = iceberg(deletes = false)
    val metadata = metadataFile(t)
    val json     = Files.readString(metadata)
    val moved = json.replaceFirst("\"location\"\\s*:\\s*\"[^\"]*\"", "\"location\":\"/nowhere/t\"")
    (moved == json) shouldBe false
    Files.writeString(metadata, moved)
    withPlan(t.toString) { (plan, run) =>
      plan.processBound.values.mkString shouldContain "ParquetSource"
      run().size shouldBe 2 * PerFile
    }
  }

  test("should ship the versions of thousands of files in a small fragment") {
    val time  = 1_766_000_000_000L
    val files = (0 until 5000).map(i =>
      f"/data/warehouse/events/dt=2026-12-${i % 28 + 1}%02d/part-${i}%05d.parquet" ->
        FileVersion(120_000_000L + i * 1000, time + i * 60_000)
    )
    val d = SourceDescriptor.Parquet(
      "t",
      "/data/warehouse/events",
      None,
      true,
      Nil,
      true,
      true,
      true,
      true,
      Some(LocalVersions(files.sortBy(_._1), Some("/data/é/v1.metadata.json")))
    )
    val s =
      new TableSource:
        def name: String                          = "t"
        def schema: Schema                        = Schema(IndexedSeq(Field("x", PType.Int64)))
        def scan(spec: ScanSpec): Iterator[Batch] = Iterator.empty
        override def descriptor: Option[SourceDescriptor] = Some(d)
    val bytes = FragmentCodec.encode(
      RuntimePlan.Scan(s, IndexedSeq(Column(ColumnId(0), "x", PType.Int64)))
    )
    // About 25 bytes a file
    bytes.length < 5000 * 30 shouldBe true
    var opened = Option.empty[SourceDescriptor]
    FragmentCodec.decode(
      bytes,
      files =
        f =>
          opened = Some(f)
          s
    )
    opened shouldBe Some(d)
  }

  test("should send the parts of a large text file with a fragment") {
    val d = newDir()
    val n = 400000
    Files.writeString(
      d.resolve("x.csv"),
      (0 until n).map(i => s"${i},v${i}").mkString("id,v\n", "\n", "\n")
    )
    Files.writeString(
      d.resolve("x.jsonl"),
      (0 until n).map(i => s"""{"id":${i},"v":"v${i}"}""").mkString("", "\n", "\n")
    )
    Files.writeString(d.resolve("small.csv"), "id,v\n1,2\n")
    // Values that keep the file large when it is gzipped
    val random = scala.util.Random(1)
    Files.write(
      d.resolve("x.csv.gz"),
      Gzip.compress(
        (0 until n)
          .map(i => s"${i},${random.nextLong().toHexString}")
          .mkString("id,v\n", "\n", "\n")
          .getBytes("UTF-8")
      )
    )
    (Files.size(d.resolve("x.csv.gz")) > 4 * 1024 * 1024) shouldBe true

    // The source that another process opens
    def sent(s: TableSource): TableSource =
      val columns = s.schema.fields.zipWithIndex.map((f, i) => Column(ColumnId(i), f.name, f.ptype))
      FragmentCodec.decode(FragmentCodec.encode(RuntimePlan.Scan(s, columns))) match
        case RuntimePlan.Scan(source, _, _, _) =>
          source
        case other =>
          fail(s"unexpected plan: ${other}")

    val csv  = CsvSource("t", d.resolve("x.csv").toString).pinned()
    val json = JsonSource("t", d.resolve("x.jsonl").toString).pinned()
    val gzip = CsvSource("t", d.resolve("x.csv.gz").toString).pinned()
    Seq(csv, json, gzip).foreach { s =>
      val source = sent(s)
      source.descriptor shouldBe s.descriptor
      val parts =
        source.descriptor match
          case Some(c: SourceDescriptor.Csv) =>
            c.layout.map(_.parts.size)
          case Some(j: SourceDescriptor.Json) =>
            j.layout.map(_.parts.size)
          case _ =>
            None
      parts.exists(_ > 1) shouldBe true
      source.schema shouldBe s.schema
      rowsOf(source) shouldBe n
    }
    // The parts are those sent, not found again: without the last one, its rows are missing
    val fewer = Seq(csv, json, gzip).map(
      _.descriptor.get match
        case c: SourceDescriptor.Csv =>
          val l = c.layout.get
          (c.copy(layout = Some(l.copy(parts = l.parts.init))), l.parts.last.rows)
        case j: SourceDescriptor.Json =>
          val l = j.layout.get
          (j.copy(layout = Some(l.copy(parts = l.parts.init))), l.parts.last.rows)
        case other =>
          fail(s"unexpected descriptor: ${other}")
    )
    fewer.foreach((d, last) => rowsOf(SourceDescriptor.open(d)) shouldBe n - last)
    // The text of a column goes with the file, read in parts or whole
    Seq(csv -> n, CsvSource("t", d.resolve("small.csv").toString).pinned() -> 1).foreach {
      (file, rows) =>
        val s      = file.withTexts(Seq(CsvText("id", "id_text"))).get
        val source = sent(s)
        source.descriptor shouldBe s.descriptor
        source.schema shouldBe s.schema
        val texts = source.scan(ScanSpec(Some(IndexedSeq("id", "id_text")))).toSeq
        texts.map(_.size).sum shouldBe rows
        texts.forall(b =>
          (0 until b.size).forall(i => b.column(0).get(i).toString == b.column(1).get(i).toString)
        ) shouldBe true
    }
    // Read whole by whoever opens it
    sent(CsvSource("t", d.resolve("small.csv").toString).pinned())
      .descriptor
      .collect { case c: SourceDescriptor.Csv =>
        c.layout
      } shouldBe Some(None)
  }

  test("should read the planned version of CSV and JSON files") {
    val d = newDir()
    Seq("x.csv", "x.tsv", "x.json").foreach { name =>
      val f                                  = d.resolve(name)
      def rows(version: Int, n: Int): String =
        if name.endsWith("json") then
          (0 until n).map(i => s"""{"id":${i},"v":${version}}""").mkString("", "\n", "\n")
        else
          val sep =
            if name.endsWith("csv") then
              ","
            else
              "\t"
          (s"id${sep}v" +: (0 until n).map(i => s"${i}${sep}${version}")).mkString("", "\n", "\n")
      Files.writeString(f, rows(0, 50))
      age(d)
      withPlan(f.toString) { (plan, run) =>
        s"${name}: ${plan.processBound}" shouldBe s"${name}: Map()"
        run() shouldBe (0 until 50).map(i => (i.toLong, 0L))
      }
      // Of the same size, and of another
      Seq(50, 60).foreach { n =>
        withPlan(f.toString) { (_, run) =>
          Files.writeString(f, rows(1, n))
          shouldFailAsChanged(s"${name} replaced")(run())
        }
        withPlan(f.toString)((_, run) => run().map(_._2) shouldBe Seq.fill(n)(1L))
        Files.writeString(f, rows(0, 50))
        age(d)
      }
      withPlan(f.toString) { (_, run) =>
        Files.delete(f)
        shouldFailAsChanged(s"${name} deleted")(run())
      }
    }
  }

  test("should read a CSV file of a catalog again once it changed") {
    val f = newDir().resolve("x.csv")
    Files.writeString(f, "id,v\n1,0\n")
    age(f.getParent)
    val s     = CsvSource("t", f.toString)
    val first = s.pinned()
    rowsOf(first) shouldBe 1
    s.pinned() shouldBeTheSameInstanceAs first
    Files.writeString(f, "id,v\n1,1\n2,1\n")
    rowsOf(s.pinned()) shouldBe 2
    // A table of another name reads the version its query has already, parsing the file once
    val other = CsvSource("u", f.toString)
    val u     = other.pinnedAs(first)
    u.name shouldBe "u"
    u.version shouldBe first.version
    shouldFailAsChanged("read at the first table's version")(rowsOf(u))
    // What a query has read stays its version
    rowsOf(first) shouldBe 1
  }

  test("should read a folder that changes as each worker finds it without the toggle") {
    val d = folder()
    withPlan(d.toString, OptimizerOptions().withDisabled(Optimization.DistributedLocalVersions)) {
      (plan, run) =>
        plan.processBound shouldBe Map.empty
        write(d.resolve("part-9.parquet"), 0, 1)
        run().size shouldBe 5 * PerFile
    }
  }

end ClusterLocalFilesTest

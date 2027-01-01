package wvlet.lang.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.catalog.HeldRow
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.S3Settings
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

case class TextIdRow(id: String, place: String) derives wvlet.uni.weaver.Weaver

/**
  * Types of remote globs and Iceberg tables, and a file that changes between compiling and running
  */
class EngineRemoteTypesTest extends UniTest:
  private val dir    = Files.createTempDirectory("wvlet-remote-types")
  private val server = RangeServer()
  private val s3     = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  override def afterAll: Unit =
    server.close()
    FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  private val engine = WvletEngine(baseDir = dir.toString, s3 = s3)

  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(dir.toString)).withTypeRemoteFiles(
        true
      )
    )
    c.setDefaultCatalog(
      EngineCatalog.compileCatalog("wvlet", remoteFileSchema = engine.remoteFileSchema)
    )
    c

  private def filesOf(folder: Path): Seq[Path] =
    Files.walk(folder).iterator.asScala.filter(Files.isRegularFile(_)).toSeq

  private def parquetOf(name: String)(write: String => Unit): Array[Byte] =
    val folder = dir.resolve(name)
    write(folder.toString)
    Files.readAllBytes(filesOf(folder).find(_.toString.endsWith(".parquet")).get)

  private val rows = (0 until 10).map(i => HeldRow(i, "ab"))
  private val ints =
    parquetOf("ints")(Parquet.writeDataset(_, rows, ParquetDatasetWriteOptions.default))

  private val texts =
    parquetOf("texts")(
      Parquet.writeDataset(_, Seq(TextIdRow("x", "ab")), ParquetDatasetWriteOptions.default)
    )

  private def put(path: String, bytes: Array[Byte], etag: String): Unit = server.put(
    path,
    bytes,
    Some(s"\"${etag}\"")
  )

  /** Compile now, and run when the result is called */
  private def compiled(q: String): () => Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    r.failureReport.values.headOption.foreach(e => throw e)
    val query = EngineTPCHBench.queryOf(unit).get
    () => engine.execute(query).rows.map(_.toSeq).toSeq

  private val upperPlaces = "group by place.upper as p agg _.count as c"

  test("resolve methods on the columns of a glob") {
    put("/bucket/d/a.parquet", ints, "a")
    put("/bucket/d/b.parquet", ints, "b")
    compiled(s"from 's3://bucket/d/*.parquet' ${upperPlaces}")() shouldBe Seq(Seq("AB", 20L))
  }

  test("resolve methods on the columns of an Iceberg table") {
    val table = dir.resolve("table")
    Parquet.writeDataset(
      table.toString,
      rows,
      ParquetDatasetWriteOptions.default.withTableFormat(ParquetTableFormat.Iceberg)
    )
    filesOf(table).foreach { f =>
      put(s"/bucket/t/${table.relativize(f)}", Files.readAllBytes(f), f.getFileName.toString)
    }
    compiled(s"from 's3://bucket/t' ${upperPlaces}")() shouldBe Seq(Seq("AB", 10L))
  }

  test("fail a query when the columns of its file changed after compiling") {
    val url = s"${server.url}/c.parquet"
    put("/c.parquet", ints, "c1")
    val run = compiled(s"from '${url}' ${upperPlaces}")
    put("/c.parquet", texts, "c2")
    RemoteFiles.clear()
    val e = intercept[WvletLangException](run())
    e.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
    e.getMessage shouldContain "changed after the query was compiled"
    compiled(s"from '${url}' ${upperPlaces}")() shouldBe Seq(Seq("AB", 1L))
  }

  test("run on a new version of the file that has the same columns") {
    val url = s"${server.url}/same.parquet"
    put("/same.parquet", ints, "s1")
    val run = compiled(s"from '${url}' ${upperPlaces}")
    put("/same.parquet", ints, "s2")
    RemoteFiles.clear()
    run() shouldBe Seq(Seq("AB", 10L))
  }

  test("cancel a compile that waits for a footer") {
    put("/slow.parquet", ints, "w")
    var error  = Option.empty[Throwable]
    val thread =
      new Thread:
        override def run(): Unit =
          try
            compiled(s"from '${server.url}/slow.parquet' ${upperPlaces}")
          catch
            case e: Throwable =>
              error = Some(e)
    server.beforeGet = _ => server.stalled = true
    thread.setDaemon(true)
    thread.start()
    while !server.stalled && thread.isAlive do
      Thread.sleep(5)
    Thread.sleep(100)
    thread.interrupt()
    thread.join(5000)
    val alive = thread.isAlive
    server.reset()
    alive shouldBe false
    error match
      case Some(e: WvletLangException) =>
        e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      case other =>
        fail(s"Expected QUERY_CANCELLED, but got ${other}")
  }

end EngineRemoteTypesTest

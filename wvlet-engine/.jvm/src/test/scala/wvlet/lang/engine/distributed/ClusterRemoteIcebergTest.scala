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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.RemoteS3
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpChannelFactory
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.io.ByteArrayOutputStream
import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.ConcurrentHashMap
import java.util.zip.GZIPOutputStream
import scala.jdk.CollectionConverters.*

case class ClusterIcebergRow(id: Long, name: String) derives Weaver

/** Remote Iceberg tables read by cluster workers, at the snapshot a query planned with */
class ClusterRemoteIcebergTest extends UniTest:
  private val server = RangeServer()
  private val s3     = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  override def afterAll: Unit = server.close()

  // Two commits of 30 rows and a delete of 5: 30 rows in v1, 60 in v2, and 55 in v3
  private val table: Seq[(String, Array[Byte])] =
    val dir     = Files.createTempDirectory("wvlet-cluster-iceberg")
    val root    = dir.resolve("t").toString
    val options = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withTableProperties(Map("format-version" -> "2"))
    def rows(from: Int) = (from until from + 30).map(i => ClusterIcebergRow(i, s"n${i}"))
    Parquet.writeDataset(root, rows(0), options)
    Parquet.writeDataset(root, rows(30), options.withMode(ParquetWriteMode.Append))
    Iceberg.deleteRows(root, ParquetFilter.col("id") < 5L)
    IcebergTpchTables.files(dir.resolve("t"))

  // The table on https at /t and on S3 at s3://bucket/t, as of version `v`
  private def publish(v: Int): Unit =
    val later = (v + 1 to 3).map(n => s"metadata/v${n}.metadata.json").toSet
    for
      root       <- Seq("/t", "/bucket/t")
      (n, bytes) <- table
      if !later(n)
    do
      server.put(s"${root}/${n}", bytes, Some(s"\"${n.hashCode}\""))
    Seq("/t", "/bucket/t").foreach(r =>
      server.put(
        s"${r}/metadata/version-hint.text",
        v.toString.getBytes(StandardCharsets.UTF_8),
        None
      )
    )

  private def fresh(v: Int = 3): Unit =
    server.reset()
    server.objects.clear()
    RemoteFiles.clear()
    publish(v)

  private def web   = s"${server.url}/t"
  private val s3Url = "s3://bucket/t"

  // Plans a scan of `path` on a cluster, and passes what gives its number of rows
  private def withPlan[A](path: String)(f: (ClusterPlan, () => Int) => A): A =
    val e       = WvletEngine(s3 = s3)
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(2))
    try
      val unit = CompilationUnit.fromWvletString(s"from '${path}' select id, name")
      val r    = compiler.compileSingleUnit(unit)
      if r.hasFailures then
        fail(r.failureReport.values.mkString("\n"))
      given Context = r.context
      val p    = e.runtimePlan(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))
      val plan = cluster.prepare(p)
      f(plan, () => cluster.execute(plan, ClusterCancel()).map(_.size).sum)
    finally
      cluster.close()

  private def requested(part: String): Int = server.requests.asScala.count(_.path.contains(part))

  private def descriptorOf(path: String): SourceDescriptor =
    ParquetSource("t", path, s3 = s3).forQuery(cacheFooters = true).descriptor.get

  private def rows(d: SourceDescriptor): Int =
    SourceDescriptor.open(d).scan(ScanSpec()).map(_.size).sum

  test("should read tables on https and S3 on workers, without their deleted rows") {
    fresh()
    Seq(web, s3Url, s"${web}/metadata/v3.metadata.json", s"${s3Url}/metadata/v3.metadata.json")
      .foreach { path =>
        withPlan(path) { (plan, run) =>
          plan.processBound shouldBe Map.empty
          server.requests.clear()
          run() shouldBe 55
          // The descriptor names the metadata file: workers read no hint and no listing
          requested("version-hint") shouldBe 0
          requested("v3.metadata.json") > 0 shouldBe true
          server.requests.asScala.exists(r => r.path.stripSuffix("/") == "/bucket") shouldBe false
        }
      }
  }

  test("should read the planned snapshot after others were committed") {
    Seq(web, s3Url).foreach { path =>
      fresh(v = 1)
      withPlan(path) { (plan, run) =>
        publish(3)
        run() shouldBe 30
      }
      withPlan(path)((_, run) => run() shouldBe 55)
    }
  }

  test("should read a table whose metadata file is compressed") {
    Seq("v3.gz.metadata.json", "v3.metadata.json.gz").foreach { name =>
      fresh()
      Seq("/t" -> web, "/bucket/t" -> s3Url).foreach { (root, path) =>
        val plain = server.objects.remove(s"${root}/metadata/v3.metadata.json").bytes
        val out   = ByteArrayOutputStream()
        val gzip  = GZIPOutputStream(out)
        gzip.write(plain)
        gzip.close()
        server.put(s"${root}/metadata/${name}", out.toByteArray, Some("\"gz\""))
        withPlan(path) { (plan, run) =>
          plan.processBound shouldBe Map.empty
          run() shouldBe 55
        }
      }
    }
  }

  test("should fail a query whose metadata, manifest, or delete file was replaced") {
    Seq("/t" -> web, "/bucket/t" -> s3Url).foreach { (root, path) =>
      fresh()
      // Each file that the server read, by its name under the table
      val names =
        descriptorOf(path) match
          case d: SourceDescriptor.RemoteParquet =>
            val t = d.table.get
            (t.digests.map(_._1) ++ t.files.map(_._1)).map(_.stripPrefix(s"${path}/")).distinct
          case other =>
            fail(s"Not a remote descriptor: ${other}")
      names.contains("metadata/v3.metadata.json") shouldBe true
      // The manifest list, and the manifests of two appends and a delete. The lists of the two
      // earlier snapshots aren't read
      table.count(_._1.endsWith(".avro")) shouldBe 6
      names.count(n => n.startsWith("metadata/") && n.endsWith(".avro")) shouldBe 4
      names.exists(_.contains("deletes")) shouldBe true
      names.foreach { name =>
        fresh()
        withPlan(path) { (plan, run) =>
          val at    = s"${root}/${name}"
          val bytes = server.objects.get(at).bytes.clone()
          // The same size, with other content
          bytes(bytes.length / 2) = (bytes(bytes.length / 2) ^ 1).toByte
          server.put(at, bytes, Some("\"replaced\""))
          RemoteFiles.clear()
          val error =
            try
              run()
              "no error"
            catch
              case e: WvletLangException =>
                e.getMessage
              case e: Exception =>
                fail(s"Replaced ${name}, and the query failed with ${e}")
          s"${name}: ${error}" shouldContain "changed"
          // The error names the replaced file, not another one
          error shouldContain name
        }
      }
    }
  }

  test("should fail with a query error when a data file was replaced after its schema was cached") {
    val dataFiles = table.map(_._1).filter(n => n.startsWith("data/") && !n.contains("deletes"))
    for
      (root, path) <- Seq("/t" -> web, "/bucket/t" -> s3Url)
      name         <- dataFiles
    do
      fresh()
      val d = descriptorOf(path)
      // Another query of the same version keeps the table's schema, so that the next one reads no
      // footer for it
      rows(d) shouldBe 55
      server.put(s"${root}/${name}", table.toMap.apply(name), Some("\"replaced\""))
      def splitRows =
        SourceDescriptor.open(d).scanSplits(ScanSpec()).get.parts.map(_().map(_.size).sum).sum
      Seq(() => rows(d), () => splitRows).foreach { read =>
        val e = intercept[WvletLangException](read())
        e.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
        e.getMessage shouldContain "changed"
        e.getMessage shouldContain name
      }
  }

  test("should name a corrupt data file in the query error, with or without deleted rows") {
    // The first file has deleted rows, and the second has none
    val dataFiles = table.filter((n, _) => n.startsWith("data/") && !n.contains("deletes"))
    dataFiles.size shouldBe 2
    for
      (root, path)  <- Seq("/t" -> web, "/bucket/t" -> s3Url)
      (name, bytes) <- dataFiles
    do
      fresh()
      // The pages are damaged, and the footer is not
      val footer  = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(bytes.length - 8)
      val corrupt = bytes.clone()
      java.util.Arrays.fill(corrupt, 4, bytes.length - 8 - footer, 0xff.toByte)
      server.put(s"${root}/${name}", corrupt, Some(s"\"${name.hashCode}\""))
      val d         = descriptorOf(path)
      def splitRows =
        SourceDescriptor.open(d).scanSplits(ScanSpec()).get.parts.map(_().map(_.size).sum).sum
      def fileRows =
        ParquetSource("t", s"${path}/${name}", s3 = s3).scan(ScanSpec()).map(_.size).sum
      Seq(
        () => rows(d),
        () => splitRows,
        () => withPlan(path)((_, run) => run()),
        // The data file by its own URL
        () => fileRows
      ).foreach { read =>
        val e = intercept[WvletLangException](read())
        e.statusCode shouldBe StatusCode.QUERY_EXECUTION_FAILURE
        e.getMessage shouldContain name
      }
  }

  test("should fail a query whose data file was replaced by one of another size") {
    val name = table.map(_._1).find(n => n.startsWith("data/") && !n.contains("deletes")).get
    Seq("/t" -> web, "/bucket/t" -> s3Url).foreach { (root, path) =>
      fresh()
      withPlan(path) { (plan, run) =>
        val nation = Files.readAllBytes(Path.of("spec/tpch/data/nation.parquet"))
        server.put(s"${root}/${name}", nation, Some("\"replaced\""))
        RemoteFiles.clear()
        intercept[WvletLangException](run()).getMessage shouldContain "changed"
      }
    }
  }

  test("should read on a worker only what the server may") {
    fresh()
    def allowing(prefix: String)(path: String): SourceDescriptor =
      RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(prefix)))
      try descriptorOf(path)
      finally RemoteAccess.setProcessPolicy(RemoteAccessPolicy.Open)
    val d = allowing(s"${server.url}/t/")(s"${web}/")
    rows(d) shouldBe 55
    rows(allowing("s3://bucket/t/")(s"${s3Url}/")) shouldBe 55
    // A file that starts to redirect elsewhere, after the server read the table
    val name = table.map(_._1).find(n => n.startsWith("data/") && !n.contains("deletes")).get
    server.put(s"/other/${name}", table.toMap.apply(name), Some(s"\"${name.hashCode}\""))
    server.redirects.put(s"/t/${name}", s"${server.url}/other/${name}")
    RemoteFiles.clear()
    server.requests.clear()
    intercept[WvletLangException](rows(d)).statusCode shouldBe StatusCode.PERMISSION_DENIED
    requested("/other/") shouldBe 0
  }

  test("should go on when a connection closes while a table's metadata is read from S3") {
    fresh()
    // Settings of its own, as the process keeps the clients
    val settings = s3.withRegion("us-west-2")
    val config   = RemoteS3.config(settings)
    val broken   = ConcurrentHashMap.newKeySet[String]()
    val closing  =
      new HttpChannelFactory:
        private val factory                  = config.httpClient.channelFactory
        override def newAsyncChannel         = factory.newAsyncChannel
        override def newChannel: HttpChannel =
          val channel = factory.newChannel
          new HttpChannel:
            override def send(r: Request, c: HttpClientConfig): Response =
              if r.uri.contains("/metadata/") && broken.add(r.uri) then
                throw java.io.IOException("connection closed locally")
              channel.send(r, c)
    RemoteS3.setConfig(
      settings,
      config.withHttpClient(config.httpClient.withChannelFactory(closing))
    )
    val d = ParquetSource("t", s3Url, s3 = settings).forQuery(cacheFooters = true).descriptor.get
    rows(d) shouldBe 55
    broken.asScala.count(_.contains(".avro")) > 0 shouldBe true
  }

  test("should return DuckDB's rows for TPC-H over tables with delete files on S3") {
    fresh()
    IcebergTpchTables
      .files(IcebergTpchTables.write())
      .foreach((n, bytes) => server.put(s"/bucket/tpch/${n}", bytes, Some(s"\"${n.hashCode}\"")))
    val cluster = LocalCluster(
      WvletEngine(),
      ClusterOptions().withWorkers(3).withTasks(3).withBroadcastRows(0).withBroadcastBytes(0)
    )
    val tpch = IcebergTpchTables.conformance("s3://bucket/tpch", s3, ClusterAccelerator(cluster))
    try
      val mismatches =
        for
          unit <- tpch.units
          r    <- tpch.run(unit)
          if !r.matched
        yield s"${r.name}: ${r.message}"
      mismatches shouldBe Nil
      cluster.stats.processBound.get() shouldBe 0L
    finally
      tpch.close()
      cluster.close()
  }

end ClusterRemoteIcebergTest

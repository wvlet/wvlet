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
package wvlet.lang.engine.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.RangeServer
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteOptions
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.http.HttpAsyncChannel
import wvlet.uni.http.HttpChannel
import wvlet.uni.http.HttpChannelFactory
import wvlet.uni.http.HttpClientConfig
import wvlet.uni.http.HttpStatus
import wvlet.uni.http.Request
import wvlet.uni.http.Response
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/**
  * Globs on S3 and Iceberg tables on https and S3 read by the row groups of their files
  * (`remote_file_scans`), from an in-process server
  */
class RemoteDatasetScanTest extends UniTest:
  private val dir    = Files.createTempDirectory("wvlet-remote-scans")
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

  private def duckdb(sql: String): Unit =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try c.createStatement().execute(sql)
    finally c.close()

  // 10 row groups of 10,240 rows
  private def parquet(
      name: String,
      rows: Int,
      shift: Int,
      text: String = "'name' || (i % 1000)"
  ): Path =
    val p = dir.resolve(name)
    duckdb(
      s"""copy (select i + ${shift} as id, (i * 7919) % 100 as g, ${text} as s
         |  from range(${rows}) t(i)) to '${p}' (format parquet, row_group_size 10240)"""
        .stripMargin
    )
    p

  private val a      = parquet("a.parquet", 100000, 0)
  private val b      = parquet("b.parquet", 100000, 1000000)
  private val aBytes = Files.readAllBytes(a)
  private val bBytes = Files.readAllBytes(b)

  /**
    * The rows of `a` as an Iceberg table at `name`: one data file of several row groups, or files
    * in `buckets` buckets of id
    */
  private def table(name: String, buckets: Option[Int] = None): Path =
    val root    = dir.resolve(name)
    val catalog = EngineCatalog()
    catalog.registerParquet("a", a.toString)
    val source  = catalog.lookup("a", "a").get
    val schema  = source.schema
    val pschema = DataFileWriter.parquetSchemaOf(schema)
    val base    = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withWriteOptions(ParquetWriteOptions.default.withRowGroupSize(128 * 1024))
    val writer = Parquet.newDatasetBatchWriter(
      root.toString,
      pschema,
      buckets.fold(base)(n => base.withBucketBy("id", n))
    )
    try
      source
        .scan(ScanSpec())
        .foreach { b =>
          if b.size > 0 then
            writer.write(DataFileWriter.columnBatchOf(pschema, schema, b))
        }
      writer.close()
    catch
      case e: Throwable =>
        writer.abort()
        throw e
    root

  private val single   = table("single")
  private val bucketed = table("bucketed", Some(4))

  // The files under `root`, by their names relative to it
  private def files(root: Path): Seq[(String, Array[Byte])] =
    Files
      .walk(root)
      .iterator()
      .asScala
      .filter(Files.isRegularFile(_))
      .map(p => root.relativize(p).toString.replace('\\', '/') -> Files.readAllBytes(p))
      .toSeq

  private def latestVersion(root: Path): String =
    files(root)
      .map(_._1)
      .collect { case s"metadata/v${n}.metadata.json" =>
        n.toInt
      }
      .max
      .toString

  // A table on https at /w/<name> and on S3 at s3://bucket/<name>
  private def serve(name: String, root: Path): Unit =
    files(root).foreach { (n, bytes) =>
      val etag = Some(s"\"${java.util.Arrays.hashCode(bytes)}\"")
      server.put(s"/w/${name}/${n}", bytes, etag)
      server.put(s"/bucket/${name}/${n.replace("=", "%3D")}", bytes, etag)
    }
    val hint = latestVersion(root).getBytes(StandardCharsets.UTF_8)
    server.put(s"/w/${name}/metadata/version-hint.text", hint, None)
    server.put(s"/bucket/${name}/metadata/version-hint.text", hint, None)

  private def fresh(): Unit =
    server.reset()
    server.objects.clear()
    RemoteFiles.clear()
    server.put("/bucket/g/a.parquet", aBytes, Some("\"a1\""))
    server.put("/bucket/g/b.parquet", bBytes, Some("\"b1\""))
    serve("single", single)
    serve("bucketed", bucketed)

  private def compiled[A](q: String)(f: Context ?=> Relation => A): A =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    f(
      EngineTPCHBench
        .queryOf(unit)
        .getOrElse(throw r.failureReport.values.headOption.getOrElse(Exception("No query")))
    )

  private def run(q: String, engine: WvletEngine = WvletEngine(s3 = s3)): Seq[Seq[Any]] =
    compiled(q)(engine.execute(_).rows.map(_.toSeq).toSeq)

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e.getMessage

  // The source that one query reads `path` through
  private def queryOf(path: String, fileScans: Boolean = true): ParquetSource = ParquetSource(
    "t",
    path,
    s3 = s3
  ).forQuery(cacheFooters = true, fileScans)

  private val glob      = "s3://bucket/g/*.parquet"
  private def webTable  = s"${server.url}/w/single"
  private val tables    = Seq(() => webTable, () => "s3://bucket/single")
  private val sumOfA    = (0L until 100000L).sum
  private val aggregate = "agg _.count as c, id.sum as t, s.max as m"

  test("split an Iceberg table on local disk into the row groups of its files") {
    val splits = ParquetSource("t", single.toString)
      .scanSplits(ScanSpec(Some(Seq("id"))))
      .getOrElse(fail("no splits"))
    try
      // More parts than data files, each with its row count
      files(single).count(_._1.endsWith(".parquet")) shouldBe 1
      (splits.rows.size > 1) shouldBe true
      splits.rows.sum shouldBe 100000L
      splits.parts.map(_().map(_.size.toLong).sum) shouldBe splits.rows
    finally
      splits.close()
  }

  test("should read a glob on S3 by the row groups of its files") {
    fresh()
    val s = queryOf(glob).scanSplits(ScanSpec(Some(Seq("id"))))
    s.map(_.parts.size) shouldBe Some(20)
    s.foreach(_.close())
    run(s"from '${glob}' ${aggregate}") shouldBe
      Seq(Seq(200000L, sumOfA + (1000000L until 1100000L).sum, "name999"))
    run(s"from '${glob}' where id between 1050000 and 1050009 select id order by id") shouldBe
      (1050000L to 1050009L).map(Seq(_))
  }

  test("should have more reads in flight than the engine has threads with lend_remote_waits") {
    fresh()
    val c = dir.resolve("many-groups.parquet")
    if !Files.exists(c) then
      duckdb(s"""copy (select i as id from range(400000) t(i)) to '${c}'
           |  (format parquet, row_group_size 2048)""".stripMargin)
    server.put("/bucket/many/c.parquet", Files.readAllBytes(c), Some("\"c1\""))
    val threads                             = TaskRunner.default.parallelism
    def mostReads(engine: WvletEngine): Int =
      val now  = AtomicInteger(0)
      val most = AtomicInteger(0)
      server.beforeGet =
        _ =>
          val n = now.incrementAndGet()
          most.updateAndGet(math.max(_, n))
          Thread.sleep(20)
          now.decrementAndGet()
      run("from 's3://bucket/many/*.parquet' agg id.sum as t", engine) shouldBe
        Seq(Seq((0L until 400000L).sum))
      most.get()
    val off = OptimizerOptions().withDisabled(Optimization.LendRemoteWaits)
    mostReads(WvletEngine(s3 = s3, optimizer = off)) <= threads shouldBe true
    if threads > 1 && TaskRunner.maxSpareThreads(threads) > 0 then
      mostReads(WvletEngine(s3 = s3)) > threads shouldBe true
  }

  test("should read the files of a glob at once for the statistics of a string column") {
    fresh()
    // 8 files of 1,000 rows, whose 900 strings are partly shared
    (0 until 8).foreach { i =>
      val p = parquet(s"stats-${i}.parquet", 1000, 0, s"'v' || (${i} * 100 + i % 200)")
      server.put(s"/bucket/stats/${i}.parquet", Files.readAllBytes(p), Some(s"\"s${i}\""))
    }
    def mostReads[A](expected: A)(stat: ParquetSource => A): Int =
      val source = queryOf("s3://bucket/stats/*.parquet")
      // Reads the footers
      source.scanSplits(ScanSpec(Some(Seq("s")))).foreach(_.close())
      val now  = AtomicInteger(0)
      val most = AtomicInteger(0)
      server.beforeGet =
        _ =>
          val n = now.incrementAndGet()
          most.updateAndGet(math.max(_, n))
          Thread.sleep(50)
          now.decrementAndGet()
      try stat(source) shouldBe expected
      finally server.beforeGet = _ => ()
      most.get()
    mostReads(Some(900.0))(_.estimatedDistinct("s")) > 4 shouldBe true
    // From the first rows of 4 files: 0, 2, 4, and 6
    mostReads(Some(800))(_.valueCounts("s").map(_.counts.size)) > 1 shouldBe true
  }

  // Every statistic that planning reads of string column `s`
  private def statsOf(s: ParquetSource): (Option[Double], Option[Int], Option[Double]) =
    (s.estimatedDistinct("s"), s.valueCounts("s").map(_.counts.size), s.keyRunLength("s"))

  private def dataReads: Int = server.requests.asScala.count(_.path.endsWith(".parquet"))

  // The statistics, and how many requests read data files for them once the source is open
  private def readStats(s: ParquetSource) =
    s.scanSplits(ScanSpec(Some(Seq("s")))).foreach(_.close())
    server.requests.clear()
    val stats = statsOf(s)
    (stats, dataReads)

  // Two files of 100 strings each, 150 in both, at s3://bucket/<name>/
  private def putStrings(name: String, weak: String = ""): Unit = (0 until 2).foreach { i =>
    val p = parquet(s"${name}-${i}.parquet", 1000, 0, s"'v' || (${i} * 50 + i % 100)")
    server.put(
      s"/bucket/${name}/${i}.parquet",
      Files.readAllBytes(p),
      Some(s"${weak}\"${name}${i}\"")
    )
  }

  test("should read no data for the statistics of an unchanged remote folder again") {
    fresh()
    putStrings("again")
    val path          = "s3://bucket/again/*.parquet"
    val (first, read) = readStats(queryOf(path))
    (first._1, first._2, first._3.isDefined) shouldBe (Some(150.0), Some(150), true)
    (read > 0) shouldBe true
    readStats(queryOf(path)) shouldBe (first, 0)

    // Planning a whole query again only lists the folder
    def plan(): String =
      compiled(
        s"from '${path}' as l join '${path}' as r on l.s = r.s where l.s = 'v7' select l.id"
      )(WvletEngine(s3 = s3).explain(_))
    plan()
    server.requests.clear()
    plan()
    dataReads shouldBe 0
    server.requests.isEmpty shouldBe false

    // A worker shares them between the queries that it gets
    def worker(): ParquetSource = SourceDescriptor
      .open(queryOf(path).descriptor.get)
      .asInstanceOf[ParquetSource]
    readStats(worker())._1 shouldBe first
    readStats(worker()) shouldBe (first, 0)
  }

  test("should read the statistics of a remote folder again when a file is replaced or added") {
    fresh()
    putStrings("changing")
    val path                                            = "s3://bucket/changing/*.parquet"
    def put(file: Int, tag: String, text: String): Unit = server.put(
      s"/bucket/changing/${file}.parquet",
      Files.readAllBytes(parquet(s"${tag}.parquet", 1000, 0, text)),
      Some(s"\"${tag}\"")
    )
    readStats(queryOf(path))._1._1 shouldBe Some(150.0)
    put(1, "replaced", "'w' || (i % 30)")
    val (stats, read) = readStats(queryOf(path))
    (stats._1, stats._2) shouldBe (Some(130.0), Some(130))
    (read > 0) shouldBe true
    put(2, "added", "'x' || (i % 10)")
    readStats(queryOf(path))._1._1 shouldBe Some(140.0)
  }

  test("should share the statistics of a remote folder only with strong ETags") {
    fresh()
    putStrings("weak", weak = "W/")
    (1 to 2).foreach { _ =>
      val (stats, read) = readStats(queryOf("s3://bucket/weak/*.parquet"))
      stats._1 shouldBe Some(150.0)
      (read > 0) shouldBe true
    }
  }

  test("should not share the statistics of a remote folder between connections") {
    fresh()
    putStrings("private")
    val keys = AwsCredentialsProvider.static(AwsCredentials("FAKEKEY", "FAKESECRET"))
    val ids  = Seq("stats-user-a", "stats-user-b")
    ids.foreach(S3Credentials.register(_, keys))
    try
      def reads(id: String): Boolean =
        val settings = s3.withAnonymous(false).withCredentials(id)
        val source   = ParquetSource("t", "s3://bucket/private/*.parquet", s3 = settings)
        val (st, n)  = readStats(source.forQuery(cacheFooters = true, true))
        st._1 shouldBe Some(150.0)
        n > 0
      val Seq(a, b) = ids: @unchecked
      Seq(a, a, b, b, a).map(reads) shouldBe Seq(true, false, true, false, false)
    finally
      ids.foreach(S3Credentials.remove)
  }

  test("should not keep that the statistics of a remote folder couldn't be read") {
    fresh()
    putStrings("failing")
    val path   = "s3://bucket/failing/*.parquet"
    val source = queryOf(path)
    source.scanSplits(ScanSpec(Some(Seq("s")))).foreach(_.close())
    server.failureStatus = 403
    server.failureCode = "AccessDenied"
    server.failures.set(Int.MaxValue)
    statsOf(source) shouldBe (None, None, None)
    server.failures.set(0)
    // The query goes on without them
    statsOf(source) shouldBe (None, None, None)
    readStats(queryOf(path))._1._1 shouldBe Some(150.0)
  }

  test("should not keep that the statistics of a remote file couldn't be read") {
    fresh()
    putStrings("failing")
    val path   = "s3://bucket/failing/0.parquet"
    val source = queryOf(path)
    source.scanSplits(ScanSpec(Some(Seq("s")))).foreach(_.close())
    server.failureStatus = 403
    server.failureCode = "AccessDenied"
    server.failures.set(Int.MaxValue)
    source.estimatedDistinct("s") shouldBe None
    server.failures.set(0)
    // The planner asks often, so one query doesn't try again
    source.estimatedDistinct("s") shouldBe None
    queryOf(path).estimatedDistinct("s").isDefined shouldBe true
  }

  test("should read the statistics of a remote Iceberg table once per metadata file") {
    tables
      .zip(Seq("/w/single", "/bucket/single"))
      .foreach { (t, folder) =>
        fresh()
        val (first, read) = readStats(queryOf(t()))
        first._1 shouldBe Some(1000.0)
        (read > 0) shouldBe true
        readStats(queryOf(t())) shouldBe (first, 0)

        // Another table takes its place
        server.objects.keySet.removeIf(_.startsWith(folder))
        serve("single", bucketed)
        val (second, again) = readStats(queryOf(t()))
        second._1 shouldBe Some(1000.0)
        (again > 0) shouldBe true
      }
  }

  test("should read a glob as one stream with remote_file_scans off") {
    fresh()
    queryOf(glob, fileScans = false).scanSplits(ScanSpec(Some(Seq("id")))) shouldBe None
    queryOf("s3://bucket/single", fileScans = false).scanSplits(ScanSpec(Some(Seq("id")))) shouldBe
      None
  }

  test("should read an Iceberg table of one file by its row groups") {
    fresh()
    tables.foreach { t =>
      val s = queryOf(t()).scanSplits(ScanSpec(Some(Seq("id"))))
      s.exists(_.parts.size > 1) shouldBe true
      s.foreach(_.close())
      run(s"from '${t()}' ${aggregate}") shouldBe Seq(Seq(100000L, sumOfA, "name999"))
      run(s"from '${t()}' where id between 70000 and 70004 select id, s order by id") shouldBe
        (70000L to 70004L).map(i => Seq(i, s"name${i % 1000}"))
    }
  }

  test("should read the footers of a glob once, and none in a repeated query") {
    fresh()
    // A read of a file's last bytes opens its footer
    def footerReads = server
      .requests
      .asScala
      .count(r =>
        r.method == "GET" && r.headers.get("range").exists(_.endsWith(s"-${aBytes.length - 1}"))
      )
    run(s"from '${glob}' agg id.sum as t")
    footerReads shouldBe 1
    server.requests.clear()
    run(s"from '${glob}' agg id.sum as t")
    footerReads shouldBe 0
    // The listing gave each file's version: no HEAD
    server.count("HEAD") shouldBe 0
  }

  test("should keep the footers of a glob of more than 256 files across queries") {
    fresh()
    val small = Files.readAllBytes(parquet("small.parquet", 10, 0))
    val n     = RemoteFiles.MaxEntries + 44
    (0 until n).foreach(i =>
      server.put(f"/bucket/wide/${i}%03d.parquet", small, Some(s"\"w${i}\""))
    )
    // A read of a file's last bytes opens its footer
    def footerReads = server
      .requests
      .asScala
      .count(r =>
        r.method == "GET" && r.headers.get("range").exists(_.endsWith(s"-${small.length - 1}"))
      )
    val q = "from 's3://bucket/wide/*.parquet' agg id.sum as t"
    run(q) shouldBe Seq(Seq(45L * n))
    footerReads >= n shouldBe true
    server.requests.clear()
    run(q) shouldBe Seq(Seq(45L * n))
    footerReads shouldBe 0
  }

  test("should bound remote footers by files alone without remote_footer_cache_chunks") {
    RemoteFiles.footerLimits(byChunks = true) shouldBe
      (ParquetFooterCache.MaxEntries, ParquetFooterCache.MaxChunks)
    RemoteFiles.footerLimits(byChunks = false) shouldBe (RemoteFiles.MaxEntries, Long.MaxValue)
  }

  test("should fail a query whose file of a glob is replaced after the listing") {
    fresh()
    // Once the listing is answered
    server.beforeGet =
      n =>
        if n == 2 then
          server.put("/bucket/g/b.parquet", bBytes, Some("\"b2\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${glob}' agg id.sum as t")) shouldContain
      "changed"
  }

  // Unless names end with `.parquet`, uni reads the rows, through the store
  test("should fail a query whose file in a folder named metadata is replaced after the listing") {
    fresh()
    server.put("/bucket/metadata/a.parquet1", aBytes, Some("\"a1\""))
    server.put("/bucket/metadata/b.parquet1", bBytes, Some("\"b1\""))
    val q = "from 's3://bucket/metadata/*.parquet*' agg id.sum as t"
    run(q).size shouldBe 1
    fresh()
    server.put("/bucket/metadata/a.parquet1", aBytes, Some("\"a1\""))
    server.put("/bucket/metadata/b.parquet1", bBytes, Some("\"b1\""))
    server.beforeGet =
      n =>
        if n == 2 then
          server.put("/bucket/metadata/b.parquet1", bBytes, Some("\"b2\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(q)) shouldContain "changed"
  }

  test("should list a glob in the region of its bucket") {
    if RemoteS3.environmentEndpoint.isDefined then
      skip("The environment names another S3 service")
    val sent = java.util.concurrent.ConcurrentLinkedQueue[String]()
    // With an id of its own, so that no other test uses these settings
    val s       = S3Settings.default.copy(credentials = Some("region-test"))
    val factory =
      new HttpChannelFactory:
        override def newChannel: HttpChannel =
          new HttpChannel:
            override def send(request: Request, config: HttpClientConfig): Response =
              sent.add(request.uri)
              if request.uri.contains("us-west-2") then
                Response(HttpStatus.Forbidden_403)
              else
                Response(HttpStatus.MovedPermanently_301).addHeader(
                  "x-amz-bucket-region",
                  "us-west-2"
                )
            override def close(): Unit = ()
        override def newAsyncChannel: HttpAsyncChannel = throw UnsupportedOperationException()
    RemoteS3.setConfig(
      s,
      S3Config
        .default
        .withRegion("us-east-1")
        .withCredentials(AwsCredentialsProvider.anonymous)
        .withHttpClient(S3Config.default.httpClient.withChannelFactory(factory))
    )
    try
      intercept[WvletLangException](
        ParquetSource("t", "s3://wvlet-region-test/x/*.parquet", s3 = s).schema
      )
      sent.isEmpty shouldBe false
      sent.asScala.map(_.contains("us-west-2")).toSeq.distinct shouldBe Seq(false, true)
      // A process that didn't ask the bucket sends its own region, from which a worker may move
      val unasked = RemoteS3.resolved(s, Some("wvlet-region-test"))
      unasked.region shouldBe Some("us-east-1")
      RemoteS3.storeConfig("wvlet-region-test", unasked).detectRegion shouldBe true
      RemoteS3
        .storeConfig("wvlet-region-test", S3Settings.default.withRegion("us-east-1"))
        .detectRegion shouldBe false
    finally
      RemoteS3.forget("region-test")
  }

  test("should send the requests of all stores through one channel") {
    val factory = S3Config.default.httpClient.channelFactory
    RemoteHttp.channelOf(factory) shouldBeTheSameInstanceAs RemoteHttp.channelOf(factory)
  }

  test("should fail a query whose file of a glob changes while it is read") {
    fresh()
    server.beforeGet =
      n =>
        if n == 6 then
          server.put("/bucket/g/a.parquet", aBytes, Some("\"a2\""))
          server.put("/bucket/g/b.parquet", bBytes, Some("\"b2\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(
      run(s"from '${glob}' select id, s order by id limit 3")
    ) shouldContain "changed"
  }

  test("should fail a query whose data file is not the one the manifests name") {
    tables.foreach { t =>
      fresh()
      val (name, bytes) = files(single).find(_._1.endsWith(".parquet")).get
      // Another version, of another size, under the name the manifest gives
      val other = bytes ++ Array[Byte](0)
      server.put(s"/w/single/${name}", other, Some("\"x\""))
      server.put(s"/bucket/single/${name.replace("=", "%3D")}", other, Some("\"x\""))
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${t()}' agg id.sum as t")) shouldContain
        "changed"
    }
  }

  // Run `q` as part of a query that the test cancels by its token, not by an interrupt
  private def cancelledByToken(q: String): Unit =
    @volatile
    var token: QueryToken = null
    @volatile
    var error = Option.empty[Throwable]
    val t     =
      new Thread:
        override def run(): Unit =
          try
            QueryToken.asQuery { tk =>
              token = tk
              RemoteDatasetScanTest.this.run(q)
            }
          catch
            case e: Throwable =>
              error = Some(e)
    t.setDaemon(true)
    t.start()
    while !server.stalled && t.isAlive do
      Thread.sleep(5)
    Thread.sleep(100)
    val start = System.nanoTime()
    token.cancel()
    t.join(5000)
    val alive = t.isAlive
    server.stalled = false
    alive shouldBe false
    (System.nanoTime() - start) / 1000000 < 2000 shouldBe true
    error.collect { case e: WvletLangException =>
      e.statusCode
    } shouldBe Some(StatusCode.QUERY_CANCELLED)

  end cancelledByToken

  test("should stop footer reads on uni's threads when the query is cancelled") {
    fresh()
    (1 to 4).foreach(i => server.put(s"/bucket/g/c${i}.parquet", aBytes, Some(s"\"c${i}\"")))
    // The listing is answered; the footers that uni reads in parallel wait
    server.beforeGet =
      n =>
        if n > 1 then
          server.stalled = true
    cancelledByToken(s"from '${glob}' agg _.count as c")
  }

  test("should stop a stalled manifest read when the query is cancelled") {
    fresh()
    server.beforeGet =
      _ =>
        if server.requests.asScala.exists(_.path.contains("snap-")) then
          server.stalled = true
    cancelledByToken("from 's3://bucket/bucketed' agg _.count as c")
  }

  test("should give every row-group part of a bucketed remote table its file's bucket") {
    fresh()
    Seq(s"${server.url}/w/bucketed", "s3://bucket/bucketed").foreach { t =>
      val source = queryOf(t)
      source.bucketCount("id") shouldBe Some(4)
      val s = source.bucketSplits(ScanSpec(Some(Seq("id"))), "id").get
      s.buckets.size shouldBe s.parts.size
      s.buckets.toSet shouldBe Set(0, 1, 2, 3)
      s.close()
      run(
        s"from '${t}' as l join '${t}' as r on l.id = r.id where l.id < 1000 agg _.count as c"
      ) shouldBe Seq(Seq(1000L))
    }
  }

  test("should check every data file of a table against the policy") {
    fresh()
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq("s3://bucket/")))
    try
      val table = RemoteTable("s3://bucket/single", s3, fileScans = true)
      server.requests.clear()
      fails(StatusCode.PERMISSION_DENIED)(table.file("s3://other/x.parquet"))
      server.requests.size shouldBe 0
    finally
      RemoteAccess.setProcessPolicy(prev)
  }

end RemoteDatasetScanTest

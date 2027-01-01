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
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.RemoteS3TestConfig
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.VersionClock
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import scala.jdk.CollectionConverters.*

class EngineRemoteFilesTest extends UniTest:
  private val dir    = Files.createTempDirectory("wvlet-remote")
  private val server = RangeServer()
  private val s3     = S3Settings
    .default
    .withEndpoint(server.url)
    .withRegion("us-east-1")
    .withPathStyle(true)
    .withAnonymous(true)

  private def duckdb(sql: String): Seq[Seq[String]] =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = c.createStatement()
      if st.execute(sql) then
        val rs = st.getResultSet
        val n  = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs)
          .takeWhile(_.next())
          .map(r => (1 to n).map(i => r.getString(i)))
          .toSeq
      else
        Nil
    finally
      c.close()

  private def parquet(name: String, rows: Int, shift: Int = 0): Path =
    val p = dir.resolve(name)
    duckdb(
      s"""copy (select i + ${shift} as id, (i * 7919) % 100 as g, 'name' || (i % 1000) as s,
         |  (i % 997)::decimal(10,2) as d, date '2026-01-01' + (i % 365)::int as dt,
         |  case when i % 10 = 0 then null else i * 0.5 end as x
         |  from range(${rows}) t(i)) to '${p}' (format parquet, row_group_size 10240)"""
        .stripMargin
    )
    p

  private val a         = parquet("a.parquet", 100000)
  private val b         = parquet("b.parquet", 100000, 1000000)
  private val aBytes    = Files.readAllBytes(a)
  private val bBytes    = Files.readAllBytes(b)
  private val aUrl      = s"${server.url}/d/a.parquet"
  private val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private def newEngine = WvletEngine(s3 = s3)

  override def afterAll: Unit =
    server.close()
    FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  private def run(q: String, engine: WvletEngine = newEngine): Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val query          = EngineTPCHBench
      .queryOf(unit)
      .getOrElse {
        throw r.failureReport.values.headOption.getOrElse(Exception("No query"))
      }
    engine.execute(query).rows.map(_.toSeq).toSeq

  private def fresh(): Unit =
    server.reset()
    RemoteFiles.clear()
    server.put("/d/a.parquet", aBytes, Some("\"a1\""))
    server.put("/bucket/d/a.parquet", aBytes, Some("\"a1\""))

  // Let enough time pass that what is known of the files' versions is read again
  private def expireVersions(): Unit = VersionClock.advance(ParquetSource.VersionRecheckNanos)

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    Seq("secret", "Signature").foreach { s =>
      e.getMessage.contains(s) shouldBe false
    }
    e.getCause shouldBe null
    e.getMessage

  private def thread(body: => Any): Thread =
    new Thread:
      override def run(): Unit = body

  // Run q on a thread, interrupt it once the server holds an answer back, and expect a cancel
  private def cancelled(q: String): Unit =
    var error = Option.empty[Throwable]
    val t     = thread {
      try
        run(q)
      catch
        case e: Throwable =>
          error = Some(e)
    }
    t.setDaemon(true)
    t.start()
    while !server.stalled && t.isAlive do
      Thread.sleep(5)
    Thread.sleep(100)
    t.interrupt()
    t.join(5000)
    val alive = t.isAlive
    server.stalled = false
    server.stallBody = false
    alive shouldBe false
    error match
      case Some(e: WvletLangException) =>
        e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      case other =>
        fail(s"Expected QUERY_CANCELLED, but got ${other}")

  private def withPolicy[A](prefixes: String*)(body: => A): A =
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(prefixes))
    try body
    finally RemoteAccess.setProcessPolicy(prev)

  private val queries = Seq(
    "from '@' agg _.count as c",
    "from '@' agg id.sum as a, d.sum as b, x.sum as c, x.count as n",
    "from '@' group by g agg _.count as c, s.max as m order by g",
    "from '@' where id between 35000 and 36000 and g < 50 select id, s, d, dt, x order by id",
    "from '@' where s = 'name17' select id, s order by id",
    "from '@' where x is null and dt < '2026-02-01':date group by dt agg _.count as c order by dt",
    "from '@' select s, id order by s desc, id limit 20",
    "from '@' as l join '@' as r on l.id = r.g where l.id < 100 agg _.count as c, r.id.sum as t, l.s.max as m",
    "from '@' where id in (from '@' where s = 'name3' select g) select id, s order by id",
    "from '@' limit 0"
  )

  for
    (where, path) <- Seq("https" -> aUrl, "S3" -> "s3://bucket/d/a.parquet")
    (q, i)        <- queries.zipWithIndex
  do
    test(s"should return the rows of the local file over ${where}: query ${i}") {
      fresh()
      val local = run(q.replace("@", a.toString))
      run(q.replace("@", path)) shouldBe local
      // Again, with the version and footer known
      run(q.replace("@", path)) shouldBe local
    }

  test("should return what DuckDB reads from the local file") {
    fresh()
    val rows = run(s"from '${aUrl}' group by g agg _.count as c, id.sum as t order by g").map(
      _.map(_.toString)
    )
    rows shouldBe
      duckdb(s"select g, count(*) c, sum(id) t from '${a}' group by g order by g").map(_.toSeq)
    run("from 's3://bucket/d/a.parquet' agg d.sum as t").head.head.toString shouldBe
      duckdb(s"select sum(d) from '${a}'").head.head
  }

  test("should read ranges only, and the footer of an unchanged file once") {
    fresh()
    val q = s"from '${aUrl}' where id < 100 agg id.sum as t"
    run(q) shouldBe Seq(Seq(4950L))
    server.count("HEAD") shouldBe 1
    server
      .requests
      .asScala
      .filter(_.method == "GET")
      .foreach { r =>
        r.headers.contains("range") shouldBe true
        r.headers.get("if-match") shouldBe Some("\"a1\"")
      }
    val first = server.count("GET")
    server.requests.clear()
    run(q) shouldBe Seq(Seq(4950L))
    server.count("GET") < first shouldBe true
  }

  for
    path <- Seq(aUrl, "s3://bucket/d/a.parquet")
    etag <- Seq(Some("\"a2\""), None)
  do
    test(s"should read a rewritten file, ${etag.getOrElse("without an ETag")}: ${path}") {
      fresh()
      val objects = Seq("/d/a.parquet", "/bucket/d/a.parquet")
      objects.foreach(server.put(_, aBytes, etag.map(_ => "\"a1\"")))
      run(s"from '${path}' agg id.min as m") shouldBe Seq(Seq(0L))
      objects.foreach(server.put(_, bBytes, etag))
      expireVersions()
      run(s"from '${path}' agg id.min as m, _.count as c") shouldBe Seq(Seq(1000000L, 100000L))
    }

  // The object changes between two requests of one query, after n of them
  for
    path          <- Seq(aUrl, "s3://bucket/d/a.parquet")
    n             <- Seq(1, 3, 6)
    (kind, setup) <- Seq[(String, () => Unit)](
      "If-Match"    -> (() => ()),
      "ETag only"   -> (() => server.ignoreIfMatch = true),
      "a weak ETag" -> (
        () =>
          Seq("/d/a.parquet", "/bucket/d/a.parquet").foreach(
            server.put(_, aBytes, Some("W/\"a1\""))
          )
      )
    )
  do
    test(s"should fail a query whose file changes after ${n} requests (${kind}): ${path}") {
      fresh()
      setup()
      server.beforeGet =
        i =>
          if i == n then
            Seq("/d/a.parquet", "/bucket/d/a.parquet").foreach(
              server.put(_, bBytes, Some("\"a2\""))
            )
      val msg =
        fails(StatusCode.QUERY_EXECUTION_FAILURE)(
          run(s"from '${path}' group by id agg s.max as m, d.sum as d, x.sum as x")
        )
      msg shouldContain "changed while"
      server.beforeGet = _ => ()
      // Known versions were dropped: the next query reads the new file
      run(s"from '${path}' agg id.min as m") shouldBe Seq(Seq(1000000L))
    }

  end for

  test("should read one version of a file in all scans of a query") {
    fresh()
    val engine = newEngine
    engine.catalog.register(ParquetSource("t", aUrl, s3 = s3))
    engine.catalog.register(ParquetSource("u", aUrl, s3 = s3))
    run("from t agg id.min as m", engine) shouldBe Seq(Seq(0L))
    server.put("/d/a.parquet", bBytes, Some("\"a2\""))
    expireVersions()
    // A table of a session outlives queries: the next one reads the new version
    run("from t as t join u as u on t.id = u.id agg t.id.min as m, _.count as c", engine) shouldBe
      Seq(Seq(1000000L, 100000L))
  }

  test("should rewrite a table registered from a remote file with its rows of now") {
    fresh()
    val engine = newEngine
    engine.catalog.register(ParquetSource("t", aUrl, s3 = s3))
    run("from t agg id.min as m", engine) shouldBe Seq(Seq(0L))
    server.put("/d/a.parquet", bBytes, Some("\"a2\""))
    expireVersions()
    engine.catalog.get("t").scan(wvlet.lang.engine.catalog.ScanSpec()).map(_.size).sum shouldBe
      100000
    engine.catalog.get("t").columnRange("id") shouldBe Some((1000000L, 1099999L))
  }

  test("should detect a change by Last-Modified when there is no ETag") {
    fresh()
    server.put("/d/a.parquet", aBytes, None)
    server.lastModified = Some("Sat, 28 Nov 2026 00:00:00 GMT")
    server.beforeGet =
      i =>
        if i == 4 then
          server.lastModified = Some("Sun, 29 Nov 2026 00:00:00 GMT")
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${aUrl}' select s, x")) shouldContain
      "changed while"
  }

  test("should not share versions and footers between S3 endpoints") {
    fresh()
    val other = RangeServer()
    try
      // The same size and ETag, as a fake or a misconfigured store may give
      other.put("/bucket/d/a.parquet", bBytes, Some("\"a1\""))
      val otherEngine = WvletEngine(s3 = s3.withEndpoint(other.url))
      val q           = "from 's3://bucket/d/a.parquet' agg id.min as m, s.max as s"
      run(q) shouldBe Seq(Seq(0L, "name999"))
      run(q, otherEngine) shouldBe Seq(Seq(1000000L, "name999"))
      run(q) shouldBe Seq(Seq(0L, "name999"))
    finally
      other.close()
  }

  test("should retry transient failures") {
    Seq(aUrl, "s3://bucket/d/a.parquet").foreach { p =>
      Seq(500, 503, 429).foreach { status =>
        fresh()
        server.failureStatus = status
        server.failures.set(2)
        run(s"from '${p}' agg _.count as c") shouldBe Seq(Seq(100000L))
      }
    }
  }

  test("should report failures with status codes and no secrets") {
    for (p, missing) <- Seq(
        aUrl                      -> s"${server.url}/d/none.parquet",
        "s3://bucket/d/a.parquet" -> "s3://bucket/d/none.parquet"
      )
    do
      fresh()
      fails(StatusCode.FILE_NOT_FOUND)(run(s"from '${missing}'")) shouldContain missing
      Seq(
        403 -> StatusCode.PERMISSION_DENIED,
        401 -> StatusCode.PERMISSION_DENIED,
        500 -> StatusCode.QUERY_EXECUTION_FAILURE
      ).foreach { (status, code) =>
        fresh()
        server.failureStatus = status
        server.failures.set(1000)
        fails(code)(run(s"from '${p}'"))
      }
  }

  test("should report a server that can't be reached") {
    fresh()
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run("from 'http://localhost:1/d/a.parquet'"))
  }

  test("should read from a server that answers no HEAD") {
    fresh()
    server.rejectHead = true
    run(s"from '${aUrl}' agg _.count as c, id.sum as t") shouldBe Seq(Seq(100000L, 4999950000L))
  }

  test("should reject a server without range support") {
    fresh()
    server.acceptRanges = Some("none")
    server.ignoreRanges = true
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${aUrl}'")) shouldContain "range"
    fresh()
    server.rejectHead = true
    server.ignoreRanges = true
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${aUrl}'")) shouldContain "range"
  }

  test("should read small files, but no large one, of a server that announces no ranges") {
    fresh()
    server.acceptRanges = None
    run(s"from '${aUrl}' agg _.count as c") shouldBe Seq(Seq(100000L))
    server.put("/d/large.parquet", new Array[Byte](65 * 1024 * 1024), Some("\"x\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(
      run(s"from '${server.url}/d/large.parquet'")
    ) shouldContain "range"
    server.requests.asScala.exists(r => r.method == "GET" && r.path.contains("large")) shouldBe
      false
  }

  test("should reject what isn't a Parquet file") {
    fresh()
    server.put("/d/bad.parquet", "not a parquet file".getBytes, Some("\"x\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${server.url}/d/bad.parquet'"))
  }

  for p <- Seq(
      "@/d/*.csv",
      "@/d/a.csv.zst",
      "@/d/a.txt",
      "@/d/*.parquet",
      "@/d/{a,b}.parquet",
      "@/d/a.PARQUET",
      "s3://bucket/d/*.csv",
      "s3://bucket/d/a.csv.zst",
      "s3://bucket/d/a.csv?x=1",
      "gs://bucket/a.csv",
      "gs://bucket/a.parquet",
      "az://bucket/a.parquet",
      "hdfs://host/a.parquet",
      "file:///tmp/a.parquet"
    )
  do
    test(s"should not read ${p}") {
      fresh()
      val e = intercept[WvletLangException](run(s"from '${p.replace("@", server.url)}'"))
      (
        e.statusCode == StatusCode.NOT_IMPLEMENTED || e.statusCode == StatusCode.INVALID_ARGUMENT
      ) shouldBe true
      server.requests.size shouldBe 0
    }

  test("should reject presigned URLs and user info without printing them") {
    fresh()
    Seq(
      s"${aUrl}?X-Amz-Signature=secret",
      s"${aUrl}#secret",
      s"http://user:secret@localhost:${server.port}/d/a.parquet",
      s"s3://key:secret@bucket/d/a.parquet"
    ).foreach(p => fails(StatusCode.INVALID_ARGUMENT)(run(s"from '${p}'")))
    fails(StatusCode.NOT_IMPLEMENTED)(run("from 's3://bucket/d/a-?.parquet'"))
    server.requests.size shouldBe 0
  }

  test("should read nothing that the policy doesn't allow") {
    fresh()
    // Known from an earlier policy: a cache is no way around it
    run(s"from '${aUrl}' agg _.count as c")
    run("from 's3://bucket/d/a.parquet' agg _.count as c")
    server.requests.clear()
    val engine = newEngine
    engine.catalog.register(ParquetSource("t", aUrl, s3 = s3))
    engine.catalog.register(ParquetSource("f", "s3://bucket/d/*.parquet", s3 = s3))
    withPolicy("s3://other/", s"${server.url}/e/") {
      Seq(
        s"from '${aUrl}'",
        "from 's3://bucket/d/a.parquet'",
        "from 's3://bucket/d/*.parquet'",
        "from 's3://bucket/d/metadata/v1.metadata.json'",
        "from 's3://bucket/d/a.csv'",
        "from 't'".replace("'", ""),
        "from 'f'".replace("'", ""),
        s"from [[1]] as x(i) where i in (from '${aUrl}' select id)",
        "from 'gs://bucket/*.parquet'"
      ).foreach { q =>
        val e = intercept[Throwable](run(q, engine))
        e.getMessage shouldContain "not allowed"
      }
    }
    server.requests.size shouldBe 0
  }

  // What is allowed as one store must not be read from another
  for p <- Seq(
      "gs://bucket/x[1].parquet",
      "az://bucket/x[1].parquet",
      "gs://x.parquet",
      "s3://bucket/d/a[1]?.parquet"
    )
  do
    test(s"should not read ${p} as an S3 object") {
      fresh()
      server.put("/bucket/x[1].parquet", aBytes, Some("\"a1\""))
      withPolicy("gs://bucket/", "az://bucket/", "gs://x.parquet", "s3://bucket/") {
        intercept[Throwable](ParquetSource("t", p, s3 = s3).scan(ScanSpec()).size)
        val q = intercept[Throwable](run(s"from '${p}'"))
        q.isInstanceOf[WvletLangException] shouldBe true
      }
      server.requests.asScala.exists(_.headers.contains("range")) shouldBe false
      server.requests.asScala.exists(_.method == "HEAD") shouldBe false
    }

  test("should report failures of a glob with status codes and no text of the server") {
    fresh()
    server.failureStatus = 403
    server.failures.set(1000)
    fails(StatusCode.PERMISSION_DENIED)(run("from 's3://bucket/d/*.parquet'"))
  }

  test("should stop a glob that waits for an answer") {
    fresh()
    server.put("/bucket/d/b.parquet", bBytes, Some("\"b\""))
    server.beforeGet = _ => server.stalled = true
    cancelled("from 's3://bucket/d/*.parquet' agg _.count as c")
  }

  for p <- Seq(aUrl, "s3://bucket/d/a.parquet") do
    test(s"should stop a query that waits for the rest of a body: ${p}") {
      fresh()
      server.stallBody = true
      cancelled(s"from '${p}' agg id.sum as t")
    }

  for p <- Seq(aUrl, "s3://bucket/d/a.parquet") do
    test(s"should fail when answers stop carrying the ETag: ${p}") {
      fresh()
      server.ignoreIfMatch = true
      server.beforeGet =
        i =>
          if i == 4 then
            Seq("/d/a.parquet", "/bucket/d/a.parquet").foreach(server.put(_, aBytes, None))
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${p}' select s, x")) shouldContain
        "changed while"
    }

    test(s"should fail when an answer is of another range: ${p}") {
      fresh()
      server.rangeHeader = Some("bytes 0-99/*")
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${p}' select s, x"))
      server.rangeHeader = Some(s"bytes 0-99/${aBytes.length}")
      RemoteFiles.clear()
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${p}' select s, x"))
    }

  for p <- Seq(aUrl, "s3://bucket/d/a.parquet") do
    test(s"should read from a server that gives no total size in its ranges: ${p}") {
      fresh()
      server.unknownTotal = true
      run(s"from '${p}' agg id.sum as t") shouldBe Seq(Seq(4999950000L))
    }

  test("should not take a weak ETag for the strong one") {
    fresh()
    server.ignoreIfMatch = true
    server.beforeGet =
      i =>
        if i == 4 then
          server.put("/d/a.parquet", aBytes, Some("W/\"a1\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${aUrl}' select s, x")) shouldContain
      "changed while"
  }

  test("should accept an IPv6 loopback address") {
    RemoteFiles.validate("http://[::1]:8080/d/x.parquet").display shouldBe
      "http://[::1]:8080/d/x.parquet"
  }

  test("should report a failing member of a glob with its status code, and no cancel") {
    for round <- 1 to 10 do
      fresh()
      (1 to 8).foreach(i => server.put(s"/bucket/d/m${i}.parquet", aBytes, Some("\"m\"")))
      // The listing succeeds
      server.beforeGet =
        i =>
          if i == 4 then
            server.failureStatus = 403
            server.failures.set(1000)
          else if i > 1 then
            Thread.sleep(5)
      fails(StatusCode.PERMISSION_DENIED)(
        run("from 's3://bucket/d/*.parquet' agg s.max as m, id.sum as t")
      )
      Thread.interrupted() shouldBe false
    (1 to 8).foreach(i => server.objects.remove(s"/bucket/d/m${i}.parquet"))
  }

  test("should detect a change by Last-Modified when the ETag is weak") {
    fresh()
    server.put("/d/a.parquet", aBytes, Some("W/\"a\""))
    server.lastModified = Some("Sat, 28 Nov 2026 00:00:00 GMT")
    server.beforeGet =
      i =>
        if i == 4 then
          server.lastModified = Some("Sun, 29 Nov 2026 00:00:00 GMT")
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${aUrl}' select s, x")) shouldContain
      "changed while"
  }

  test("should cache no footer with parquet_footer_cache off") {
    fresh()
    // A file of its own: reads that the failed query of an earlier test left can still arrive
    val path = "/d/uncached.parquet"
    server.put(path, aBytes, Some("\"a1\""))
    def gets = server.requests.asScala.count(r => r.method == "GET" && r.path == path)
    import wvlet.lang.engine.plan.Optimization
    import wvlet.lang.engine.plan.OptimizerOptions
    val engine = newEngine.withOptimizer(
      OptimizerOptions().withDisabled(Optimization.ParquetFooterCache)
    )
    val q = s"from '${server.url}${path}' where id < 100 agg id.sum as t"
    run(q, engine)
    val first = gets
    run(q, engine)
    gets shouldBe first * 2
  }

  test("should read what the policy allows") {
    fresh()
    withPolicy("s3://bucket/d/", s"${server.url}/d/") {
      run(s"from '${aUrl}' agg _.count as c") shouldBe Seq(Seq(100000L))
      run("from 's3://bucket/d/a.parquet' agg _.count as c") shouldBe Seq(Seq(100000L))
      server.put("/bucket/d/b.parquet", bBytes, Some("\"b\""))
      run("from 's3://bucket/d/*.parquet' agg _.count as c") shouldBe Seq(Seq(200000L))
    }
  }

  test("should follow redirects only where the policy allows them") {
    val cdn = RangeServer()
    try
      cdn.put("/x/a.parquet", aBytes, Some("\"a1\""))
      def redirect(): Unit =
        fresh()
        server.redirects.put("/d/r.parquet", s"${cdn.url}/x/a.parquet?Signature=secret")
        cdn.reset()
      val q = s"from '${server.url}/d/r.parquet' agg id.sum as t"
      redirect()
      run(q) shouldBe Seq(Seq(4999950000L))
      // Signed once: the reads go where it led
      server.requests.asScala.count(_.path == "/d/r.parquet") shouldBe 1

      redirect()
      withPolicy(s"${server.url}/d/") {
        fails(StatusCode.PERMISSION_DENIED)(run(q)) shouldContain s"${cdn.url}/x/a.parquet"
      }
      cdn.requests.size shouldBe 0

      redirect()
      withPolicy(s"${server.url}/d/", s"${cdn.url}/x/") {
        run(q) shouldBe Seq(Seq(4999950000L))
      }

      // Only some of the hops are allowed
      redirect()
      server.redirects.put("/d/r.parquet", "/d/r2.parquet")
      server.redirects.put("/d/r2.parquet", s"${cdn.url}/x/a.parquet")
      withPolicy(s"${server.url}/d/") {
        fails(StatusCode.PERMISSION_DENIED)(run(q))
      }
      cdn.requests.size shouldBe 0

      // A signed target that expires is asked for again
      redirect()
      server.beforeGet = _ => ()
      cdn.beforeGet =
        i =>
          if i == 2 then
            // The new target first: another read can come at any time
            cdn.put("/y/a.parquet", aBytes, Some("\"a1\""))
            server.redirects.put("/d/r.parquet", s"${cdn.url}/y/a.parquet?Signature=secret2")
            cdn.objects.remove("/x/a.parquet")
      run(q) shouldBe Seq(Seq(4999950000L))
    finally
      cdn.close()
    end try
  }

  test("should not follow redirects without end, or to another scheme") {
    fresh()
    server.redirects.put("/d/r.parquet", s"${server.url}/d/r.parquet")
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${server.url}/d/r.parquet'"))
    Seq("file://host/passwd", "ftp://localhost/x", "http://169.254.169.254/latest", "s3://b/k")
      .foreach { t =>
        fresh()
        server.redirects.put("/d/r.parquet", t)
        fails(StatusCode.PERMISSION_DENIED)(run(s"from '${server.url}/d/r.parquet'"))
      }
    // S3 redirects are never followed: they would resend a signature
    fresh()
    server.redirects.put("/bucket/d/a.parquet", s"${server.url}/d/a.parquet")
    intercept[WvletLangException](run("from 's3://bucket/d/a.parquet'"))
    server.requests.asScala.forall(_.path == "/bucket/d/a.parquet") shouldBe true
  }

  test("should check the members of a table on an object store") {
    // An Iceberg table with its manifest list at another place
    def putTable(manifestList: String): Unit = server.put(
      "/bucket/t/metadata/v1.metadata.json",
      """{"format-version":2,"table-uuid":"u","location":"s3://bucket/t","last-sequence-number":1,
        |"last-updated-ms":1,"last-column-id":1,"current-schema-id":0,
        |"schemas":[{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"a","required":false,"type":"long"}]}],
        |"default-spec-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],"last-partition-id":999,
        |"default-sort-order-id":0,"sort-orders":[{"order-id":0,"fields":[]}],
        |"current-snapshot-id":1,"snapshots":[{"snapshot-id":1,"sequence-number":1,"timestamp-ms":1,
        |"summary":{"operation":"append"},"manifest-list":"@","schema-id":0}]}"""
        .stripMargin
        .replace("@", manifestList)
        .getBytes,
      None
    )
    val query                            = "from 's3://bucket/t/metadata/v1.metadata.json'"
    def requested(path: String): Boolean = server.requests.asScala.exists(_.path == path)

    // Another bucket is refused under any policy
    fresh()
    putTable("s3://private/t/snap.avro")
    withPolicy("s3://bucket/t/", "s3://private/t/") {
      intercept[WvletLangException](run(query)).getMessage shouldContain
        "outside the table location"
    }
    requested("/bucket/t/metadata/v1.metadata.json") shouldBe true
    requested("/private/t/snap.avro") shouldBe false

    // Another folder of the bucket is read only when the policy allows it
    fresh()
    putTable("s3://bucket/other/snap.avro")
    withPolicy("s3://bucket/t/") {
      intercept[WvletLangException](run(query)).getMessage shouldContain "not allowed"
    }
    requested("/bucket/t/metadata/v1.metadata.json") shouldBe true
    requested("/bucket/other/snap.avro") shouldBe false
    withPolicy("s3://bucket/t/", "s3://bucket/other/") {
      intercept[Throwable](run(query))
    }
    requested("/bucket/other/snap.avro") shouldBe true
  }

  test("should send If-Match and a valid signature with credentials") {
    fresh()
    val signed = s3.withAnonymous(false).withRegion("eu-west-1")
    RemoteS3TestConfig.useFakeKeys(signed)
    run("from 's3://bucket/d/a.parquet' agg _.count as c", WvletEngine(s3 = signed)) shouldBe
      Seq(Seq(100000L))
    val gets = server.requests.asScala.filter(_.method == "GET").toSeq
    gets.nonEmpty shouldBe true
    server
      .requests
      .asScala
      .foreach { r =>
        r.headers("authorization") shouldContain "Credential=FAKEKEY/"
        r.headers("authorization") shouldContain "/eu-west-1/s3/"
        r.headers("authorization").contains("if-match") shouldBe false
      }
    gets.foreach(_.headers.get("if-match") shouldBe Some("\"a1\""))
  }

  test("should send no credentials to https or to a public bucket") {
    fresh()
    run(s"from '${aUrl}' agg _.count as c")
    run("from 's3://bucket/d/a.parquet' agg _.count as c")
    server.requests.asScala.exists(_.headers.contains("authorization")) shouldBe false
  }

  for p <- Seq(aUrl, "s3://bucket/d/a.parquet") do
    for after <- Seq(0, 2, 5) do
      test(s"should stop a query that waits for a range after ${after} requests: ${p}") {
        fresh()
        server.beforeGet =
          i =>
            if i > after then
              server.stalled = true
        var error = Option.empty[Throwable]
        var flag  = false
        val t     = thread {
          try
            run(s"from '${p}' group by id agg s.max as m, d.sum as d")
          catch
            case e: Throwable =>
              error = Some(e)
              flag = Thread.currentThread().isInterrupted
        }
        t.setDaemon(true)
        t.start()
        while !server.stalled && t.isAlive do
          Thread.sleep(5)
        Thread.sleep(50)
        val start = System.nanoTime()
        t.interrupt()
        t.join(10000)
        val waited = (System.nanoTime() - start) / 1000000
        t.isAlive shouldBe false
        server.stalled = false
        error match
          case Some(e: WvletLangException) =>
            e.statusCode shouldBe StatusCode.QUERY_CANCELLED
          case other =>
            fail(s"Expected QUERY_CANCELLED, but got ${other}")
        flag shouldBe true
        (waited < 3000) shouldBe true
        server.reset()
        run(s"from '${p}' agg _.count as c") shouldBe Seq(Seq(100000L))
      }

  end for

  test("should stop reading a schema outside a query on an interrupt") {
    fresh()
    server.beforeGet = _ => server.stalled = true
    var error = Option.empty[Throwable]
    val t     = thread {
      try
        ParquetSource("t", aUrl).schema
      catch
        case e: Throwable =>
          error = Some(e)
    }
    t.start()
    while !server.stalled do
      Thread.sleep(5)
    t.interrupt()
    t.join(5000)
    server.stalled = false
    error.collect { case e: WvletLangException =>
      e.statusCode
    } shouldBe Some(StatusCode.QUERY_CANCELLED)
  }

  test("should plan and read as a local file with each optimization off") {
    fresh()
    import wvlet.lang.engine.plan.Optimization
    import wvlet.lang.engine.plan.OptimizerOptions
    val q     = "from '@' where id < 30000 and s = 'name7' group by g agg _.count as c order by g"
    val local = run(q.replace("@", a.toString))
    run(
      q.replace("@", aUrl),
      newEngine.withOptimizer(OptimizerOptions().withDisabled(Optimization.values.toSeq*))
    ) shouldBe local
  }

  // A URL is also a relative path: `s3:/bucket/d/k.parquet`
  private def withShadow[A](body: => A): A =
    val shadow = Path.of("s3:/bucket/d/k.parquet").toAbsolutePath
    val before = Files.exists(shadow.getParent.getParent.getParent)
    try
      Files.createDirectories(shadow.getParent)
      duckdb(s"""copy (select i as k, 1 as g, 1.0::double as v from range(10) t(i))
           |to '${shadow}' (format parquet)""".stripMargin)
      body
    finally
      Files.deleteIfExists(shadow)
      if !before then
        Iterator
          .iterate(shadow.getParent)(_.getParent)
          .take(3)
          .foreach { d =>
            try
              Files.deleteIfExists(d)
            catch
              case _: java.nio.file.DirectoryNotEmptyException =>
          }

  // Ten rows without a key
  private lazy val nullableKeys: Path =
    val p = dir.resolve("k.parquet")
    duckdb(s"""copy (select case when i >= 10 then i end as k, i as g, i * 1.0::double as v
         |  from range(100) t(i)) to '${p}' (format parquet)""".stripMargin)
    p

  private def putNullableKeys(): Unit =
    fresh()
    val bytes = Files.readAllBytes(nullableKeys)
    server.put("/d/k.parquet", bytes, Some("\"k1\""))
    server.put("/bucket/d/k.parquet", bytes, Some("\"k1\""))

  private val kUrls = Seq(s"${server.url}/d/k.parquet", "s3://bucket/d/k.parquet")

  test("should know the columns without NULLs of a remote file as of a local one") {
    putNullableKeys()
    def known(path: String): Seq[Boolean] =
      val src = ParquetSource("k", path, true, s3 = s3)
      Seq("k", "g", "v", "missing").map(src.noNulls)
    val local = known(nullableKeys.toString)
    local shouldBe Seq(false, true, true, false)
    kUrls.foreach(known(_) shouldBe local)
  }

  test("should not take a local file at a URL's relative path for the remote file") {
    putNullableKeys()
    def rows(path: String): Seq[Seq[Any]] =
      val e = newEngine
      e.catalog.register(ParquetSource("keyed", path, true, Seq(Seq("k")), s3 = s3))
      run("from keyed group by k, g, v agg _.count as c order by g", e)
    val local = rows(nullableKeys.toString)
    local.size shouldBe 100
    withShadow {
      ParquetSource("k", kUrls.last, true, s3 = s3).noNulls("k") shouldBe false
      rows(kUrls.last) shouldBe local
    }
  }

  test("should read the null counts of the version that a source reads") {
    putNullableKeys()
    def source = ParquetSource("k", kUrls.head, true, s3 = s3)
    val src    = source
    src.schema
    // The nulls are in g instead of k
    val p = dir.resolve("k2.parquet")
    duckdb(s"""copy (select i as k, case when i >= 10 then i end as g, 1.0::double as v
         |  from range(100) t(i)) to '${p}' (format parquet)""".stripMargin)
    server.put("/d/k.parquet", Files.readAllBytes(p), Some("\"k2\""))
    expireVersions()
    Seq("k", "g").map(source.noNulls) shouldBe Seq(true, false)
    Seq("k", "g").map(src.noNulls) shouldBe Seq(false, true)
  }

  test("should read the null counts of a remote file once") {
    putNullableKeys()
    val src = ParquetSource("k", kUrls.head, false, s3 = s3)
    src.schema
    src.noNulls("k") shouldBe false
    val n = server.requests.size
    Seq("g", "v", "k", "missing").map(src.noNulls) shouldBe Seq(true, true, false, false)
    server.requests.size shouldBe n
  }

  test("should report a failure to read null counts, and read them again") {
    putNullableKeys()
    val src = ParquetSource("k", kUrls.head, false, s3 = s3)
    src.schema
    server.failureStatus = 403
    server.failures.set(1000)
    intercept[WvletLangException](src.noNulls("g")).statusCode shouldBe StatusCode.PERMISSION_DENIED
    server.failures.set(0)
    src.noNulls("g") shouldBe true
  }

  test("should stop reading null counts on an interrupt") {
    putNullableKeys()
    val src = ParquetSource("k", kUrls.head, false, s3 = s3)
    src.schema
    server.stallBody = true
    var result = Option.empty[Any]
    val t      = thread {
      result = Some(
        try
          src.noNulls("g")
        catch
          case e: WvletLangException =>
            e.statusCode
      )
    }
    t.setDaemon(true)
    t.start()
    while !server.stalled && t.isAlive do
      Thread.sleep(5)
    t.interrupt()
    t.join(5000)
    server.stalled = false
    server.stallBody = false
    result shouldBe Some(StatusCode.QUERY_CANCELLED)
  }

end EngineRemoteFilesTest

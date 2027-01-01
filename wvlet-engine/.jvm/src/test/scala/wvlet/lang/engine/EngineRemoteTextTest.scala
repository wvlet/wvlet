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
import wvlet.lang.engine.catalog.CsvSource
import wvlet.lang.engine.catalog.JsonSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.RemoteText
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.exec.MemoryPool
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.io.ByteArrayOutputStream
import java.nio.file.Files
import java.util.zip.GZIPOutputStream

class EngineRemoteTextTest extends UniTest:
  private val dir    = Files.createTempDirectory("wvlet-remote-text")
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

  private def newEngine = WvletEngine(baseDir = dir.toString, s3 = s3)

  override def afterAll: Unit =
    server.close()
    FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  private def gzip(b: Array[Byte]): Array[Byte] =
    val out = ByteArrayOutputStream()
    val gz  = GZIPOutputStream(out)
    gz.write(b)
    gz.close()
    out.toByteArray

  private val csv   = "id,name,x\n1,\"a, b\",0.5\n2,é日本,\n3,c,2.5\n"
  private val tsv   = csv.replace("\"a, b\"", "a").replace(',', '\t')
  private val jsonl =
    """{"id":1,"name":"a","n":{"k":[1,2]}}
                        |{"id":2,"name":null,"x":1.5}
                        |""".stripMargin

  private val json = """[{"id":1,"name":"a"},{"id":2,"x":true}]"""

  private val files: Map[String, Array[Byte]] =
    val plain = Map(
      "a.csv"    -> csv,
      "a.tsv"    -> tsv,
      "a.json"   -> json,
      "a.jsonl"  -> jsonl,
      "a.ndjson" -> jsonl
    ).map((n, t) => n -> t.getBytes("UTF-8"))
    plain ++ Seq("a.csv", "a.json", "a.jsonl").map(n => s"${n}.gz" -> gzip(plain(n)))

  files.foreach((n, b) => Files.write(dir.resolve(n), b))

  private def fresh(): Unit =
    server.reset()
    server.objects.clear()
    RemoteFiles.clear()
    files.foreach { (n, b) =>
      server.put(s"/d/${n}", b, Some("\"v1\""))
      server.put(s"/bucket/d/${n}", b, Some("\"v1\""))
    }

  private def run(q: String, engine: WvletEngine = newEngine): Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val query          = EngineTPCHBench
      .queryOf(unit)
      .getOrElse(throw r.failureReport.values.headOption.getOrElse(Exception("No query")))
    engine.execute(query).rows.map(_.toSeq).toSeq

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    Seq("secret", "Signature").foreach(s => e.getMessage.contains(s) shouldBe false)
    e.getMessage

  // The rows of the local file, read as a table: a file reference to JSON is found by the compiler
  private def local(name: String): Seq[Seq[Any]] =
    val e    = newEngine
    val path = dir.resolve(name).toString
    e.catalog
      .register(
        if name.contains(".csv") || name.contains(".tsv") then
          CsvSource("l", path)
        else
          JsonSource("l", path)
      )
    run("from l", e)

  private def url(name: String) = s"${server.url}/d/${name}"

  for
    name <- files.keys.toSeq.sorted
    p    <- Seq(url(name), s"s3://bucket/d/${name}")
  do
    test(s"should return the rows of the local file: ${p}") {
      fresh()
      run(s"from '${p}'") shouldBe local(name)
    }

  for n <- Seq("a.csv", "a.json.gz") do
    test(s"should read from a server without ranges, lengths, or HEAD: ${n}") {
      fresh()
      server.chunked = true
      server.ignoreRanges = true
      server.acceptRanges = Some("none")
      server.rejectHead = true
      run(s"from '${url(n)}'") shouldBe local(n)
    }

  test("should give the text that a cast reads from the bytes of one download") {
    fresh()
    server.put("/d/t.csv", "k,zip\n1,007\n2,123\n".getBytes, Some("\"v1\""))
    val u = url("t.csv")
    run(s"from '${u}' select k, zip, zip::string order by k") shouldBe
      Seq(Seq(1L, 7L, "007"), Seq(2L, 123L, "123"))
    server.requests.clear()
    RemoteFiles.clear()
    run(
      s"from '${u}' as a join '${u}' as b on a.k = b.k select a.zip::string, b.zip as z order by z"
    ) shouldBe Seq(Seq("007", 7L), Seq("123", 123L))
    server.count("GET") shouldBe 1
    Seq(
      s"from '${u}' where k = 1 select zip::string",
      s"from '${u}' where zip::string = '007' | select *, zip::string as z | select z",
      s"from '${u}' where k = 1 select k, zip as x | select x::string",
      s"with t as { from '${u}' } from t where k = 1 select zip::string",
      s"model m = { from '${u}' }\nfrom m where k = 1 select zip::string",
      s"model texts_of = { from '${u}' where k = 1 select zip::string as z }\nfrom texts_of select z::string",
      s"from '${u}' where zip::string = '007' group by zip::string as c agg c::string as s | select s"
    ).foreach(q => (q, run(q)) shouldBe (q, Seq(Seq("007"))))
    run(s"from '${u}' where zip::string = '007'") shouldBe Seq(Seq(1L, 7L))
    fails(StatusCode.COLUMN_NOT_FOUND)(run(s"from '${u}' select zap::string"))
  }

  test("should read an empty file and one with only a header") {
    fresh()
    server.put("/d/empty.csv", Array.emptyByteArray, None)
    server.put("/d/header.csv", "a,b\n".getBytes, None)
    run(s"from '${url("empty.csv")}'") shouldBe Nil
    run(s"from '${url("header.csv")}'") shouldBe Nil
  }

  test("should choose the format by the file's name only") {
    fresh()
    server.put("/x.tsv/d.csv", "a,b\n1,2\n".getBytes, None)
    run(s"from '${server.url}/x.tsv/d.csv'") shouldBe Seq(Seq(1L, 2L))
  }

  test("should read every member of a gzip file") {
    fresh()
    server.put("/d/m.csv.gz", gzip("a\n1\n".getBytes) ++ gzip("2\n".getBytes), None)
    run(s"from '${url("m.csv.gz")}'") shouldBe Seq(Seq(1L), Seq(2L))
  }

  test("should download a file once per query, and again for the next one") {
    fresh()
    val q =
      s"""from '${url("a.csv")}' as l join '${url("a.csv")}' as r on l.id = r.id
               |where l.id in (from '${url("a.csv")}' select id) agg _.count as c""".stripMargin
    run(q) shouldBe Seq(Seq(3L))
    server.count("GET") shouldBe 1
    server.put("/d/a.csv", "id\n1\n".getBytes, Some("\"v2\""))
    run(q) shouldBe Seq(Seq(1L))
    server.count("GET") shouldBe 2
  }

  test("should read a registered table once per query, and its file of now") {
    fresh()
    val e = newEngine
    e.catalog.register(RemoteText.source("t", url("a.csv"), s3))
    run("from t as a join t as b on a.id = b.id agg _.count as c", e) shouldBe Seq(Seq(3L))
    server.count("GET") shouldBe 1
    server.put("/d/a.csv", "id\n1\n".getBytes, Some("\"v2\""))
    run("from t agg _.count as c", e) shouldBe Seq(Seq(1L))
  }

  test("should join text files with each other under their own names") {
    fresh()
    run(
      s"from '${url(
          "a.csv"
        )}' as l join 's3://bucket/d/a.jsonl' as r on l.id = r.id select l.id as i, r.name as n order by i"
    ) shouldBe Seq(Seq(1L, "a"), Seq(2L, null))
  }

  for status <- Seq(200, 206, 302, 404, 403) do
    test(s"should stop reading a body that never ends: ${status}") {
      fresh()
      server.endless = Some(status)
      intercept[WvletLangException](run(s"from '${url("a.csv")}'"))
      Thread.sleep(200)
      // Far below what the server would send. What the sockets buffer is on top of the limit
      (server.endlessBytes.get < 100L * 1024 * 1024) shouldBe true
    }

  for status <- Seq(200, 206, 302, 404) do
    test(s"should stop reading a body of a Parquet file that never ends: ${status}") {
      fresh()
      server.put("/d/a.parquet", new Array[Byte](1000), Some("\"v1\""))
      server.endless = Some(status)
      server.rangeHeader = Some("bytes 0-9/1000")
      intercept[WvletLangException](run(s"from '${url("a.parquet")}'"))
      Thread.sleep(200)
      (server.endlessBytes.get < 32L * 1024 * 1024) shouldBe true
    }

  test("should refuse a file that is too large") {
    fresh()
    server.put("/d/large.csv", new Array[Byte](65 * 1024 * 1024), Some("\"v\""))
    server.put("/bucket/d/large.csv", new Array[Byte](65 * 1024 * 1024), Some("\"v\""))
    Seq(url("large.csv"), "s3://bucket/d/large.csv").foreach { p =>
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${p}'")) shouldContain
        "larger than 64 MB"
    }
    server.chunked = true
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("large.csv")}'")) shouldContain
      "larger than 64 MB"
  }

  test("should stop inflating a gzip bomb") {
    fresh()
    val out  = ByteArrayOutputStream()
    val gz   = GZIPOutputStream(out)
    val part = new Array[Byte](1024 * 1024)
    (0 until 257).foreach(_ => gz.write(part))
    gz.close()
    server.put("/d/bomb.csv.gz", out.toByteArray, None)
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("bomb.csv.gz")}'")) shouldContain
      "larger than 256 MB"
  }

  test("should refuse gzip files that are broken") {
    fresh()
    val good = gzip(csv.getBytes("UTF-8"))
    val bad  = good.clone
    bad(good.length - 6) = (bad(good.length - 6) ^ 1).toByte
    Seq(
      csv.getBytes,
      good.dropRight(1),
      good.take(5),
      bad,
      good ++ "x".getBytes,
      Array.emptyByteArray
    ).foreach { b =>
      server.put("/d/bad.csv.gz", b, None)
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("bad.csv.gz")}'")) shouldContain
        "gzip"
    }
  }

  for e <- Seq("gzip", "br") do
    test(s"should refuse a body that the server compresses: ${e}") {
      fresh()
      server.contentEncoding = Some(e)
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("a.csv")}'")) shouldContain
        "Content-Encoding"
    }

  test("should count what it holds against the query's memory") {
    fresh()
    val rows = (1 to 200000).map(i => s"${i},${i}").mkString("a,b\n", "\n", "\n").getBytes
    server.put("/d/rows.csv", rows, None)
    val q = s"from '${url("rows.csv")}' agg _.count as c"
    run(q) shouldBe Seq(Seq(200000L))
    val pool = MemoryPool()
    fails(StatusCode.RESOURCE_EXHAUSTED)(
      run(q, newEngine.withMemoryPool(pool).withQueryMemoryLimit(10L * 1024 * 1024))
    )
    pool.reservedBytes shouldBe 0L
    run(q, newEngine.withMemoryPool(pool)) shouldBe Seq(Seq(200000L))
    pool.reservedBytes shouldBe 0L
  }

  test("should count the text that a source keeps after it is read") {
    fresh()
    val pad = "x" * 1000000
    Seq("kept.csv" -> s"a,b\n1,${pad}\n", "kept.json" -> s"""[{"a":1,"b":"${pad}"}]""").foreach {
      (name, text) =>
        server.put(s"/d/${name}", text.getBytes, None)
        val pool   = MemoryPool()
        val memory = pool.newQuery()
        try
          val source =
            MemoryContext.withCurrent(memory)(RemoteText.source("t", url(name), s3).forQuery)
          val batches = source.scan(ScanSpec()).toList
          val held    = batches.map(MemoryContext.estimatedBytes).sum
          pool.reservedBytes >= held + text.length shouldBe true
        finally
          memory.close()
        pool.reservedBytes shouldBe 0L
    }
  }

  // Small files whose rows and columns multiply, or whose parsing holds far more than their bytes
  private val amplifying: Seq[(String, String)] = Seq(
    "wide.csv"     -> ((1 to 300).map(i => s"c${i}").mkString(",") + "\n" + "1\n" * 20000),
    "keys.jsonl"   -> (1 to 3000).map(i => s"""{"k${i}":1}""").mkString("\n"),
    "keys.json"    -> (1 to 3000).map(i => s"""{"k${i}":1}""").mkString("[", ",", "]"),
    "cr.csv"       -> ("a" + "\r" * 400000),
    "objects.json" -> ("[" + "{}," * 200000 + "{}]"),
    "nested.json"  -> ("[" + "[[[]]]," * 60000 + "[]]")
  )

  for (name, text) <- amplifying do
    test(s"should count what parsing holds before it holds it: ${name}") {
      fresh()
      server.put(s"/d/${name}", text.getBytes, None)
      val pool  = MemoryPool()
      val start = System.nanoTime()
      fails(StatusCode.RESOURCE_EXHAUSTED)(
        run(
          s"from '${url(name)}' agg _.count as c",
          newEngine.withMemoryPool(pool).withQueryMemoryLimit(32L * 1024 * 1024)
        )
      )
      // Building the rows took 9 to 20 seconds
      (System.nanoTime() - start < 5L * 1000 * 1000 * 1000) shouldBe true
      pool.reservedBytes shouldBe 0L
    }

  test("should refuse a file whose rows and columns multiply too far") {
    fresh()
    val wide = (1 to 20000).map(i => s"c${i}").mkString(",") + "\n" + "1\n" * 20000
    server.put("/d/wide.csv", wide.getBytes, None)
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("wide.csv")}'")) shouldContain
      "cells"
  }

  test("should refuse JSON that is nested too deep") {
    fresh()
    server.put("/d/deep.json", ("[" * 500000 + "]" * 500000).getBytes, None)
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("deep.json")}'")) shouldContain
      "nested"
    // Brackets in a string nest nothing
    server.put("/d/text.json", s"""[{"s":"\\"${"[" * 5000}"}]""".getBytes, None)
    run(s"from '${url("text.json")}' agg _.count as c") shouldBe Seq(Seq(1L))
  }

  test("should hold no more than the limit while it downloads and inflates") {
    fresh()
    val big = Array.tabulate[Byte](40 * 1024 * 1024)(i => ('a' + i % 23).toByte)
    server.put("/d/big.csv", big, None)
    server.put("/d/zip.csv.gz", gzip(big), None)
    server.chunked = true
    Seq("big.csv", "zip.csv.gz").foreach { n =>
      val memory = MemoryPool().newQuery(10L * 1024 * 1024)
      try
        fails(StatusCode.RESOURCE_EXHAUSTED)(
          MemoryContext.withCurrent(memory)(RemoteText.source("t", url(n), s3).forQuery.schema)
        )
        memory.peakBytes < 12L * 1024 * 1024 shouldBe true
        // Whatever failed is told again, with no second download
        val s    = RemoteText.source("t", url(n), s3)
        val held = MemoryContext.withCurrent(memory)(s.forQuery)
        server.requests.clear()
        (1 to 2).foreach(_ => intercept[WvletLangException](held.schema))
        server.count("GET") shouldBe 1
        // A refused reservation counts until its query closes
        (memory.reservedBytes < 1024 * 1024) shouldBe true
      finally
        memory.close()
    }
  }

  test("should parse a file once for all its names") {
    fresh()
    val memory = MemoryPool().newQuery()
    try
      val first =
        MemoryContext.withCurrent(memory)(RemoteText.source("t", url("a.csv"), s3).forQuery)
      first.schema.names shouldBe Vector("id", "name", "x")
      val held   = memory.reservedBytes
      val second = first.named(RemoteText.source("u", url("a.csv"), s3))
      second.schema.fields.map(_.qualifiers).distinct shouldBe Vector(List("u"))
      second.scan(ScanSpec(columns = Some(Seq("x")))).map(_.size).sum shouldBe 3
      memory.reservedBytes shouldBe held
    finally
      memory.close()
  }

  test("should count what explain downloads") {
    fresh()
    val rows = (1 to 200000).map(i => s"${i},${i}").mkString("a,b\n", "\n", "\n").getBytes
    server.put("/d/rows.csv", rows, None)
    val unit           = CompilationUnit.fromWvletString(s"from '${url("rows.csv")}'")
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val query          = EngineTPCHBench.queryOf(unit).get
    val engine         = newEngine.withQueryMemoryLimit(10L * 1024 * 1024)
    fails(StatusCode.RESOURCE_EXHAUSTED)(engine.explain(query))
    fails(StatusCode.RESOURCE_EXHAUSTED)(engine.planStages(query))
  }

  test("should split a .csv file at commas whatever else is in its name") {
    fresh()
    server.put("/d/report.tsv.csv", "a,b\n1,2\n".getBytes, None)
    run(s"from '${url("report.tsv.csv")}'") shouldBe Seq(Seq(1L, 2L))
  }

  test("should tell a changed file of a server that ignores ranges") {
    fresh()
    val parquet = new Array[Byte](1000)
    server.put("/d/a.parquet", parquet, Some("\"v1\""))
    server.ignoreRanges = true
    server.ignoreIfMatch = true
    server.beforeGet = _ => server.put("/d/a.parquet", new Array[Byte](5000), Some("\"v2\""))
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(run(s"from '${url("a.parquet")}'")) shouldContain
      "changed while"
  }

  test("should report failures with status codes and no secrets") {
    fresh()
    fails(StatusCode.FILE_NOT_FOUND)(run(s"from '${url("none.csv")}'"))
    fails(StatusCode.FILE_NOT_FOUND)(run("from 's3://bucket/d/none.json'"))
    server.failures.set(1)
    server.failureStatus = 403
    fails(StatusCode.PERMISSION_DENIED)(run(s"from '${url("a.csv")}'"))
    fails(StatusCode.INVALID_ARGUMENT)(run(s"from '${url("a.csv")}?X-Amz-Signature=secret'"))
    server.failures.set(2)
    server.failureStatus = 503
    run(s"from '${url("a.csv")}' agg _.count as c") shouldBe Seq(Seq(3L))
  }

  test("should follow redirects only where the policy allows them") {
    fresh()
    server.redirects.put("/open/r.csv", "/d/a.csv?X-Amz-Signature=secret")
    run(s"from '${server.url}/open/r.csv' agg _.count as c") shouldBe Seq(Seq(3L))
    server.requests.clear()
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(Seq(s"${server.url}/open/")))
    try
      fails(StatusCode.PERMISSION_DENIED)(run(s"from '${server.url}/open/r.csv'"))
      server.requests.size shouldBe 1
      fails(StatusCode.PERMISSION_DENIED)(run(s"from '${url("a.csv")}'"))
      fails(StatusCode.PERMISSION_DENIED)(run("from 's3://bucket/d/a.csv'"))
      val e = newEngine
      e.catalog.register(RemoteText.source("t", url("a.csv"), s3))
      fails(StatusCode.PERMISSION_DENIED)(run("from t", e))
      server.requests.size shouldBe 1
    finally
      RemoteAccess.setProcessPolicy(prev)
  }

  test("should follow no redirect out of a location") {
    fresh()
    for ext <- Seq("csv", "json") do
      server.redirects.put(s"/open/r.${ext}", s"/d/a.${ext}")
    val prev = RemoteAccess.policy
    // Each path is allowed by itself
    RemoteAccess.setProcessPolicy(
      RemoteAccessPolicy.allowPrefixes(
        Seq(s"${server.url}/"),
        Map("open" -> s"${server.url}/open/", "data" -> s"${server.url}/d/")
      )
    )
    try
      for ext <- Seq("csv", "json") do
        run(s"from '${url(s"a.${ext}")}' agg _.count as c").size shouldBe 1
        server.requests.clear()
        fails(StatusCode.PERMISSION_DENIED)(run(s"from '${server.url}/open/r.${ext}'"))
        server.requests.size shouldBe 1
    finally RemoteAccess.setProcessPolicy(prev)
  }

  for n <- Seq("a.csv", "a.json") do
    test(s"should stop a query that waits for the rest of a body: ${n}") {
      fresh()
      server.stallBody = true
      var error = Option.empty[Throwable]
      val t     =
        new Thread:
          override def run(): Unit =
            try
              EngineRemoteTextTest.this.run(s"from '${url(n)}'")
            catch
              case e: Throwable =>
                error = Some(e)
      t.setDaemon(true)
      t.start()
      while !server.stalled && t.isAlive do
        Thread.sleep(5)
      Thread.sleep(100)
      t.interrupt()
      t.join(5000)
      val alive = t.isAlive
      server.stallBody = false
      server.stalled = false
      alive shouldBe false
      error.collect { case e: WvletLangException =>
        e.statusCode
      } shouldBe Some(StatusCode.QUERY_CANCELLED)
    }

end EngineRemoteTextTest

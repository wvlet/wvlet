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
import wvlet.lang.engine.catalog.HeldRow
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.S3Settings
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.ByteBuffer
import java.nio.ByteOrder
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import scala.jdk.CollectionConverters.*

/** Iceberg tables on https and S3, read by the engine from an in-process server */
class EngineRemoteIcebergTest extends UniTest:
  private val dir    = Files.createTempDirectory("wvlet-remote-iceberg")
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

  /** A table of 2 commits, each of 3 files, then a delete of 5 rows: 55 rows in v3, 30 in v1 */
  private def newTable(name: String, places: Seq[String]): IOPath =
    val root    = IOPath.parse(dir.resolve(name).toString)
    val options = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withPartitionBy("place")
      .withTableProperties(Map("format-version" -> "2"))
    def rows(from: Int) = (from until from + 30).map(i => HeldRow(i, places(i % 3)))
    Parquet.writeDataset(root.path, rows(0), options)
    Parquet.writeDataset(root.path, rows(30), options.withMode(ParquetWriteMode.Append))
    Iceberg.deleteRows(root.path, ParquetFilter.col("id") < 5L)
    root

  // Names a web server percent-encodes; S3 keys of plain names
  private val web    = newTable("web", Seq("Port", "New York", "50% A+"))
  private val bucket = newTable("bucket", Seq("a", "b", "c"))

  private def files(root: IOPath): Seq[(String, Array[Byte])] =
    def walk(p: IOPath, names: Seq[String]): Seq[(String, Array[Byte])] =
      if FileSystem.isDirectory(p) then
        FileSystem.list(p).flatMap(c => walk(c, names :+ c.fileName))
      else
        Seq(names.mkString("/") -> FileSystem.readBytes(p))
    walk(root, Nil)

  private def encode(name: String) = name
    .replace("%", "%25")
    .replace(" ", "%20")
    .replace("+", "%2B")

  private def fresh(): Unit =
    server.reset()
    server.objects.clear()
    RemoteFiles.clear()
    files(web).foreach((n, b) => server.put(s"/t/${encode(n)}", b, Some(s"\"${n.hashCode}\"")))
    // An S3 client sends the `=` of a key as %3D
    files(bucket).foreach((n, b) =>
      server.put(s"/bucket/s/${n.replace("=", "%3D")}", b, Some(s"\"${n.hashCode}\""))
    )
    hint("/t", "3")
    hint("/bucket/s", "3")

  private def hint(folder: String, text: String): Unit = server.put(
    s"${folder}/metadata/version-hint.text",
    text.getBytes(StandardCharsets.UTF_8),
    None
  )

  // The path of the manifest list that v1 names
  private def manifestList: String =
    val text = String(server.objects.get("/t/metadata/v1.metadata.json").bytes, "UTF-8")
    val name = "\"manifest-list\"\\s*:\\s*\"[^\"]*/(metadata/[^\"]+)\""
      .r
      .findFirstMatchIn(text)
      .get
      .group(1)
    s"/t/${name}"

  private def table     = s"${server.url}/t"
  private def v(n: Int) = s"${table}/metadata/v${n}.metadata.json"

  private def run(q: String, engine: WvletEngine = newEngine): Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val query          = EngineTPCHBench
      .queryOf(unit)
      .getOrElse(throw r.failureReport.values.headOption.getOrElse(Exception("No query")))
    engine.execute(query).rows.map(_.toSeq).toSeq

  private def count(path: String): Long =
    run(s"from '${path}' agg _.count as c").head.head.toString.toLong

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e.getMessage

  private def withPolicy[A](prefixes: String*)(body: => A): A =
    val prev = RemoteAccess.policy
    RemoteAccess.setProcessPolicy(RemoteAccessPolicy.allowPrefixes(prefixes))
    try body
    finally RemoteAccess.setProcessPolicy(prev)

  private def gets(part: String): Int = server
    .requests
    .asScala
    .count(r => r.method == "GET" && r.path.contains(part))

  test("should read a table on https by its metadata file or its folder") {
    fresh()
    count(v(3)) shouldBe 55
    count(v(1)) shouldBe 30
    Seq(table, s"${table}/").foreach(count(_) shouldBe 55)
    run(s"from '${table}' where place = 'New York' agg _.count as c") shouldBe Seq(Seq(18L))
    server.requests.asScala.exists(_.headers.contains("authorization")) shouldBe false
  }

  test("should read data files by ranges, and only the footers of those a filter skips") {
    fresh()
    run(s"from '${table}' where place = '50% A+' select id order by id limit 1") shouldBe
      Seq(Seq(5L))
    val data =
      server
        .requests
        .asScala
        .filter(r => r.method == "GET" && r.path.contains("/data/") && !r.path.contains("deletes"))
        .toSeq
    data.nonEmpty shouldBe true
    data.forall(_.headers.contains("range")) shouldBe true
    // Only footers are read of the files that the filter skips
    val skipped = data.filterNot(_.path.contains("place=50%2525%20A%2B"))
    skipped.nonEmpty shouldBe true
    skipped.groupBy(_.path).values.forall(_.size == 1) shouldBe true
  }

  test("should read one snapshot per query, though the hint moves") {
    fresh()
    // The hint names v1 once it was read: later opens of the query must not see it
    // The first GET is of the hint
    server.beforeGet =
      n =>
        if n == 2 then
          hint("/t", "1")
    run(s"from '${table}' as a join '${table}' as b on a.id = b.id agg _.count as c") shouldBe
      Seq(Seq(55L))
    gets("version-hint.text") shouldBe 1
    gets("v3.metadata.json") shouldBe 1
    gets("snap-") shouldBe 1
    // The next query reads the version the hint names then
    server.beforeGet = _ => ()
    count(table) shouldBe 30
  }

  test("should tell how to read a folder without a usable hint") {
    fresh()
    server.objects.remove("/t/metadata/version-hint.text")
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(count(table)) shouldContain
      "give the URL of a metadata file"
    hint("/t", "<html>" * 500)
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(count(table)) shouldContain "version-hint.text"
    hint("/t", "9")
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(count(table)) shouldContain "metadata file"
    hint("/t", "../../x.metadata.json")
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(count(table)) shouldContain "doesn't name a version"
  }

  test("should read a compressed metadata file that a hint names") {
    fresh()
    val plain = server.objects.remove("/t/metadata/v1.metadata.json")
    server.objects.put("/t/metadata/v1.gz.metadata.json", plain)
    hint("/t", "1")
    count(table) shouldBe 30
  }

  for status <- Seq(200, 404, 302) do
    test(s"should stop reading an endless body of HTTP ${status}") {
      fresh()
      server.endless = Some(status)
      intercept[WvletLangException](count(v(3)))
      intercept[WvletLangException](count(table))
      server.endlessBytes.get < 140L * 1024 * 1024 shouldBe true
    }

  test("should refuse a metadata or manifest file larger than 64 MB") {
    fresh()
    val big = Array.fill[Byte](64 * 1024 * 1024 + 1)('a')
    server.put("/t/metadata/v3.metadata.json", big, None)
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(count(v(3))) shouldContain "larger than 64 MB"
    fresh()
    server.put(manifestList, big, None)
    fails(StatusCode.QUERY_EXECUTION_FAILURE)(count(v(1))) shouldContain "larger than 64 MB"
  }

  test("should refuse files outside the table's folder") {
    fresh()
    val v1   = "/t/metadata/v1.metadata.json"
    val text = String(server.objects.get(v1).bytes, StandardCharsets.ISO_8859_1)
    val list = "\"manifest-list\"\\s*:\\s*\"([^\"]+)\"".r.findFirstMatchIn(text).get.group(1)
    Seq(s"${server.url}/other/secret.avro", s"${table}/../other/secret.avro").foreach { name =>
      server.put(v1, text.replace(list, name).getBytes(StandardCharsets.ISO_8859_1), None)
      server.requests.clear()
      val e = intercept[WvletLangException](count(v(1)))
      if !name.contains("..") then
        e.getMessage shouldContain "outside the table's folder"
      server.requests.asScala.map(_.path).toSeq shouldBe Seq("/t/metadata/v1.metadata.json")
    }
  }

  test("should follow redirects only where the policy allows") {
    fresh()
    server
      .objects
      .asScala
      .keys
      .filter(_.startsWith("/t/"))
      .foreach(k => server.redirects.put(s"/r/${k.stripPrefix("/t/")}", s"${server.url}${k}"))
    count(s"${server.url}/r/metadata/v3.metadata.json") shouldBe 55
    withPolicy(s"${server.url}/r/") {
      server.requests.clear()
      fails(StatusCode.PERMISSION_DENIED)(count(s"${server.url}/r/metadata/v3.metadata.json"))
      server.requests.asScala.exists(_.path.startsWith("/t/")) shouldBe false
    }
  }

  test("should read nothing that the policy doesn't allow") {
    fresh()
    val e = newEngine
    e.catalog.register(ParquetSource("c", table, s3 = s3))
    withPolicy(s"${server.url}/other/", "s3://other/") {
      Seq(
        s"from '${table}'",
        s"from '${v(3)}'",
        "from 's3://bucket/s'",
        "from 's3://bucket/s/metadata/v3.metadata.json'",
        "from c"
      ).foreach { q =>
        fails(StatusCode.PERMISSION_DENIED)(run(q, e))
      }
    }
    server.requests.size shouldBe 0
  }

  test("should not read query strings, globs, or other folders on https") {
    fresh()
    Seq(s"${v(3)}?sig=1", s"${table}/*.parquet", s"${table}/metadata/*.metadata.json").foreach {
      p =>
        intercept[WvletLangException](count(p))
    }
    server.requests.size shouldBe 0
  }

  test("should stop a query that waits for a manifest") {
    fresh()
    server.beforeGet =
      _ =>
        if gets("snap-") > 0 then
          server.stalled = true
    var error = Option.empty[Throwable]
    val t     =
      new Thread:
        override def run(): Unit =
          try
            count(v(3))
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
    server.stalled = false
    alive shouldBe false
    error.collect { case e: WvletLangException =>
      e.statusCode
    } shouldBe Some(StatusCode.QUERY_CANCELLED)
  }

  test("should name a corrupt data file in the query error, though its name needs encoding") {
    val tables = Seq(
      (web, "/t", table, encode),
      (bucket, "/bucket/s", "s3://bucket/s", identity[String])
    )
    for
      (root, folder, path, urlName) <- tables
      (name, bytes) <- files(root).filter((n, _) => n.startsWith("data/") && !n.contains("deletes"))
      damaged       <- Seq("pages", "footer")
    do
      fresh()
      val end     = bytes.length - 8
      val footer  = end - ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN).getInt(end)
      val corrupt = bytes.clone()
      if damaged == "pages" then
        java.util.Arrays.fill(corrupt, 4, footer, 0xff.toByte)
      else
        java.util.Arrays.fill(corrupt, footer, end, 0xff.toByte)
      server.put(
        s"${folder}/${urlName(name).replace(
            "=",
            if root == bucket then
              "%3D"
            else
              "="
          )}",
        corrupt,
        Some(s"\"${name.hashCode}\"")
      )
      val error =
        fails(StatusCode.QUERY_EXECUTION_FAILURE) {
          run(s"from '${path}' select id, place")
        }
      if !error.contains(urlName(name)) && !error.contains(name) then
        fail(s"Damaged the ${damaged} of ${name}, and the error was: ${error}")
    end for
  }

  test("should read an Iceberg table folder on S3") {
    fresh()
    Seq("s3://bucket/s", "s3://bucket/s/").foreach(count(_) shouldBe 55)
    // The newest version listed, as a hint may lag behind
    hint("/bucket/s", "1")
    count("s3://bucket/s") shouldBe 55
    count("s3://bucket/s/metadata/v3.metadata.json") shouldBe 55
    server.objects.remove("/bucket/s/metadata/v3.metadata.json")
    count("s3://bucket/s") shouldBe 60
  }

  test("should read one snapshot of an S3 folder per query") {
    fresh()
    // Once the listing, the hint, and v3 are read, v3 is gone: opening again would fail
    server.beforeGet =
      n =>
        if n == 4 then
          server.objects.remove("/bucket/s/metadata/v3.metadata.json")
    run(
      "from 's3://bucket/s' as a join 's3://bucket/s' as b on a.id = b.id agg _.count as c"
    ) shouldBe Seq(Seq(55L))
    gets("version-hint.text") shouldBe 1
    gets("v3.metadata.json") shouldBe 1
  }

  test("should not read a Delta table or plain files as an S3 folder") {
    fresh()
    val file = files(bucket).find(_._1.endsWith(".parquet")).get._2
    server.put("/bucket/p/a.parquet", file, None)
    fails(StatusCode.NOT_IMPLEMENTED)(count("s3://bucket/p")) shouldContain "Iceberg table"
    server.put("/bucket/p/_delta_log/00000000000000000000.json", "{}".getBytes, None)
    fails(StatusCode.NOT_IMPLEMENTED)(count("s3://bucket/p")) shouldContain "Iceberg table"
  }

end EngineRemoteIcebergTest

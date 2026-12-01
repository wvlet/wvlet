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

import wvlet.lang.engine.WvletEngine
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetTableFormat
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import scala.collection.mutable

case class HeldRow(id: Long, place: String) derives wvlet.uni.weaver.Weaver

/** Iceberg tables whose files are downloaded from the web, here from a local folder */
class HeldTableTest extends UniTest:
  private val base = IOPath.parse(s"target/held-table-test/${System.nanoTime()}")

  /** A web site: the bytes of each URL, and what was asked for */
  private class Site(val files: mutable.Map[String, Array[Byte]]):
    val asked = mutable.ArrayBuffer.empty[String]

    def download(url: String, received: Int => Unit): Rx[Array[Byte]] =
      // Several files download at a time
      synchronized(asked += url)
      files.get(url) match
        case Some(b) =>
          Rx.single(b)
            .map { b =>
              received(b.length)
              b
            }
        case None =>
          Rx.exception(IllegalStateException(s"HTTP 404 for ${url}"))

    def text(url: String): String = String(files(url), StandardCharsets.UTF_8)

    /** Replace text of the same length, which also keeps Avro and Parquet files valid */
    def edit(url: String, from: String, to: String): Unit =
      val enc = StandardCharsets.ISO_8859_1
      val s   = String(files(url), enc)
      s.contains(from) shouldBe true
      files(url) = s.replace(from, to).getBytes(enc)

    def find(part: String): String = files.keys.filter(_.contains(part)).toSeq.sorted.head

  /** Serve a folder at `url`, percent-encoding its names */
  private def serve(folder: IOPath, url: String): Site =
    val files                                    = mutable.Map.empty[String, Array[Byte]]
    def add(p: IOPath, names: Seq[String]): Unit =
      if FileSystem.isDirectory(p) then
        FileSystem.list(p).foreach(c => add(c, names :+ c.fileName))
      else
        files(
          s"${url}/${names
              .mkString("/")
              .replace("%", "%25")
              .replace(" ", "%20")
              .replace("+", "%2B")}"
        ) = FileSystem.readBytes(p)
    add(folder, Nil)
    Site(files)

  private val v2 = Map("format-version" -> "2")
  private val v3 = Map("format-version" -> "3")

  /** A partitioned table of 2 commits, each of 3 files, then a delete */
  private def newTable(name: String, properties: Map[String, String]): IOPath =
    val root    = base.resolve(name)
    val options = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withPartitionBy("place")
    val places          = Seq("Port", "New York", "50% A+")
    def rows(from: Int) = (from until from + 30).map(i => HeldRow(i, places(i % 3)))
    Parquet.writeDataset(root.path, rows(0), options.withTableProperties(properties))
    Parquet.writeDataset(root.path, rows(30), options.withMode(ParquetWriteMode.Append))
    Iceberg.deleteRows(root.path, ParquetFilter.col("id") < 5L)
    root

  private var served           = 0
  private def newUrl(): String =
    served += 1
    s"https://tables.invalid/t${served}"

  private def rows(url: String): Seq[Seq[Any]] =
    val s = ParquetSource("t", url)
    s.scan(ScanSpec()).toSeq.flatMap(b => (0 until b.size).map(i => b.row(i).toSeq))

  private def held(site: Site, url: String): Rx[HeldTable] = HeldTable
    .load(url, site.download)
    .map { t =>
      HeldFiles.hold(t)
      t
    }

  private def failure(site: Site, url: String): Rx[String] = HeldTable
    .load(url, site.download)
    .map(_ => "")
    .recover { case e: Throwable =>
      e.getMessage
    }
    // uni passes an error on below a lock, where a thread must not start another load
    .flatMap(m => Rx.delay(1, java.util.concurrent.TimeUnit.MILLISECONDS).map(_ => m))

  Seq("position deletes" -> v2, "deletion vectors" -> v3).foreach { (label, properties) =>
    test(s"should read a table of several files with ${label}") {
      val url  = newUrl()
      val site = serve(newTable(s"rows-v${properties.head._2}", properties), url)
      val v    = s"${url}/metadata/v3.metadata.json"
      held(site, v).map { t =>
        // 2 x 3 data files, and the files that delete some of their rows
        val (deletes, data) = site
          .asked
          .filter(u => u.endsWith(".parquet") || u.endsWith(".puffin"))
          .partition(u => u.contains("delete") || u.endsWith(".puffin"))
        data.size shouldBe 6
        deletes.nonEmpty shouldBe true
        rows(v).map(_.head).map(_.toString.toLong).sorted shouldBe (5L until 60L)
        rows(v).map(_(1)).distinct.size shouldBe 3
        site.asked.distinct.size shouldBe site.asked.size
      }
    }
  }

  test("should read an older version of a table") {
    val url  = newUrl()
    val site = serve(newTable("versions", v2), url)
    val v    = s"${url}/metadata/v1.metadata.json"
    held(site, v).map(_ => rows(v).size shouldBe 30)
  }

  test("should read the version that a folder's hint names") {
    val url                                    = newUrl()
    val site                                   = serve(newTable("folder", v2), url)
    val hint                                   = s"${url}/metadata/version-hint.text"
    val folder                                 = s"${url}/"
    def hold(text: String, u: String): Rx[Int] =
      site.files(hint) = text.getBytes(StandardCharsets.UTF_8)
      held(site, u).map { _ =>
        WvletEngine().fileSchema(u).get.fields.map(_.name.name) shouldBe Seq("id", "place")
        rows(u).size
      }
    val v1 = s"${url}/metadata/v1.metadata.json"
    for
      n3 <- hold("3\n", url)
      n2 <- hold("2", folder)
      n1 <- hold("v1.metadata.json", folder)
      // A compressed metadata file has another name, and here the content of the plain one
      _ = site.files(v1.replace("v1.", "v1.gz.")) = site.files.remove(v1).get
      gz <- hold("1", folder)
    yield (n3, n2, n1, gz) shouldBe (55, 60, 30, 30)
  }

  test("should tell how to read a folder without a usable hint") {
    val url   = newUrl()
    val site  = serve(newTable("nohint", v2), url)
    val hint  = s"${url}/metadata/version-hint.text"
    val hints = Seq("", "../../x.metadata.json", "a?token=hush.metadata.json", "<html>" * 500)
    hints
      .foldLeft(Rx.single(()): Rx[Unit]) { (done, text) =>
        done.flatMap { _ =>
          site.files(hint) = text.getBytes(StandardCharsets.UTF_8)
          site.asked.clear()
          failure(site, url).map { e =>
            e shouldContain "version-hint.text"
            site.asked.toSeq shouldBe Seq(hint)
          }
        }
      }
      .flatMap { _ =>
        site.files(hint) = "9".getBytes(StandardCharsets.UTF_8)
        failure(site, url).map(_ shouldContain "v9.metadata.json")
      }
      .flatMap { _ =>
        site.files.remove(hint)
        failure(site, url).map(_ shouldContain "give the URL of a metadata file")
      }
  }

  test("should read equality deletes of a table written elsewhere") {
    val url    = newUrl()
    val folder =
      Seq("spec/iceberg/equality_deletes", "../spec/iceberg/equality_deletes")
        .map(IOPath.parse)
        .find(FileSystem.isDirectory)
        .get
    val site = serve(folder, url)
    val v    = site.find(".metadata.json")
    held(site, v).map { _ =>
      rows(v).map(_.mkString(",")).sorted shouldBe Seq("2,b,JP", "4,d,US", "5,e,US", "6,null,US")
    }
  }

  test("should tell the schema and prune columns and rows") {
    val url  = newUrl()
    val site = serve(newTable("engine", v2), url)
    val v    = s"${url}/metadata/v3.metadata.json"
    WvletEngine().fileSchema(v) shouldBe None
    held(site, v).map { _ =>
      WvletEngine().fileSchema(v).get.fields.map(_.name.name) shouldBe Seq("id", "place")
      val s       = ParquetSource("t", v)
      val filter  = ParquetFilter.col("id") >= 55L
      val batches = s.scan(ScanSpec(columns = Some(Seq("id")), rowFilter = Some(filter))).toSeq
      batches.map(_.size).sum shouldBe 5
      batches.forall(_.columns.length == 1) shouldBe true
    }
  }

  test("should read the names of a table that records its URL as they are") {
    val url  = newUrl()
    val site = serve(newTable("urls", v2), url)
    val v    = s"${url}/metadata/v1.metadata.json"
    // The location is another web site's; a name below it is a URL's
    val recorded = "\"location\"\\s*:\\s*\"([^\"]+)\"".r.findFirstMatchIn(site.text(v)).get.group(1)
    val web      = "https://x.invalid/".padTo(recorded.length, 'a')
    site
      .files
      .keys
      .toSeq
      .filterNot(_.endsWith(".parquet"))
      .foreach { f =>
        if String(site.files(f), StandardCharsets.ISO_8859_1).contains(recorded) then
          site.edit(f, recorded, web)
      }
    failure(site, v).map { e =>
      site.asked.exists(_.endsWith(".avro")) shouldBe true
      site.asked.forall(_.startsWith(url)) shouldBe true
      // "New York" isn't a name in a URL, so the policy refuses it
      e shouldContain "percent-encode"
    }
  }

  test("should refuse a file outside the table's folder") {
    val url  = newUrl()
    val site = serve(newTable("outside", v2), url)
    val v    = s"${url}/metadata/v1.metadata.json"
    val list = "\"manifest-list\"\\s*:\\s*\"([^\"]+)\""
      .r
      .findFirstMatchIn(site.text(v))
      .get
      .group(1)
    // On the same host, on another one, and above the folder
    val names = Seq(
      "https://tables.invalid/other/secret.avro?token=hush",
      "https://other.invalid/secret.avro?token=hush",
      s"${url}/../other/secret.avro"
    )
    names.foldLeft(Rx.single(()): Rx[Unit]) { (done, name) =>
      done.flatMap { _ =>
        val s = Site(site.files.clone())
        s.files(v) = s.text(v).replace(list, name).getBytes(StandardCharsets.UTF_8)
        failure(s, v).map { e =>
          e.nonEmpty shouldBe true
          e.contains("hush") shouldBe false
          s.asked.toSeq shouldBe Seq(v)
        }
      }
    }
  }

  test("should name a file that is missing, and read the table once it is there") {
    val url  = newUrl()
    val site = serve(newTable("missing", v2), url)
    val v    = s"${url}/metadata/v3.metadata.json"
    val file = site.find("data/place=Port")
    val gone = site.files.remove(file).get
    failure(site, v).flatMap { e =>
      e shouldContain file
      site.files(file) = gone
      held(site, v).map(_ => rows(v).size shouldBe 55)
    }
  }

  test("should not hold a table with a broken file") {
    val url  = newUrl()
    val site = serve(newTable("broken", v2), url)
    val v    = s"${url}/metadata/v3.metadata.json"
    val file = site.find("data/place=Port")
    site.files(file) = "<html>not found</html>".getBytes(StandardCharsets.UTF_8)
    failure(site, v).map(_ shouldContain "not a valid Parquet file")
  }

  test("should download a few files at a time, and none after one that fails") {
    val url     = newUrl()
    val root    = base.resolve("many")
    val options = ParquetDatasetWriteOptions
      .default
      .withTableFormat(ParquetTableFormat.Iceberg)
      .withMaxRowsPerFile(1)
    Parquet.writeDataset(root.path, (0 until 30).map(i => HeldRow(i, "a")), options)
    val site    = serve(root, url)
    val v       = s"${url}/metadata/v1.metadata.json"
    val running = java.util.concurrent.atomic.AtomicInteger(0)
    val most    = java.util.concurrent.atomic.AtomicInteger(0)
    def slow(u: String, received: Int => Unit): Rx[Array[Byte]] =
      most.accumulateAndGet(running.incrementAndGet(), math.max(_, _))
      Rx.delay(2, java.util.concurrent.TimeUnit.MILLISECONDS)
        .flatMap { _ =>
          running.decrementAndGet()
          site.download(u, received)
        }
    HeldTable
      .load(v, slow)
      .flatMap { t =>
        t.numFiles shouldBe 33
        (most.get > 1) shouldBe true
        (most.get <= 6) shouldBe true
        site.asked.clear()
        site.files.keys.filter(_.endsWith(".parquet")).toSeq.foreach(site.files.remove)
        failure(site, v).map(_ => (site.asked.size < 20) shouldBe true)
      }
  }

  test("should refuse what is not an Iceberg table's metadata") {
    val v = s"${newUrl()}/metadata/v1.metadata.json"
    Seq("{\"a\": 1}", "[]", "<html>").foldLeft(Rx.single(()): Rx[Unit]) { (done, text) =>
      done.flatMap { _ =>
        val site = Site(mutable.Map(v -> text.getBytes(StandardCharsets.UTF_8)))
        failure(site, v).map(_ shouldContain "not the metadata of an Iceberg table")
      }
    }
  }

  test("should refuse a table that is too large, whatever its metadata says") {
    val url  = newUrl()
    val site = serve(newTable("large", v2), url)
    val v    = s"${url}/metadata/v3.metadata.json"
    // Only the count of what arrives tells
    val big = new Array[Byte](HeldTable.MaxBytes.toInt + 1)
    site.files(site.find("data/place=Port")) = big
    failure(site, v).map(_ shouldContain "larger than 64 MB")
  }

  test("should take the URL of a metadata file or a folder as a table") {
    HeldFiles.isTable("https://h/t/metadata/v1.metadata.json") shouldBe true
    HeldFiles.isTable("https://h/t/metadata/v1.metadata.json?sig=1") shouldBe false
    HeldFiles.isTable("https://h/t/metadata/*.metadata.json") shouldBe false
    HeldFiles.isTable("https://h/t") shouldBe true
    HeldFiles.isTable("https://h/my.db/t") shouldBe true
    HeldFiles.isTable("https://h/t.v1/") shouldBe true
    HeldFiles.isTable("https://h/t.v1") shouldBe false
    HeldFiles.isTable("https://h/x.csv.gz") shouldBe false
    HeldFiles.isTable("https://h/t?sig=1") shouldBe false
    HeldFiles.isTable("https://h/*") shouldBe false
    HeldFiles.isTable("https://h") shouldBe false
    HeldFiles.isTable("https://h/") shouldBe false
    HeldFiles.isTable("s3://b/t") shouldBe false
    HeldFiles.isTable("s3://b/t/metadata/v1.metadata.json") shouldBe false
    HeldFiles.isTable("t/metadata/v1.metadata.json") shouldBe false
    HeldFiles.isReadable("https://h/t/metadata/v1.metadata.json") shouldBe true
    HeldFiles.isReadable("https://h/t/metadata/v1.metadata.json?sig=1") shouldBe false
    HeldFiles.isReadable("https://h/t/metadata/v1.metadata.json#x") shouldBe false
    failure(Site(mutable.Map.empty), "https://metadata/v1.metadata.json").map(
      _.nonEmpty shouldBe true
    )
  }

  override protected def afterAll: Unit = FileSystem.deleteRecursively(base)

end HeldTableTest

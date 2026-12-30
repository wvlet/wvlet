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
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.exec.SpilledInflatedFiles
import wvlet.lang.engine.vector.Batch
import wvlet.uni.io.Gzip
import wvlet.uni.test.UniTest

import java.io.UncheckedIOException
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** Large gzipped text files, read in parts from an inflated copy */
class GzipTextTest extends UniTest:
  private val dir = Files.createTempDirectory("wvlet-gzip-text")

  private def write(name: String, bytes: Array[Byte]): String =
    Files.write(dir.resolve(name), bytes).toString

  private def rowsOf(s: TableSource): Seq[Seq[Any]] =
    val batches: Iterator[Batch] =
      s.scanSplits(ScanSpec()) match
        case Some(p) =>
          p.parts.iterator.flatMap(_())
        case None =>
          s.scan(ScanSpec())
    batches
      .flatMap(b =>
        (0 until b.size).map(i => (0 until b.numColumns).map(c => b.column(c).get(i)).toSeq)
      )
      .toSeq

  private val csv =
    ("id,name\n" + (0 until 20000).map(i => s"${i},\"line ${i}\nof ${i * 7919L}\"\n").mkString)
      .getBytes("UTF-8")

  private val json = (0 until 20000)
    .map(i => s"""{"id": ${i}, "name": "n${i * 7919L}"}\n""")
    .mkString
    .getBytes("UTF-8")

  test("should read the same rows of a gzipped file as of a plain one") {
    val half = csv.length / 2
    // Two members, padded with zeros
    val members =
      Gzip.compress(csv.take(half)) ++ Gzip.compress(csv.drop(half)) ++ new Array[Byte](512)
    val plain = CsvSource("x", write("a.csv", csv), partBytes = 4096)
    for bytes <- Seq(Gzip.compress(csv), members) do
      val s = CsvSource("x", write("a.csv.gz", bytes), partBytes = 4096)
      s.isReadInParts shouldBe true
      s.scanSplits(ScanSpec()).exists(_.parts.size > 50) shouldBe true
      s.schema shouldBe plain.schema
      rowsOf(s) shouldBe rowsOf(plain)

    val lines = JsonSource("x", write("a.jsonl.gz", Gzip.compress(json)), partBytes = 4096)
    lines.scanSplits(ScanSpec()).exists(_.parts.size > 50) shouldBe true
    rowsOf(lines) shouldBe rowsOf(JsonSource("x", write("a.jsonl", json), partBytes = 4096))
  }

  test("should read a gzipped array whole, without a copy on disk") {
    val lines = String(json, "UTF-8")
    val array = lines.trim.replace("\n", ",\n").mkString("\n [", "", "]")
    val s     = JsonSource(
      "x",
      write("array.json.gz", Gzip.compress(array.getBytes("UTF-8"))),
      partBytes = 4096
    )
    val before = SpillCompat.inflatedFiles.asInstanceOf[SpilledInflatedFiles].size
    s.scanSplits(ScanSpec()) shouldBe None
    rowsOf(s) shouldBe rowsOf(JsonSource("x", write("array.jsonl", json)))
    SpillCompat.inflatedFiles.asInstanceOf[SpilledInflatedFiles].size <= before shouldBe true
  }

  test("should read a file written again") {
    val p = write("b.csv.gz", Gzip.compress(csv))
    rowsOf(CsvSource("x", p, partBytes = 4096)).size shouldBe 20000
    // The same size and, for a clock tick, the same time
    val time = Files.getLastModifiedTime(Path.of(p))
    val next = Gzip.compress(
      csv.map(b =>
        if b == 'l' then
          'm'.toByte
        else
          b
      )
    )
    write("b.csv.gz", next)
    Files.setLastModifiedTime(Path.of(p), time)
    rowsOf(CsvSource("x", p, partBytes = 4096)).head shouldBe Seq(0L, "mine 0\nof 0")
  }

  test("should refuse a broken file") {
    val z = Gzip.compress(csv)
    for (name, bytes) <- Seq(
        "cut"      -> z.dropRight(20),
        "no crc"   -> z.dropRight(8),
        "changed"  -> z.updated(z.length / 2, (z(z.length / 2) ^ 0x55).toByte),
        "followed" -> (z ++ "text".getBytes)
      )
    do
      val p = write(s"${name}.csv.gz", bytes)
      val e = intercept[WvletLangException](CsvSource("x", p, partBytes = 4096).schema)
      e.getMessage shouldContain s"${name}.csv.gz can't be unzipped"
  }

  private def newFolder(): Path                  = Files.createTempDirectory(dir, "inflated")
  private def filesIn(folder: Path): Seq[Path]   = Files.walk(folder).toList.asScala.toSeq.tail
  private def unchecked(inflate: => Unit): Unit  = inflate
  private def textOf(file: String): Array[Byte]  = Files.readAllBytes(Path.of(file))
  private def eventually(cond: => Boolean): Unit =
    val until = System.nanoTime() + 20L * 1000000000L
    while !cond && System.nanoTime() < until do
      Thread.sleep(10)
    cond shouldBe true

  test("should inflate a file once for its readers, and delete it when nothing reads it") {
    val path     = write("c.csv.gz", Gzip.compress(csv))
    val folder   = newFolder()
    val files    = SpilledInflatedFiles(folder.toString, idleMillis = 200)
    val inflated = AtomicInteger(0)
    val together = CountDownLatch(4)
    val threads  = (0 until 4).map { _ =>
      Thread(() =>
        files.reading(
          path,
          "c",
          inflate =>
            inflated.incrementAndGet()
            inflate
        ) { f =>
          together.countDown()
          together.await()
          // Longer than an unread file is kept
          Thread.sleep(500)
          if textOf(f).sameElements(csv) then
            inflated.addAndGet(100)
        }
      )
    }
    threads.foreach(_.start())
    threads.foreach(_.join())
    inflated.get shouldBe 401
    eventually {
      // The files may be deleted while they are listed
      try
        files.size == 0 && filesIn(folder).isEmpty
      catch
        case _: UncheckedIOException =>
          false
    }
    files.reading(path, "c", unchecked(_))(textOf).sameElements(csv) shouldBe true
  }

  test("should keep nothing of a file that can't be inflated") {
    val z      = Gzip.compress(csv)
    val bad    = write("d.csv.gz", z.dropRight(20))
    val folder = newFolder()
    val files  = SpilledInflatedFiles(folder.toString)
    intercept[java.io.IOException](files.reading(bad, "d", unchecked(_))(textOf))
    files.size shouldBe 0
    filesIn(folder).isEmpty shouldBe true

    val good = write("e.csv.gz", z)
    val e    = intercept[WvletLangException] {
      QueryToken.asQuery { t =>
        t.cancel()
        files.reading(good, "e", unchecked(_))(textOf)
      }
    }
    e.statusCode shouldBe StatusCode.QUERY_CANCELLED
    files.size shouldBe 0
    filesIn(folder).isEmpty shouldBe true
  }

end GzipTextTest

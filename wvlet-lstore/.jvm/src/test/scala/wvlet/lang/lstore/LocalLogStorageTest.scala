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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.io.File
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.util.Comparator
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

class LocalLogStorageTest extends UniTest:
  private def withStorage[A](body: (Path, LogStorage) => A): A =
    val dir = Files.createTempDirectory("lstore-test")
    try body(dir, LocalLogStorage(dir.toString))
    finally Files.walk(dir).sorted(Comparator.reverseOrder()).forEach(Files.delete)

  private def batch(id: String): LogBatch = LogBatch(
    id,
    "local-test",
    1L,
    Seq(LogTransaction("tx", "a", Map.empty, Seq.empty, Seq(LogOperation(1, Seq.empty))))
  )

  test("should create a path once and leave no temporary files") {
    withStorage { (dir, s) =>
      s.putIfAbsent("log/1", Array[Byte](1)) shouldBe true
      s.putIfAbsent("log/1", Array[Byte](2)) shouldBe false
      s.read("log/1").map(_.toSeq) shouldBe Some(Seq[Byte](1))
      s.read("log/2") shouldBe None
      Files.list(dir.resolve(JvmLocalLogStorage.tmpFolder)).count() shouldBe 0L
    }
  }

  test("should replace a path with put") {
    withStorage { (_, s) =>
      s.put("segments/r/a.parquet", Array[Byte](1))
      s.put("segments/r/a.parquet", Array[Byte](2))
      s.read("segments/r/a.parquet").map(_.toSeq) shouldBe Some(Seq[Byte](2))
    }
  }

  test("should delete a path, and ignore a missing one") {
    withStorage { (_, s) =>
      s.put("staging/tx", Array[Byte](1))
      s.delete("staging/tx")
      s.read("staging/tx") shouldBe None
      s.delete("staging/tx")
    }
  }

  test("should list by prefix in order, skipping temporary files") {
    withStorage { (_, s) =>
      for seq <- Seq(3L, 1L, 12L, 2L) do
        s.putIfAbsent(LogStorage.logPath(seq), Array.empty)
      s.put("root/1", Array.empty)
      s.put("logs/1", Array.empty)
      s.list("log/").map(LogStorage.seqOf) shouldBe Seq(1L, 2L, 3L, 12L)
      s.list("log/", after = Some(LogStorage.logPath(2))).map(LogStorage.seqOf) shouldBe
        Seq(3L, 12L)
      s.list("log/", limit = 2).map(LogStorage.seqOf) shouldBe Seq(1L, 2L)
      s.list("").filter(_.startsWith(".")) shouldBe Seq.empty
      s.list("missing/") shouldBe Seq.empty
    }
  }

  test("should let one of many threads take each path") {
    withStorage { (_, s) =>
      val pool = Executors.newFixedThreadPool(8)
      try
        val tasks = (0 until 8).map { t =>
          pool.submit(() =>
            (0 until 50).count(seq => s.putIfAbsent(LogStorage.logPath(seq), Array(t.toByte)))
          )
        }
        tasks.map(_.get(60, TimeUnit.SECONDS)).sum shouldBe 50
        s.list("log/").size shouldBe 50
      finally
        pool.shutdownNow()
    }
  }

  // sbt loads test classes through a URLClassLoader, so java.class.path alone misses them
  private def testClassPath: String =
    val urls =
      Iterator
        .iterate(getClass.getClassLoader)(_.getParent)
        .takeWhile(_ != null)
        .collect { case u: URLClassLoader =>
          u.getURLs.toSeq.map(url => Path.of(url.toURI).toString)
        }
        .flatten
    (urls.toSeq :+ sys.props("java.class.path")).mkString(File.pathSeparator)

  test("should let one of two processes take each path") {
    withStorage { (dir, s) =>
      val n     = 200
      val procs = (0 until 2).map { id =>
        ProcessBuilder(
          Path.of(sys.props("java.home"), "bin", "java").toString,
          "-cp",
          testClassPath,
          "wvlet.lang.lstore.LinkRaceMain",
          dir.toString,
          s"p${id}",
          n.toString
        ).redirectErrorStream(true).start()
      }
      val outputs = procs
        .zipWithIndex
        .map { (p, id) =>
          val out = String(p.getInputStream.readAllBytes())
          p.waitFor(120, TimeUnit.SECONDS) shouldBe true
          if p.exitValue() != 0 then
            fail(s"Process ${id} failed:\n${out}")
          out.linesIterator.filter(_.startsWith("won ")).map(_.stripPrefix("won ").toLong).toSet
        }
      outputs(0).intersect(outputs(1)) shouldBe Set.empty
      (outputs(0) ++ outputs(1)) shouldBe (0L until n).toSet
      for
        (won, id) <- outputs.zipWithIndex;
        seq       <- won
      do
        LogBatchCodec.decode(s.read(LogStorage.logPath(seq)).get).committerId shouldBe s"p${id}"
    }
  }

  test("should fail the checksum of a truncated or flipped file") {
    withStorage { (dir, s) =>
      val path = LogStorage.logPath(1)
      s.putIfAbsent(path, LogBatchCodec.encode(batch("b1"))) shouldBe true
      val file  = dir.resolve(path)
      val bytes = Files.readAllBytes(file)
      LogBatchCodec.decode(s.read(path).get) shouldBe batch("b1")

      def check(corrupted: Array[Byte]): Unit =
        Files.write(file, corrupted)
        val e = intercept[WvletLangException](LogBatchCodec.decode(s.read(path).get))
        e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD

      for len <- 0 until bytes.length do
        check(bytes.take(len))
      for i <- bytes.indices do
        val flipped = bytes.clone()
        flipped(i) = (flipped(i) ^ 0x01).toByte
        check(flipped)
    }
  }

end LocalLogStorageTest

/** A process of the link race in [[LocalLogStorageTest]]: tries to take log/0 .. log/n-1 */
object LinkRaceMain:
  def main(args: Array[String]): Unit =
    val Array(dir, id, n) = args
    val s                 = LocalLogStorage(dir)
    for seq <- 0L until n.toLong do
      val bytes = LogBatchCodec.encode(LogBatch(s"${id}-${seq}", id, seq, Seq.empty))
      if s.putIfAbsent(LogStorage.logPath(seq), bytes) then
        println(s"won ${seq}")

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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.io.File
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/** Attempts of one request through [[LogWarehouse]], in one process and in several */
class LogRequestProcessTest extends UniTest:
  import LogRequestProcess.*

  private def newRoot(): String =
    s"target/engine-lstore-requests/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def ids(w: LogWarehouse): Seq[Long] =
    w.table("t")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  private def opened(root: String): LogWarehouse = new LogWarehouse(root, LogWarehouse.open(root))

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

  test("should append the rows of one of two attempts, and start none after it committed") {
    val root = newRoot()
    LogWarehouse(root).replace("t", schema, rows(0))
    val request  = ULID.newULIDString
    val (w1, w2) = (opened(root), opened(root))
    val attempts = Seq(w1, w2)
    attempts.foreach(_.beginRequest(request, Map("task" -> "load")) shouldBe None)
    attempts.foreach(_.append("t", schema, rows(1, 2)))
    val versions = attempts.map(_.endTransaction(publish = true))
    versions shouldBe Seq(Some(2L), Some(2L))
    ids(opened(root)) shouldBe Seq(0L, 1L, 2L)
    val w3 = opened(root)
    w3.beginRequest(request) shouldBe Some(2L)
    w3.inTransaction shouldBe false
    LogChangesets.read(w3.catalog, 1, 2).map(_.metadata) shouldBe
      Seq(Some(Seq(Seq("task", "load"))))
    w3.checkNow().issues shouldBe Nil
    // A request that changes nothing doesn't commit
    val empty = ULID.newULIDString
    w3.beginRequest(empty, Map("task" -> "none")) shouldBe None
    w3.endTransaction(publish = true) shouldBe None
    w3.catalog.committedRequest(empty) shouldBe None
  }

  test("should create a table and list its files in partition sets once") {
    val root = newRoot()
    LogWarehouse(root)
    val request  = ULID.newULIDString
    val attempts =
      Seq.fill(2)(new LogWarehouse(root, LogWarehouse.open(root), maxInlineFileBytes = 1))
    attempts.foreach(_.beginRequest(request))
    attempts.foreach(_.replace("t", schema, rows(1, 2)))
    attempts.map(_.endTransaction(publish = true)) shouldBe Seq(Some(1L), Some(1L))
    val w = opened(root)
    ids(w) shouldBe Seq(1L, 2L)
    w.checkNow().issues shouldBe Nil
  }

  test("should commit a statement of a request once, and other statements as before") {
    val root = newRoot()
    LogWarehouse(root).replace("t", schema, rows(0))
    val request  = ULID.newULIDString
    val (w1, w2) = (opened(root), opened(root))
    Seq(w1, w2).foreach(w => LogWarehouse.asRequest(request)(w.append("t", schema, rows(1))))
    ids(opened(root)) shouldBe Seq(0L, 1L)
    w2.catalog.committedRequest(request) shouldBe Some(2L)
    // Only the first commit of a statement is the request's, and none after it
    LogWarehouse.asRequest(ULID.newULIDString) {
      w1.append("t", schema, rows(2))
      w1.append("t", schema, rows(3))
    }
    w1.append("t", schema, rows(4))
    // A failed statement leaves its request open
    val failed = ULID.newULIDString
    intercept[Exception](LogWarehouse.asRequest(failed)(w1.append("missing", schema, rows(5))))
    LogWarehouse.asRequest(failed)(w1.append("t", schema, rows(5)))
    ids(opened(root)) shouldBe Seq(0L, 1L, 2L, 3L, 4L, 5L)
    opened(root).checkNow().issues shouldBe Nil
  }

  test("should commit each request once from several processes that all run it") {
    val root = newRoot()
    LogWarehouse(root).replace("t", schema, rows(0))
    val requests = (1 to 20).map(_ => ULID.newULIDString)
    val logs     = (0 until 3).map(i => Path.of(s"${root}-process-${i}.log"))
    val procs    = logs.map { log =>
      ProcessBuilder(
        (
          Seq(
            Path.of(sys.props("java.home"), "bin", "java").toString,
            "--add-modules",
            "jdk.incubator.vector",
            "-cp",
            testClassPath,
            "wvlet.lang.engine.catalog.lstore.LogRequestProcess",
            root
          ) ++ requests
        )*
      ).redirectErrorStream(true).redirectOutput(log.toFile).start()
    }
    val outputs =
      try procs
          .zip(logs)
          .map { (p, log) =>
            val ended = p.waitFor(120, TimeUnit.SECONDS)
            val out   = Files.readString(log)
            if !ended then
              fail(s"An attempt didn't end:\n${out}")
            if p.exitValue() != 0 then
              fail(s"An attempt failed:\n${out}")
            out.linesIterator.filter(_.startsWith("version ")).toSeq
          }
      finally procs.foreach(_.destroyForcibly())
    outputs.head.size shouldBe requests.size
    // Every process learned the same version of each request
    outputs.distinct.size shouldBe 1
    val w = opened(root)
    ids(w) shouldBe (0L to requests.size)
    w.catalog.head shouldBe requests.size + 1L
  }

end LogRequestProcessTest

/** A process of [[LogRequestProcessTest]]: appends row `i` to table t as request `i` */
object LogRequestProcess:
  val schema: Schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  def rows(ids: Long*): Seq[Batch] = Seq(Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size))

  def main(args: Array[String]): Unit =
    val root = args.head
    val w    = new LogWarehouse(root, LogWarehouse.open(root))
    args
      .tail
      .zipWithIndex
      .foreach { (request, i) =>
        val version = w
          .beginRequest(request)
          .orElse {
            w.append("t", schema, rows(i + 1L))
            w.endTransaction(publish = true)
          }
        println(s"version ${request} ${version.get}")
      }

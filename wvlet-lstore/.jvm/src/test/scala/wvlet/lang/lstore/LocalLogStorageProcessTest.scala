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

import wvlet.uni.test.UniTest

import java.io.File
import java.net.URLClassLoader
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/** [[LocalLogStorage]] shared by processes, on the JVM */
class LocalLogStorageProcessTest extends UniTest:
  import LocalLogStorageTest.withStorage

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
          dir,
          s"p${id}",
          n.toString
        ).redirectErrorStream(true).start()
      }
      // A process that hangs ends too, which ends the reads below
      val watchdog = CompletableFuture.runAsync(
        () => procs.foreach(_.destroyForcibly()),
        CompletableFuture.delayedExecutor(120, TimeUnit.SECONDS)
      )
      val outputs =
        try
          // Both start to take paths only once both are up
          procs
            .zipWithIndex
            .foreach { (p, id) =>
              val out  = StringBuilder()
              var line = p.inputReader().readLine()
              while line != null && line != "ready" do
                out ++= line += '\n'
                line = p.inputReader().readLine()
              if line == null then
                fail(s"Process ${id} ended before it was ready:\n${out}")
            }
          procs.foreach { p =>
            p.outputWriter().write("go\n")
            p.outputWriter().flush()
          }
          procs
            .zipWithIndex
            .map { (p, id) =>
              val out = p.inputReader().lines().toList.asScala.mkString("\n")
              p.waitFor()
              if p.exitValue() != 0 then
                fail(s"Process ${id} failed:\n${out}")
              out.linesIterator.filter(_.startsWith("won ")).map(_.stripPrefix("won ").toLong).toSet
            }
        finally
          watchdog.cancel(false)
          procs.foreach(_.destroyForcibly())
      outputs(0).intersect(outputs(1)) shouldBe Set.empty
      (outputs(0) ++ outputs(1)) shouldBe (0L until n).toSet
      for
        (won, id) <- outputs.zipWithIndex;
        seq       <- won
      do
        LogBatchCodec.decode(s.read(LogStorage.logPath(seq)).get).committerId shouldBe s"p${id}"
    }
  }

end LocalLogStorageProcessTest

/** A process of the link race in [[LocalLogStorageProcessTest]]: tries to take log/0 .. log/n-1 */
object LinkRaceMain:
  def main(args: Array[String]): Unit =
    val Array(dir, id, n) = args
    val s                 = LocalLogStorage(dir)
    println("ready")
    System.out.flush()
    scala.io.StdIn.readLine()
    for seq <- 0L until n.toLong do
      val bytes = LogBatchCodec.encode(LogBatch(s"${id}-${seq}", id, seq, Seq.empty))
      if s.putIfAbsent(LogStorage.logPath(seq), bytes) then
        println(s"won ${seq}")

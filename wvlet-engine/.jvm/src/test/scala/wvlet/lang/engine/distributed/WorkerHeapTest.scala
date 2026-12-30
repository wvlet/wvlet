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

import com.sun.management.HotSpotDiagnosticMXBean
import wvlet.uni.test.UniTest

import java.io.File
import java.lang.management.ManagementFactory
import java.net.URLClassLoader
import java.util.concurrent.TimeUnit

/** Prints what [[WorkerHeap.keep]] leaves the flag at, in a JVM of its own */
object WorkerHeapProbe:
  def main(args: Array[String]): Unit =
    WorkerHeap.keep()
    val vm = ManagementFactory.getPlatformMXBean(classOf[HotSpotDiagnosticMXBean])
    println(s"ratio=${vm.getVMOption(WorkerHeap.Flag).getValue}")

class WorkerHeapTest extends UniTest:
  // sbt loads test classes through a URLClassLoader, so java.class.path alone misses them
  private lazy val classpath: String =
    val urls =
      Iterator
        .iterate[ClassLoader](getClass.getClassLoader)(_.getParent)
        .takeWhile(_ != null)
        .collect { case u: URLClassLoader =>
          u.getURLs.map(x => File(x.toURI).getPath)
        }
        .flatten
    (urls.toSeq :+ sys.props("java.class.path")).mkString(File.pathSeparator)

  private def ratio(jvmOptions: String*): String =
    val command =
      Seq(s"${sys.props("java.home")}/bin/java", "-Xmx64m") ++ jvmOptions ++
        Seq("-cp", classpath, WorkerHeapProbe.getClass.getName.stripSuffix("$"))
    val p   = ProcessBuilder(command*).redirectErrorStream(true).start()
    val out = String(p.getInputStream.readAllBytes())
    p.waitFor(60, TimeUnit.SECONDS)
    out.linesIterator.find(_.startsWith("ratio=")).getOrElse(out)

  test("a worker's heap doesn't shrink by default") {
    ratio("-XX:+UseG1GC") shouldBe "ratio=100"
  }

  test("a flag set for the process stays") {
    ratio("-XX:+UseG1GC", "-XX:MaxHeapFreeRatio=60") shouldBe "ratio=60"
  }

  test("a worker with a collector that ignores the flag starts too") {
    ratio("-XX:+UseZGC") shouldContain "ratio="
  }

end WorkerHeapTest

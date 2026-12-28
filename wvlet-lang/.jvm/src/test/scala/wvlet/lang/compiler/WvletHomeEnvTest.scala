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
package wvlet.lang.compiler

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

import java.io.File
import java.net.URLClassLoader
import java.nio.file.Path

/** Reads the environment in a process of its own, since a JVM can't change its variables */
class WvletHomeEnvTest extends UniTest:

  // sbt loads the classes with class loaders of its own
  private def classpath: String = Iterator
    .iterate[ClassLoader](getClass.getClassLoader)(_.getParent)
    .takeWhile(_ != null)
    .collect { case u: URLClassLoader =>
      u.getURLs.toSeq
    }
    .flatten
    .map(u => Path.of(u.toURI).toString)
    .toSeq
    .appended(sys.props("java.class.path"))
    .distinct
    .mkString(File.pathSeparator)

  private def printed(env: (String, String)*): Seq[String] =
    val pb = ProcessBuilder(
      Path.of(sys.props("java.home"), "bin", "java").toString,
      "-cp",
      classpath,
      "wvlet.lang.compiler.WvletHomeEnvTest"
    ).redirectError(ProcessBuilder.Redirect.INHERIT)
    Seq(WvletHome.EnvName, "WVLET_DRIVER_DIR").foreach(pb.environment().remove(_))
    env.foreach((k, v) => pb.environment().put(k, v))
    val p   = pb.start()
    val out = String(p.getInputStream.readAllBytes(), "UTF-8")
    p.waitFor()
    out.linesIterator.toSeq

  test("should read the profiles of WVLET_HOME") {
    val home = FileSystem.createTempDirectory("wvlet-home")
    try
      FileSystem.writeString(
        home / "profiles.json",
        """{"profiles": [{"name": "moved", "connectors": [{"name": "d", "type": "duckdb"}]}]}"""
      )
      printed(WvletHome.EnvName -> home.path) shouldBe
        Seq(home.path, "Some(moved)", s"${home.path}/drivers")
      // The variable of one folder wins over the base folder
      printed(WvletHome.EnvName -> home.path, "WVLET_DRIVER_DIR" -> "/opt/drivers").last shouldBe
        "/opt/drivers"
    finally
      FileSystem.deleteRecursively(home)
  }

end WvletHomeEnvTest

object WvletHomeEnvTest:
  def main(args: Array[String]): Unit =
    println(WvletHome.path)
    println(Profile.getProfile("moved").map(_.name))
    println(JdbcDriver.driverDir)

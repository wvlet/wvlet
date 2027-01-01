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
package wvlet.lang.runner.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.security.MessageDigest
import java.util.Comparator
import java.util.HexFormat
import scala.jdk.CollectionConverters.*

class JdbcDriverTest extends UniTest:

  // The jar of the driver on the test classpath, which build.sbt pins to the same version
  private def classpathJar(d: JdbcDriver): Path = Paths.get(
    Class.forName(d.className).getProtectionDomain.getCodeSource.getLocation.toURI
  )

  private def sha256(file: Path): String = HexFormat
    .of()
    .formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(file)))

  private def withTempDir[U](body: Path => U): U =
    val dir = Files.createTempDirectory("wvlet-jdbc-driver-test")
    try body(dir)
    finally Files
        .walk(dir)
        .sorted(Comparator.reverseOrder())
        .iterator()
        .asScala
        .foreach(Files.delete)

  // A Maven repository on the local file system holding the classpath jar of the driver
  private def withRepository[U](d: JdbcDriver)(body: (String, Path) => U): U = withTempDir { dir =>
    val repo = dir.resolve("repo")
    val jar  = repo.resolve(d.downloadUrl("").stripPrefix("/"))
    Files.createDirectories(jar.getParent)
    Files.copy(classpathJar(d), jar)
    body(repo.toUri.toString, dir.resolve("drivers"))
  }

  // The Hive driver isn't on the classpath: HiveConnectorTest downloads it
  test("should pin the checksum of each driver version") {
    JdbcDriver
      .all
      .filterNot(_ == JdbcDriver.hive)
      .foreach { d =>
        val jar = classpathJar(d)
        jar.getFileName.toString shouldBe d.jarFileName
        sha256(jar) shouldBe d.sha256
      }
  }

  test("should install a driver from a Maven repository") {
    val d = JdbcDriver.duckdb
    withRepository(d) { (repo, drivers) =>
      val messages = Seq.newBuilder[String]
      val jar      = JdbcDriver.install(d, drivers, repo, messages += _)
      jar shouldBe d.installedJar(drivers)
      sha256(jar) shouldBe d.sha256
      messages.result().mkString shouldContain "Installing the duckdb JDBC driver"

      // Installed already: no download
      val again = Seq.newBuilder[String]
      JdbcDriver.install(d, drivers, repo, again += _)
      again.result() shouldBe Seq.empty
    }
  }

  test("should install a jar that other accounts can read as far as the folder lets them") {
    val d = JdbcDriver.duckdb
    withRepository(d) { (repo, drivers) =>
      val jar   = JdbcDriver.install(d, drivers, repo, _ => ())
      val other = Files.createFile(jar.resolveSibling("other"))
      Files.getPosixFilePermissions(jar) shouldBe Files.getPosixFilePermissions(other)
    }
  }

  test("should replace a damaged jar") {
    val d = JdbcDriver.duckdb
    withRepository(d) { (repo, drivers) =>
      val jar = d.installedJar(drivers)
      Files.createDirectories(jar.getParent)
      Files.writeString(jar, "x")
      // A failed download is reported, though there is a file
      intercept[WvletLangException] {
        JdbcDriver.install(d, drivers, drivers.toUri.toString, _ => ())
      }.message shouldContain "Failed to download"
      JdbcDriver.install(d, drivers, repo, _ => ())
      sha256(jar) shouldBe d.sha256
    }
  }

  test("should tell how to install manually when the folder can't be written") {
    val d = JdbcDriver.duckdb
    withRepository(d) { (repo, drivers) =>
      Files.writeString(drivers, "a file, not a folder")
      val e = intercept[WvletLangException](JdbcDriver.install(d, drivers, repo, _ => ()))
      e.statusCode shouldBe StatusCode.CONNECTOR_NOT_INSTALLED
      e.message shouldContain s"Copy ${d.jarFileName}"
    }
  }

  test("should reject a jar whose checksum does not match") {
    val d = JdbcDriver.duckdb
    withRepository(d) { (repo, drivers) =>
      val e = intercept[WvletLangException] {
        JdbcDriver.install(d.copy(sha256 = "00" * 32), drivers, repo, _ => ())
      }
      e.statusCode shouldBe StatusCode.CONNECTOR_NOT_INSTALLED
      e.message shouldContain "does not match"
      // Neither the jar nor the partial download is left behind
      Files.list(d.installedJar(drivers).getParent).count() shouldBe 0L
    }
  }

  test("should tell how to install manually when the download fails") {
    val d = JdbcDriver.snowflake
    withTempDir { dir =>
      val e = intercept[WvletLangException] {
        JdbcDriver.install(d, dir.resolve("drivers"), dir.toUri.toString, _ => ())
      }
      e.statusCode shouldBe StatusCode.CONNECTOR_NOT_INSTALLED
      e.message shouldContain "Failed to download the snowflake JDBC driver"
      e.message shouldContain s"Copy ${d.jarFileName}"
    }
  }

end JdbcDriverTest

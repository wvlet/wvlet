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
package wvlet.lang.compiler.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

import java.io.IOException
import java.net.HttpURLConnection
import java.net.URI
import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.nio.file.StandardCopyOption
import java.security.MessageDigest
import java.sql.Connection
import java.sql.Driver
import java.sql.SQLException
import java.util.HexFormat
import java.util.Properties
import java.util.concurrent.ConcurrentHashMap
import scala.util.Using

/**
  * A JDBC driver that wvlet does not bundle. It is used from the classpath (e.g., a jar in the
  * CLI's lib folder) or from the jar that [[JdbcDriver.install]] downloads from Maven Central into
  * [[JdbcDriver.driverDir]], checked against the pinned SHA-256.
  *
  * @param name
  *   the name users install it by, e.g., `wvlet install duckdb`
  */
case class JdbcDriver(
    name: String,
    groupId: String,
    artifactId: String,
    version: String,
    sha256: String,
    className: String
):
  def jarFileName: String = s"${artifactId}-${version}.jar"

  /** Where [[JdbcDriver.install]] puts the jar */
  def installedJar(dir: Path = JdbcDriver.driverDir): Path = dir
    .resolve(artifactId)
    .resolve(version)
    .resolve(jarFileName)

  def downloadUrl(repository: String = JdbcDriver.repositoryUrl): String =
    s"${repository.stripSuffix("/")}/${groupId.replace(
        '.',
        '/'
      )}/${artifactId}/${version}/${jarFileName}"

  /** Whether the driver is on the classpath or installed */
  def isAvailable: Boolean = JdbcDriver.classLoaderOf(this).isDefined

  /**
    * Open a connection through the driver instance itself: DriverManager rejects drivers whose
    * class loader the caller cannot see, as for an installed jar
    */
  def connect(url: String, properties: Properties = Properties()): Connection = Option(
    JdbcDriver.driverOf(this).connect(url, properties)
  ).getOrElse {
    throw SQLException(s"${className} does not accept ${url}")
  }

  /**
    * Error for a missing driver, telling how to install it
    *
    * @param what
    *   what needs the driver, e.g., "The duckdb connector (for 'db')"
    */
  def notInstalled(what: String): WvletLangException = StatusCode
    .CONNECTOR_NOT_INSTALLED
    .newException(
      s"${what} needs the ${artifactId} JDBC driver, which is not installed. Run `wvlet install ${name}`, " +
        s"or copy ${jarFileName} into the lib folder of the CLI package: " +
        "https://wvlet.org/wvlet/docs/usage/install#adding-duckdb-or-snowflake"
    )

end JdbcDriver

object JdbcDriver:
  val duckdb = JdbcDriver(
    name = "duckdb",
    groupId = "org.duckdb",
    artifactId = "duckdb_jdbc",
    version = JdbcDriverVersions.duckdbVersion,
    sha256 = JdbcDriverVersions.duckdbSha256,
    className = "org.duckdb.DuckDBDriver"
  )

  val snowflake = JdbcDriver(
    name = "snowflake",
    groupId = "net.snowflake",
    artifactId = "snowflake-jdbc",
    version = JdbcDriverVersions.snowflakeVersion,
    sha256 = JdbcDriverVersions.snowflakeSha256,
    className = "net.snowflake.client.jdbc.SnowflakeDriver"
  )

  val all: Seq[JdbcDriver] = Seq(duckdb, snowflake)

  def find(name: String): Option[JdbcDriver] = all.find(_.name.equalsIgnoreCase(name))

  /** `WVLET_DRIVER_DIR`, or `~/.wvlet/drivers` */
  def driverDir: Path = sys
    .env
    .get("WVLET_DRIVER_DIR")
    .filter(_.nonEmpty)
    .map(Paths.get(_))
    .getOrElse(Paths.get(sys.props("user.home"), ".wvlet", "drivers"))

  /** `WVLET_MAVEN_REPO` (a Maven Central mirror), or Maven Central */
  def repositoryUrl: String = sys
    .env
    .get("WVLET_MAVEN_REPO")
    .filter(_.nonEmpty)
    .getOrElse("https://repo1.maven.org/maven2")

  @volatile
  private var autoInstall: Boolean =
    !sys
      .env
      .get("WVLET_NO_DRIVER_INSTALL")
      .exists(v => Set("1", "true", "yes").contains(v.trim.toLowerCase))

  /**
    * Whether a connector that needs a missing driver installs it on first use. On unless the
    * `WVLET_NO_DRIVER_INSTALL` environment variable is `1`, or a server turned it off
    */
  def autoInstallEnabled: Boolean = autoInstall

  def setAutoInstall(enabled: Boolean): Unit = autoInstall = enabled

  // One loader per driver for the life of the JVM: DuckDB's native library binds to the first
  // class loader that loads it
  private val loaders = ConcurrentHashMap[String, ClassLoader]()
  private val drivers = ConcurrentHashMap[String, Driver]()
  // Per driver, so that a download blocks neither the other driver nor loader lookups
  private val installLocks = ConcurrentHashMap[String, Object]()

  private def ownLoader: ClassLoader = classOf[JdbcDriver].getClassLoader

  private def canLoad(d: JdbcDriver, cl: ClassLoader): Boolean =
    try
      Class.forName(d.className, false, cl)
      true
    catch
      case _: ClassNotFoundException | _: LinkageError =>
        false

  /** The class loader of the driver: wvlet's own if the driver is on the classpath */
  def classLoaderOf(d: JdbcDriver): Option[ClassLoader] = Option(loaders.get(d.artifactId)).orElse {
    val jar = d.installedJar()
    if canLoad(d, ownLoader) then
      Some(loaders.computeIfAbsent(d.artifactId, _ => ownLoader))
    else if Files.isRegularFile(jar) then
      Option(
        loaders.computeIfAbsent(
          d.artifactId,
          _ =>
            val cl = URLClassLoader(Array(jar.toUri.toURL), ownLoader)
            // A wrong jar copied by hand must not hide the driver as installed
            if canLoad(d, cl) then
              cl
            else
              null
        )
      )
    else
      None
  }

  private def driverOf(d: JdbcDriver): Driver = drivers.computeIfAbsent(
    d.artifactId,
    _ =>
      val cl = classLoaderOf(d).getOrElse(throw d.notInstalled(s"Connecting with ${d.name}"))
      Class
        .forName(d.className, true, cl)
        .getDeclaredConstructor()
        .newInstance()
        .asInstanceOf[Driver]
  )

  /**
    * Make the driver available, installing it if needed and allowed
    *
    * @param what
    *   what needs the driver, for the error and the install message
    */
  def ensure(d: JdbcDriver, what: String): Unit =
    if !d.isAvailable then
      if !autoInstallEnabled then
        throw d.notInstalled(what)
      install(d)

  /**
    * Download the driver jar into `dir` unless it is there, checking its SHA-256. Prints one line
    * to stderr before downloading. Returns the jar path
    */
  def install(
      d: JdbcDriver,
      dir: Path = driverDir,
      repository: String = repositoryUrl,
      log: String => Unit = msg => System.err.println(msg)
  ): Path =
    val jar = d.installedJar(dir)
    installLocks
      .computeIfAbsent(d.artifactId, _ => Object())
      .synchronized {
        if !Files.isRegularFile(jar) then
          download(d, jar, d.downloadUrl(repository), log)
      }
    jar

  private def download(d: JdbcDriver, jar: Path, url: String, log: String => Unit): Unit =
    Files.createDirectories(jar.getParent)
    val tmp = Files.createTempFile(jar.getParent, d.jarFileName, ".part")
    try
      val conn = URI(url).toURL.openConnection()
      conn.setConnectTimeout(30 * 1000)
      conn.setReadTimeout(60 * 1000)
      conn match
        case http: HttpURLConnection if http.getResponseCode != HttpURLConnection.HTTP_OK =>
          throw IOException(s"HTTP ${http.getResponseCode} ${http.getResponseMessage}")
        case _ =>
      val size     = conn.getContentLengthLong
      val sizeText =
        if size > 0 then
          f" (${size / 1024.0 / 1024.0}%.0f MB)"
        else
          ""
      log(s"Installing the ${d.name} JDBC driver ${d.version}${sizeText} into ${jar.getParent}")
      val digest = MessageDigest.getInstance("SHA-256")
      Using.resources(conn.getInputStream, Files.newOutputStream(tmp)) { (in, out) =>
        val buf = new Array[Byte](64 * 1024)
        var n   = in.read(buf)
        while n >= 0 do
          digest.update(buf, 0, n)
          out.write(buf, 0, n)
          n = in.read(buf)
      }
      val actual = HexFormat.of().formatHex(digest.digest())
      if !actual.equalsIgnoreCase(d.sha256) then
        throw StatusCode
          .CONNECTOR_NOT_INSTALLED
          .newException(
            s"The checksum of ${url} does not match: expected SHA-256 ${d.sha256}, got ${actual}"
          )
      Files.move(tmp, jar, StandardCopyOption.ATOMIC_MOVE)
    catch
      // Another process may have installed the same verified jar meanwhile
      case e: IOException if !Files.isRegularFile(jar) =>
        throw StatusCode
          .CONNECTOR_NOT_INSTALLED
          .newException(
            s"Failed to download the ${d.name} JDBC driver from ${url}: ${e.getMessage}. " +
              s"Copy ${d.jarFileName} into ${jar.getParent} or the lib folder of the CLI package",
            e
          )
      case _: IOException =>
    finally
      Files.deleteIfExists(tmp)
    end try

  end download

end JdbcDriver

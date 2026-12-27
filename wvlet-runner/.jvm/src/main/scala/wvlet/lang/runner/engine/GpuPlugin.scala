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
package wvlet.lang.runner.engine

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.WvletHome
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.compiler.connector.VerifiedDownload
import wvlet.lang.engine.runtime.PlanAccelerator
import wvlet.lang.engine.runtime.PlanAcceleratorProvider
import wvlet.uni.log.LogSupport

import java.net.URLClassLoader
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.util.ServiceConfigurationError
import java.util.ServiceLoader
import scala.jdk.CollectionConverters.*
import scala.sys.process.*
import scala.util.Using
import scala.util.control.NonFatal

/**
  * The GPU accelerator plugin of the JVM CLI. The CLI package ships the `wvlet-engine-gpu` jar in
  * `plugins/gpu/` (outside `lib/`), and `wvlet install gpu` downloads the cudf build of this
  * machine into [[dir]], checked against its pinned SHA-256. Both load in one class loader, so the
  * GPU classes see cudf's, and the provider registered in the jar ([[PlanAcceleratorProvider]])
  * makes the accelerator.
  */
object GpuPlugin extends LogSupport:
  val name: String = "gpu"

  /** `WVLET_PLUGIN_DIR`, or `plugins` in [[WvletHome]] */
  def pluginRoot: Path = sys
    .env
    .get("WVLET_PLUGIN_DIR")
    .filter(_.nonEmpty)
    .map(Paths.get(_))
    .getOrElse(Paths.get(WvletHome.pathOf("plugins")))

  /** Where `wvlet install gpu` puts the cudf jar */
  def dir: Path = pluginRoot.resolve(name)

  def cudfJarName(classifier: String): String = s"cudf-${CudfVersions.version}-${classifier}.jar"

  /** Whether `WVLET_GPU` is `off` (or `false`, `0`): then the plugin is never loaded */
  def disabledByEnv: Boolean = sys
    .env
    .get("WVLET_GPU")
    .exists(v => Set("off", "false", "0", "no").contains(v.trim.toLowerCase))

  /** The jars of the GPU module in the CLI package (`<prog.home>/plugins/gpu`) */
  def bundledJars: Seq[Path] =
    sys
      .props
      .get("prog.home")
      .map(h => Paths.get(h, "plugins", name))
      .filter(Files.isDirectory(_))
      .toSeq
      .flatMap(d => Using.resource(Files.list(d))(_.iterator().asScala.toList))
      .filter(_.getFileName.toString.endsWith(".jar"))
      .sorted

  /** The installed cudf jar of this cudf version and its classifier */
  def installedCudf: Option[(String, Path)] = CudfVersions
    .sha256
    .keys
    .toSeq
    .sorted
    .map(c => (c, dir.resolve(cudfJarName(c))))
    .find((_, p) => Files.isRegularFile(p))

  /** cudf jars of other cudf versions, left by an earlier CLI */
  def staleCudfJars: Seq[Path] =
    if !Files.isDirectory(dir) then
      Nil
    else
      val current = CudfVersions.sha256.keys.map(cudfJarName).toSet
      Using
        .resource(Files.list(dir))(_.iterator().asScala.toList)
        .filter { p =>
          val n = p.getFileName.toString
          n.startsWith("cudf-") && n.endsWith(".jar") && !current.contains(n)
        }

  /** Whether the GPU plugin can be loaded: the package ships it, and cudf is installed */
  def isInstalled: Boolean = bundledJars.nonEmpty && installedCudf.isDefined

  /** One line for `wvlet install` */
  def status: String =
    val what = s"cudf ${CudfVersions.version}"
    (bundledJars.nonEmpty, installedCudf) match
      case (false, _) =>
        s"${what}\tnot in this wvlet package"
      case (true, Some((c, p))) =>
        s"${what}\tinstalled (${c}): ${p}"
      case (true, None) if staleCudfJars.nonEmpty =>
        s"${what}\tinstalled for another cudf version: run `wvlet install gpu` again"
      case _ =>
        s"${what}\tnot installed"

  /**
    * The cudf build for this machine: `cuda12` or `cuda13` (by the CUDA version that `nvidia-smi`
    * reports), with `-arm64` on ARM
    */
  def detectClassifier(): Either[String, String] =
    val os = sys.props.getOrElse("os.name", "")
    if !os.toLowerCase.contains("linux") then
      Left(s"the GPU accelerator needs Linux with an NVIDIA GPU, not ${os}")
    else
      val arch = sys.props.getOrElse("os.arch", "")
      val cpu  =
        arch match
          case "aarch64" | "arm64" =>
            Right("-arm64")
          case "amd64" | "x86_64" =>
            Right("")
          case other =>
            Left(s"cudf has no build for ${other} CPUs")
      cpu.flatMap { suffix =>
        cudaMajorVersion().flatMap { major =>
          if major < 12 then
            Left(
              s"cudf ${CudfVersions.version} needs CUDA 12 or later, but the driver has ${major}"
            )
          else
            Right(s"cuda${major.min(13)}${suffix}")
        }
      }

  /** The CUDA version that `nvidia-smi` reports, e.g. 13 for "CUDA Version: 13.0" */
  private def cudaMajorVersion(): Either[String, Int] =
    val out =
      try
        Some(Seq("nvidia-smi").!!(ProcessLogger(_ => ())))
      catch
        case e: Exception =>
          None
    out match
      case None =>
        Left("nvidia-smi is not available, so no NVIDIA driver was found")
      case Some(text) =>
        parseCudaVersion(text).toRight("nvidia-smi doesn't report a CUDA version")

  /** The CUDA major version in `nvidia-smi` output */
  def parseCudaVersion(nvidiaSmi: String): Option[Int] = "CUDA Version:\\s*(\\d+)"
    .r
    .findFirstMatchIn(nvidiaSmi)
    .map(_.group(1).toInt)

  /**
    * Download the cudf jar for `classifier` (detected if None) into [[dir]] unless it's there, and
    * remove cudf jars of other versions. Returns the jar path
    */
  def install(
      classifier: Option[String],
      repository: String = JdbcDriver.repositoryUrl,
      log: String => Unit = msg => System.err.println(msg)
  ): Path =
    val c = classifier
      .map(_.trim.toLowerCase)
      .map(Right(_))
      .getOrElse(detectClassifier())
      .fold(
        why =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Can't pick a cudf build: ${why}. Choose one with --classifier " +
                s"(${CudfVersions.sha256.keys.toSeq.sorted.mkString(", ")})"
            ),
        identity
      )
    val sha256 = CudfVersions
      .sha256
      .getOrElse(
        c,
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Unknown cudf build: ${c}. Choose one of ${CudfVersions
                .sha256
                .keys
                .toSeq
                .sorted
                .mkString(", ")}"
          )
      )
    val jar = dir.resolve(cudfJarName(c))
    if !Files.isRegularFile(jar) then
      val url =
        s"${repository.stripSuffix("/")}/ai/rapids/cudf/${CudfVersions.version}/${cudfJarName(c)}"
      VerifiedDownload.fetch(
        url,
        jar,
        sha256,
        size => log(s"Installing cudf ${CudfVersions.version} (${c})${size} into ${dir}"),
        e =>
          StatusCode
            .CONNECTOR_NOT_INSTALLED
            .newException(
              s"Failed to download cudf from ${url}: ${e.getMessage}. Copy ${cudfJarName(
                  c
                )} into ${dir}",
              e
            )
      )
    // One cudf build at a time: the loader picks the first installed one
    CudfVersions
      .sha256
      .keys
      .filter(_ != c)
      .foreach(o => Files.deleteIfExists(dir.resolve(cudfJarName(o))))
    staleCudfJars.foreach(Files.deleteIfExists)
    if bundledJars.isEmpty && sys.props.contains("prog.home") then
      log(s"This wvlet package has no GPU plugin (plugins/${name}), so it can't use cudf")
    jar

  end install

  /**
    * The accelerator, loaded once per process: from the CLI package's plugin jar and the installed
    * cudf jar, or, without a CLI package (e.g. sbt), from a provider on the classpath
    */
  lazy val load: Either[String, PlanAccelerator] =
    try
      loadAccelerator()
    catch
      case e: Throwable
          if NonFatal(e) || e.isInstanceOf[LinkageError] ||
            e.isInstanceOf[ServiceConfigurationError] =>
        Left(s"the GPU plugin failed to load: ${e}")

  private def loadAccelerator(): Either[String, PlanAccelerator] =
    if disabledByEnv then
      Left("WVLET_GPU is off")
    else
      val providers: Either[String, Seq[PlanAcceleratorProvider]] =
        if bundledJars.isEmpty then
          val found = providersIn(getClass.getClassLoader)
          if found.isEmpty then
            Left("this wvlet package has no GPU plugin")
          else
            Right(found)
        else
          installedCudf match
            case None =>
              Left(
                staleCudfJars.headOption match
                  case Some(_) =>
                    s"the installed cudf is not version ${CudfVersions
                        .version}: run `wvlet install gpu` again"
                  case None =>
                    "cudf is not installed: run `wvlet install gpu`"
              )
            case Some((_, cudf)) =>
              val urls = (bundledJars :+ cudf).map(_.toUri.toURL).toArray
              Right(providersIn(URLClassLoader(urls, getClass.getClassLoader)))
      providers.flatMap { ps =>
        ps.find(_.name == name) match
          case None =>
            Left("the GPU plugin registers no accelerator")
          case Some(p) =>
            p.create()
      }

  private def providersIn(cl: ClassLoader): Seq[PlanAcceleratorProvider] =
    ServiceLoader.load(classOf[PlanAcceleratorProvider], cl).iterator().asScala.toSeq

end GpuPlugin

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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.runner.engine.GpuPlugin
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option

import java.nio.file.Files

/**
  * `wvlet plugin`: the optional parts of the JVM CLI, which are JDBC drivers and the GPU
  * accelerator
  */
class WvletPluginCommand(opts: WvletCliGlobalOption):

  @command(description = "List the plugins and where they are installed")
  def list(): Unit =
    JdbcDriver
      .all
      .foreach { d =>
        val jar    = d.installedJar()
        val status =
          if Files.isRegularFile(jar) then
            s"installed: ${jar}"
          else if d.isAvailable then
            "on the classpath"
          else
            "not installed"
        println(s"${d.name}\t${d.artifactId} ${d.version}\t${status}")
      }
    println(s"${GpuPlugin.name}\t${GpuPlugin.status}")

  @command(description =
    "Install a JDBC driver (duckdb, snowflake, hive) or the GPU accelerator (gpu)"
  )
  def install(
      @argument(description = "What to install: duckdb, snowflake, hive, or gpu")
      name: String,
      @option(
        prefix = "--classifier",
        description =
          "gpu: the cudf build (cuda12, cuda13, cuda12-arm64, cuda13-arm64); detected by default"
      )
      classifier: Option[String] = None
  ): Unit =
    val plugin = name.toLowerCase
    if classifier.isDefined && plugin != GpuPlugin.name then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("--classifier applies only to `wvlet plugin install gpu`")
    val installed =
      if plugin == GpuPlugin.name then
        GpuPlugin.install(classifier)
      else
        val driver = JdbcDriver
          .find(plugin)
          .getOrElse {
            val names = JdbcDriver.all.map(_.name) :+ GpuPlugin.name
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Unknown plugin: ${name}. Available: ${names.mkString(", ")}")
          }
        JdbcDriver.install(driver)
    println(installed)

  end install

end WvletPluginCommand

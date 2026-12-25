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
package wvlet.lang.cdpbench

import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.ModelBuildPlan
import wvlet.uni.log.LogLevel

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/**
  * The incremental models of strategy `L2-auto`: `spec/cdp-bench/auto` holds one folder per
  * application with one model per file, over the landed inputs and the same views `L0`'s flows
  * read. The engine decides how to refresh each model
  */
object CdpAutoModels:
  /** The views of the job folders the models read */
  private val sharedViews = Seq(
    "pipeline/crm.wv",
    "pipeline/attribute_updates.wv",
    "audience/event_sources.wv"
  )

  // (application, file name, text) of every model file
  private lazy val files: Seq[(String, String, String)] =
    val root = Paths.get(CdpBenchArm.specDir, "auto")
    val s    = Files.walk(root)
    try s
        .iterator()
        .asScala
        .filter(_.toString.endsWith(".wv"))
        .toSeq
        .sortBy(_.toString)
        .map(p => (p.getParent.getFileName.toString, p.getFileName.toString, Files.readString(p)))
    finally s.close()

  /** The text of every model file */
  def sources: Seq[String] = files.map(_._3)

  private lazy val applications: Map[String, String] =
    files.map((app, file, _) => s"cdp_auto_${file.stripSuffix(".wv")}" -> app).toMap

  /** The application a model belongs to: its folder */
  def applicationOf(model: String): String = applications(model)

  /** Compile the models in a work folder of their own and plan a build of all of them */
  def plan(folder: Path): ModelBuildPlan =
    val shared = sharedViews.map { f =>
      val p = Paths.get(CdpBenchArm.specDir, f)
      p.getFileName.toString -> Files.readString(p)
    }
    Files.createDirectories(folder)
    (files.map((_, file, text) => file -> text) ++ shared).foreach { (file, text) =>
      val p = folder.resolve(file)
      if !Files.exists(p) then
        Files.writeString(p, text)
    }
    ModelBuildPlan.plan(
      folder.toString,
      WorkEnv(path = folder.toString, logLevel = LogLevel.WARN),
      Nil,
      DBType.Wvlet
    )

end CdpAutoModels

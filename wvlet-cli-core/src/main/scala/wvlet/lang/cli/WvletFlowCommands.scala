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

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.model.plan.DependsOnFlow
import wvlet.lang.model.plan.FlowStatePredicate
import wvlet.lang.runner.FlowLoader
import wvlet.lang.runner.FlowLoader.LoadedFlows
import wvlet.lang.runner.ModelBuildPlan
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.log.LogLevel

case class WvletFlowOption(
    @option(prefix = "-w", description = "Working folder containing .wv files")
    workFolder: String = ".",
    @option(prefix = "-p,--profile", description = "Profile to use")
    profile: Option[String] = None,
    @option(
      prefix = "-t,--target",
      description = "Engine to use without a profile (wvlet (default), duckdb, ...)"
    )
    targetDBType: Option[String] = None,
    @option(prefix = "--catalog", description = "Context database catalog to use")
    catalog: Option[String] = None,
    @option(prefix = "--schema", description = "Context database schema to use")
    schema: Option[String] = None,
    @option(
      prefix = "--run-store",
      description =
        "Flow run store type: file (default), sqlite, postgres (connection via WVLET_FLOW_STORE_PG_* env), or lstore (location via WVLET_FLOW_STORE_URL env)"
    )
    runStore: Option[String] = None
):
  /**
    * The profile of a flow or build run: `--profile`, with `-t` the default profile of that engine
    * (e.g. `-t duckdb`), and otherwise the in-process wvlet engine. In-process `wvlet` connectors
    * without storage persist their tables in the work folder's `target/lstore/<schema>`
    */
  def resolveProfile: Profile = ModelBuildPlan.resolveProfile(
    project,
    profile,
    targetDBType,
    catalog,
    schema
  )

  /** The project of `-w`: with the default `.`, the nearest `wvlet.json` folder upward */
  lazy val project: WvletProject = WvletProject.discover(workFolder)

  /** The project's root, the work folder of flow runs */
  def root: String = project.root

end WvletFlowOption

/** The `wvlet flow` subcommands that every CLI runs the same way */
trait WvletFlowCommands:
  protected def flowLogLevel: LogLevel

  @command(description = "List flows defined in the working folder")
  def list(flowOption: WvletFlowOption): Unit =
    withFlows(flowOption) { (loaded, _) =>
      val flows = loaded.flows
      flows.foreach { (unit, f) =>
        val params =
          if f.params.isEmpty then
            ""
          else
            s"(${f.params.map(p => s"${p.name.name}").mkString(", ")})"
        val dependency =
          f.dependency match
            case Some(DependsOnFlow(flowName, _)) =>
              s" depends on ${flowName.fullName}"
            case Some(FlowStatePredicate(flowName, stateName, _)) =>
              s" if ${flowName.fullName}.${stateName}"
            case None =>
              ""
        val schedule = f
          .config
          .find(_.key.unquotedValue == "schedule")
          .map(c => s" [${unit.text(c.key.span.extendTo(c.value.span))}]")
          .getOrElse("")
        println(
          f"${f.name.name}%-30s ${f.stages.size}%2d stages${params}${dependency}${schedule} - ${unit
              .sourceFile
              .relativeFilePath}"
        )
      }
      // Also when other files compile: their list would look complete without this
      loaded.compileResult.reportAllErrors
    }

  @command(description = "Show the plan of a flow")
  def show(
      flowOption: WvletFlowOption,
      @argument(description = "Name of the flow to show")
      name: String
  ): Unit =
    withFlows(flowOption) { (loaded, _) =>
      val (unit, flow) = loaded.find(name)

      given Context = loaded.compileResult.context.withCompilationUnit(unit)

      println(flow.pp)
    }

  /**
    * Compile all .wv files in the working folder and collect flow definitions with their defining
    * units
    */
  protected def withFlows[A](flowOption: WvletFlowOption, toRun: Boolean = false)(
      body: (LoadedFlows, WorkEnv) => A
  ): A =
    val (loaded, workEnv) = loadFlows(flowOption, toRun)
    body(loaded, workEnv)

  /** Compile all .wv files in the working folder and collect flow definitions */
  protected def loadFlows(
      flowOption: WvletFlowOption,
      toRun: Boolean = false
  ): (LoadedFlows, WorkEnv) =
    val workEnv = WorkEnv(flowOption.root, flowLogLevel)
    val loaded  = compileFlows(
      flowOption.root,
      workEnv,
      // Listing and showing flows needs no valid profile
      Option.when(toRun)(flowOption.resolveProfile)
    )
    (loaded, workEnv)

  /** Compile the flows of a folder, to run them with the profile if given */
  protected def compileFlows(
      workFolder: String,
      workEnv: WorkEnv,
      profile: Option[Profile]
  ): LoadedFlows = FlowLoader.loadFlows(workFolder, workEnv, profile)

end WvletFlowCommands

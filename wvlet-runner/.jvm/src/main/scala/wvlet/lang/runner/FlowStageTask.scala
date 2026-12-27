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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.model.plan.Save
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.control.Control
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.weaver.Weaver

/**
  * The in-process wvlet engine that a [[FlowStageTask]] runs on. It names the database and never
  * holds credentials: the process that runs the task signs requests with its own
  *
  * @param properties
  *   Only those of [[RemoteStages.sharedProperties]]
  */
case class FlowStageEngineSpec(
    name: String,
    catalog: Option[String] = None,
    schema: Option[String] = None,
    properties: Map[String, String] = Map.empty
):
  /** The profile entry that opens the same database */
  def toConnectorConfig: ConnectorConfig = ConnectorConfig(
    name = name,
    `type` = WvletEngineSession.connectorType,
    default = true,
    user = None,
    catalog = catalog,
    schema = schema,
    properties = properties
  )

/**
  * One query stage of a flow run, for a process that shares no disk with the run's owner. It holds
  * the text of the project, not a plan, and no path of the owner's host
  *
  * @param args
  *   The resolved arguments of the flow, as [[FlowRunRecord.args]] has them
  * @param runTime
  *   The logical run time that the owner bound to `run_time`, as `yyyy-MM-dd HH:mm:ss`
  * @param sources
  *   The text of the project's source files and `wvlet.json`, by path relative to its folder
  * @param variables
  *   The values that replace the defaults of the project's variables
  * @param inputs
  *   The database versions to read the tables of other stages at, by stage name
  * @param request
  *   The request id that every attempt of the stage commits under
  */
case class FlowStageTask(
    runId: String,
    flowName: String,
    stage: String,
    attempt: Int,
    args: Map[String, String] = Map.empty,
    runTime: String,
    sources: Map[String, String],
    variables: Map[String, String] = Map.empty,
    engine: FlowStageEngineSpec,
    inputs: Map[String, Long] = Map.empty,
    request: Option[String] = None
):
  /** The text that [[FlowStageTask.fromJson]] reads */
  def toJson: String = FlowStageTask.weaver.toJson(this)

/** Reads and runs stage tasks */
object FlowStageTask:
  private val weaver = Weaver.of[FlowStageTask]

  /** The task of [[FlowStageTask.toJson]] */
  def fromJson(json: String): FlowStageTask = weaver.fromJson(json)

  /**
    * Run the task's query and commit its rows as the stage's table, or to the table it saves to.
    * When an attempt with the same request id has committed, nothing runs. `workFolder` must be a
    * new or empty folder, which gets the project's files
    */
  def run(task: FlowStageTask, workFolder: String): FlowStageOutcome =
    writeSources(task, workFolder)
    val workEnv = WorkEnv(workFolder)
    val config  = task.engine.toConnectorConfig
    val profile = Profile(name = config.name, connectors = Seq(config))
    val loaded  = FlowLoader.loadFlows(
      workFolder,
      workEnv,
      Some(profile),
      compileWith = connector.ConnectorCatalogs.compileWith(profile, workEnv),
      variables = task.variables
    )
    val (unit, definition) = loaded.find(task.flowName)
    given ctx: Context     = loaded
      .compileResult
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
    val bindings =
      FlowBindings.runTimeBindings(task.runTime) ++
        FlowParams.bind(definition, FlowBindings.argsOf(definition, task.args, task.runId))
    val lowered = FlowLowering.lower(FlowParams.substitute(definition, bindings))
    val stage   = lowered
      .stages
      .find(_.name == task.stage)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Flow ${task.flowName} has no stage ${task.stage}")
      )
    val (typed, stageContext) = FlowLoader.typedStage(loaded.typeStage, definition, bindings, stage)
    def tableOf(stage: String): String = FlowRunPlan.stageTableName(task.runId, stage)
    val body                           = typed
      .body
      .getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException(s"Stage ${task.stage} has no query")
      )
    val query = RemoteStages.pinned(
      FlowLowering.rewriteStageRefs(
        body,
        task.stage,
        lowered.stageNames,
        tableOf,
        lowered.routeFilters
      ),
      task.inputs.map((name, version) => tableOf(name) -> version)
    )
    Control.withResource(ConnectorProvider(workEnv)) { provider =>
      provider.getConnector(config) match
        case w: WvletEngineConnector =>
          given Context = stageContext
          val outcome   =
            query match
              case save: Save =>
                w.session.save(save, task.request)
                // The table may hold rows that the stage didn't write
                RemoteStages
                  .outcomeOf(w.session, save.targetName, task.request)
                  .map(_.copy(rows = None))
              case _ =>
                val table = tableOf(task.stage)
                w.session.scratch(w.session.createTableAs(table, query, task.request))
                RemoteStages.outcomeOf(w.session, table, task.request)
          outcome.getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Connector '${config.name}' of a stage task needs lstore")
          )
        case other =>
          throw StatusCode
            .UNEXPECTED_STATE
            .newException(s"${other.name} is not an in-process wvlet engine")
    }

  end run

  private def writeSources(task: FlowStageTask, workFolder: String): Unit =
    val root = IOPath.parse(workFolder)
    FileSystem.createDirectoryIfNotExists(root)
    if FileSystem.list(root).nonEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The work folder of a stage must be empty: ${workFolder}")
    // With a wvlet.json, the compiler finds the files of every subfolder
    (Map(WvletProject.ManifestFileName -> "{}") ++ task.sources).foreach { (path, text) =>
      if !RemoteStages.isRelative(path) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"A source file must be inside the project: ${path}")
      val file = root.resolve(path)
      file.parent.foreach(FileSystem.createDirectoryIfNotExists)
      FileSystem.writeString(file, text)
    }

end FlowStageTask

/**
  * What a stage's query committed
  *
  * @param version
  *   The database version that holds the stage's table
  * @param rows
  *   The rows of the stage's own table, when its metadata tells them
  */
case class FlowStageOutcome(version: Long, rows: Option[Long] = None):
  /** The text that [[FlowStageOutcome.fromJson]] reads */
  def toJson: String = FlowStageOutcome.weaver.toJson(this)

/** Reads the outcomes that other processes send */
object FlowStageOutcome:
  private val weaver = Weaver.of[FlowStageOutcome]

  /** The outcome of [[FlowStageOutcome.toJson]] */
  def fromJson(json: String): FlowStageOutcome = weaver.fromJson(json)

/** Runs stage tasks in other processes */
trait FlowStageLauncher:
  /**
    * Run `task` and wait for its result, calling `heartbeat` while it is known to be alive. The
    * thread is interrupted to stop the task
    */
  def run(task: FlowStageTask, heartbeat: () => Unit): FlowStageOutcome

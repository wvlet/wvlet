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

import wvlet.lang.BuildInfo
import wvlet.lang.access.AccessControl
import wvlet.lang.access.AccessNeeds
import wvlet.lang.access.AccessPolicyFile
import wvlet.lang.access.GrantEntry
import wvlet.lang.access.Grantee
import wvlet.lang.access.InMemoryAccessControl
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.compiler.remote.RemoteAccessPolicy
import wvlet.lang.compiler.transform.FlowParams
import wvlet.lang.engine.catalog.LocationCredentials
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
  * What the process of a [[FlowStageTask]] may do: only what the stage needed when the run's owner
  * checked it
  *
  * @param org
  *   The org whose jobs the stage is one of
  * @param grants
  *   The grants of `user`, in the words of an access policy file
  */
case class FlowStageAccess(user: String, org: String, grants: Seq[GrantEntry]):
  def principal: Principal = Principal(user, org = Some(org))

  def accessControl: AccessControl = InMemoryAccessControl(
    AccessPolicyFile(grants = grants).toPolicy
  )

object FlowStageAccess:
  // For an admin without an org, who needs none to start jobs
  private val NoOrg = "wvlet"

  def apply(principal: Principal, needs: AccessNeeds): FlowStageAccess =
    val org    = principal.org.getOrElse(NoOrg)
    val runJob = SecurableObject.org(org) -> Privilege.run_job
    // A table is found only in a catalog and a schema that are visible
    val containers = needs.privileges.flatMap(_._1.ancestors).map(_ -> Privilege.usage)
    FlowStageAccess(
      principal.user,
      org,
      (needs.privileges ++ containers + runJob)
        .toSeq
        .map((obj, privilege) =>
          GrantEntry(privilege.toString, obj.toString, Grantee.User(principal.user).toString)
        )
        .sortBy(_.toString)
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
  * @param access
  *   What the stage may do; None without an access policy
  * @param remotePaths
  *   The prefixes of the remote files that the process may read; None for all of them
  * @param locations
  *   The prefixes of the named locations among them, which `access` has the grants on
  * @param locationIdentities
  *   The roles and profiles of those locations, which the process takes on itself: no key is here
  * @param wvletVersion
  *   The version of the owner. Another one may compile the project to another query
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
    request: Option[String] = None,
    access: Option[FlowStageAccess] = None,
    remotePaths: Option[Seq[String]] = None,
    locations: Map[String, String] = Map.empty,
    locationIdentities: Map[String, LocationIdentity] = Map.empty,
    wvletVersion: String = BuildInfo.version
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
    * new or empty folder, which gets the project's files. The process must have the remote access
    * policy of the task ([[runAlone]])
    */
  def run(task: FlowStageTask, workFolder: String): FlowStageOutcome =
    if task.wvletVersion != BuildInfo.version then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Stage ${task.stage} comes from Wvlet ${task.wvletVersion}, and this process is Wvlet " +
            s"${BuildInfo.version}: install the version of the server on its queriers"
        )
    if RemoteStages.remotePathsOf(RemoteAccess.policy) != task.remotePaths ||
      RemoteStages.locationsOf(RemoteAccess.policy) != task.locations ||
      RemoteStages.identitiesOf(RemoteAccess.policy) != task.locationIdentities
    then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException("This process may read other remote paths than its stage")
    writeSources(task, workFolder)
    val workEnv = WorkEnv(workFolder)
    val config  = task.engine.toConnectorConfig
    val profile = Profile(name = config.name, connectors = Seq(config))
    val loaded  = FlowLoader.loadFlows(
      workFolder,
      workEnv,
      Some(profile),
      compileWith = connector.ConnectorCatalogs.compileWith(profile, workEnv),
      variables = task.variables,
      principal = task.access.fold(Principal.admin)(_.principal),
      accessControl = task.access.fold(AccessControl.allowAll)(_.accessControl),
      // The task has the grants of its stage alone. Its owner has checked the other statements
      checksStagesOnly = true
    )
    val (unit, definition) = loaded.find(task.flowName)
    given ctx: Context     = loaded
      .compileResult
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
    ctx.global.addSecrets(StatementSecrets.valuesInArgs(task.args))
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
    // Of this run alone: the names of other runs' tables stay refused
    def tableOf(stage: String): String =
      val table = FlowRunPlan.stageTableName(task.runId, stage)
      AccessCheck.allowOwnTable(table)(using stageContext)
      table
    val body = typed
      .body
      .getOrElse(
        throw StatusCode.INVALID_ARGUMENT.newException(s"Stage ${task.stage} has no query")
      )
    val query =
      RemoteStages.pinned(
        FlowLowering.rewriteStageRefs(
          body,
          task.stage,
          lowered.stageNames,
          tableOf,
          lowered.routeFilters
        ),
        task.inputs.map((name, version) => tableOf(name) -> version)
      )(using stageContext)
    Control.withResource(
      ConnectorProvider(
        workEnv,
        locationCredentials = Some(
          LocationCredentials(ctx.global.principal, ctx.global.accessControl)
        )
      )
    ) { provider =>
      provider.getConnector(config) match
        case w: WvletEngineConnector =>
          given Context = stageContext.withPinnedModels(PinnedModels.OnlyOf(() => config.name))
          val target    =
            query match
              case save: Save =>
                GenSQL.bindSaveTarget(save).targetName
              case _ =>
                tableOf(task.stage)
          // Not when the rows are there: what is checked depends on whether the target exists
          if !task.request.exists(w.session.committedRequest(target, _).isDefined) then
            AccessCheck.checkStage(
              stage.stage,
              lowered.stageNames,
              w.session.hasTableNow,
              routes = lowered.routesTo(stage.name)
            )
          val outcome =
            query match
              case save: Save =>
                w.session.save(save, task.request)
                // The table may hold rows that the stage didn't write
                RemoteStages.outcomeOf(w.session, target, task.request).map(_.copy(rows = None))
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

  // Starts the line that tells the server why a task failed
  private val ErrorPrefix = "wvlet-stage-error: "

  /** The line that a failed task ends its output with */
  def errorLine(e: Throwable): String =
    ErrorPrefix + Option(e.getMessage).getOrElse(e.toString).linesIterator.mkString(" ")

  /** Why a task failed, from its output */
  def errorIn(output: String): Option[String] = output
    .linesIterator
    .filter(_.startsWith(ErrorPrefix))
    .toSeq
    .lastOption
    .map(_.stripPrefix(ErrorPrefix))

  /** [[run]] for a process that runs nothing else, which gets the remote access of the task */
  def runAlone(task: FlowStageTask, workFolder: String): FlowStageOutcome =
    task
      .remotePaths
      .foreach(paths =>
        RemoteAccess.setProcessPolicy(
          RemoteAccessPolicy.allowPrefixes(paths, task.locations, task.locationIdentities)
        )
      )
    run(task, workFolder)

  /**
    * What `wvlet flow stage` does: run the task of a [[FlowStageFile]] in this process, and write
    * its outcome to the file `output`, or print it
    */
  def runCommand(file: String, output: Option[String]): Unit =
    val folder = FileSystem.createTempDirectory("wvlet-stage")
    try
      val outcome = runAlone(FlowStageFile.fromJson(file).read(), folder.path).toJson
      output match
        case Some(path) =>
          FileSystem.writeString(IOPath.parse(path), outcome)
        case None =>
          println(outcome)
    catch
      case e: Throwable =>
        // The last line of the output, where the server looks for it
        System.err.println(errorLine(e))
        throw e
    finally
      FileSystem.deleteRecursively(folder)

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

/** What a launcher and the owner of a run tell each other while a stage task is on its way */
trait FlowStageProgress:
  /** The task waits for a process. The wait doesn't count toward the timeout of the stage */
  def isWaiting(): Unit

  /** The task runs, and is known to be alive */
  def isRunning(): Unit

  /**
    * Whether nobody wants the task any more. After an interruption without this the run may be
    * resumed, and then asks for the same request again
    */
  def isStopped: Boolean

/** Runs stage tasks in other processes */
trait FlowStageLauncher:
  /** Where the tasks run, for messages, such as `pool small` */
  def name: String

  /** Whether stages that can't leave the owner's process run there, or else fail */
  def allowsOwner: Boolean

  /** How many tasks can run at once */
  def parallelism: Int

  /** Run `task` and wait for its result. The thread is interrupted to end the wait */
  def run(task: FlowStageTask, progress: FlowStageProgress): FlowStageOutcome

  /** Stop what a process before this one left running for `request` */
  def cancel(request: String): Unit

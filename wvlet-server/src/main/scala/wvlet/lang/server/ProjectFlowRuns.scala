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
package wvlet.lang.server

import wvlet.lang.access.AccessControl
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.runner.CronSchedule
import wvlet.lang.runner.FlowRunLauncher
import wvlet.lang.runner.FlowRunLauncher.LoadedFlows
import wvlet.lang.runner.FlowRunRecord
import wvlet.lang.runner.FlowRunStore
import wvlet.lang.runner.FlowScheduleConfig
import wvlet.lang.runner.FlowScheduler
import wvlet.lang.runner.ScheduledFlow
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.server.job.FlowJobs
import wvlet.uni.control.Control
import wvlet.uni.http.ServiceStatus
import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogSupport

import java.nio.file.Path
import java.time.ZonedDateTime
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicReference
import scala.util.control.NonFatal

/**
  * Runs the flows of deployed projects from their revisions: compiles a revision, starts and
  * resumes its runs as jobs ([[FlowJobs]]), and schedules the flows of every active revision with
  * one [[FlowScheduler]] per project, reloaded whenever a deploy or rollback activates a revision.
  *
  * Revision folders are never written. Run records go to `<projects-dir>/.runs/`, and in-process
  * engine tables to `<projects-dir>/<name>/lstore/`, both durable unlike the server's `target/`.
  *
  * Under an access policy, every run compiles and executes as the revision's run-as principal
  * ([[runAsOf]]), and each of its stages is checked against that principal's grants when it runs
  */
class ProjectFlowRuns(
    projects: ProjectStore,
    authorizer: ProjectAuthorizer,
    workEnv: WorkEnv,
    profile: Profile,
    taskQueue: TaskQueue,
    accessControl: AccessControl,
    jobs: FlowJobs
) extends AutoCloseable
    with LogSupport:
  import ProjectFlowRuns.*

  /** The folder of the run store of project runs */
  val runsFolder: Path = Path.of(projects.dir, RunsFolder)

  /** The run store of project runs, for listing and controlling them */
  lazy val store: FlowRunStore = FlowRunStore.inFolder(runsFolder)

  // A fire reads the revision without the map's lock, so a reload swaps it before the schedules
  private case class Scheduled(
      compiled: AtomicReference[Option[CompiledRevision]],
      scheduler: FlowScheduler
  )

  private val schedules = ConcurrentHashMap[String, Scheduled]()

  // Compiles for schedule reloads, one at a time, off the deploy call's lock
  private val reloader = Executors.newSingleThreadExecutor { (r: Runnable) =>
    val t = Thread(r, "wvlet-project-schedule-reload")
    t.setDaemon(true)
    t
  }

  @volatile
  private var closed = false

  private val ticker = Thread(() => tickLoop(), "wvlet-project-scheduler")
  ticker.setDaemon(true)

  /** Schedule the flows of every active revision, and follow later activations */
  def start(): Unit =
    projects.onActivate(project => reload(project))
    reloader.submit(
      new Runnable:
        override def run(): Unit = projects.activeProjects.foreach((p, _) => reloadNow(p))
    )
    ticker.start()

  override def close(): Unit =
    closed = true
    reloader.shutdownNow()
    ticker.interrupt()
    store.close()

  /**
    * Compile a revision of a project, by default its active one, as the revision's run-as
    * principal. Compile errors of other files are kept in the result; the revision must exist
    */
  def compile(project: String, revision: Option[Int] = None): CompiledRevision =
    if !WvletProject.isValidName(project) then
      throw ServiceStatus.INVALID_REQUEST_U1.newException(s"Invalid project name '${project}'")
    val rev = revision
      .orElse(projects.activeRevision(project).map(_.revision))
      .getOrElse(
        throw ServiceStatus
          .NOT_FOUND_U5
          .newException(s"Project '${project}' has no active revision")
      )
    val folder = projects.revisionFolder(project, rev)
    if !FileSystem.isDirectory(folder) then
      throw ServiceStatus.NOT_FOUND_U5.newException(s"Project '${project}' has no revision ${rev}")
    val manifest = WvletProject.of(folder.path)
    // No profile: the server's -w data files are not the project's, so they are not typed
    val principal  = runAsOf(project, rev)
    val runProfile = profileFor(project, manifest)
    val loaded     = FlowRunLauncher.loadFlows(
      folder.path,
      workEnv,
      principal = principal,
      accessControl = accessControl,
      connectors = Some(runProfile)
    )
    CompiledRevision(project, rev, loaded, runProfile, principal)

  /**
    * The principal the runs of a project revision execute as: the revision's `runAs`, else the user
    * owning the project (the deployer when it is one of several owners), else the revision's
    * deployer, in the org of the principal that deployed it. The admin when the server has no
    * access policy
    */
  def runAsOf(project: String, revision: Int): Principal =
    if accessControl.isAllowAll then
      Principal.admin
    else
      val stored = projects.readRevision(project, revision)
      val owners = accessControl
        .listGrants(Some(SecurableObject.project(project)))
        .collect { case Grant(Privilege.ownership, _, Grantee.User(user)) =>
          user
        }
      // Of several owners, the deployer if it is one, else the first by name
      val owner = stored.deployer.filter(owners.contains).orElse(owners.sorted.headOption)
      stored.runAs.orElse(owner).orElse(stored.deployer) match
        case Some(user) =>
          Principal(user, org = stored.org)
        case None =>
          throw ServiceStatus
            .PERMISSION_DENIED_U14
            .newException(
              s"${project} revision ${revision} has no principal to run as: set runAs in its " +
                "wvlet.json"
            )

  /**
    * The server's profile for a project's runs: the manifest's `target` over the default engine's
    * catalog and schema, and the project's own L-Store for in-process tables without storage
    */
  def profileFor(project: String, manifest: WvletProject): Profile = profile
    .withEngineOverrides(manifest.targetCatalog, manifest.targetSchema)
    .withDefaultLStore(
      Path.of(projects.dir, project, LStoreFolder).toAbsolutePath.normalize.toString
    )

  /**
    * Start a run of a flow of the project's active revision for `principal`, who needs
    * [[authorizeTrigger]]. Compiles before returning, so an unknown flow or a wrong argument fails
    * the call; the run executes in the background
    */
  def startRun(
      project: String,
      flowCall: String,
      principal: Principal,
      queue: Option[String] = None
  ): (CompiledRevision, JobInfo) =
    authorizeTrigger(project, principal)
    val (flowName, args) = invalidRequestOnError(FlowRunLauncher.parseFlowCall(flowCall))
    val compiled         = compile(project)
    val spec             = invalidRequestOnError {
      val (_, flow) = compiled.find(flowName)
      FlowJobs.newRun(flow, args, compiled.principal)
    }
    (compiled, submit(spec, compiled, principal, queue))

  /** Resume a run of a project with the revision the run recorded, for `principal` */
  def resumeRun(record: FlowRunRecord, principal: Principal): (CompiledRevision, JobInfo) =
    val project = record.project.get
    authorizeTrigger(record, principal)
    val compiled  = compile(project, record.revision)
    val (_, flow) = invalidRequestOnError(compiled.find(record.flowName))
    (compiled, submit(FlowJobs.resumedRun(flow, record, compiled.principal), compiled, principal))

  /** Check that `principal` may resume or cancel a run of a project (see [[authorizeTrigger]]) */
  def authorizeTrigger(record: FlowRunRecord, principal: Principal): Unit = record
    .project
    .foreach(authorizeTrigger(_, principal))

  /**
    * Check that `principal` may start, resume, or cancel runs of a project: `trigger` on it
    * (implied by `deploy` and `ownership`), or an admin of the org that deployed it. Runs still
    * execute as the project's run-as principal
    */
  def authorizeTrigger(project: String, principal: Principal): Unit =
    if !isOrgAdminOf(project, principal) then
      authorizer.authorize(ProjectAccess(project, ProjectAction.Trigger, principal = principal))

  /**
    * Whether `principal` may see a project's runs and flows: any grant on the project (`usage`,
    * `trigger`, `deploy`, or `ownership`), an admin of the org that deployed it, or a server admin
    */
  def canSee(project: String, principal: Principal): Boolean =
    accessControl.isAdmin(principal) ||
      accessControl.check(principal, SecurableObject.project(project), Privilege.usage) ||
      isOrgAdminOf(project, principal)

  private def isOrgAdminOf(project: String, principal: Principal): Boolean =
    accessControl.isOrgAdmin(principal) &&
      principal.org.exists(org => projects.orgOf(project).exists(_.equalsIgnoreCase(org)))

  /** The projects with scheduled flows, and the names of those flows */
  def scheduledFlows: Map[String, List[String]] =
    import scala.jdk.CollectionConverters.*
    schedules.asScala.view.mapValues(_.scheduler.scheduledFlows.map(_.name)).toMap

  /** The body of a waiting run that a previous server process submitted */
  def bodyOf(spec: JobSpec): FlowJobs.Body = body(spec, CompiledOnce(() => compileFor(spec)))

  private def compileFor(spec: JobSpec): CompiledRevision = compile(spec.project.get, spec.revision)

  private def submit(
      runSpec: JobSpec,
      compiled: CompiledRevision,
      owner: Principal,
      queue: Option[String] = None
  ): JobInfo =
    val spec = runSpec.copy(project = Some(compiled.project), revision = Some(compiled.revision))
    val once = CompiledOnce(() => compileFor(spec), Some(compiled))
    val job  = jobs.submit(owner, spec, queue)(body(spec, once))
    once.dropIfWaiting(jobs, job)
    job

  private def body(spec: JobSpec, compiled: CompiledOnce[CompiledRevision]): FlowJobs.Body =
    (stages, options) =>
      // A dedicated store instance: the run outlives the call that started it
      Control.withResource(FlowRunStore.inFolder(runsFolder)) { runStore =>
        FlowJobs.execute(
          spec,
          () =>
            val c = compiled.get()
            (c.loaded, c.profile, c.principal)
          ,
          workEnv,
          runStore,
          taskQueue,
          options.copy(project = spec.project, revision = spec.revision),
          jobs.commands,
          stages
        )
      }

  /** Reload a project's schedules from its active revision, in the background */
  def reload(project: String): Unit =
    if !closed then
      reloader.submit(
        new Runnable:
          override def run(): Unit = reloadNow(project)
      )

  /** Reload a project's schedules from its active revision now */
  def reloadNow(project: String): Unit =
    val compiled =
      try
        Some(compile(project))
      catch
        case NonFatal(e) =>
          warn(s"Project ${project} is not scheduled: ${e.getMessage}")
          None
    compiled.foreach { c =>
      c.loaded
        .compileResult
        .failureReport
        .foreach((unit, e) =>
          warn(s"${project} revision ${c.revision}: ${unit.sourceFile.fileName}: ${e.getMessage}")
        )
    }
    val flows = compiled.toList.flatMap(c => scheduledFlowsOf(c))
    schedules.compute(
      project,
      (_, prev) =>
        Option(prev) match
          case Some(s) =>
            s.compiled.set(compiled)
            s.scheduler.reload(flows)
            s
          case None =>
            Scheduled(
              AtomicReference(compiled),
              FlowScheduler(flows, (flow, fireTime) => fire(project, flow.name.name, fireTime))
            )
    )
    info(
      s"Scheduled ${flows.size} flow(s) of ${project}${compiled
          .map(c => s" revision ${c.revision}")
          .getOrElse("")}"
    )

  end reloadNow

  private def scheduledFlowsOf(c: CompiledRevision): List[ScheduledFlow] = c
    .loaded
    .flows
    .flatMap { (_, f) =>
      val config = FlowScheduleConfig.fromFlow(f)
      config
        .cron
        .flatMap { expr =>
          try
            Some(ScheduledFlow(f, CronSchedule.parse(expr), config.zoneId))
          catch
            case NonFatal(e) =>
              warn(s"${c.project}: flow ${f.name.name} has an invalid schedule: ${e.getMessage}")
              None
        }
    }

  private[server] def fire(project: String, flowName: String, fireTime: ZonedDateTime): Unit =
    Option(schedules.get(project)).flatMap(_.compiled.get()) match
      case Some(c) =>
        authorizer.authorize(ProjectAccess(project, ProjectAction.Trigger))
        try
          val (_, flow) = c.find(flowName)
          // The project's run-as principal and its grants may have changed since the last run
          val owner = runAsOf(project, c.revision)
          val spec  = FlowJobs
            .newRun(flow, Nil, owner, runTime = Some(fireTime.toInstant))
            .copy(project = Some(project), revision = Some(c.revision))
          try
            jobs.submit(owner, spec)(body(spec, CompiledOnce(() => compileFor(spec))))
          catch
            case e: WvletLangException if e.statusCode == StatusCode.RESOURCE_EXHAUSTED =>
              warn(s"Skipping scheduled flow ${flowName} of ${project}: ${e.getMessage}")
              store.save(FlowJobs.endedRecord(spec, FlowRunRecord.STATE_SKIPPED))
        catch
          case NonFatal(e) =>
            warn(s"Scheduled flow ${flowName} of ${project} didn't start: ${e.getMessage}", e)
      case None =>
        warn(s"Skipping scheduled flow ${flowName} of ${project}: no compiled revision")

  private def tickLoop(): Unit =
    import scala.jdk.CollectionConverters.*
    while !closed do
      val delay = schedules.values.asScala.map(_.scheduler.tick()).minOption.getOrElse(1000L)
      try
        Thread.sleep(delay.min(1000L).max(50L))
      catch
        case _: InterruptedException =>
          ()

end ProjectFlowRuns

object ProjectFlowRuns:
  /** The run store folder under the projects folder; hidden, so it is never a project name */
  val RunsFolder: String = ".runs"

  /** The L-Store folder of a project's in-process engine tables */
  val LStoreFolder: String = "lstore"

  /** Reports an error of the caller's request as such, instead of as a server error */
  private[server] def invalidRequestOnError[A](body: => A): A =
    try
      body
    catch
      case e: WvletLangException =>
        throw ServiceStatus.INVALID_REQUEST_U1.newException(e.getMessage, e)

/** A compiled revision of a deployed project, with the profile and the principal its runs use */
case class CompiledRevision(
    project: String,
    revision: Int,
    loaded: LoadedFlows,
    profile: Profile,
    principal: Principal = Principal.admin
):
  def find(flowName: String) = loaded.find(flowName)

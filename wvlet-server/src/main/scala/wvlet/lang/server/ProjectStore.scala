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

import wvlet.lang.access.Principal
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.lang.compiler.ProjectManifest
import wvlet.lang.compiler.WvletProject
import wvlet.lang.server.job.MachineCommands
import wvlet.uni.http.ServiceException
import wvlet.uni.http.ServiceStatus
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.uni.log.LogSupport
import wvlet.uni.util.Base64
import wvlet.lang.engine.expr.Encoding
import wvlet.uni.util.ULID
import wvlet.uni.weaver.Weaver

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * A stored revision's `revision.json`
  *
  * @param manifest
  *   The text of the revision's `wvlet.json`
  * @param org
  *   The org of the principal that deployed it, which the project's runs belong to. Absent for
  *   revisions deployed by a principal without an org, and by older servers
  */
case class StoredRevision(
    project: String,
    revision: Int,
    createdAtMillis: Long,
    manifest: String,
    files: List[DeployFile],
    gitCommit: Option[String] = None,
    deployer: Option[String] = None,
    message: Option[String] = None,
    runAs: Option[String] = None,
    org: Option[String] = None
):
  def totalBytes: Long = files.map(_.size).sum

/** A project's `active.json` */
case class ActiveRevision(revision: Int, activatedAtMillis: Long)

/**
  * Limits of one deploy
  *
  * @param maxFileBytes
  *   The largest source file
  * @param maxRevisionBytes
  *   The largest revision, all files together
  * @param maxFiles
  *   The most source files in a revision
  * @param maxOpenDeploys
  *   The most deploys started and not finished at once, across projects
  * @param deployTtlMillis
  *   How long a started deploy may stay unfinished before it is dropped
  */
case class ProjectStoreLimits(
    maxFileBytes: Long = 8L * 1024 * 1024,
    maxRevisionBytes: Long = 64L * 1024 * 1024,
    maxFiles: Int = 10_000,
    maxOpenDeploys: Int = 16,
    deployTtlMillis: Long = 60L * 60 * 1000
):
  def withMaxFileBytes(n: Long): ProjectStoreLimits         = copy(maxFileBytes = n)
  def withMaxRevisionBytes(n: Long): ProjectStoreLimits     = copy(maxRevisionBytes = n)
  def withMaxFiles(n: Int): ProjectStoreLimits              = copy(maxFiles = n)
  def withMaxOpenDeploys(n: Int): ProjectStoreLimits        = copy(maxOpenDeploys = n)
  def withDeployTtlMillis(millis: Long): ProjectStoreLimits = copy(deployTtlMillis = millis)

/**
  * Deployed projects under a folder: `<dir>/<project>/revisions/<n>/` holds a revision's files and
  * `revision.json`, and `<dir>/<project>/active.json` names the active revision. A deploy stages
  * its files under `<dir>/.staging/<deployId>/` and becomes a revision by one folder move, so a
  * crash never leaves a partial revision. Revisions are never changed or deleted. Every call asks
  * the [[ProjectAuthorizer]] first
  *
  * @param authorizeCommands
  *   fails unless the principal may deploy commands (`sh"..."` stages) for these machines, where
  *   None stands for all of them
  */
class ProjectStore(
    val dir: String,
    authorizer: ProjectAuthorizer = ProjectAuthorizer.allowAll,
    limits: ProjectStoreLimits = ProjectStoreLimits(),
    nowMillis: () => Long = () => System.currentTimeMillis(),
    authorizeCommands: (Principal, Set[Option[String]]) => Unit = (_, _) => ()
) extends LogSupport:
  import ProjectStore.*

  private case class OpenDeploy(
      id: String,
      project: String,
      request: DeployStartRequest,
      principal: Principal,
      deployer: Option[String],
      runAs: Option[String],
      files: Map[String, DeployFile],
      received: mutable.Map[String, Long],
      startedAtMillis: Long
  ):
    def stagingDir: IOPath = IOPath.of(dir, StagingFolder, id)

  private val openDeploys = mutable.Map.empty[String, OpenDeploy]

  @volatile
  private var activationListeners: List[String => Unit] = Nil

  /**
    * Call `listener` with the project's name whenever a revision of it becomes active (a deploy or
    * a rollback). It runs inside the store's lock, so it must hand off any slow work
    */
  def onActivate(listener: String => Unit): Unit = synchronized {
    activationListeners = activationListeners :+ listener
  }

  // Staged files of deploys from before a restart can never be finished
  FileSystem.deleteRecursively(IOPath.of(dir, StagingFolder))

  private def projectDir(project: String): IOPath   = IOPath.of(dir, project)
  private def revisionsDir(project: String): IOPath = IOPath.of(dir, project, "revisions")
  private def activePath(project: String): IOPath   = IOPath.of(dir, project, "active.json")

  /**
    * Begin a deploy as `principal`. Its chunks and finish must come from the same principal. The
    * recorded deployer is the principal's user, or the client-reported one for the static-token
    * admin
    */
  def startDeploy(
      request: DeployStartRequest,
      principal: Principal = Principal.admin
  ): DeployStartResponse = synchronized {
    expireOpenDeploys()
    val manifest = parseManifest(request.manifest)
    val project  = manifest
      .name
      .getOrElse(invalid(s"${WvletProject.ManifestFileName} must set a name to deploy"))
    val deployer =
      if principal == Principal.admin then
        request.deployer
      else
        Some(principal.user)
    authorizeDeploy(project, manifest.runAs, principal, deployer, activate = false)
    if openDeploys.size >= limits.maxOpenDeploys then
      throw ServiceStatus
        .RESOURCE_EXHAUSTED_R0
        .newException(s"Too many unfinished deploys (${limits.maxOpenDeploys}); retry later")
    if request.files.size > limits.maxFiles then
      invalid(s"A revision may hold at most ${limits.maxFiles} files, got ${request.files.size}")
    val files = request.files.map(f => f.path -> f).toMap
    if files.size != request.files.size then
      invalid("The file list names a path more than once")
    request.files.foreach(validateFile)
    val total = request.files.map(_.size).sum
    if total > limits.maxRevisionBytes then
      invalid(s"A revision may hold at most ${limits.maxRevisionBytes} bytes, got ${total}")
    val id     = ULID.newULIDString
    val deploy = OpenDeploy(
      id,
      project,
      request,
      principal,
      deployer,
      manifest.runAs,
      files,
      mutable.Map.from(request.files.map(_.path -> 0L)),
      nowMillis()
    )
    FileSystem.createDirectory(deploy.stagingDir)
    openDeploys += id -> deploy
    DeployStartResponse(id, project)
  }

  def uploadChunk(
      request: DeployChunkRequest,
      principal: Principal = Principal.admin
  ): DeployChunkResponse = synchronized {
    val deploy = openDeploy(request.deployId, principal)
    val file   = deploy
      .files
      .getOrElse(request.path, invalid(s"${request.path} is not in the deploy's file list"))
    val received = deploy.received(request.path)
    if request.offset != received then
      invalid(s"Expected ${request.path} at offset ${received}, got ${request.offset}")
    val bytes =
      try
        Base64.decode(request.data)
      catch
        case _: Exception =>
          invalid(s"The data of ${request.path} is not base64")
    if bytes.length > MaxChunkBytes then
      invalid(s"A chunk may hold at most ${MaxChunkBytes} bytes, got ${bytes.length}")
    if received + bytes.length > file.size then
      invalid(s"${request.path} is larger than its declared ${file.size} bytes")
    FileSystem.writeBytes(stagedFile(deploy, request.path), bytes, WriteMode.Append)
    deploy.received(request.path) = received + bytes.length
    DeployChunkResponse(request.path, received + bytes.length)
  }

  def finishDeploy(
      request: DeployFinishRequest,
      principal: Principal = Principal.admin
  ): ProjectRevisionInfo = synchronized {
    val deploy             = openDeploy(request.deployId, principal)
    val isNew              = latestRevision(deploy.project).isEmpty
    val (revision, stored) =
      try
        deploy
          .files
          .values
          .foreach { f =>
            val path = stagedFile(deploy, f.path)
            if !FileSystem.exists(path) then
              // An empty file gets no chunk
              FileSystem.writeBytes(path, Array.emptyByteArray, WriteMode.Create)
            val bytes = FileSystem.readBytes(path)
            if bytes.length != f.size then
              invalid(s"${f.path} has ${bytes.length} of its ${f.size} bytes")
            if Encoding.sha256(bytes) != f.sha256.toLowerCase then
              invalid(s"The SHA-256 of ${f.path} does not match")
          }
        // Asked again: grants may have changed since the deploy started
        authorizeDeploy(deploy.project, deploy.runAs, principal, deploy.deployer, request.activate)
        authorizeCommands(
          principal,
          deploy
            .files
            .keySet
            .filter(_.endsWith(".wv"))
            .flatMap(f => MachineCommands.machinesOf(FileSystem.readString(stagedFile(deploy, f))))
        )
        val revision = latestRevision(deploy.project).getOrElse(0) + 1
        val stored   = StoredRevision(
          project = deploy.project,
          revision = revision,
          createdAtMillis = nowMillis(),
          manifest = deploy.request.manifest,
          files = deploy.request.files.sortBy(_.path),
          gitCommit = deploy.request.gitCommit,
          deployer = deploy.deployer,
          message = deploy.request.message,
          runAs = deploy.runAs,
          org = principal.org
        )
        FileSystem.writeString(
          deploy.stagingDir.resolve(WvletProject.ManifestFileName),
          deploy.request.manifest,
          WriteMode.Create
        )
        FileSystem.writeString(
          deploy.stagingDir.resolve(RevisionFileName),
          revisionWeaver.toJson(stored),
          WriteMode.Create
        )
        // Before the revision is stored: a project stored without an owner couldn't be deployed again
        if isNew then
          authorizer.projectCreated(deploy.project, principal)
        FileSystem.createDirectory(revisionsDir(deploy.project))
        FileSystem.move(deploy.stagingDir, revisionsDir(deploy.project).resolve(revision.toString))
        (revision, stored)
      catch
        case e: Throwable =>
          FileSystem.deleteRecursively(deploy.stagingDir)
          throw e
      finally
        openDeploys -= deploy.id
    info(
      s"Stored ${deploy.project} revision ${revision} (${stored.files.size} files" +
        s"${stored.gitCommit.map(c => s", commit ${c}").getOrElse("")})"
    )
    if request.activate then
      setActive(deploy.project, revision)
    toInfo(stored, activeRevision(deploy.project))
  }

  def listProjects(principal: Principal = Principal.admin): List[ProjectInfo] = synchronized {
    projectNames.flatMap { project =>
      latestRevision(project)
        .filter(_ => canRead(project, principal))
        .map { latest =>
          val active = activeRevision(project)
          val shown  = readRevision(project, active.map(_.revision).getOrElse(latest))
          ProjectInfo(
            name = project,
            activeRevision = active.map(_.revision),
            latestRevision = latest,
            runAs = shown.runAs,
            updatedAtMillis = active.map(_.activatedAtMillis).getOrElse(shown.createdAtMillis)
          )
        }
    }
  }

  private def canRead(project: String, principal: Principal): Boolean =
    try
      authorizer.authorize(ProjectAccess(project, ProjectAction.Read, principal = principal))
      true
    catch
      case e: ServiceException if e.status == ServiceStatus.PERMISSION_DENIED_U14 =>
        false

  def listRevisions(
      project: String,
      principal: Principal = Principal.admin
  ): List[ProjectRevisionInfo] = synchronized {
    validateName(project)
    authorizer.authorize(ProjectAccess(project, ProjectAction.Read, principal = principal))
    val active = activeRevision(project)
    val all    = revisionNumbers(project)
    if all.isEmpty then
      notFound(project)
    all.sorted(using Ordering[Int].reverse).map(n => toInfo(readRevision(project, n), active))
  }

  def activateRevision(
      project: String,
      revision: Int,
      principal: Principal = Principal.admin
  ): ProjectRevisionInfo = synchronized {
    validateName(project)
    authorizer.authorize(ProjectAccess(project, ProjectAction.Activate, principal = principal))
    if !revisionNumbers(project).contains(revision) then
      throw ServiceStatus
        .NOT_FOUND_U5
        .newException(s"Project '${project}' has no revision ${revision}")
    authorizeRunAsOf(project, revision, principal)
    setActive(project, revision)
    toInfo(readRevision(project, revision), activeRevision(project))
  }

  /**
    * Check that `principal` may run a stored revision as its `runAs`: when the active revision has
    * another one, they must be allowed to change it
    */
  def authorizeRunAsOf(project: String, revision: Int, principal: Principal): Unit =
    val runAs = readRevision(project, revision).runAs
    if runAs != activeRunAs(project) then
      authorizer.authorize(
        ProjectAccess(project, ProjectAction.ChangeRunAs, runAs = runAs, principal = principal)
      )

  /** Every project with an active revision, by name */
  def activeProjects: List[(String, Int)] = synchronized {
    projectNames.flatMap(p => activeRevision(p).map(a => p -> a.revision))
  }

  /** The active revision of a project, if any */
  def activeRevision(project: String): Option[ActiveRevision] =
    val path = activePath(project)
    if FileSystem.exists(path) then
      Some(activeWeaver.fromJson(FileSystem.readString(path)))
    else
      None

  /**
    * The org of the principal that deployed a project's active revision, else its latest one. None
    * for an unknown project, or one deployed without an org
    */
  def orgOf(project: String): Option[String] = synchronized {
    if !WvletProject.isValidName(project) then
      None
    else
      activeRevision(project)
        .map(_.revision)
        .orElse(latestRevision(project))
        .flatMap(rev => readRevision(project, rev).org)
  }

  /** The stored `revision.json` of a project's revision */
  def readRevision(project: String, revision: Int): StoredRevision = revisionWeaver.fromJson(
    FileSystem.readString(
      revisionsDir(project).resolve(revision.toString).resolve(RevisionFileName)
    )
  )

  /** The folder holding a revision's `wvlet.json` and source files */
  def revisionFolder(project: String, revision: Int): IOPath = revisionsDir(project).resolve(
    revision.toString
  )

  private def authorizeDeploy(
      project: String,
      runAs: Option[String],
      principal: Principal,
      deployer: Option[String],
      activate: Boolean
  ): Unit =
    val exists = latestRevision(project).isDefined
    val action =
      if exists then
        ProjectAction.Deploy
      else
        ProjectAction.Create
    authorizer.authorize(ProjectAccess(project, action, deployer, principal = principal))
    if activate && runAs != activeRunAs(project) then
      authorizer.authorize(
        ProjectAccess(project, ProjectAction.ChangeRunAs, deployer, runAs, principal, !exists)
      )

  private def activeRunAs(project: String): Option[String] = activeRevision(project).flatMap(a =>
    readRevision(project, a.revision).runAs
  )

  private def setActive(project: String, revision: Int): Unit =
    val tmp = projectDir(project).resolve(s".active-${ULID.newULIDString}.json")
    FileSystem.writeString(
      tmp,
      activeWeaver.toJson(ActiveRevision(revision, nowMillis())),
      WriteMode.CreateNew
    )
    FileSystem.atomicReplace(tmp, activePath(project))
    info(s"Activated ${project} revision ${revision}")
    activationListeners.foreach { listener =>
      try
        listener(project)
      catch
        case NonFatal(e) =>
          warn(s"Activation listener of ${project} failed: ${e.getMessage}")
    }

  private def projectNames: List[String] =
    if FileSystem.isDirectory(dir) then
      FileSystem
        .list(IOPath.parse(dir))
        .map(_.fileName)
        .filter(n => WvletProject.isValidName(n))
        .sorted
        .toList
    else
      Nil

  private def revisionNumbers(project: String): List[Int] =
    val d = revisionsDir(project)
    if FileSystem.isDirectory(d) then
      FileSystem.list(d).flatMap(_.fileName.toIntOption).toList
    else
      Nil

  private def latestRevision(project: String): Option[Int] = revisionNumbers(project).maxOption

  private def toInfo(r: StoredRevision, active: Option[ActiveRevision]): ProjectRevisionInfo =
    ProjectRevisionInfo(
      project = r.project,
      revision = r.revision,
      createdAtMillis = r.createdAtMillis,
      gitCommit = r.gitCommit,
      deployer = r.deployer,
      message = r.message,
      runAs = r.runAs,
      fileCount = r.files.size,
      totalBytes = r.totalBytes,
      active = active.exists(_.revision == r.revision)
    )

  // Another principal's deploy is reported as not found
  private def openDeploy(id: String, principal: Principal): OpenDeploy =
    expireOpenDeploys()
    openDeploys
      .get(id)
      .filter(_.principal == principal)
      .getOrElse(
        throw ServiceStatus
          .NOT_FOUND_U5
          .newException(s"Deploy '${id}' is not found; it may have expired. Start a new deploy")
      )

  private def expireOpenDeploys(): Unit =
    val now     = nowMillis()
    val expired = openDeploys.values.filter(d => now - d.startedAtMillis > limits.deployTtlMillis)
    expired.foreach { d =>
      warn(s"Dropping the unfinished deploy ${d.id} of ${d.project}")
      openDeploys -= d.id
      FileSystem.deleteRecursively(d.stagingDir)
    }

  private def stagedFile(deploy: OpenDeploy, path: String): IOPath =
    path.split('/').foldLeft(deploy.stagingDir)(_.resolve(_))

  private def validateFile(f: DeployFile): Unit =
    validatePath(f.path)
    if f.size < 0 then
      invalid(s"${f.path} has a negative size")
    if f.size > limits.maxFileBytes then
      invalid(s"${f.path} is larger than ${limits.maxFileBytes} bytes")
    if !Sha256Pattern.matches(f.sha256.toLowerCase) then
      invalid(s"The SHA-256 of ${f.path} must be 64 hex digits")

  private def parseManifest(text: String): ProjectManifest =
    try
      WvletProject.parseManifest(text, WvletProject.ManifestFileName)
    catch
      case e: WvletLangException =>
        invalid(e.getMessage)

  private def validateName(project: String): Unit =
    if !WvletProject.isValidName(project) then
      invalid(s"Invalid project name '${project}'")

  private def notFound(project: String): Nothing =
    throw ServiceStatus.NOT_FOUND_U5.newException(s"Project '${project}' is not found")

end ProjectStore

object ProjectStore:
  /** The name of a revision's metadata file */
  val RevisionFileName: String = "revision.json"

  private val StagingFolder  = ".staging"
  private val Sha256Pattern  = "[0-9a-f]{64}".r
  private val revisionWeaver = Weaver.of[StoredRevision]
  private val activeWeaver   = Weaver.of[ActiveRevision]

  /**
    * Check that a deployed file's path is relative to the project root, uses `/`, has no `.` or
    * `..` segment, hidden folder, `spec/`, or `target/` folder, and names a `.wv` or `.sql` file
    */
  def validatePath(path: String): Unit =
    val segments = path.split('/').toList
    if path.isEmpty || path.startsWith("/") || path.contains('\\') || path.contains(':') then
      invalid(s"${path} must be a relative path with / separators")
    if segments.exists(s => s.isEmpty || s.startsWith(".")) then
      invalid(s"${path} must not contain empty, hidden, . or .. segments")
    if segments.init.exists(wvlet.lang.compiler.SourceIO.ignoredFolders.contains) then
      invalid(s"${path} is in a folder that is not deployed (spec/, target/)")
    if !(path.endsWith(".wv") || path.endsWith(".sql")) then
      invalid(s"${path} is not a .wv or .sql file")

  private def invalid(msg: String): Nothing =
    throw ServiceStatus.INVALID_REQUEST_U1.newException(msg)

end ProjectStore

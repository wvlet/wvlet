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
import wvlet.lang.api.v1.flow.FlowApi.FlowRunActionResult
import wvlet.lang.api.v1.flow.FlowApi.FlowStartRequest
import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.project.ProjectApi.*
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WvletProject
import wvlet.lang.engine.expr.Encoding
import wvlet.lang.skill.SkillEnv
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IO
import wvlet.uni.io.IOPath
import wvlet.uni.io.ProcessConfig
import wvlet.uni.log.LogSupport
import wvlet.uni.util.Base64

import scala.util.Try

/**
  * Who and what a deploy records
  *
  * @param gitCommit
  *   The Git commit of the files
  * @param deployer
  *   Who deploys, as reported to the server
  * @param message
  *   A note kept with the revision
  * @param activate
  *   Make the new revision active
  */
case class DeployOptions(
    gitCommit: Option[String] = None,
    deployer: Option[String] = None,
    message: Option[String] = None,
    activate: Boolean = true
):
  def withGitCommit(commit: String): DeployOptions   = copy(gitCommit = Some(commit))
  def noGitCommit(): DeployOptions                   = copy(gitCommit = None)
  def withDeployer(deployer: String): DeployOptions  = copy(deployer = Some(deployer))
  def noDeployer(): DeployOptions                    = copy(deployer = None)
  def withMessage(message: String): DeployOptions    = copy(message = Some(message))
  def noMessage(): DeployOptions                     = copy(message = None)
  def withActivate(activate: Boolean): DeployOptions = copy(activate = activate)

/** A deployed file, read from the project folder */
case class ProjectFile(path: String, content: Array[Byte]):
  def sha256: String = Encoding.sha256(content)

/**
  * Deploys projects to a wvlet server and reads their revisions. Built on uni's sync HTTP client,
  * so `wvlet server deploy` runs from the JVM, Native, and npm CLIs alike
  */
class ProjectClient(baseUri: String, token: Option[String] = None)
    extends AutoCloseable
    with LogSupport:
  private val rpc = WvletServerClient.newRPCClient(baseUri, token)

  override def close(): Unit = rpc.close()

  /**
    * Upload the project's `wvlet.json` and source files as its next revision. The manifest must
    * name the project
    */
  def deploy(project: WvletProject, options: DeployOptions = DeployOptions()): ProjectRevisionInfo =
    val manifest = ProjectClient.manifestText(project)
    val files    = ProjectClient.listFiles(project.root)
    val api      = rpc.ProjectApi
    val started  = api.startDeploy(
      DeployStartRequest(
        manifest = manifest,
        files = files.map(f => DeployFile(f.path, f.content.length.toLong, f.sha256)),
        gitCommit = options.gitCommit,
        deployer = options.deployer,
        message = options.message
      )
    )
    files.foreach { f =>
      f.content
        .grouped(ProjectApi.MaxChunkBytes)
        .foldLeft(0L) { (offset, chunk) =>
          api.uploadChunk(
            DeployChunkRequest(started.deployId, f.path, offset, Base64.encode(chunk))
          )
          offset + chunk.length
        }
    }
    api.finishDeploy(DeployFinishRequest(started.deployId, activate = options.activate))

  end deploy

  def listProjects: List[ProjectInfo] = rpc.ProjectApi.listProjects

  def listRevisions(project: String): List[ProjectRevisionInfo] = rpc
    .ProjectApi
    .listRevisions(ProjectRequest(project))

  def activate(project: String, revision: Int): ProjectRevisionInfo = rpc
    .ProjectApi
    .activateRevision(ActivateRevisionRequest(project, revision))

  /**
    * Start a run of a flow (a name or a flow call like `F(segment = 'a')`) of the project's active
    * revision on the server
    */
  def startRun(project: String, flow: String): FlowRunActionResult = rpc
    .FlowApi
    .startRun(FlowStartRequest(flow, Some(project)))

end ProjectClient

object ProjectClient:

  /** The text of the project's `wvlet.json`, which must name the project */
  def manifestText(project: WvletProject): String =
    val path = WvletProject.manifestPathOf(project.root)
    project.manifest match
      case Some(m) if m.name.isDefined =>
        IO.readString(path)
      case Some(_) =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Set a name in ${path} to deploy")
      case None =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"No ${WvletProject.ManifestFileName} found in ${project.root} or above; " +
              s"add one with a name to deploy"
          )

  /**
    * The source files a deploy uploads: every `.wv` and `.sql` file under the root, skipping
    * `spec/`, `target/`, `node_modules`, nested projects, hidden folders, and hidden files, with
    * paths relative to the root
    */
  def listFiles(root: String): List[ProjectFile] =
    val prefix =
      if root == "." then
        ""
      else
        s"${root.stripSuffix("/")}/"
    SourceIO
      .listSourceFilesRecursively(root)
      .filterNot(_.name.startsWith("."))
      .map { f =>
        val rel = f.path.stripPrefix(prefix).stripPrefix("./").replace('\\', '/')
        ProjectFile(rel, FileSystem.readBytes(IOPath.parse(f.path)))
      }
      .sortBy(_.path)
      .toList

  /**
    * The commit to record: the CI's commit variable, else `git rev-parse HEAD` in the root, else
    * none
    */
  def detectGitCommit(root: String): Option[String] = SkillEnv
    .get("GITHUB_SHA")
    .orElse(SkillEnv.get("CI_COMMIT_SHA"))
    .orElse(
      Try(IO.run(Seq("git", "-C", root, "rev-parse", "HEAD"), ProcessConfig()))
        .toOption
        .filter(_.isSuccess)
        .map(_.stdout.trim)
        .filter(_.nonEmpty)
    )

  /** The deployer to report: the CI's actor, else the local user */
  def detectDeployer: Option[String] =
    Seq("GITHUB_ACTOR", "GITLAB_USER_LOGIN", "USER", "USERNAME").flatMap(SkillEnv.get).headOption

end ProjectClient

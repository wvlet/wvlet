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
package wvlet.lang.api.v1.project

import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

/**
  * Projects deployed to a wvlet server. A deploy uploads a project's `wvlet.json` and source files
  * as a new numbered revision and activates it; activating an older revision rolls back. A deploy
  * takes three calls ([[startDeploy]], [[uploadChunk]] per file part, [[finishDeploy]]) so no
  * request exceeds the server's body size limit
  */
trait ProjectApi:
  import ProjectApi.*

  /** Begin a deploy: validates the manifest and the file list, and returns the deploy id */
  def startDeploy(request: DeployStartRequest, attributes: RequestAttributes): DeployStartResponse

  /** Upload a part of one file of a started deploy, at the given byte offset */
  def uploadChunk(request: DeployChunkRequest, attributes: RequestAttributes): DeployChunkResponse

  /**
    * Verify every file's size and SHA-256, store the files as the project's next revision, and
    * activate it unless `activate` is false
    */
  def finishDeploy(request: DeployFinishRequest, attributes: RequestAttributes): ProjectRevisionInfo

  /** The deployed projects, by name */
  def listProjects(attributes: RequestAttributes): List[ProjectInfo]

  /** A project's revisions, newest first */
  def listRevisions(
      request: ProjectRequest,
      attributes: RequestAttributes
  ): List[ProjectRevisionInfo]

  /** Make a stored revision the active one, e.g. to roll back to an older revision */
  def activateRevision(
      request: ActivateRevisionRequest,
      attributes: RequestAttributes
  ): ProjectRevisionInfo

end ProjectApi

object ProjectApi extends RxRouterProvider:
  override def router = RxRouter.of[ProjectApi]

  /** The largest raw (decoded) part of a file in one [[uploadChunk]] call */
  val MaxChunkBytes: Int = 32 * 1024

  /**
    * A file of a deploy
    *
    * @param path
    *   The path relative to the project root, with `/` separators
    * @param size
    *   The size in bytes
    * @param sha256
    *   The lowercase hex SHA-256 of the content
    */
  case class DeployFile(path: String, size: Long, sha256: String)

  /**
    * @param manifest
    *   The text of the project's `wvlet.json`; its `name` names the project
    * @param files
    *   The project's source files, excluding `wvlet.json`
    * @param gitCommit
    *   The Git commit the files come from, if known
    * @param deployer
    *   Who deploys, as the client reports it. The server records the signed-in user instead, and
    *   this only for the admin of its static token
    * @param message
    *   A note recorded with the revision
    */
  case class DeployStartRequest(
      manifest: String,
      files: List[DeployFile],
      gitCommit: Option[String] = None,
      deployer: Option[String] = None,
      message: Option[String] = None
  )

  case class DeployStartResponse(deployId: String, project: String)

  /**
    * @param data
    *   The bytes at `offset`, base64-encoded; at most [[MaxChunkBytes]] when decoded
    */
  case class DeployChunkRequest(deployId: String, path: String, offset: Long, data: String)

  /** @param received The bytes of the file received so far */
  case class DeployChunkResponse(path: String, received: Long)

  case class DeployFinishRequest(deployId: String, activate: Boolean = true)

  case class ProjectRequest(project: String)

  case class ActivateRevisionRequest(project: String, revision: Int)

  /**
    * @param activeRevision
    *   The active revision, if any
    * @param latestRevision
    *   The newest stored revision
    */
  case class ProjectInfo(
      name: String,
      activeRevision: Option[Int],
      latestRevision: Int,
      runAs: Option[String] = None,
      updatedAtMillis: Long
  )

  /**
    * A stored revision of a project
    *
    * @param deployer
    *   Who deployed it: the signed-in user, or what the client reported for the static token
    * @param fileCount
    *   The source files, excluding `wvlet.json`
    */
  case class ProjectRevisionInfo(
      project: String,
      revision: Int,
      createdAtMillis: Long,
      gitCommit: Option[String] = None,
      deployer: Option[String] = None,
      message: Option[String] = None,
      runAs: Option[String] = None,
      fileCount: Int = 0,
      totalBytes: Long = 0,
      active: Boolean = false
  )

end ProjectApi

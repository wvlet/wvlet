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

/** What a project call does, as the authorizer sees it */
enum ProjectAction:
  /** The first deploy of a project name */
  case Create

  /** A new revision of an existing project */
  case Deploy

  /** Make a revision with a different `runAs` active (deploy, rollback, or a first deploy) */
  case ChangeRunAs

  /** Make a stored revision active (rollback) */
  case Activate

  /** List projects or revisions */
  case Read

  /** Start, resume, or cancel a run of the project's flows, by a caller or a schedule */
  case Trigger

/**
  * One authorization question of a project call
  *
  * @param deployer
  *   Who asks, as the client reports it (until requests carry an authenticated principal)
  * @param runAs
  *   For [[ProjectAction.ChangeRunAs]], the `runAs` of the revision becoming active
  */
case class ProjectAccess(
    project: String,
    action: ProjectAction,
    deployer: Option[String] = None,
    runAs: Option[String] = None
)

/**
  * The call point of project grants: every [[ProjectApiImpl]] call asks it before reading or
  * storing anything, and every run of a project's flow asks for [[ProjectAction.Trigger]]. An
  * implementation throws a PERMISSION_DENIED `ServiceException` to deny
  */
trait ProjectAuthorizer:
  def authorize(access: ProjectAccess): Unit

object ProjectAuthorizer:
  /** Allows every call: the server has no grants yet */
  val allowAll: ProjectAuthorizer = (_: ProjectAccess) => ()

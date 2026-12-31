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
import wvlet.uni.http.ServiceStatus
import wvlet.uni.log.LogSupport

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
  *   The recorded deployer: the principal's user, or the client-reported name for the static-token
  *   admin
  * @param runAs
  *   For [[ProjectAction.ChangeRunAs]], the `runAs` of the revision becoming active
  * @param principal
  *   Who asks: the request's principal, or the admin for the server's own calls
  * @param isNewProject
  *   Whether the call creates the project, whose creator is not its owner yet
  */
case class ProjectAccess(
    project: String,
    action: ProjectAction,
    deployer: Option[String] = None,
    runAs: Option[String] = None,
    principal: Principal = Principal.admin,
    isNewProject: Boolean = false
)

/**
  * The call point of project grants: every [[ProjectApiImpl]] call asks it before reading or
  * storing anything, and every run of a project's flow asks for [[ProjectAction.Trigger]], except a
  * call by an admin of the org that deployed the project ([[ProjectFlowRuns.authorizeTrigger]]). An
  * implementation throws a PERMISSION_DENIED `ServiceException` to deny
  */
trait ProjectAuthorizer:
  def authorize(access: ProjectAccess): Unit

  /**
    * Called before the first revision of a project is stored, with the principal that deploys it.
    * Returns what takes the effect back, for when it could not be stored
    */
  def projectCreated(project: String, principal: Principal): () => Unit = () => ()

object ProjectAuthorizer:
  /** Allows every call: the server has no access policy */
  val allowAll: ProjectAuthorizer = (_: ProjectAccess) => ()

  /** The authorizer of a server's access policy; `allowAll` without one */
  def of(
      access: AccessControl,
      orgsOf: String => Set[Option[String]] = _ => Set.empty
  ): ProjectAuthorizer =
    if access.isAllowAll then
      allowAll
    else
      GrantProjectAuthorizer(access, orgsOf)

/**
  * Project calls checked against grants on the project and its org:
  *   - `Create` needs `create` on the caller's org, and the creator then owns the project
  *   - `Deploy` and `Activate` need `deploy`; `Trigger` needs `trigger` (implied by `deploy`)
  *   - `Read` needs any grant on the project
  *   - `ChangeRunAs` needs `ownership`, and a `runAs` other than the caller needs a server admin or
  *     an admin of the caller's org, who can name only users known to be in that org
  *
  * @param orgsOf
  *   The orgs that the server's authenticators know a user to be in ([[Authenticator.orgsOf]])
  */
class GrantProjectAuthorizer(
    access: AccessControl,
    orgsOf: String => Set[Option[String]] = _ => Set.empty
) extends ProjectAuthorizer
    with LogSupport:

  // A user's grants apply whatever org a run is in, so one who is also in another org is refused
  private def isOnlyIn(user: String, org: Option[String]): Boolean =
    val administered = access
      .policySnapshot
      .toSeq
      .flatMap(_.orgAdmins)
      .collect {
        case (o, users) if users.contains(user) =>
          Some(o)
      }
    val known = orgsOf(user) ++ administered
    org.isDefined && known.nonEmpty && known.forall(_ == org)

  override def authorize(a: ProjectAccess): Unit =
    val p                                                      = a.principal
    val project                                                = SecurableObject.project(a.project)
    def need(obj: SecurableObject, privilege: Privilege): Unit =
      if !access.check(p, obj, privilege) then
        throw ServiceStatus
          .PERMISSION_DENIED_U14
          .newException(s"${p} has no ${privilege} privilege on ${obj}")
    if !access.isAdmin(p) then
      a.action match
        case ProjectAction.Create =>
          p.org match
            case Some(org) =>
              need(SecurableObject.org(org), Privilege.create)
            case None =>
              throw ServiceStatus
                .PERMISSION_DENIED_U14
                .newException(s"${p} belongs to no org, so it can't create projects")
        case ProjectAction.Deploy | ProjectAction.Activate =>
          need(project, Privilege.deploy)
        case ProjectAction.Trigger =>
          need(project, Privilege.trigger)
        case ProjectAction.Read =>
          need(project, Privilege.usage)
        case ProjectAction.ChangeRunAs =>
          // The creator of a new project is granted ownership once it is stored
          if !a.isNewProject then
            need(project, Privilege.ownership)
          a.runAs
            .filterNot(_ == p.user)
            .foreach { runAs =>
              if !access.isOrgAdmin(p) then
                throw ServiceStatus
                  .PERMISSION_DENIED_U14
                  .newException(
                    s"${p} may not run ${a.project} as ${runAs}: only an admin of the org or " +
                      "the server sets another user's identity"
                  )
              // An org admin can't hand a project a server admin's identity
              if access.isAdmin(Principal(runAs)) then
                throw ServiceStatus
                  .PERMISSION_DENIED_U14
                  .newException(s"Only a server admin may run ${a.project} as ${runAs}")
              if !isOnlyIn(runAs, p.org) then
                throw ServiceStatus
                  .PERMISSION_DENIED_U14
                  .newException(
                    s"Only a server admin may run ${a.project} as ${runAs}: nothing tells the " +
                      s"server that this user is only in the org of ${p}"
                  )
            }
      end match
    end if

  end authorize

  override def projectCreated(project: String, principal: Principal): () => Unit =
    val g = Grant(
      Privilege.ownership,
      SecurableObject.project(project),
      Grantee.User(principal.user)
    )
    if access.isAdmin(principal) then
      () => ()
    else
      val isKnown = access.listGrants(Some(g.obj)).contains(g)
      // Also a known one: the file that has it may lose it later
      access.grant(g)
      info(s"Granted ${g}")
      () =>
        if !isKnown then
          access.revoke(g)
          info(s"Revoked ${g}")

end GrantProjectAuthorizer

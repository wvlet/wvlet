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
package wvlet.lang.api.v1.access

import wvlet.lang.api.v1.project.ProjectApi.ProjectInfo
import wvlet.uni.http.RequestAttributes
import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

/**
  * Who the caller is, and the access policy and audit log as far as the caller may see them. Read
  * only: grants change through `grant` and `revoke` statements, so every change gets the same
  * ownership check and audit record as a typed statement.
  */
trait AccessApi:
  import AccessApi.*

  /** The caller as the server sees it */
  def whoAmI(attributes: RequestAttributes = RequestAttributes.empty): WhoAmI

  /**
    * The policy in the caller's scope: everything for a server admin; for others, the grants to
    * them and on objects they own, plus their org for an org admin
    */
  def getAccessOverview(attributes: RequestAttributes = RequestAttributes.empty): AccessOverview

  /**
    * Recent access decisions and grant changes, newest first: all for a server admin, the org's for
    * an org admin, the caller's own for others
    */
  def listAuditEvents(
      request: AuditEventListRequest,
      attributes: RequestAttributes = RequestAttributes.empty
  ): AuditEventList

end AccessApi

object AccessApi extends RxRouterProvider:
  override def router = RxRouter.of[AccessApi]

  /** The path of [[LoginConfig]], served by GET without authentication */
  val LoginConfigPath: String = "/v1/auth/login-config"

  /**
    * How clients sign in to a server: its OpenID Connect issuer and the public OAuth clients (no
    * secret) registered there. Holds no secrets, so it is served before sign-in
    *
    * @param clientId
    *   The client of browser sign-in (authorization code with PKCE)
    * @param cliClientId
    *   The client of `wvlet server login` (device authorization grant)
    */
  case class LoginConfig(
      issuer: String,
      clientId: Option[String] = None,
      cliClientId: Option[String] = None,
      scopes: List[String] = List("openid", "profile", "email", "offline_access")
  )

  /**
    * @param groups
    *   The caller's groups, from the token and the policy
    * @param accessControlled
    *   Whether the server checks statements against an access policy
    */
  case class WhoAmI(
      user: String,
      groups: List[String] = Nil,
      org: Option[String] = None,
      serverAdmin: Boolean = false,
      orgAdmin: Boolean = false,
      accessControlled: Boolean = false
  )

  /**
    * A grant, as `grant <privilege> on <objectKind> <objectName> to <granteeKind> <grantee>` names
    * it
    *
    * @param objectParts
    *   the parts of `objectName`, each of which may have dots. None from servers that don't send
    *   them
    */
  case class GrantInfo(
      privilege: String,
      objectKind: String,
      objectName: String,
      granteeKind: String,
      grantee: String,
      objectParts: Option[List[String]] = None
  )

  case class GroupInfo(name: String, members: List[String])

  case class OrgInfo(name: String, admins: List[String])

  /**
    * @param scope
    *   `server` (a server admin), `org` (an org admin), or `self`
    * @param projects
    *   Deployed projects the caller may read
    */
  case class AccessOverview(
      scope: String,
      admins: List[String] = Nil,
      orgs: List[OrgInfo] = Nil,
      groups: List[GroupInfo] = Nil,
      grants: List[GrantInfo] = Nil,
      projects: List[ProjectInfo] = Nil
  )

  /**
    * @param before
    *   Return events older than this sequence number (the last event of the previous page)
    * @param user
    *   Only events of this user
    * @param objectName
    *   Only events on this object or on objects inside it
    */
  case class AuditEventListRequest(
      limit: Int = 100,
      before: Option[Long] = None,
      user: Option[String] = None,
      objectName: Option[String] = None,
      deniedOnly: Boolean = false
  )

  /**
    * An access decision (`kind` = `decision`), a grant change (`grant`, `revoke`), or what happened
    * to an API token (`create_token`, `revoke_token`, and `use_token` for a refused use), whose id
    * is the object
    *
    * @param seq
    *   Increasing within the server's run
    * @param allowed
    *   For decisions: whether the privilege was allowed. Grant changes are always true
    * @param grantee
    *   For grant changes: `user alice`, `group analysts`, or `org acme`. For tokens: whom the token
    *   acts as
    * @param serverAdmin
    *   The user acted as a server admin, whose events org admins don't see
    */
  case class AuditEvent(
      seq: Long,
      timeMillis: Long,
      user: String,
      org: Option[String],
      kind: String,
      privilege: String,
      objectKind: String,
      objectName: String,
      allowed: Boolean,
      queryId: Option[String] = None,
      grantee: Option[String] = None,
      serverAdmin: Boolean = false
  )

  /** @param hasMore Older events remain in memory */
  case class AuditEventList(events: List[AuditEvent], hasMore: Boolean)

end AccessApi

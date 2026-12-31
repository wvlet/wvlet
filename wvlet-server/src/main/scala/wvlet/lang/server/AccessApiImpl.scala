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
import wvlet.lang.access.AccessPolicy
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.access.AccessApi.*
import wvlet.lang.server.auth.Authenticator
import wvlet.uni.http.RequestAttributes

/**
  * [[AccessApi]] over the server's access policy and audit log. Server admins see everything; org
  * admins see their org, its grants, and its events; other users see the grants to them and on
  * objects they own, and their own events.
  */
class AccessApiImpl(access: AccessControl, audit: AccessAuditLog, projects: ProjectStore)
    extends AccessApi:

  override def whoAmI(attributes: RequestAttributes): WhoAmI =
    val p = Authenticator.principalOf(attributes)
    WhoAmI(
      user = p.user,
      groups = groupsOf(p),
      org = p.org,
      serverAdmin = access.isAdmin(p),
      orgAdmin = access.isOrgAdmin(p),
      accessControlled = !access.isAllowAll
    )

  override def getAccessOverview(attributes: RequestAttributes): AccessOverview =
    val p      = Authenticator.principalOf(attributes)
    val policy = access.policySnapshot.getOrElse(AccessPolicy(grants = access.listGrants()))
    if access.isAdmin(p) then
      AccessOverview(
        scope = "server",
        admins = policy.admins.toList.sorted,
        orgs = orgsOf(policy, policy.orgAdmins.keySet ++ grantOrgs(policy.grants)),
        groups = policy
          .groups
          .toList
          .sortBy(_._1)
          .map((name, members) => GroupInfo(name, members.toList.sorted)),
        grants = policy.grants.map(toInfo).toList,
        projects = projects.listProjects(p)
      )
    else
      val mine       = access.granteesOf(p)
      val isOrgAdmin = access.isOrgAdmin(p)
      val orgGrantee = p.org.map(Grantee.Org(_))
      val visible    = policy
        .grants
        .filter { g =>
          mine.contains(g.grantee) || access.check(p, g.obj, Privilege.ownership) ||
          (isOrgAdmin && orgGrantee.contains(g.grantee))
        }
      AccessOverview(
        scope =
          if isOrgAdmin then
            "org"
          else
            "self"
        ,
        orgs =
          if isOrgAdmin then
            orgsOf(policy, p.org.toSet)
          else
            Nil
        ,
        // Group names only: members of other users are not the caller's to see
        groups = groupsOf(p).map(GroupInfo(_, Nil)),
        grants = visible.map(toInfo).toList,
        projects = projects.listProjects(p)
      )
    end if

  end getAccessOverview

  override def listAuditEvents(
      request: AuditEventListRequest,
      attributes: RequestAttributes
  ): AuditEventList =
    val p                              = Authenticator.principalOf(attributes)
    val visible: AuditEvent => Boolean =
      if access.isAdmin(p) then
        _ => true
      else if access.isOrgAdmin(p) then
        // Server admins acting in the org may touch other orgs' objects
        e =>
          e.org.isDefined && e.org == p.org && !e.serverAdmin &&
            !access.isAdmin(Principal(e.user, org = e.org))
      else
        // A server admin may have the same name
        e => e.user == p.user && e.org == p.org && !e.serverAdmin
    audit.list(request, visible)

  private def groupsOf(p: Principal): List[String] =
    access
      .granteesOf(p)
      .collect { case Grantee.Group(g) =>
        g
      }
      .toList
      .sorted

  private def grantOrgs(grants: Seq[Grant]): Set[String] =
    grants
      .collect { case Grant(_, _, Grantee.Org(o)) =>
        o
      }
      .toSet

  private def orgsOf(policy: AccessPolicy, names: Set[String]): List[OrgInfo] = names
    .toList
    .sorted
    .map(o => OrgInfo(o, policy.orgAdmins.getOrElse(o, Set.empty).toList.sorted))

  private def toInfo(g: Grant): GrantInfo = GrantInfo(
    privilege = g.privilege.toString,
    objectKind = g.obj.kind,
    objectName = g.obj.fullName,
    granteeKind = g.grantee.kind,
    grantee = g.grantee.granteeName,
    objectParts = Some(g.obj.nameParts)
  )

end AccessApiImpl

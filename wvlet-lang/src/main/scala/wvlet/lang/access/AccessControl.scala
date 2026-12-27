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
package wvlet.lang.access

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

/**
  * Decides what a principal may do, and stores the grants it decides from. The compiler asks it
  * once per (object, privilege) a statement touches; see [[AccessControl.allowAll]] for the default
  */
trait AccessControl:
  /**
    * Whether every check passes for every principal. The compiler skips the access check and
    * catalog filtering for such a policy, so plans stay exactly as without one
    */
  def isAllowAll: Boolean = false

  /**
    * The whole policy (admins, groups, org admins, and grants) for admin views, when this access
    * control keeps one; None for one that answers checks only
    */
  def policySnapshot: Option[AccessPolicy] = None

  /** Pick up changes made outside this process, e.g. an edited policy file. Called per compile */
  def refresh(): Unit = ()

  /** Whether the principal is a server admin, who passes every check */
  def isAdmin(principal: Principal): Boolean = principal.isAdmin

  /** Whether `principal` administers its org: it sees and cancels the org's queries */
  def isOrgAdmin(principal: Principal): Boolean = false

  /** Whether `principal` holds `privilege` on `obj`, through a grant on it or on its containers */
  def check(principal: Principal, obj: SecurableObject, privilege: Privilege): Boolean

  /**
    * Whether `principal` may see `obj`: it needs `usage` on the object and on each of its
    * containers. Objects it can't see are reported as not found
    */
  def isVisible(principal: Principal, obj: SecurableObject): Boolean = obj
    .selfAndAncestors
    .forall {
      // A table is visible when its schema is; reading it needs `read`
      case _: SecurableObject.Table =>
        true
      case o =>
        check(principal, o, Privilege.usage)
    }

  /**
    * Whether `principal` may start jobs (queries and flow runs): `run_job` on its org. A principal
    * without an org needs to be an admin
    */
  def canRunJobs(principal: Principal): Boolean =
    isAllowAll || isAdmin(principal) ||
      principal.org.exists(org => check(principal, SecurableObject.org(org), Privilege.run_job))

  /** The user, groups, and org whose grants apply to the principal */
  def granteesOf(principal: Principal): Set[Grantee] =
    Set[Grantee](Grantee.User(principal.user)) ++ principal.groups.map(Grantee.Group(_)) ++
      principal.org.map(Grantee.Org(_))

  /** The groups of the principal: its own and those the policy puts it in */
  def groupsOf(principal: Principal): Set[String] = granteesOf(principal).collect {
    case Grantee.Group(name) =>
      name
  }

  /** The grants on the given object (not its containers), or all grants when None */
  def listGrants(obj: Option[SecurableObject] = None): Seq[Grant]

  /** The grants given to the grantee directly */
  def listGrantsTo(grantee: Grantee): Seq[Grant] = listGrants().filter(_.grantee == grantee)

  def grant(g: Grant): Unit
  def revoke(g: Grant): Unit

  /** Grant several privileges in one change of the stored policy */
  def grantAll(gs: Seq[Grant]): Unit = gs.foreach(grant)

  def revokeAll(gs: Seq[Grant]): Unit = gs.foreach(revoke)

end AccessControl

object AccessControl:
  /** The default when no policy is configured: every principal may do everything */
  object allowAll extends AccessControl:
    override def isAllowAll: Boolean = true
    override def check(principal: Principal, obj: SecurableObject, privilege: Privilege): Boolean =
      true

    override def listGrants(obj: Option[SecurableObject]): Seq[Grant] = Nil
    override def grant(g: Grant): Unit                                = throw noPolicyError
    override def revoke(g: Grant): Unit                               = throw noPolicyError

  /** The error of `grant`, `revoke`, and `show grants` when no access policy is configured */
  def noPolicyError: WvletLangException = StatusCode
    .NOT_IMPLEMENTED
    .newException(
      "No access policy is configured; a server reads it from access.json in its settings folder"
    )

/**
  * Grants with their admins and group memberships, evaluated in memory. No deny rules, so a check
  * passes when any grant to the principal's user, groups, or org implies the privilege. A grant on
  * a catalog or schema covers the objects inside it, except `usage`, which shows only the object
  * itself; every other privilege implies `usage`
  *
  * @param admins
  *   Users who pass every check, in addition to principals marked as admin
  * @param groups
  *   Group name -> member users, added to the groups a principal already carries
  * @param orgAdmins
  *   Org name -> users who administer that org
  */
case class AccessPolicy(
    admins: Set[String] = Set.empty,
    groups: Map[String, Set[String]] = Map.empty,
    grants: Seq[Grant] = Nil,
    orgAdmins: Map[String, Set[String]] = Map.empty
):
  def isAdmin(p: Principal): Boolean = p.isAdmin || admins.contains(p.user)

  def isOrgAdmin(p: Principal): Boolean = p
    .org
    .exists(org => orgAdmins.get(org).exists(_.contains(p.user)))

  // An org admin owns the org object of their org
  private def ownsOrg(p: Principal, obj: SecurableObject): Boolean =
    obj match
      case SecurableObject.Org(org) =>
        isOrgAdmin(p) && p.org.exists(_.equalsIgnoreCase(org))
      case _ =>
        false

  /** The grantees whose grants apply to the principal */
  def granteesOf(p: Principal): Set[Grantee] =
    val memberOf = groups.collect {
      case (g, members) if members.contains(p.user) =>
        g
    }
    val gs = (p.groups ++ memberOf).map(Grantee.Group(_))
    Set[Grantee](Grantee.User(p.user)) ++ gs ++ p.org.map(Grantee.Org(_))

  def check(p: Principal, obj: SecurableObject, privilege: Privilege): Boolean =
    isAdmin(p) || ownsOrg(p, obj) || {
      val grantees = granteesOf(p)
      grants.exists { g =>
        grantees.contains(g.grantee) && g.privilege.implies(privilege) && (
          // `usage` shows only the object it is granted on, so a catalog can be shown with some
          // of its schemas. Other privileges cover everything inside the object
          if g.privilege == Privilege.usage then
            g.obj == obj
          else
            g.obj.covers(obj)
        )
      }
    }

  def withGrant(g: Grant): AccessPolicy =
    if grants.contains(g) then
      this
    else
      copy(grants = grants :+ g)

  def withoutGrant(g: Grant): AccessPolicy = copy(grants = grants.filterNot(_ == g))

end AccessPolicy

/**
  * What a statement may do because its check passed
  *
  * @param isAdmin
  *   whether it does something that only admins may
  */
case class AccessNeeds(
    privileges: Set[(SecurableObject, Privilege)] = Set.empty,
    isAdmin: Boolean = false
)

/** An [[AccessControl]] over a policy held in memory, for embedding and tests */
class InMemoryAccessControl(initial: AccessPolicy) extends AccessControl:
  @volatile
  private var policy: AccessPolicy = initial

  def currentPolicy: AccessPolicy = policy

  override def policySnapshot: Option[AccessPolicy] = Some(policy)

  override def isAdmin(principal: Principal): Boolean    = policy.isAdmin(principal)
  override def isOrgAdmin(principal: Principal): Boolean = policy.isOrgAdmin(principal)

  override def granteesOf(principal: Principal): Set[Grantee] = policy.granteesOf(principal)

  override def check(principal: Principal, obj: SecurableObject, privilege: Privilege): Boolean =
    policy.check(principal, obj, privilege)

  override def listGrants(obj: Option[SecurableObject]): Seq[Grant] =
    obj match
      case Some(o) =>
        policy.grants.filter(_.obj == o)
      case None =>
        policy.grants

  override def grant(g: Grant): Unit = synchronized {
    policy = policy.withGrant(g)
  }

  override def revoke(g: Grant): Unit = synchronized {
    policy = policy.withoutGrant(g)
  }

end InMemoryAccessControl

/**
  * Creates an [[AccessControl]] from a policy location, e.g. the path of an access policy file. An
  * [[AccessControlProvider]] lists the factories of a module
  */
trait AccessControlFactory:
  /** The scheme of the locations this factory handles, e.g. "file" for `file:access.json` */
  def kind: String

  def create(location: String): AccessControl

/**
  * ServiceLoader entry point of a module offering access controls (OPA, a catalog's grants), named
  * in `META-INF/services/wvlet.lang.access.AccessControlProvider`, like connector providers
  */
trait AccessControlProvider:
  def factories: Seq[AccessControlFactory]

/** Reads grants from an access policy file (`access.json`) */
object FileAccessControlFactory extends AccessControlFactory:
  override def kind: String                            = "file"
  override def create(location: String): AccessControl = FileAccessControl(location)

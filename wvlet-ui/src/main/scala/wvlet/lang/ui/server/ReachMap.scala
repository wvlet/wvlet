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
package wvlet.lang.ui.server

import wvlet.lang.api.v1.access.AccessApi.AccessOverview
import wvlet.lang.api.v1.access.AccessApi.GrantInfo
import wvlet.lang.api.v1.access.AccessApi.WhoAmI

import scala.scalajs.js.URIUtils

/**
  * A securable object of the access policy: a catalog, schema, or table (nested by `parts`), or a
  * connection, org, or project (one part). Two spellings of a name are one object, as the policy
  * ignores their case, except for projects
  */
case class AccessObject(kind: String, parts: List[String]):
  /** The name as the policy writes it, e.g. `wvlet.main.orders` */
  def name: String = parts.mkString(".")

  private def policyParts: List[String] =
    if kind == "project" then
      parts
    else
      parts.map(_.toLowerCase)

  /** The name as the policy stores it */
  def policyName: String = policyParts.mkString(".")

  override def equals(other: Any): Boolean =
    other match
      case o: AccessObject =>
        kind == o.kind && policyParts == o.policyParts
      case _ =>
        false

  override def hashCode: Int = (kind, policyParts).hashCode

  def leaf: String = parts.lastOption.getOrElse("")

  /** The enclosing schema of a table, or catalog of a schema */
  def parent: Option[AccessObject] =
    kind match
      case "table" =>
        Some(AccessObject("schema", parts.take(2)))
      case "schema" =>
        Some(AccessObject("catalog", parts.take(1)))
      case _ =>
        None

  /** Enclosing objects, nearest first */
  def ancestors: List[AccessObject] = parent.toList.flatMap(p => p :: p.ancestors)

  def contains(other: AccessObject): Boolean = other.ancestors.contains(this)

  /** `kind/name` for the URL hash. The dots inside the parts of a nested name are encoded */
  def key: String =
    val encoded = parts.map(URIUtils.encodeURIComponent)
    if ReachMap.nestedKinds.contains(kind) then
      s"${kind}/${encoded.map(_.replace(".", "%2E")).mkString(".")}"
    else
      s"${kind}/${encoded.mkString(".")}"

  override def toString: String = s"${kind} ${name}"

end AccessObject

object AccessObject:
  /** The object a grant names. Catalog names are split into their parts */
  def of(kind: String, name: String): AccessObject =
    val k = ReachMap.normalizeKind(kind)
    if ReachMap.nestedKinds.contains(k) then
      AccessObject(k, name.split('.').toList)
    else
      AccessObject(k, List(name))

  def fromKey(key: String): Option[AccessObject] =
    key.split("/", 2).toList match
      case kind :: name :: Nil if name.nonEmpty =>
        val parts   = of(kind, name).parts
        val decoded = parts.flatMap(Page.decode)
        Option.when(decoded.size == parts.size)(AccessObject(ReachMap.normalizeKind(kind), decoded))
      case _ =>
        None

end AccessObject

/** A grantee: `user alice@example.com`, `group analysts`, or `org acme` */
case class GranteeRef(kind: String, name: String):
  override def toString: String = s"${kind} ${name}"

object GranteeRef:
  def of(g: GrantInfo): GranteeRef = GranteeRef(g.granteeKind, g.grantee)

/**
  * A grant shown on an object: given on the object itself, or `from` an enclosing one (faded in the
  * view)
  */
case class ShownGrant(grant: GrantInfo, from: Option[AccessObject]):
  def grantee: GranteeRef = GranteeRef.of(grant)
  def inherited: Boolean  = from.nonEmpty

/** One privilege of an object with the grants that give it */
case class PrivilegeRow(privilege: String, grants: List[ShownGrant])

/**
  * A catalog-tree node of the Access view
  *
  * @param depth
  *   0 for catalogs, 1 for schemas, 2 for tables
  */
case class TreeNode(obj: AccessObject, depth: Int, grantCount: Int)

/**
  * The reach map: who holds what on each object of the policy, computed from the caller's
  * [[AccessOverview]]. `usage` covers only its object; every other privilege also covers what is
  * inside its object, as the server checks it
  */
object ReachMap:
  val nestedKinds: Set[String] = Set("catalog", "schema", "table")

  /** Privileges in the order the view lists them */
  val privileges: List[String] = List(
    "ownership",
    "usage",
    "read",
    "append",
    "write",
    "create",
    "run_job",
    "deploy",
    "trigger",
    "run_task",
    "serve"
  )

  private val kindsOf: Map[String, Set[String]] = Map(
    "usage"     -> Set("catalog", "schema", "connection", "project"),
    "read"      -> Set("catalog", "schema", "table", "location"),
    "append"    -> Set("catalog", "schema", "table"),
    "write"     -> Set("catalog", "schema", "table", "location"),
    "create"    -> Set("org", "catalog", "schema"),
    "ownership" ->
      Set("catalog", "schema", "table", "connection", "org", "project", "machine", "location"),
    "run_job"  -> Set("org"),
    "trigger"  -> Set("project"),
    "deploy"   -> Set("project"),
    "run_task" -> Set("machine"),
    "serve"    -> Set("machine")
  )

  /** `database` is another word for `catalog` */
  def normalizeKind(kind: String): String =
    kind match
      case "database" =>
        "catalog"
      case other =>
        other

  /** The privileges that can be granted on objects of `kind` */
  def privilegesFor(kind: String): List[String] = privileges.filter(p =>
    kindsOf.get(p).exists(_.contains(kind))
  )

  def objectOf(g: GrantInfo): AccessObject = g
    .objectParts
    .map(AccessObject(normalizeKind(g.objectKind), _))
    .getOrElse(AccessObject.of(g.objectKind, g.objectName))

  /** The rows of `obj`: its own grants, then grants inherited from enclosing objects */
  def rows(overview: AccessOverview, obj: AccessObject): List[PrivilegeRow] =
    val ancestors = obj.ancestors
    val shown     = overview
      .grants
      .flatMap { g =>
        val o = objectOf(g)
        if o == obj then
          Some(ShownGrant(g, None))
        else if g.privilege != "usage" && ancestors.contains(o) then
          Some(ShownGrant(g, Some(o)))
        else
          None
      }
    val applicable = privilegesFor(obj.kind)
    (applicable ++ shown.map(_.grant.privilege).filterNot(applicable.contains).distinct).map { p =>
      PrivilegeRow(
        p,
        shown.filter(_.grant.privilege == p).sortBy(s => (s.inherited, s.grantee.toString))
      )
    }

  /** Catalogs, schemas, and tables, from the listing and the policy, in tree order */
  def tree(overview: AccessOverview, listed: Seq[AccessObject]): List[TreeNode] =
    val fromPolicy = overview.grants.map(objectOf).filter(o => nestedKinds.contains(o.kind))
    val all        = (listed ++ fromPolicy)
      .flatMap(o => o :: o.ancestors)
      .filter(o => nestedKinds.contains(o.kind))
      .distinct
    val counts = overview.grants.groupBy(objectOf).view.mapValues(_.size).toMap
    all
      .sortBy(_.parts.map(_.toLowerCase).mkString("\u0000"))
      .map(o => TreeNode(o, o.parts.size - 1, counts.getOrElse(o, 0)))
      .toList

  /** Connections, orgs, projects, and machines named in the policy or the overview */
  def others(overview: AccessOverview, kind: String): List[AccessObject] =
    val fromGrants = overview.grants.map(objectOf).filter(_.kind == kind)
    val extra      =
      kind match
        case "org" =>
          overview.orgs.map(o => AccessObject("org", List(o.name)))
        case "project" =>
          overview.projects.map(p => AccessObject("project", List(p.name)))
        case _ =>
          Nil
    (extra ++ fromGrants).distinct.sortBy(_.name.toLowerCase).toList

  /** The users, groups, and orgs the policy names, for "View as" */
  def grantees(overview: AccessOverview): List[GranteeRef] =
    val named =
      overview.grants.map(GranteeRef.of) ++ overview.groups.map(g => GranteeRef("group", g.name)) ++
        overview.groups.flatMap(_.members.map(GranteeRef("user", _))) ++
        overview.orgs.map(o => GranteeRef("org", o.name)) ++
        overview.orgs.flatMap(_.admins.map(GranteeRef("user", _))) ++
        overview.admins.map(GranteeRef("user", _))
    val order = Map("user" -> 0, "group" -> 1, "org" -> 2)
    named.distinct.sortBy(g => (order.getOrElse(g.kind, 3), g.name.toLowerCase)).toList

  /**
    * The grantees that `g` acts as by the policy alone: a user is also each group that lists them
    * as a member. Groups and orgs from the identity provider are not known until the user signs in
    */
  def actingAs(overview: AccessOverview, g: GranteeRef): Set[GranteeRef] =
    g.kind match
      case "user" =>
        Set(g) ++
          overview.groups.filter(_.members.contains(g.name)).map(x => GranteeRef("group", x.name))
      case _ =>
        Set(g)

  /** Whether `g` is a server admin, who reaches everything */
  def isAdmin(overview: AccessOverview, g: GranteeRef): Boolean =
    g.kind == "user" && overview.admins.contains(g.name)

  /**
    * Whether `g`'s grants reach `obj`: a grant on it, a grant other than `usage` on an enclosing
    * object, or a grant on something inside it (so the object shows on the way there)
    */
  def reaches(overview: AccessOverview, g: GranteeRef, obj: AccessObject): Boolean =
    isAdmin(overview, g) || {
      val as = actingAs(overview, g)
      overview
        .grants
        .exists { x =>
          as.contains(GranteeRef.of(x)) && {
            val o = objectOf(x)
            o == obj || obj.contains(o) || (x.privilege != "usage" && o.contains(obj))
          }
        }
    }

  /**
    * Whether the caller may grant on `obj`: a server admin, the admin of an org object, or an
    * `ownership` grant to the caller on the object or an enclosing one. The server checks again
    */
  def canGrant(who: WhoAmI, overview: AccessOverview, obj: AccessObject): Boolean =
    who.serverAdmin ||
      (who.orgAdmin && obj.kind == "org" && who.org.exists(_.equalsIgnoreCase(obj.name))) || {
        val mine =
          Set(GranteeRef("user", who.user)) ++ who.groups.map(GranteeRef("group", _)) ++
            who.org.map(GranteeRef("org", _))
        overview
          .grants
          .exists { g =>
            g.privilege == "ownership" && mine.contains(GranteeRef.of(g)) && {
              val o = objectOf(g)
              o == obj || o.contains(obj)
            }
          }
      }

end ReachMap

/**
  * `grant` and `revoke` statements built from names a person typed or picked. A grantee is always a
  * quoted string, so an email address or a name with quotes stays one name; object name parts are
  * back-quoted. A back-quote or a line break can't be written inside a back-quoted name, so such
  * names are rejected
  */
object GrantStatement:

  /** `'…'`, doubling single quotes inside */
  def quoteString(s: String): String = s"'${s.replace("'", "''")}'"

  def quoteIdentifier(part: String): Either[String, String] =
    if part.isEmpty then
      Left("A name part is empty")
    else if part.exists(c => c == '`' || c == '\n' || c == '\r') then
      Left(s"Names with a back-quote or a line break can't be granted here: ${part}")
    else
      Right(s"`${part}`")

  private def target(obj: AccessObject): Either[String, String] = obj
    .parts
    .foldLeft[Either[String, List[String]]](Right(Nil)) { (acc, p) =>
      for
        xs <- acc
        q  <- quoteIdentifier(p)
      yield xs :+ q
    }
    .map(qs => s"${obj.kind} ${qs.mkString(".")}")

  private def grantee(g: GranteeRef): Either[String, String] =
    if !Set("user", "group", "org").contains(g.kind) then
      Left(s"Unknown grantee kind: ${g.kind}")
    else if g.name.trim.isEmpty then
      Left("Enter a name to grant to")
    else
      Right(s"${g.kind} ${quoteString(g.name.trim)}")

  private def check(privilege: String, obj: AccessObject): Either[String, Unit] =
    if ReachMap.privilegesFor(obj.kind).contains(privilege) then
      Right(())
    else
      Left(s"${privilege} can't be granted on a ${obj.kind}")

  def grant(privilege: String, obj: AccessObject, to: GranteeRef): Either[String, String] =
    for
      _ <- check(privilege, obj)
      t <- target(obj)
      g <- grantee(to)
    yield s"grant ${privilege} on ${t} to ${g}"

  def revoke(privilege: String, obj: AccessObject, from: GranteeRef): Either[String, String] =
    for
      _ <- check(privilege, obj)
      t <- target(obj)
      g <- grantee(from)
    yield s"revoke ${privilege} on ${t} from ${g}"

end GrantStatement

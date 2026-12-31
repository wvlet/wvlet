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

/**
  * The identity a statement runs as. A principal's effective grants are the union of the grants to
  * its user, to each of its groups, and to its org
  *
  * @param user
  *   The user name, e.g. an email address
  * @param groups
  *   Groups the identity provider reports for the user; an access policy may add more
  * @param org
  *   The tenant the user belongs to
  * @param isAdmin
  *   A server admin, who passes every check
  */
case class Principal(
    user: String,
    groups: Set[String] = Set.empty,
    org: Option[String] = None,
    isAdmin: Boolean = false
):
  def withGroups(groups: Set[String]): Principal = copy(groups = groups)
  def withOrg(org: String): Principal            = copy(org = Some(org))
  def noOrg(): Principal                         = copy(org = None)
  def withAdmin(isAdmin: Boolean): Principal     = copy(isAdmin = isAdmin)

  override def toString: String = s"user ${user}"

object Principal:
  /** The principal of a server guarded only by its static bearer token, and of local use */
  val admin: Principal = Principal("admin", isAdmin = true)

/** What a grant allows on an object */
enum Privilege:
  case usage,
    read,
    append,
    write,
    create,
    ownership,
    run_job,
    trigger,
    deploy,
    run_task,
    serve

  /** Whether holding this privilege also allows `other` on the same object */
  def implies(other: Privilege): Boolean =
    this == other || this == Privilege.ownership ||
      (this == Privilege.write && other == Privilege.append) ||
      (this == Privilege.deploy && other == Privilege.trigger) ||
      // Any grant on an object lets its holder see the object
      other == Privilege.usage

  /** The object kinds this privilege can be granted on */
  def objectKinds: Set[String] =
    this match
      case Privilege.usage =>
        Set("catalog", "schema", "connection", "project")
      case Privilege.read | Privilege.write =>
        Set("catalog", "schema", "table", "location")
      case Privilege.append =>
        Set("catalog", "schema", "table")
      case Privilege.create =>
        Set("org", "catalog", "schema")
      case Privilege.ownership =>
        SecurableObject.kinds
      case Privilege.run_job =>
        Set("org")
      case Privilege.trigger | Privilege.deploy =>
        Set("project")
      // On machines alone: `ownership` of an org or a catalog must not let anyone run commands
      case Privilege.run_task | Privilege.serve =>
        Set("machine")

end Privilege

object Privilege:
  /** Parse a privilege name, accepting the SQL keywords `select` and `insert` as aliases */
  def parse(name: String): Privilege =
    name.toLowerCase match
      case "select" =>
        Privilege.read
      case "insert" =>
        Privilege.append
      case "all" | "all privileges" =>
        Privilege.ownership
      case other =>
        Privilege
          .values
          .find(_.toString == other)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Unknown privilege: ${name}. Use one of ${Privilege.values.mkString(", ")}"
              )
          )

/**
  * An object grants are given on. Names are compared case-insensitively, as catalogs, schemas, and
  * tables are in SQL
  */
enum SecurableObject:
  case Catalog(catalog: String)
  case Schema(catalog: String, schema: String)
  case Table(catalog: String, schema: String, table: String)
  case Connection(connection: String)
  case Org(org: String)
  case Project(project: String)
  case Machine(machine: String)
  case Location(location: String)

  /** The object kind, as written in `grant ... on <kind> <name>` */
  def kind: String =
    this match
      case _: Catalog =>
        "catalog"
      case _: Schema =>
        "schema"
      case _: Table =>
        "table"
      case _: Connection =>
        "connection"
      case _: Org =>
        "org"
      case _: Project =>
        "project"
      case _: Machine =>
        "machine"
      case _: Location =>
        "location"

  def fullName: String = nameParts.mkString(".")

  /** The parts of the name, which may have dots, as [[SecurableObject.fromParts]] takes them */
  def nameParts: List[String] =
    this match
      case Catalog(c) =>
        List(c)
      case Schema(c, s) =>
        List(c, s)
      case Table(c, s, t) =>
        List(c, s, t)
      case Connection(c) =>
        List(c)
      case Org(o) =>
        List(o)
      case Project(p) =>
        List(p)
      case Machine(m) =>
        List(m)
      case Location(l) =>
        List(l)

  /** This object and the objects containing it, innermost first */
  def selfAndAncestors: List[SecurableObject] =
    this match
      case Table(c, s, _) =>
        List(this, Schema(c, s), Catalog(c))
      case Schema(c, _) =>
        List(this, Catalog(c))
      case other =>
        List(other)

  /** The containers that must be visible for this object to be visible */
  def ancestors: List[SecurableObject] = selfAndAncestors.tail

  /** Whether a grant on this object covers `other`: the same object or one inside it */
  def covers(other: SecurableObject): Boolean = other.selfAndAncestors.contains(this)

  override def toString: String = s"${kind} ${fullName}"

end SecurableObject

object SecurableObject:
  private def norm(s: String): String = s.toLowerCase

  /** Every object kind, as written after `on` */
  val kinds: Set[String] = Set(
    "catalog",
    "schema",
    "table",
    "connection",
    "org",
    "project",
    "machine",
    "location"
  )

  def catalog(c: String): SecurableObject                     = Catalog(norm(c))
  def schema(c: String, s: String): SecurableObject           = Schema(norm(c), norm(s))
  def table(c: String, s: String, t: String): SecurableObject = Table(norm(c), norm(s), norm(t))
  def connection(name: String): SecurableObject               = Connection(norm(name))
  def org(name: String): SecurableObject                      = Org(norm(name))
  // Project names are case-sensitive, as their folders under projectsDir are
  def project(name: String): SecurableObject = Project(name)

  /** A machine that runs tasks for the server */
  def machine(name: String): SecurableObject = Machine(norm(name))

  /** The remote files under a prefix that the operator of the server named */
  def location(name: String): SecurableObject = Location(norm(name))

  /**
    * Parse `<kind> <name>`, e.g. `schema sales.analytics`. `database` is an alias of `catalog`, as
    * a DuckDB database is a catalog
    */
  def parse(text: String): SecurableObject =
    def fail: Nothing =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Invalid object: '${text}'. Use catalog <c>, schema <c>.<s>, table <c>.<s>.<t>, connection <name>, org <name>, project <name>, machine <name>, or location <name>"
        )
    text.trim.split("\\s+", 2).toList match
      case kind :: name :: Nil =>
        // The name of a catalog, org, project, connection, machine, or location is one part, dots and all
        fromParts(kind, List(name))
          .orElse(fromParts(kind, name.split("\\.").toList))
          .getOrElse(fail)
      case _ =>
        fail

  /** The object of the given kind named by its name parts, if they fit the kind */
  def fromParts(kind: String, parts: List[String]): Option[SecurableObject] =
    (kind.toLowerCase, parts) match
      case ("catalog" | "database", c :: Nil) =>
        Some(catalog(c))
      case ("schema", c :: s :: Nil) =>
        Some(schema(c, s))
      case ("table", c :: s :: t :: Nil) =>
        Some(table(c, s, t))
      case ("connection", c :: Nil) =>
        Some(connection(c))
      case ("org", o :: Nil) =>
        Some(org(o))
      case ("project", p :: Nil) =>
        Some(project(p))
      case ("machine", m :: Nil) =>
        Some(machine(m))
      case ("location", l :: Nil) =>
        Some(location(l))
      case _ =>
        None

end SecurableObject

/** Who a grant is given to */
enum Grantee:
  case User(name: String)
  case Group(name: String)
  case Org(name: String)

  /** `user`, `group`, or `org` */
  def kind: String =
    this match
      case _: User =>
        "user"
      case _: Group =>
        "group"
      case _: Org =>
        "org"

  def granteeName: String =
    this match
      case User(n) =>
        n
      case Group(n) =>
        n
      case Org(n) =>
        n

  override def toString: String =
    this match
      case User(n) =>
        s"user ${n}"
      case Group(n) =>
        s"group ${n}"
      case Org(n) =>
        s"org ${n}"

end Grantee

object Grantee:
  /** Parse `user <name>`, `group <name>`, or `org <name>` */
  def parse(text: String): Grantee =
    text.trim.split("\\s+", 2).toList match
      case "user" :: name :: Nil =>
        User(name)
      case "group" :: name :: Nil =>
        Group(name)
      case "org" :: name :: Nil =>
        Org(name)
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid grantee: '${text}'. Use user <name>, group <name>, or org <name>")

/** A privilege on an object given to a grantee */
case class Grant(privilege: Privilege, obj: SecurableObject, grantee: Grantee):
  override def toString: String = s"${privilege} on ${obj} to ${grantee}"

  /** Fail with INVALID_ARGUMENT unless the privilege can be granted on the object's kind */
  def validate(): Grant =
    if !privilege.objectKinds.contains(obj.kind) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${privilege} can't be granted on ${obj.kind} ${obj.fullName}; it applies to ${privilege
              .objectKinds
              .toList
              .sorted
              .mkString(", ")}"
        )
    this

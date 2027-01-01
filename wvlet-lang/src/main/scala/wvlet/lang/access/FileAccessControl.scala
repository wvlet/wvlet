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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import scala.util.Try
import scala.util.control.NonFatal

/** One grant in an access policy file, in the words of the `grant` statement */
case class GrantEntry(privilege: String, on: String, to: String):
  def toGrant: Grant = Grant(
    Privilege.parse(privilege),
    SecurableObject.parse(on),
    Grantee.parse(to)
  )

object GrantEntry:
  def of(g: Grant): GrantEntry = GrantEntry(
    g.privilege.toString,
    g.obj.toString,
    g.grantee.toString
  )

/** The JSON shape of an access policy file */
case class AccessPolicyFile(
    admins: Seq[String] = Nil,
    groups: Map[String, Seq[String]] = Map.empty,
    grants: Seq[GrantEntry] = Nil,
    orgAdmins: Map[String, Seq[String]] = Map.empty
):
  def toPolicy: AccessPolicy = AccessPolicy(
    admins = AccessPolicyFile.names("admins", admins),
    groups = groups.map((g, members) => g -> AccessPolicyFile.names(s"group ${g}", members)),
    grants = AccessPolicyFile.validGrants(grants.map(_.toGrant)),
    orgAdmins = orgAdmins.map((o, users) =>
      o -> AccessPolicyFile.names(s"orgAdmins of ${o}", users)
    )
  )

object AccessPolicyFile extends LogSupport:
  // JSON's null is read as a null name
  private def names(what: String, names: Seq[String]): Set[String] =
    if names.contains(null) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"${what} has a null instead of a name")
    names.toSet

  /**
    * Drop grants of a privilege on a kind it doesn't apply to (e.g. `usage` on a table), which
    * grant nothing, with a warning rather than refusing a policy that loaded before such checks
    */
  def validGrants(grants: Seq[Grant]): Seq[Grant] = grants.filter { g =>
    val valid = g.privilege.objectKinds.contains(g.obj.kind)
    if !valid then
      warn(s"Ignoring ${g}: ${g.privilege} doesn't apply to a ${g.obj.kind}")
    valid
  }

  /** Parse a policy file (JSONC: comments and trailing commas are allowed) */
  def parse(text: String): AccessPolicy =
    Weaver.of[AccessPolicyFile].fromJSONValue(JSON.parse(text)).toPolicy

  /** Render a policy as JSON, one grant per line, so diffs of the file stay readable */
  def render(policy: AccessPolicy): String =
    def q(s: String): String = JSON.JSONString(s).toJSON
    val admins               = policy.admins.toSeq.sorted.map(q).mkString(", ")
    def members(m: Map[String, Set[String]]): String = m
      .toSeq
      .sortBy(_._1)
      .map((g, ms) => s"    ${q(g)}: [${ms.toSeq.sorted.map(q).mkString(", ")}]")
      .mkString(",\n")
    def obj(body: String): String =
      if body.isEmpty then
        "{}"
      else
        s"{\n${body}\n  }"
    val groups    = members(policy.groups)
    val orgAdmins = members(policy.orgAdmins)
    val grants    = policy
      .grants
      .map { g =>
        val e = GrantEntry.of(g)
        s"""    {"privilege": ${q(e.privilege)}, "on": ${q(e.on)}, "to": ${q(e.to)}}"""
      }
      .mkString(",\n")
    s"""{
       |  "admins": [${admins}],
       |  "groups": ${obj(groups)},${
        if orgAdmins.isEmpty then
          ""
        else
          s"\n  \"orgAdmins\": ${obj(orgAdmins)},"
      }
       |  "grants": [${
        if grants.isEmpty then
          ""
        else
          s"\n${grants}\n  "
      }]
       |}
       |""".stripMargin

  end render

end AccessPolicyFile

/**
  * An [[AccessControl]] backed by an access policy file (`access.json`). It fails closed: a file
  * that is missing or unparsable when it is opened is an error. [[refresh]] reloads the file when
  * it changed, keeping the last good policy if the new content is invalid. `grant` and `revoke`
  * re-read the file and write it back, so hand edits made in between are kept, but comments are not
  */
class FileAccessControl(val path: String) extends AccessControl with LogSupport:
  private val ioPath = IOPath.parse(path)

  @volatile
  private var loaded: (AccessPolicy, (Option[java.time.Instant], Long)) = load()

  def policy: AccessPolicy = loaded._1

  override def policySnapshot: Option[AccessPolicy] = Some(policy)

  // The modification time and size: either changes on an edit, also within one mtime tick
  private def modifiedAt: (Option[java.time.Instant], Long) =
    val info = FileSystem.info(ioPath)
    (info.lastModified, info.size)

  private def load(): (AccessPolicy, (Option[java.time.Instant], Long)) =
    if !FileSystem.exists(ioPath) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"Access policy file not found: ${path}")
    val mtime = modifiedAt
    try
      (AccessPolicyFile.parse(FileSystem.readString(ioPath)), mtime)
    catch
      case NonFatal(e) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid access policy file ${path}: ${e.getMessage}", e)

  override def refresh(): Unit =
    try
      if !FileSystem.exists(ioPath) || modifiedAt != loaded._2 then
        loaded = load()
    catch
      case NonFatal(e) =>
        error(s"Keeping the last loaded access policy: ${e.getMessage}")

  override def isAdmin(principal: Principal): Boolean = policy.isAdmin(principal)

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

  override def grant(g: Grant): Unit  = grantAll(Seq(g))
  override def revoke(g: Grant): Unit = update(_.withoutGrant(g))

  override def grantAll(gs: Seq[Grant]): Unit =
    gs.foreach(checkStorable)
    update(p => gs.foldLeft(p)(_.withGrant(_)))

  override def revokeAll(gs: Seq[Grant]): Unit = update(p => gs.foldLeft(p)(_.withoutGrant(_)))

  // Written anyway, such a grant would make the whole file unreadable or grant something else
  private def checkStorable(g: Grant): Unit =
    if !Try(GrantEntry.of(g).toGrant).toOption.contains(g) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Can't store a grant on ${g.obj} to ${g.grantee} in an access policy file, " +
            "which can't tell a dot in the name of a catalog, schema, or table from the dots " +
            "between them, and keeps no spaces around a name"
        )

  private def update(f: AccessPolicy => AccessPolicy): Unit = synchronized {
    // Start from the file as it is now, so a hand edit since the last load isn't overwritten
    val current = load()._1
    val updated = f(current)
    val text    = AccessPolicyFile.render(updated)
    write(text)
    // An edit by hand may have followed the write: then its time isn't the one of `updated`
    val writtenAt = modifiedAt
    val isOurs    = FileSystem.readString(ioPath) == text
    loaded = (
      updated,
      if isOurs then
        writtenAt
      else
        (None, -1L)
    )
  }

  private[access] def write(text: String): Unit = FileSystem.writeString(
    ioPath,
    text,
    WriteMode.Create
  )

end FileAccessControl

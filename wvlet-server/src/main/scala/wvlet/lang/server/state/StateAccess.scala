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
package wvlet.lang.server.state

import wvlet.lang.access.AccessControl
import wvlet.lang.access.AccessPolicy
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.server.CreatedDatabases
import wvlet.lang.server.auth.TokenData
import wvlet.lang.server.auth.TokenStore
import wvlet.uni.json.JSON
import wvlet.uni.weaver.Weaver

import scala.util.control.NonFatal

/** A grant as the state log holds it. Names are in parts, since a part may have a dot */
case class StoredGrant(
    privilege: String,
    kind: String,
    name: Seq[String],
    granteeKind: String,
    grantee: String
):
  def toGrant: Grant =
    def unknown(what: String) =
      throw StatusCode.CORRUPTED_LOG_RECORD.newException(s"Unknown ${what} in a stored grant")
    Grant(
      Privilege.values.find(_.toString == privilege).getOrElse(unknown(s"privilege ${privilege}")),
      SecurableObject.fromParts(kind, name.toList).getOrElse(unknown(s"object ${kind}")),
      granteeKind match
        case "user" =>
          Grantee.User(grantee)
        case "group" =>
          Grantee.Group(grantee)
        case "org" =>
          Grantee.Org(grantee)
        case other =>
          unknown(s"grantee ${other}")
    )

object StoredGrant:
  def of(g: Grant): StoredGrant = StoredGrant(
    g.privilege.toString,
    g.obj.kind,
    g.obj.nameParts,
    g.grantee.kind,
    g.grantee.granteeName
  )

/**
  * The operator's policy, `access.json`, with the grants that `grant` statements added, which are
  * in the state log. A policy has no deny rules, so without the log's grants users have less.
  *
  * The file is only read. A grant in it can't be revoked by a statement
  */
class StateAccessControl(file: AccessControl, state: StateStore) extends AccessControl:
  import StateAccessControl.*

  private case class Merged(base: AccessPolicy, version: Long, policy: AccessPolicy)

  @volatile
  private var merged = Option.empty[Merged]

  private def base: AccessPolicy = file
    .policySnapshot
    .getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("stateStore needs an access policy whose grants can be listed")
    )

  private def policy: AccessPolicy =
    val b = base
    val v = state.grantVersion
    merged match
      case Some(m) if (m.base eq b) && m.version == v =>
        m.policy
      case _ =>
        val stored = state
          .list(StateStore.GrantPrefix)
          .map((_, json) => weaver.fromJson(json).toGrant)
        val p = b.copy(grants = (b.grants ++ stored).distinct)
        merged = Some(Merged(b, v, p))
        p

  // Fails before the state is taken over when there is no policy to add grants to
  base

  /** Reads the grants now, so that one that this build doesn't know stops the start */
  def load(): Unit = policy

  override def policySnapshot: Option[AccessPolicy]           = Some(policy)
  override def refresh(): Unit                                = file.refresh()
  override def isAdmin(principal: Principal): Boolean         = base.isAdmin(principal)
  override def isOrgAdmin(principal: Principal): Boolean      = base.isOrgAdmin(principal)
  override def granteesOf(principal: Principal): Set[Grantee] = base.granteesOf(principal)

  override def check(principal: Principal, obj: SecurableObject, privilege: Privilege): Boolean =
    policy.check(principal, obj, privilege)

  override def listGrants(obj: Option[SecurableObject]): Seq[Grant] = policy
    .grants
    .filter(g => obj.forall(_ == g.obj))

  override def grant(g: Grant): Unit  = grantAll(Seq(g))
  override def revoke(g: Grant): Unit = revokeAll(Seq(g))

  // Stored although the file has it: the file may lose it later
  override def grantAll(gs: Seq[Grant]): Unit = state.write(
    gs.distinct.map(g => keyOf(g) -> Some(weaver.toJson(StoredGrant.of(g))))
  )

  override def revokeAll(gs: Seq[Grant]): Unit =
    file.refresh()
    val fixed = base.grants.toSet
    gs.find(fixed.contains)
      .foreach { g =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Can't revoke ${g}: it is in access.json of the server's settings, which only its " +
              "operator changes. Nothing was revoked"
          )
      }
    val kept =
      state.list(StateStore.GrantPrefix).map((k, _) => s"${StateStore.GrantPrefix}${k}").toSet
    state.write(gs.distinct.map(keyOf).filter(kept.contains).map(_ -> None))

end StateAccessControl

object StateAccessControl:
  private val weaver = Weaver.of[StoredGrant]

  // The parts of a name with their lengths, so that no two grants have one key
  private def keyOf(g: Grant): String =
    val s     = StoredGrant.of(g)
    val parts = (s.name :+ s.grantee).map(p => s"${p.length}:${p}").mkString("/")
    s"${StateStore.GrantPrefix}${s.privilege}/${s.kind}/${s.granteeKind}/${parts}"

/** The shared databases that users created, in the state log */
class StateDatabases(state: StateStore) extends CreatedDatabases:
  override def all: Seq[(String, String)] = state.list(StateStore.DatabasePrefix)

  override def add(name: String, path: String): Unit = state.write(
    Seq(s"${StateStore.DatabasePrefix}${name}" -> Some(path))
  )

  override def remove(name: String): Unit = state.write(
    Seq(s"${StateStore.DatabasePrefix}${name}" -> None)
  )

/** The API tokens as one value of the state log, whose owner is the only writer */
class StateTokenStore(state: StateStore) extends TokenStore:
  private val weaver = Weaver.of[TokenData]

  override def load(): TokenData =
    state
      .get(StateStore.TokensKey)
      .fold(TokenData()) { text =>
        def unreadable(why: String, cause: Throwable) = StatusCode
          .CORRUPTED_LOG_RECORD
          .newException(
            s"The API tokens in the server's state can't be read: ${why}. Without them, the server " +
              "would forget which tokens were revoked",
            cause
          )
        val data =
          try
            weaver.fromJSONValue(JSON.parse(text))
          catch
            case NonFatal(e) =>
              throw unreadable(e.toString, e)
        if data.formatVersion != TokenStore.FormatVersion then
          throw unreadable(s"their format version ${data.formatVersion} is unknown", null)
        data
      }

  override def save(data: TokenData): Unit = state.write(
    Seq(StateStore.TokensKey -> Some(weaver.toJson(data)))
  )

end StateTokenStore

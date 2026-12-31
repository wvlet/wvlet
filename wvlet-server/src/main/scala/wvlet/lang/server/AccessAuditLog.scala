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

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.Grant
import wvlet.lang.access.Principal
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.v1.access.AccessApi.AuditEvent
import wvlet.lang.api.v1.access.AccessApi.AuditEventList
import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.server.auth.TokenAudit
import wvlet.lang.server.auth.TokenRecord
import wvlet.lang.server.state.AuditSink
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * The server's audit log of access decisions and grant changes. Each event is appended as a JSON
  * line to `<folder>/access-events-yyyy-MM-dd.jsonl` (when a folder is given) and kept in memory,
  * newest [[capacity]] events, for [[AccessApi]].
  *
  * A statement's decisions are reported once per (object, privilege, outcome) within a query: the
  * query service runs each statement inside [[withQuery]], which also tags the events with the
  * query id. A statement compiles on the thread that runs it, so the scope is per thread.
  *
  * @param archive
  *   keeps the events for the next server too, on servers with a state store
  */
class AccessAuditLog(
    folder: Option[String],
    val capacity: Int = AccessAuditLog.DefaultCapacity,
    archive: Option[AuditSink] = None
) extends AccessAudit
    with TokenAudit
    with AutoCloseable
    with LogSupport:
  private val out    = folder.map(DailyJsonLines(_, "access-events"))
  private val weaver = Weaver.of[AuditEvent]
  private val events = mutable.ArrayDeque.empty[AuditEvent]
  private var seq    = 0L

  private class QueryScope(val queryId: String):
    val seen = mutable.Set.empty[(SecurableObject, Privilege, Boolean)]

  private val scope = ThreadLocal[QueryScope]()

  @volatile
  private var archiving = Option.empty[AuditSink]

  /** Reads the events that earlier servers archived, and archives new ones from now on */
  def start(): Unit = archive.foreach { a =>
    val earlier = a.start(capacity)
    synchronized {
      val own = events.toList
      events.clear()
      seq = 0
      (earlier ++ own)
        .takeRight(capacity)
        .foreach { e =>
          seq += 1
          events.append(e.copy(seq = seq))
        }
      own.foreach(a.add(_, isUrgent = false))
      archiving = Some(a)
    }
  }

  /** Run `body`, attributing the decisions reported on this thread to `queryId` */
  def withQuery[A](queryId: String)(body: => A): A =
    val prev = scope.get()
    scope.set(QueryScope(queryId))
    try body
    finally scope.set(prev)

  /** What the query of this thread was allowed so far; None outside [[withQuery]] */
  def allowedSoFar: Option[Set[(SecurableObject, Privilege)]] = Option(scope.get()).map(
    _.seen
      .collect { case (obj, privilege, true) =>
        (obj, privilege)
      }
      .toSet
  )

  override def decided(
      principal: Principal,
      obj: SecurableObject,
      privilege: Privilege,
      allowed: Boolean
  ): Unit =
    val current = Option(scope.get())
    if current.forall(_.seen.add((obj, privilege, allowed))) then
      add(
        AuditEvent(
          seq = 0,
          timeMillis = System.currentTimeMillis(),
          user = principal.user,
          org = principal.org,
          kind = "decision",
          privilege = privilege.toString,
          objectKind = obj.kind,
          objectName = obj.fullName,
          allowed = allowed,
          queryId = current.map(_.queryId),
          serverAdmin = principal.isAdmin
        )
      )

  override def changed(principal: Principal, isGrant: Boolean, grants: Seq[Grant]): Unit =
    val queryId = Option(scope.get()).map(_.queryId)
    grants.foreach { g =>
      add(
        AuditEvent(
          seq = 0,
          timeMillis = System.currentTimeMillis(),
          user = principal.user,
          org = principal.org,
          kind =
            if isGrant then
              "grant"
            else
              "revoke"
          ,
          privilege = g.privilege.toString,
          objectKind = g.obj.kind,
          objectName = g.obj.fullName,
          allowed = true,
          queryId = queryId,
          grantee = Some(g.grantee.toString),
          serverAdmin = principal.isAdmin
        )
      )
    }

  override def tokenEvent(kind: String, by: Principal, token: TokenRecord, allowed: Boolean): Unit =
    add(
      AuditEvent(
        seq = 0,
        timeMillis = System.currentTimeMillis(),
        user = by.user,
        org = token.org,
        kind = kind,
        privilege = "",
        objectKind = "token",
        objectName = token.id,
        allowed = allowed,
        grantee = Some(s"user ${token.user}"),
        serverAdmin = by.isAdmin
      )
    )

  private def add(event: AuditEvent): Unit =
    val e = synchronized {
      seq += 1
      val numbered = event.copy(seq = seq)
      events.append(numbered)
      if events.size > capacity then
        events.removeHead()
      numbered
    }
    // Each on its own: the archive gets what a full disk refuses
    record(out.foreach(_.append(weaver.toJson(e))))
    // Changes of who may do what are stored before their statement returns
    record(archiving.foreach(_.add(e, isUrgent = e.kind != "decision")))

  private def record(body: => Unit): Unit =
    try
      body
    catch
      case NonFatal(ex) =>
        // An audit failure must not fail the statement it describes
        warn(s"Failed to record an access event: ${ex.getMessage}")

  /**
    * Kept events matching `request` that `visible` admits, newest first. A page ends at
    * `request.limit` (1 to 1000) events
    */
  def list(request: AuditEventListRequest, visible: AuditEvent => Boolean): AuditEventList =
    val limit    = request.limit.max(1).min(1000)
    val snapshot = synchronized(events.toList)
    val matching =
      snapshot
        .reverseIterator
        .filter(e => request.before.forall(e.seq < _))
        .filter(e => request.user.forall(_ == e.user))
        .filter(e =>
          request.objectName.forall(n => e.objectName == n || e.objectName.startsWith(s"${n}."))
        )
        .filter(e => !request.deniedOnly || !e.allowed)
        .filter(visible)
        .take(limit + 1)
        .toList
    AuditEventList(matching.take(limit), hasMore = matching.size > limit)

  override def close(): Unit =
    archiving.foreach(_.close())
    out.foreach(_.close())

end AccessAuditLog

object AccessAuditLog:
  /** Events kept in memory for the UI */
  val DefaultCapacity: Int = 10_000

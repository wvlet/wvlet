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
package wvlet.lang.server.job

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.compiler.QueryPlacement
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONDouble
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

import java.util.Locale
import scala.util.control.NonFatal

/**
  * What the queue rules see of a job
  *
  * @param groups
  *   the principal's groups, those of the access policy included
  * @param clientTag
  *   a tag the client chose
  * @param source
  *   the client program, as it reports itself
  * @param project
  *   the deployed project of a flow run
  */
case class JobOrigin(
    principal: Principal,
    groups: Set[String],
    kind: JobKind,
    clientTag: Option[String] = None,
    source: Option[String] = None,
    project: Option[String] = None
)

/**
  * A rule that sends the jobs matching all of its conditions to a queue. A condition without values
  * matches every job; one with several matches any of them.
  *
  * @param queue
  *   the queue, where `${user}` and `${org}` stand for the job owner's
  */
case class QueueSelector(
    queue: QueuePath,
    users: Set[String] = Set.empty,
    groups: Set[String] = Set.empty,
    orgs: Set[String] = Set.empty,
    kinds: Set[JobKind] = Set.empty,
    clientTags: Set[String] = Set.empty,
    sources: Set[String] = Set.empty,
    projects: Set[String] = Set.empty
):
  /** The queue of a job this rule matches; None for a job of an org queue whose owner has no org */
  def queueOf(o: JobOrigin): Option[QueuePath] =
    def any(allowed: Set[String], value: Option[String]) =
      allowed.isEmpty || value.exists(allowed.contains)
    if matchesOwner(o.principal, o.groups) &&
      (kinds.isEmpty || kinds.contains(o.kind)) && any(clientTags, o.clientTag) &&
      any(sources, o.source) && any(projects, o.project)
    then
      queueFor(o.principal)
    else
      None

  /** Whether the rule may match some job of this owner */
  def matchesOwner(p: Principal, memberOf: Set[String]): Boolean =
    (users.isEmpty || users.contains(p.user)) &&
      (groups.isEmpty || groups.exists(memberOf.contains)) &&
      (orgs.isEmpty || p.org.exists(o => orgs.exists(_.equalsIgnoreCase(o))))

  /** The rule's queue for jobs of `p`, with the user and org filled in */
  def queueFor(p: Principal): Option[QueuePath] =
    val names = queue
      .names
      .map {
        case QueueConfig.UserQueue =>
          Some(p.user).filter(_.nonEmpty).map(QueueConfig.nameOf)
        case QueueConfig.OrgQueue =>
          // Org names are compared ignoring case
          p.org.filter(_.nonEmpty).map(o => QueueConfig.nameOf(o.toLowerCase(Locale.ROOT)))
        case name =>
          Some(name)
      }
    Option.when(names.forall(_.isDefined))(QueuePath(names.flatten))

end QueueSelector

/** Where a queue sends what the Wvlet engine runs for its jobs */
enum QueueTarget:
  /** Queries and stages run on the server or its cluster */
  case Placement(placement: QueryPlacement)

  /**
    * The query stages of flow runs each run on a querier of the pool `name`. Queries aren't
    * affected
    *
    * @param serverFallback
    *   whether stages that can't run there run on the server. They fail otherwise
    */
  case Pool(name: String, serverFallback: Boolean)

/**
  * The server's queues and the rules that choose one for each job, from `queues.jsonc`. The first
  * matching rule wins, and a job no rule matches goes to `default`, which always exists.
  *
  * @param queues
  *   the settings of the configured queues; a queue named `${user}` or `${org}` describes the ones
  *   created on demand
  * @param isConfigured
  *   whether an admin set the queues up. Without a queues file, flow runs wait for nothing
  * @param engines
  *   the jobs each remote engine may run at once, by the name of its connector
  * @param maxCpuLoad
  *   the load per CPU ([[CpuMonitor]]) from which no more jobs start in the server's process
  * @param targets
  *   where the queues that set a `target` run what the Wvlet engine runs
  */
case class QueueConfig(
    queues: Map[QueuePath, QueueLimits] = Map(QueuePath.default -> QueueLimits()),
    selectors: Seq[QueueSelector] = Nil,
    isConfigured: Boolean = false,
    engines: Map[String, Int] = Map.empty,
    maxCpuLoad: Option[Double] = None,
    targets: Map[QueuePath, QueueTarget] = Map.empty
):
  import QueueConfig.*

  /** The configured queue that `path` is, or is created from */
  def definitionOf(path: QueuePath): Option[QueuePath] =
    path
      .names
      .foldLeft(List(QueuePath.root)) { (parents, name) =>
        // A user's or org's own settings come first, but only the placeholder has queues inside it
        for
          n <- List(name, UserQueue, OrgQueue)
          p <- parents
          if queues.contains(p / n)
        yield p / n
      }
      .headOption

  /** This, unless a queue targets a pool that `machines` doesn't have */
  def checkedPools(machines: MachineConfig): QueueConfig =
    targets.foreach {
      case (queue, QueueTarget.Pool(name, _)) if !machines.isPool(name) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The target of queue '${queue}' is ${name}, which is no pool of the machines file. " +
              "Queues don't move queries to other engines"
          )
      case _ =>
    }
    this

  /** Whether jobs can wait in `path`: a queue of this configuration without queues inside it */
  def isLeaf(path: QueuePath): Boolean =
    !path.isRoot &&
      definitionOf(path).exists(d => !queues.keysIterator.exists(_.names.dropRight(1) == d.names))

  /** The settings of a queue other than the root */
  def limitsOf(path: QueuePath): QueueLimits = definitionOf(path)
    .flatMap(queues.get)
    .getOrElse(QueueLimits())

  /**
    * Where the queries of a queue's jobs must run on the Wvlet engine. None leaves the choice to
    * the session and the server
    */
  def placementOf(path: QueuePath): Option[QueryPlacement] = targetOf(path).collect {
    case QueueTarget.Placement(p) if p != QueryPlacement.Auto =>
      p
  }

  /** The pool that runs the query stages of the flow runs of a queue, if there is one */
  def poolOf(path: QueuePath): Option[QueueTarget.Pool] = targetOf(path).collect {
    case p: QueueTarget.Pool =>
      p
  }

  // The target of the queue, or of the nearest one above it that sets one
  private def targetOf(path: QueuePath): Option[QueueTarget] = path
    .names
    .inits
    .takeWhile(_.nonEmpty)
    .map(QueuePath(_))
    .flatMap(definitionOf)
    .flatMap { d =>
      // A user's or org's own queue without a target takes that of its placeholder
      d +: Seq(UserQueue, OrgQueue).map(QueuePath(d.names.init) / _)
    }
    .flatMap(targets.get)
    .nextOption()

  // The queues that some rule would send the job to
  private def queuesOf(origin: JobOrigin): Seq[QueuePath] =
    selectors.flatMap(_.queueOf(origin)) :+ QueuePath.default

  /** Whether one of the queues that the job may use targets the pool */
  def mayTarget(origin: JobOrigin, pool: QueueTarget.Pool): Boolean = queuesOf(origin).exists(
    poolOf(_).exists(_.name == pool.name)
  )

  /**
    * The queue a job goes to: the first rule's, or `requested` when some rule would send the job
    * there
    *
    * @throws WvletLangException
    *   PERMISSION_DENIED when no rule sends the job to the requested queue
    */
  def select(origin: JobOrigin, requested: Option[String] = None): QueuePath =
    val allowed = queuesOf(origin)
    requested match
      case None =>
        allowed.head
      case Some(name) =>
        allowed
          .find(_ == QueuePath.parse(name))
          .getOrElse {
            throw StatusCode
              .PERMISSION_DENIED
              .newException(
                s"No rule lets this job use queue '${name}'. Queues it can use: ${allowed
                    .distinct
                    .mkString(", ")}"
              )
          }

  /** The queues some job of `p` may go to */
  def queuesFor(p: Principal, groups: Set[String]): Set[QueuePath] =
    selectors.filter(_.matchesOwner(p, groups)).flatMap(_.queueFor(p)).toSet + QueuePath.default

end QueueConfig

object QueueConfig extends LogSupport:
  /** The name of a queue created for each user */
  val UserQueue: String = "${user}"

  /** The name of a queue created for each org */
  val OrgQueue: String = "${org}"

  /** Whether a queue name stands for the queues created on demand */
  def isPlaceholder(name: String): Boolean = name == UserQueue || name == OrgQueue

  /** One `default` queue, limited by the server's options alone */
  val default: QueueConfig = QueueConfig()

  private[server] val topKeys: Set[String]    = Set("queues", "selectors", "engines", "maxCpuLoad")
  private[server] val engineKeys: Set[String] = Set("maxRunning")

  private[server] val queueKeys: Set[String] = Set(
    "maxRunning",
    "maxQueued",
    "weight",
    "priority",
    "target",
    "serverFallback",
    "queues"
  )

  private[server] val selectorKeys: Set[String] = Set(
    "queue",
    "user",
    "group",
    "org",
    "project",
    "kind",
    "clientTag",
    "source"
  )

  /** A user or org name as a queue name, where `/` separates queues */
  private[job] def nameOf(s: String): String = s
    .replace("%", "%25")
    .replace("/", "%2F")
    .replace("$", "%24")

  /** Reads a queues file (JSONC). A missing or invalid file stops the server */
  def load(path: String): QueueConfig =
    val p = IOPath.parse(path)
    if !FileSystem.exists(p) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"Queues file not found: ${path}")
    val config = parse(FileSystem.readString(p), path)
    info(s"Job queues: ${path}")
    config

  /** Parses the text of a queues file, naming `path` in errors */
  def parse(text: String, path: String = "queues.jsonc"): QueueConfig =
    def fail(msg: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(s"Invalid queues file ${path}: ${msg}")

    def fields(v: JSONValue, what: String, known: Set[String]): Map[String, JSONValue] =
      v match
        case o: JSONObject =>
          val names = o.v.map(_._1)
          // A misspelled limit or condition must not be dropped: the queue would be wider than meant
          names
            .find(!known.contains(_))
            .foreach { k =>
              fail(s"unknown key '${k}' in ${what} (known: ${known.toSeq.sorted.mkString(", ")})")
            }
          names.diff(names.distinct).headOption.foreach(k => fail(s"'${k}' repeats in ${what}"))
          o.v.toMap
        case _ =>
          fail(s"${what} must be an object")

    def number(m: Map[String, JSONValue], key: String, what: String, min: Int): Option[Int] = m
      .get(key)
      .map {
        case JSONLong(n) if n >= min && n <= Int.MaxValue =>
          n.toInt
        case _ =>
          fail(s"${key} of ${what} must be an integer of at least ${min}")
      }

    def readQueues(v: JSONValue, parent: QueuePath): Seq[(QueuePath, QueueLimits)] =
      v match
        case o: JSONObject =>
          val names = o.v.map(_._1)
          names.diff(names.distinct).headOption.foreach(n => fail(s"queue '${n}' is defined twice"))
          if names.contains(UserQueue) && names.contains(OrgQueue) then
            fail(s"${UserQueue} and ${OrgQueue} can't be in the same queue")
          val placeholder = names.find(isPlaceholder)
          // Else a user named `default` would get the queue of the jobs no selector matches
          if parent.isRoot then
            placeholder.foreach(p => fail(s"${p} must be inside another queue"))
          o.v
            .flatMap { (name, body) =>
              val queue = parent / name
              val what  = s"queue '${queue}'"
              if name.isEmpty || name.contains('/') || (name.contains('$') && !isPlaceholder(name))
              then
                fail(s"invalid queue name '${name}'")
              val m = fields(body, what, queueKeys)
              placeholder
                .filter(_ != name)
                .foreach { p =>
                  if m.contains("queues") then
                    fail(s"${what} sets the limits of one ${p}, so it can't have queues")
                  if p == OrgQueue && name != name.toLowerCase(Locale.ROOT) then
                    fail(s"${what} is beside ${p}, so it must be the org's name in lowercase")
                }
              val limits = QueueLimits(
                number(m, "maxRunning", what, 0),
                number(m, "maxQueued", what, 1),
                number(m, "weight", what, 1).getOrElse(1),
                number(m, "priority", what, Int.MinValue).getOrElse(0)
              )
              (queue -> limits) +: m.get("queues").toSeq.flatMap(readQueues(_, queue))
            }
            .toSeq
        case _ =>
          fail("queues must be an object of queues by name")

    def readTargets(v: JSONValue, parent: QueuePath): Seq[(QueuePath, QueueTarget)] =
      v match
        case o: JSONObject =>
          o.v
            .flatMap { (name, body) =>
              val queue    = parent / name
              val m        = fields(body, s"queue '${queue}'", queueKeys)
              val fallback = m
                .get("serverFallback")
                .map {
                  case JSONBoolean(b) =>
                    b
                  case _ =>
                    fail(s"serverFallback of queue '${queue}' must be true or false")
                }
              val target = m
                .get("target")
                .map {
                  case JSONString(t) if QueryPlacement.values.exists(_.label == t) =>
                    queue -> QueueTarget.Placement(QueryPlacement.of(t).get)
                  case JSONString(pool) if pool.nonEmpty =>
                    queue -> QueueTarget.Pool(pool, fallback.getOrElse(false))
                  case _ =>
                    fail(
                      s"target of queue '${queue}' must be ${QueryPlacement
                          .values
                          .map(p => s"\"${p.label}\"")
                          .mkString(", ")}, or a pool of the machines file"
                    )
                }
              if fallback.isDefined && !target.exists(_._2.isInstanceOf[QueueTarget.Pool]) then
                fail(s"serverFallback of queue '${queue}' needs a pool as its target")
              target.toSeq ++ m.get("queues").toSeq.flatMap(readTargets(_, queue))
            }
            .toSeq
        case _ =>
          Nil

    def strings(m: Map[String, JSONValue], key: String): Set[String] =
      m.get(key) match
        case None =>
          Set.empty
        case Some(JSONString(s)) =>
          Set(s)
        // An empty list would match every job, not none
        case Some(JSONArray(vs)) if vs.nonEmpty && vs.forall(_.isInstanceOf[JSONString]) =>
          vs.collect { case JSONString(s) =>
              s
            }
            .toSet
        case _ =>
          fail(s"${key} of a selector must be a string or a list of strings")

    val top =
      try
        fields(JSON.parse(text), "the file", topKeys)
      catch
        case e: WvletLangException =>
          throw e
        case NonFatal(e) =>
          fail(s"malformed JSON (${e.getMessage})")
    val read   = top.get("queues").toSeq.flatMap(readQueues(_, QueuePath.root)).toMap
    val queues = QueueConfig.default.queues ++ read

    def isLeaf(p: QueuePath): Boolean = !queues.keysIterator.exists(_.names.dropRight(1) == p.names)
    if !isLeaf(QueuePath.default) then
      fail(
        s"queue '${QueuePath.default}' takes the jobs no selector matches, so it can't have queues"
      )

    val selectors =
      top.get("selectors") match
        case None =>
          Nil
        case Some(JSONArray(vs)) =>
          vs.map { v =>
              val m     = fields(v, "a selector", selectorKeys)
              val queue =
                m.get("queue") match
                  case Some(JSONString(q)) =>
                    QueuePath.parse(q)
                  case _ =>
                    fail("a selector needs a queue")
              if !queues.contains(queue) then
                fail(s"a selector names queue '${queue}', which isn't defined")
              if !isLeaf(queue) then
                fail(s"a selector names queue '${queue}', which has queues; name one of them")
              // Whoever has that name would share the queue with the jobs of this selector
              if !isPlaceholder(queue.names.last) then
                val parent = QueuePath(queue.names.init)
                Seq(UserQueue, OrgQueue)
                  .find(p => queues.contains(parent / p))
                  .foreach(p => fail(s"a selector names queue '${queue}'; name '${parent / p}'"))
              QueueSelector(
                queue,
                users = strings(m, "user"),
                groups = strings(m, "group"),
                orgs = strings(m, "org"),
                kinds = strings(m, "kind").map(k =>
                  JobKind
                    .fromLabel(k)
                    // Tasks on machines don't wait in queues
                    .filter(_ != JobKind.TASK)
                    .getOrElse(
                      fail(
                        s"unknown kind '${k}' (known: ${JobKind
                            .values
                            .filter(_ != JobKind.TASK)
                            .map(_.label)
                            .mkString(", ")})"
                      )
                    )
                ),
                clientTags = strings(m, "clientTag"),
                sources = strings(m, "source"),
                projects = strings(m, "project")
              )
            }
            .toSeq
        case Some(_) =>
          fail("selectors must be a list")

    val engines =
      top.get("engines") match
        case None =>
          Map.empty
        case Some(o: JSONObject) =>
          val names = o.v.map(_._1)
          names
            .diff(names.distinct)
            .headOption
            .foreach(n => fail(s"engine '${n}' is defined twice"))
          o.v
            .flatMap { (name, body) =>
              val what = s"engine '${name}'"
              // 0 would hold every job of the engine, without a queue that says so
              number(fields(body, what, engineKeys), "maxRunning", what, 1).map(name -> _)
            }
            .toMap
        case Some(_) =>
          fail("engines must be an object of engines by connector name")
    val maxCpuLoad = top
      .get("maxCpuLoad")
      .map {
        case JSONLong(n) if n > 0 =>
          n.toDouble
        case JSONDouble(d) if d > 0 =>
          d
        case _ =>
          fail("maxCpuLoad must be a number above 0")
      }
    val targets = top.get("queues").toSeq.flatMap(readTargets(_, QueuePath.root)).toMap
    QueueConfig(queues, selectors, isConfigured = true, engines, maxCpuLoad, targets)

  end parse

end QueueConfig

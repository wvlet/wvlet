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

import wvlet.lang.access.Principal

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryExecutorConfig
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.TaskQueue
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.server.job.JobEngine
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.duration.Duration
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/**
  * One [[WvletScriptRunner]] (compiler + query executor) per client session, so `use` statements —
  * which switch the session's active engine and mutate the compiler's default catalog/schema — do
  * not leak between concurrent clients (#1867). Heavy resources (database connections through the
  * shared [[ConnectorProvider]], the background thread pool) stay shared; only the per-session
  * compilation and engine-selection state is isolated.
  *
  * Sessions belong to a principal: the key includes it, so two users sending the same session id
  * get separate runners, each compiling as its own principal. Requests without a session id share
  * their principal's default session. Sessions idle longer than the timeout are evicted on access;
  * growth is bounded by the timeout since every live client keeps touching its own session.
  */
class ScriptRunnerSessions(
    workEnv: WorkEnv,
    config: WvletScriptRunnerConfig,
    connectorProvider: ConnectorProvider,
    threadManager: ThreadManager,
    taskQueue: TaskQueue,
    idleTimeout: Duration
) extends AutoCloseable
    with LogSupport:

  private class Entry(val runner: WvletScriptRunner):
    @volatile
    var lastAccessMillis: Long = System.currentTimeMillis()

    def touch(): Unit = lastAccessMillis = System.currentTimeMillis()

  private val sessions = ConcurrentHashMap[SessionKey, Entry]()

  override def close(): Unit =
    sessions.values().asScala.foreach(e => e.runner.close())
    sessions.clear()

  /**
    * The runner of the given session, creating it on first use. Requests without a session id share
    * the default session. A request naming a profile other than the server's default gets a runner
    * bound to that profile, isolated under a profile-qualified session key.
    */
  def runnerFor(
      sessionId: Option[String],
      profileName: Option[String] = None,
      principal: Principal = Principal.admin
  ): WvletScriptRunner =
    evictIdleSessions()
    val requestedProfile = profileName.filter(_ != config.profile.name)
    val profile          =
      requestedProfile match
        case None =>
          config.profile
        case Some(name) =>
          // Another profile brings its own connectors and credentials
          if !config.accessControl.isAdmin(principal) then
            throw StatusCode
              .PERMISSION_DENIED
              .newException(s"Only server admins may choose a profile: ${name}")
          Profile
            .getProfile(name)
            .getOrElse {
              throw StatusCode.INVALID_ARGUMENT.newException(s"Unknown profile: ${name}")
            }
    val key = SessionKey.of(principal, sessionId, requestedProfile)
    // Create-or-touch atomically: compute and the eviction's computeIfPresent serialize on the
    // same key, so an entry can never be touched after eviction closed it
    val entry = sessions.compute(
      key,
      (k, existing) =>
        if existing == null then
          debug(s"Creating a new script-runner session: ${k}")
          Entry(newRunner(profile, principal))
        else
          existing.touch()
          existing
    )
    entry.runner

  end runnerFor

  /** The engine that queries of `principal` choosing `profileName` start on */
  def engineOf(profileName: Option[String], principal: Principal): JobEngine =
    connectorOf(profileName, principal).fold(JobEngine.Local)(JobEngine.of)

  /** Whether those queries start on the in-process wvlet engine, which a cluster may help */
  def startsOnWvletEngine(profileName: Option[String], principal: Principal): Boolean = connectorOf(
    profileName,
    principal
  ).exists(WvletEngineSession.isInProcess)

  // None for a profile that `runnerFor` will refuse
  private def connectorOf(
      profileName: Option[String],
      principal: Principal
  ): Option[ConnectorConfig] =
    profileName.filter(_ != config.profile.name) match
      case None =>
        Some(config.profile.defaultEngine)
      case Some(name) if config.accessControl.isAdmin(principal) =>
        // `runnerFor` reports a profile that can't be read, as the failure of the query
        try
          Profile.getProfile(name).map(_.defaultEngine)
        catch
          case NonFatal(_) =>
            None
      case _ =>
        None

  /** The engine of a connector of the server's profile; without a name, the default one */
  def engineOfConnector(name: Option[String]): JobEngine = JobEngine.of(
    name
      .flatMap(n => config.profile.connectors.find(_.name == n))
      .getOrElse(config.profile.defaultEngine)
  )

  /** Warns of limits of the queues file that no connector of the server's profile has */
  def checkEngines(names: Iterable[String]): Unit =
    val remote = config
      .profile
      .connectors
      .map(JobEngine.of)
      .collect { case JobEngine.Remote(name) =>
        name
      }
    names
      .filterNot(remote.contains)
      .foreach { n =>
        warn(
          s"The queues file limits engine '${n}', but the server's profile '${config
              .profile
              .name}' has no remote connector of that name"
        )
      }

  /** The number of live sessions (for monitoring and tests) */
  def sessionCount: Int = sessions.size()

  private def newRunner(profile: Profile, principal: Principal): WvletScriptRunner =
    val sessionConfig =
      if profile eq config.profile then
        // Session runners are created on demand by the first request, so a background source
        // pre-compilation would race that request's own compilation within one compiler
        config.copy(precompileSourcePaths = false, principal = principal)
      else
        // A request-selected profile also drives the runner's default catalog/schema
        config.copy(
          precompileSourcePaths = false,
          profile = profile,
          catalog = profile.defaultEngine.catalog,
          schema = profile.defaultEngine.schema,
          principal = principal
        )
    WvletScriptRunner(
      workEnv,
      sessionConfig,
      QueryExecutor(
        connectorProvider,
        profile,
        workEnv,
        QueryExecutorConfig()
          .withTaskQueue(taskQueue)
          .withOltpBlockRetries(ScriptRunnerSessions.OltpBlockRetries)
      ),
      threadManager
    )

  private def evictIdleSessions(): Unit =
    val cutoff = System.currentTimeMillis() - idleTimeout.toMillis
    sessions
      .keySet()
      .asScala
      .foreach { key =>
        // The admin's default session stays: it is the compatibility path for id-less clients.
        // Users' default sessions are evicted like others, so they don't pile up
        if key != SessionKey.adminDefault then
          // Re-check the idle time inside computeIfPresent: it serializes with runnerFor's
          // compute on the same key, so a session touched concurrently is not evicted
          sessions.computeIfPresent(
            key,
            (k, entry) =>
              if entry.lastAccessMillis < cutoff then
                debug(s"Evicting idle script-runner session: ${k}")
                // Closing the runner is safe for in-flight queries: the underlying database
                // connections belong to the shared ConnectorProvider and stay open
                entry.runner.close()
                null
              else
                entry
          )
      }

end ScriptRunnerSessions

/**
  * What a script-runner session is keyed by: its principal, the client's session id (or the default
  * one), and a profile other than the server's
  */
case class SessionKey(principal: Principal, sessionId: String, profile: Option[String]):
  override def toString: String =
    s"${principal.user}/${sessionId}${profile.map(p => s"@${p}").getOrElse("")}"

object SessionKey:
  def of(principal: Principal, sessionId: Option[String], profile: Option[String]): SessionKey =
    SessionKey(principal, sessionId.getOrElse(ScriptRunnerSessions.DefaultSessionKey), profile)

  /** The session of id-less requests on a server without authenticators */
  val adminDefault: SessionKey = of(Principal.admin, None, None)

object ScriptRunnerSessions:
  /** Session key of requests that carry no session id */
  val DefaultSessionKey = "__default"

  /** How many times a conflicting block of only OLTP statements runs again before it fails */
  val OltpBlockRetries: Int = 10

  /** Sessions idle longer than this are evicted */
  val DefaultIdleTimeout: Duration = Duration(1, java.util.concurrent.TimeUnit.HOURS)

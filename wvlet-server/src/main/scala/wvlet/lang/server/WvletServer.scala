package wvlet.lang.server

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.remote.DuckDBFileAccess
import wvlet.lang.compiler.remote.{RemoteAccess, RemoteAccessPolicy, RemoteLocation}
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.access.AccessApi.LoginConfig
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.frontend.{FileApi, FrontendApi, FrontendRPC}
import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.task.TaskApi
import wvlet.lang.catalog.{ConnectorConfig, Profile}
import wvlet.lang.compiler.OS
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.runner.WebhookTargets
import wvlet.lang.runner.engine.Accelerators
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.distributed.ModeOptions
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.distributed.ClusterTls
import wvlet.lang.engine.distributed.ClusterTlsConfig
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ScalingPolicy
import wvlet.lang.engine.distributed.WaitingJobs
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.activity.{JournaledItemStore, ItemStores, TaskQueue}
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.runner.{ThreadManager, WvletScriptRunnerConfig}
import wvlet.lang.runner.access.AccessControlRegistry
import wvlet.lang.access.{AccessControl, Principal}
import wvlet.lang.server.auth.{
  ApiKeyAuthenticator,
  ApiTokens,
  Authenticator,
  FileTokenStore,
  OidcAuthenticator,
  OidcClaimMapping,
  StaticTokenAuthenticator
}
import wvlet.uni.auth.AuthFilter
import wvlet.uni.control.Control.withResource
import wvlet.uni.io.IO
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.server.job.EcsWorkerConfig
import wvlet.lang.server.job.JobApiImpl
import wvlet.lang.server.job.FlowJobs
import wvlet.lang.server.job.JobRecorder
import wvlet.lang.server.job.JobResource
import wvlet.lang.server.job.JobAdmission
import wvlet.lang.server.job.JobStore
import wvlet.lang.api.v1.job.QueueApi
import wvlet.lang.api.v1.job.MachineApi
import wvlet.lang.server.job.LaunchCode
import wvlet.lang.server.job.LaunchedQuerier
import wvlet.lang.server.job.LocalLauncherConfig
import wvlet.lang.server.job.MachineApiImpl
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.MachineStagePools
import wvlet.lang.server.job.MachineTasks
import wvlet.lang.server.job.PoolConfig
import wvlet.lang.server.job.QuerierLaunchers
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.server.monitor.MonitorApiImpl
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.server.job.UsageHistory
import wvlet.lang.server.job.QueueLimitStore
import wvlet.lang.server.job.StageCluster
import wvlet.lang.server.job.TaskLogArchive
import wvlet.lang.server.job.QueueApiImpl
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.server.state.AuditArchive
import wvlet.lang.server.state.StateAccessControl
import wvlet.lang.server.state.StateDatabases
import wvlet.lang.server.state.StateProjectRecords
import wvlet.lang.server.state.StateStore
import wvlet.lang.server.state.StateStores
import wvlet.lang.server.state.StateTokenStore
import wvlet.uni.design.{Design, Session}
import wvlet.uni.http.rpc.{RPCRoute, RPCRouter}
import wvlet.uni.http.{
  Http,
  HttpHeader,
  HttpMethod,
  HttpServer,
  HttpServerConfig,
  HttpStatus,
  JVMHttpChannelFactory,
  Request,
  Response,
  RxHttpHandler,
  ServiceException,
  ServiceStatus
}
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.rx.Rx

import java.nio.file.Path
import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration
import scala.util.Try
import scala.util.control.NonFatal

/**
  * Everything a server is configured with: the files of [[ServerFiles]], and the
  * [[WvletServerOptions]] of the command line over them
  *
  * @param apiKeys
  *   the path of the API keys, as `accessPolicy`, `queues`, `machines`, `locations`, `databases`,
  *   and `clusterWorkerLauncher` are the paths of their files
  * @param authenticationNone
  *   whether the settings say that everyone who reaches the server is its admin
  * @param settingsFolder
  *   the folder of the server's files, if there is one. Such a server is meant to know its users
  */
case class WvletServerConfig(
    port: Int = 9090,
    host: String = "127.0.0.1",
    allowedHosts: Seq[String] = Nil,
    workDir: String = ".",
    profile: Option[String] = None,
    catalog: Option[String] = None,
    schema: Option[String] = None,
    openBrowser: Boolean = false,
    quitImmediately: Boolean = false,
    prepareTPCH: Boolean = false,
    authToken: Option[String] = None,
    apiKeys: Option[String] = None,
    oidcIssuer: Option[String] = None,
    oidcAudience: Option[String] = None,
    oidcClientId: Option[String] = None,
    oidcCliClientId: Option[String] = None,
    oidcUserClaim: String = "email",
    oidcGroupsClaim: String = "groups",
    oidcOrgClaim: Option[String] = None,
    oidcOrg: Option[String] = None,
    maxRunningQueries: Option[Int] = None,
    maxQueuedQueries: Option[Int] = None,
    queues: Option[String] = None,
    maxQueryMemory: Option[String] = None,
    memoryPoolSize: Option[String] = None,
    lowMemoryKillerDelay: Option[String] = None,
    maxQueryRunTime: Option[String] = None,
    // The bytes that one query, and all queries of an org on a day, may read
    maxQueryInput: Option[String] = None,
    maxOrgInputPerDay: Option[String] = None,
    allowRemote: Seq[String] = Nil,
    allowWebhooks: Seq[String] = Nil,
    duckdbExternalAccess: Boolean = false,
    allowDriverInstall: Boolean = false,
    accessPolicy: Option[String] = None,
    projectsDir: Option[String] = None,
    jobsDir: Option[String] = None,
    jobRetention: Option[String] = None,
    unrecordedUsers: Seq[String] = Nil,
    // The longest that an API token of a user may last
    maxTokenDays: Int = ApiTokens.MaxLifetime.toDays.toInt,
    jobLog: Option[String] = None,
    // The folder on an object store that holds the state of the server instead of its disk
    stateStore: Option[String] = None,
    clusterPort: Option[Int] = None,
    clusterHost: String = "127.0.0.1",
    clusterMode: String = "auto",
    clusterLearning: String = "on",
    clusterWorkers: Option[String] = None,
    clusterWorkerIdle: Option[String] = None,
    clusterWorkerMemory: Option[String] = None,
    clusterWorkerLauncher: Option[String] = None,
    clusterMaxQueryMemory: Option[String] = None,
    clusterExchange: Option[String] = None,
    machines: Option[String] = None,
    locations: Option[String] = None,
    databases: Option[String] = None,
    authenticationNone: Boolean = false,
    settingsFolder: Option[String] = None
):
  lazy val workEnv: WorkEnv = WorkEnv(path = workDir)

  /** Admission and memory limits of the query queue, from the options and the defaults */
  def queryManagerConfig: QueryManagerConfig =
    var c = QueryManagerConfig()
    maxRunningQueries.foreach(n => c = c.withMaxRunningQueries(n))
    maxQueuedQueries.foreach(n => c = c.withMaxQueuedQueries(n))
    maxQueryMemory.foreach(s => c = c.withMaxQueryMemory(QueryManagerConfig.parseBytes(s)))
    memoryPoolSize.foreach(s => c = c.withMemoryPoolSize(QueryManagerConfig.parseBytes(s)))
    lowMemoryKillerDelay.foreach { s =>
      c = QueryManagerConfig
        .parseKillerDelay(s)
        .map(c.withLowMemoryKillerDelay)
        .getOrElse(c.noLowMemoryKiller())
    }
    maxQueryRunTime.foreach { s =>
      c = QueryManagerConfig
        .parseRunTime(s)
        .map(c.withMaxQueryRunTime)
        .getOrElse(c.noMaxQueryRunTime())
    }
    c

  /** The cluster this server coordinates, with `--cluster-port` */
  def serverClusterConfig(
      token: => Option[ClusterToken] = ClusterToken.fromEnv(),
      tls: => Option[ClusterTlsConfig] = ClusterTlsConfig.fromEnv()
  ): Option[ServerClusterConfig] =
    val mode    = ServerClusterConfig.parseMode(clusterMode)
    val workers = serverWorkersConfig(tls.isDefined)
    checkClusterExchange()
    clusterPort.map { port =>
      ServerClusterConfig(
        clusterHost,
        port,
        token.getOrElse {
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"--cluster-port needs a cluster token, which workers send to join, in ${ClusterToken
                  .Env} or a file named by ${ClusterToken.FileEnv}"
            )
        },
        mode,
        tls = tls,
        exchange = clusterExchange.map(LogDatabases.operatorFolder),
        workers = workers
      ).withModes(ModeOptions().withLearning(ServerClusterConfig.parseLearning(clusterLearning)))
        .withMemoryLimits(
          clusterMaxQueryMemory.map(QueryManagerConfig.parseBytes),
          queryManagerConfig.lowMemoryKillerDelay
        )
    }

  private def serverWorkersConfig(isTls: => Boolean): Option[ServerWorkersConfig] =
    def bad(msg: String) = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if clusterWorkers.isDefined && clusterPort.isEmpty then
      bad("--cluster-workers needs a cluster: start the server with --cluster-port too")
    if clusterWorkers.isEmpty && (clusterWorkerIdle.isDefined || clusterWorkerMemory.isDefined) then
      bad("clusterWorkerIdle and clusterWorkerMemory need --cluster-workers")
    if clusterWorkers.isEmpty && clusterWorkerLauncher.isDefined then
      bad("workers.jsonc needs --cluster-workers")
    if clusterWorkerLauncher.isDefined && clusterWorkerMemory.isDefined then
      bad(
        "clusterWorkerMemory is for workers on this machine. The task definition sets the " +
          "memory of those that workers.jsonc starts"
      )
    val ecs = clusterWorkerLauncher.map(EcsWorkerConfig.load)
    ecs.foreach { c =>
      if ServerCluster.isLoopback(clusterHost) then
        bad(
          s"Workers on ECS can't reach clusterHost ${clusterHost}. Use an address of this host " +
            "in their network, or 0.0.0.0"
        )
      if ClusterTls.isHttps(c.ecs.server) != isTls then
        bad(
          s"The coordinator of ${clusterWorkerLauncher.get} is ${c.ecs.server}, but the cluster " +
            s"port speaks ${
                if isTls then
                  "https"
                else
                  "http"
              }"
        )
    }
    clusterWorkers.map { s =>
      val policy  = WvletServerConfig.parseWorkers(s)
      val workers = ServerWorkersConfig(
        clusterWorkerIdle.fold(policy)(d =>
          policy.withIdleMillis(WvletServerConfig.parseWorkerIdle(d).toMillis)
        ),
        s"${workEnv.targetFolder}/cluster-workers",
        clusterWorkerMemory.map(QueryManagerConfig.parseBytes)
      )
      ecs.fold(workers)(workers.withEcs(_))
    }

  end serverWorkersConfig

  private def checkClusterExchange(): Unit =
    def bad(msg: String) = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if clusterExchange.isDefined && clusterPort.isEmpty then
      bad("clusterExchange needs a cluster: start the server with --cluster-port too")
    clusterExchange.foreach { uri =>
      WvletServerConfig.checkPrivateFolder(
        "clusterExchange",
        uri,
        "intermediate rows",
        remotePrefixes,
        duckdbExternalAccess
      )
      Seq("jobLog" -> jobLog, "stateStore" -> stateStore).foreach { (name, folder) =>
        folder
          .filter(WvletServerConfig.overlaps(uri, _))
          .foreach(f => bad(s"clusterExchange ${uri} overlaps ${name} ${f}. Use two folders"))
      }
    }

  /** The checked folder of `stateStore` */
  private def stateFolder: Option[String] = stateStore.map { uri =>
    def bad(msg: String) = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if !Seq("s3", "gs", "az", "azure").exists(s => uri.startsWith(s"${s}://")) then
      bad(s"stateStore must be a folder on an object store, such as s3://bucket/wvlet, not ${uri}")
    if jobLog.isDefined then
      bad("stateStore holds the job log too. Remove jobLog")
    WvletServerConfig.checkPrivateFolder(
      "stateStore",
      uri,
      "tokens, grants, and statements",
      remotePrefixes,
      duckdbExternalAccess
    )
    uri
  }

  /** The state store, which isn't open yet: that takes it over from the server that has it now */
  def newStateStores(): StateStores = StateStores(stateFolder.map(StateStore(_)))

  /** The server's named locations; none without `locations.jsonc` */
  lazy val locationConfig: LocationConfig = locations.fold(LocationConfig.none)(LocationConfig.load)

  /**
    * What the server's queries may read remotely: only the paths under `--allow-remote` and in the
    * named locations. With an access policy, users need a grant on the location
    */
  def remoteAccessPolicy: RemoteAccessPolicy = RemoteAccessPolicy.allowPrefixes(
    allowRemote,
    locationConfig.paths,
    locationConfig.identities
  )

  private def remotePrefixes: Seq[String] = allowRemote ++ locationConfig.paths.values

  /** Where the flows of the server may post rows: only to the URLs of `allowWebhooks` */
  def webhookTargets: WebhookTargets = WebhookTargets.listed(allowWebhooks)

  /** The folder of the daily query event logs (`query-events-yyyy-MM-dd.jsonl`) */
  def queryEventLogFolder: String = s"${workEnv.targetFolder}/logs"

  /** Adds up what users read, and stops queries at the limits */
  def newUsageTracker(history: UsageHistory): UsageTracker = UsageTracker(
    maxQueryInput.map(QueryManagerConfig.parseBytes),
    maxOrgInputPerDay.map(QueryManagerConfig.parseBytes),
    history
  )

  /**
    * The policy every session's statements are checked against. Opened once at startup, so a
    * missing or invalid policy stops the server instead of leaving it open
    */
  def loadAccessControl(state: StateStores = StateStores(None)): AccessControl =
    accessPolicy.map(AccessControlRegistry.load) match
      case Some(file) =>
        state.store.fold(file)(StateAccessControl(file, _))
      case None =>
        AccessControl.allowAll

  /** The server's queues: from `queues.jsonc`, else one `default` queue. An invalid file fails */
  def loadQueueConfig(): QueueConfig = queues.fold(QueueConfig.default)(QueueConfig.load)

  /** The machines that run tasks; none without `machines.jsonc` */
  def loadMachineConfig(): MachineConfig =
    val config = machines.fold(MachineConfig.none)(MachineConfig.load)
    config
      .pools
      .toSeq
      .sortBy(_._1)
      .collectFirst {
        case (name, PoolConfig(l: LocalLauncherConfig, _)) if l.server.isEmpty =>
          name
      }
      .filterNot(_ => WvletServerConfig.isReachedOnLocalhost(host))
      .foreach { name =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The processes of pool '${name}' call the server on localhost, but it listens only on ${host}. Set 'server' of the pool to the server's URL, or the server's host to 0.0.0.0"
          )
      }
    config

  /** The folder of the projects deployed with `wvlet server deploy` */
  def resolvedProjectsDir: String = projectsDir.getOrElse(
    s"${ServerState.folderOf(workDir)}/${ServerState.Projects}"
  )

  /** The folder of the job store and of the activity items of flows */
  def resolvedJobsDir: String = jobsDir.getOrElse(
    s"${ServerState.folderOf(workDir)}/${ServerState.Jobs}"
  )

  /** Where the job store lives and how long it keeps finished jobs */
  def jobStoreConfig: JobStoreConfig =
    val c = JobStoreConfig(resolvedJobsDir)
    val r = jobRetention.fold(c)(r => c.withRetention(WvletServerConfig.parseRetention(r)))
    stateFolder match
      case Some(uri) =>
        r.withLog(StateStore.jobLogOf(uri))
      case None =>
        jobLog.fold(r) { uri =>
          WvletServerConfig.checkJobLog(uri, remotePrefixes, duckdbExternalAccess)
          r.withLog(uri)
        }

  /** The effective bearer token: the explicit option, else the WVLET_SERVER_TOKEN env variable */
  def resolvedAuthToken: Option[String] = authToken.orElse(sys.env.get("WVLET_SERVER_TOKEN"))

  /** The audiences accepted in OIDC tokens: `oidcAudience` and the sign-in clients */
  def oidcAudiences: Seq[String] =
    (oidcAudience.toSeq ++ oidcClientId.toSeq ++ oidcCliClientId.toSeq).distinct

  /** How clients sign in, when the server has an issuer and a sign-in client */
  def loginConfig: Option[LoginConfig] =
    for
      issuer <- oidcIssuer
      if oidcClientId.isDefined || oidcCliClientId.isDefined
    yield LoginConfig(
      issuer = issuer,
      clientId = oidcClientId,
      cliClientId = oidcCliClientId.orElse(oidcClientId)
    )

  /** The folder of the access audit log */
  def accessEventLogFolder: String = queryEventLogFolder

  /** How OIDC token claims map to principals */
  def oidcClaimMapping: OidcClaimMapping = OidcClaimMapping(
    userClaim = oidcUserClaim,
    groupsClaim = oidcGroupsClaim,
    orgClaim = oidcOrgClaim,
    org = oidcOrg
  )

  /**
    * The authenticators of RPC requests, tried in order: the static token, API keys, then OIDC.
    * Empty means every caller is the admin, which [[checkAuthentication]] allows only on loopback
    */
  def loadAuthenticators(): Seq[Authenticator] =
    val oidc = oidcIssuer.map { issuer =>
      if oidcAudiences.isEmpty then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            "oidcIssuer needs oidcAudience or oidcClientId, the client id tokens are " +
              "issued for"
          )
      OidcAuthenticator(issuer, oidcAudiences, oidcClaimMapping)
    }
    resolvedAuthToken.map(StaticTokenAuthenticator(_)).toSeq ++
      apiKeys.map(ApiKeyAuthenticator.load).toSeq ++ oidc.toSeq

  /**
    * Refuse settings that would let users other than the admin in unchecked: a host beyond loopback
    * needs authenticators that tell users apart, and those need an access policy, since without one
    * every signed-in user could read everything
    */
  def checkAuthentication(authenticators: Seq[Authenticator], access: AccessControl): Unit =
    val identifies = authenticators.exists(_.identifiesUsers)
    if authenticationNone && (authenticators.nonEmpty || !access.isAllowAll) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "\"authentication\": \"none\" makes everyone the admin, but the server has keys, a token, " +
            "an issuer, or an access policy. Remove the setting or the others"
        )
    // Files that are gone must not turn a server with users into an open one
    if authenticators.isEmpty && !authenticationNone then
      settingsFolder.foreach { folder =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The server has a settings folder, ${folder}, but no api-keys.json there, no " +
              "oidcIssuer in server.jsonc, and no WVLET_SERVER_TOKEN: everyone who reaches it would " +
              "be its admin. Put back what is missing, or set \"authentication\": \"none\" in " +
              "server.jsonc if that is what you want"
          )
      }
    if !WvletServer.isLoopback(host) && !identifies then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Listening on ${host} needs oidcIssuer or api-keys.json, so requests carry a user. " +
            "WVLET_SERVER_TOKEN alone gives every holder admin access"
        )
    allowedHosts.foreach(WvletServerConfig.checkAllowedHost)
    // Whoever reaches the proxy would be the admin
    if allowedHosts.nonEmpty && authenticators.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--allowed-host needs WVLET_SERVER_TOKEN, api-keys.json, or oidcIssuer: everyone who reaches " +
            "the server through a proxy would be its admin"
        )
    // Without a token, every user and program of this host could send commands to the port
    if machines.isDefined && authenticators.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "machines.jsonc needs WVLET_SERVER_TOKEN, api-keys.json, or oidcIssuer: whoever reaches this port " +
            "could run commands on the machines"
        )
    if unrecordedUsers.nonEmpty && !identifies then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "unrecordedUsers needs api-keys.json or oidcIssuer: without them, requests carry no user"
        )
    if identifies && access.isAllowAll then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "oidcIssuer and api-keys.json need access.json: without grants, every user could " +
            "read and change everything"
        )

  end checkAuthentication

end WvletServerConfig

object WvletServerConfig:
  /** Whether a server that listens on `host` answers calls to `localhost` */
  private def isReachedOnLocalhost(host: String): Boolean =
    host == "localhost" ||
      Try(java.net.InetAddress.getByName(host))
        .toOption
        .forall { a =>
          a.isAnyLocalAddress || java.net.InetAddress.getAllByName("localhost").contains(a)
        }

  /** Refuses what isn't a host name, since it would never match, or would match every name */
  private def checkAllowedHost(name: String): Unit =
    val label = "[A-Za-z0-9]([A-Za-z0-9_-]*[A-Za-z0-9])?"
    if !name.matches(s"(\\*\\.)?${label}(\\.${label})*") then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"--allowed-host ${name} is not a host name. Use one such as wvlet.example.com, " +
            "without https:// and without a port"
        )

  /**
    * Checks that no query can read the job log at `uri`, which holds every user's statements: no
    * `--allow-remote` prefix may cover it or be inside it, and DuckDB may not open files with the
    * server's access
    */
  private[server] def checkJobLog(
      uri: String,
      allowRemote: Seq[String],
      duckdbExternalAccess: Boolean
  ): Unit = checkPrivateFolder("jobLog", uri, "jobs", allowRemote, duckdbExternalAccess)

  /** [[checkJobLog]] for the folder of any `option`, which holds the `data` of all users */
  private[server] def checkPrivateFolder(
      option: String,
      uri: String,
      data: String,
      allowRemote: Seq[String],
      duckdbExternalAccess: Boolean
  ): Unit =
    if duckdbExternalAccess then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${option} can't be used with --duckdb-external-access: every user's queries could " +
            s"read the ${data} of all users"
        )
    allowRemote
      .find(overlaps(uri, _))
      .foreach { p =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${option} ${uri} overlaps ${p}, a prefix of --allow-remote or locations.jsonc: every user's queries could read the " +
              s"${data} of all users. Use another folder for one of them"
          )
      }

  /** Whether one of two folders of object stores is the other, or inside it */
  private[server] def overlaps(uri: String, other: String): Boolean =
    def location(path: String) =
      val l = RemoteLocation.parse(s"${path.stripSuffix("/")}/")
      // The log's storage drops extra slashes at the ends of its folder
      (l.storeScheme, l.host, l.path.replaceAll("/+", "/"))
    val (scheme, bucket, folder) = location(uri)
    val (s, b, f)                = location(other)
    s == scheme && b == bucket && (f.startsWith(folder) || folder.startsWith(f))

  end overlaps

  private def finiteDuration(s: String): Option[FiniteDuration] =
    try
      Some(Duration(s.trim)).collect { case f: FiniteDuration =>
        f
      }
    catch
      case _: IllegalArgumentException =>
        None

  /** The limits of `--cluster-workers`, such as `0-4`, or `4` for the same */
  def parseWorkers(s: String): ScalingPolicy =
    val limits =
      s.split("-", -1).map(_.trim.toIntOption) match
        case Array(Some(max)) =>
          Some(0 -> max)
        case Array(Some(min), Some(max)) =>
          Some(min -> max)
        case _ =>
          None
    limits
      .filter((min, max) => 0 <= min && min <= max && max > 0)
      .map((min, max) => ScalingPolicy(maxWorkers = max, minWorkers = min))
      .getOrElse {
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid --cluster-workers: ${s} (use e.g. 0-4 or 1-8)")
      }

  def parseWorkerIdle(s: String): FiniteDuration = finiteDuration(s)
    .filter(_.toMillis >= 0)
    .getOrElse {
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid clusterWorkerIdle: ${s} (use e.g. 30s or 10m)")
    }

  /** A positive retention such as `90d` or `12h` */
  def parseRetention(s: String): java.time.Duration = finiteDuration(s)
    .filter(_.toMillis > 0)
    .map(f => java.time.Duration.ofMillis(f.toMillis))
    .getOrElse {
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid job retention: ${s} (use e.g. 90d or 12h)")
    }

end WvletServerConfig

/** What the script runners of all sessions share. A provider takes at most five parameters */
private[server] class SessionServices(
    val threads: ThreadManager,
    val taskQueue: TaskQueue,
    val machines: MachineTasks
)

object WvletServer extends LogSupport:

  /** How often the task queue resolves attempts whose worker stopped heartbeating */
  val LeaseSweepIntervalMillis: Long = 5_000L

  /** The largest request body the server reads, as sent and decompressed */
  val MaxRequestBodyBytes: Int = 64 * 1024

  /**
    * Multi-service RPC dispatcher. uni's `RPCHandler` only takes a single `RPCRouter`, so this
    * wraps multiple routers into one `RxHttpHandler` by building a path-keyed lookup. Mirrors uni
    * `RPCHandler`'s wire format exactly: POST request, JSON `{"request": {...}}` body,
    * Weaver-encoded JSON response with `ServiceStatus` header.
    */
  private class MultiRpcHandler(
      routers: Seq[RPCRouter],
      adminOnly: Seq[RPCRouter],
      isServerAdmin: Principal => Boolean
  ) extends RxHttpHandler
      with LogSupport:
    private val routeMap: Map[String, (RPCRoute, Any)] =
      routers.flatMap(r => r.routes.map(route => route.path -> (route, r.instance))).toMap

    private val adminOnlyPaths: Set[String] = adminOnly.flatMap(_.routes.map(_.path)).toSet

    // Paths that are not RPC routes answer 404, so the static fallback serves the web UI
    override def handle(request: Request): Rx[Response] =
      routeMap.get(request.path) match
        case None =>
          Rx.single(Response.notFound)
        case Some(_) if request.method != HttpMethod.POST =>
          Rx.single(
            ServiceStatus
              .INVALID_REQUEST_U1
              .newException(s"RPC requires POST method, got: ${request.method}")
              .toResponse
          )
        case Some(_) if adminOnlyPaths.contains(request.path) && !isAdmin(request) =>
          Rx.single(
            ServiceStatus
              .PERMISSION_DENIED_U14
              .newException(s"${request.path} is for server admins")
              .toResponse
          )
        case Some((route, instance)) =>
          handleRPC(request, route, instance)

    private def handleRPC(request: Request, route: RPCRoute, instance: Any): Rx[Response] =
      try
        val body = NullRequestIds.drop(request.content.asString.getOrElse(""))
        val args = route.codec.decodeParams(body, attributes = request.attributes)
        route
          .codec
          .method
          .args
          .iterator
          .zip(args)
          .flatMap((p, arg) => NullValues.find(p.name, arg))
          .nextOption()
          .foreach { place =>
            throw ServiceStatus
              .INVALID_ARGUMENT_U2
              .newException(s"Parameter '${place}' must not be null")
          }
        val result = route.codec.method.call(instance, args*)
        result match
          case rx: Rx[?] =>
            rx.map(v => successResponse(v, route))
              .recover { case e =>
                RpcStatus.responseOf(e)
              }
          case value =>
            Rx.single(successResponse(value, route))
      catch
        case NonFatal(e) =>
          val what = s"RPC error on ${request.path}"
          if RpcStatus.of(e).httpStatus.isClientError then
            debug(s"${what}: ${ErrorLog.messageOf(e)}")
          else
            ErrorLog.warnOf(what, e)
          Rx.single(RpcStatus.responseOf(e))

    private def successResponse(value: Any, route: RPCRoute): Response = Response
      .ok
      .addHeader(HttpHeader.XRPCStatus, ServiceStatus.SUCCESS_S0.code.toString)
      .withJsonContent(route.codec.encodeResult(value))

    private def isAdmin(request: Request): Boolean = request
      .attribute(Authenticator.identity)
      .exists(isServerAdmin)

  end MultiRpcHandler

  /**
    * Authenticate RPC (POST) requests and metrics scrapes, and set the caller's [[Principal]] on
    * them. Other requests pass untouched, so the web UI's static assets load before sign-in.
    * Without authenticators (loopback and no token) every caller is the admin, as before identities
    */
  private[server] def withAuthentication(
      rpc: RxHttpHandler,
      authenticators: Seq[Authenticator],
      tokens: Option[ApiTokens] = None
  ): RxHttpHandler =
    if authenticators.isEmpty then
      request =>
        if !hasIdentity(request) then
          rpc.handle(request)
        else
          rpc.handle(request.withAttribute(Authenticator.identity, Principal.admin))
    else
      val check  = tokens.fold(Authenticator.chain(authenticators))(t => t.authenticateAny)
      val filter = AuthFilter(Authenticator.identity, check).withRealm("wvlet")
      request =>
        if !hasIdentity(request) && !ServerMetrics.isScrape(request) then
          rpc.handle(request)
        else
          filter(request, rpc).map { resp =>
            // An RPC error, so clients report why; the challenge header stays for HTTP clients
            if resp.status == HttpStatus.Unauthorized_401 then
              val rpcError =
                ServiceStatus
                  .UNAUTHENTICATED_U13
                  .newException("Missing or invalid bearer token")
                  .toResponse
              resp
                .header(HttpHeader.WWWAuthenticate)
                .map(rpcError.setHeader(HttpHeader.WWWAuthenticate, _))
                .getOrElse(rpcError)
            else
              resp
          }

  // Whether the request runs as a user. Others get the static files of the web UI
  private def hasIdentity(request: Request): Boolean =
    request.method == HttpMethod.POST || IcebergHttpApi.handles(request.path)

  /**
    * Lets the queriers of pools in with the code of their launch, to claim it, and then with their
    * token, to the calls about their own task. Other requests go to `users`
    */
  private[server] def withQueriers(
      users: RxHttpHandler,
      rpc: RxHttpHandler,
      callerOf: String => Option[LaunchedQuerier | LaunchCode]
  ): RxHttpHandler =
    request =>
      val caller =
        request.headerValues(HttpHeader.Authorization) match
          case Seq(s"Bearer ${token}") =>
            callerOf(token)
          case _ =>
            None
      caller match
        case Some(c: LaunchCode)
            if request.method == HttpMethod.POST && request.path == MachineApiImpl.claimPath =>
          rpc.handle(request.withAttribute(MachineApiImpl.launchCode, c))
        case Some(q: LaunchedQuerier)
            if request.method == HttpMethod.POST &&
              MachineApiImpl.querierPaths.contains(request.path) =>
          rpc.handle(request.withAttribute(MachineApiImpl.querier, q))
        case Some(_) =>
          Rx.single(
            ServiceStatus
              .PERMISSION_DENIED_U14
              .newException("The code and the token of a launch are only for running its task")
              .toResponse
          )
        case None =>
          users.handle(request)

  /**
    * Serve [[LoginConfig]] by GET at [[AccessApi.LoginConfigPath]], before authentication: it holds
    * no secrets, and clients read it to sign in. A server without sign-in answers 404
    */
  private[server] def withLoginConfig(
      handler: RxHttpHandler,
      config: Option[LoginConfig]
  ): RxHttpHandler =
    val json = config.map(c => Weaver.of[LoginConfig].toJson(c))
    request =>
      if request.path == AccessApi.LoginConfigPath && request.method == HttpMethod.GET then
        json match
          case Some(body) =>
            Rx.single(Response.ok.withJsonContent(body).setHeader("Cache-Control", "no-store"))
          case None =>
            Rx.single(Response.notFound)
      else
        handler.handle(request)

  /** Whether `host` is a loopback address, which only this machine can reach */
  def isLoopback(host: String): Boolean = ConnectorConfig.isLoopbackHost(host)

  // Wrap an RPC handler with a static-content fallback. uni's path matcher doesn't support
  // airframe's "/*splat" pattern, so we cannot register a catch-all controller endpoint.
  // Anything the RPC handler answers with 404 is delegated to StaticContentApi.
  private def withStaticFallback(
      rpc: RxHttpHandler,
      staticContentApi: StaticContentApi
  ): RxHttpHandler =
    (request) =>
      rpc
        .handle(request)
        .flatMap { resp =>
          if resp.status == HttpStatus.NotFound_404 && !StatementHandler.handles(request.path) &&
            !JsonHttpApi.handles(request.path) && !IcebergHttpApi.handles(request.path)
          then
            Rx.single(staticContentApi.serve(request.path))
          else
            Rx.single(resp)
        }

  /** The file of the API tokens, in the folder of the jobs */
  val TokenFile: String = "api-tokens.json"

  /**
    * How long the server keeps a connection that nobody uses. A load balancer in front has to close
    * it first (300 s in `packaging/aws/wvlet.yaml`), or it sends a request on a closed one
    */
  private[server] val IdleConnectionMillis: Int = 310_000

  /** The oldest JDK the server runs on: uni's built-in HTTP server needs virtual threads (24+) */
  val MinJdkVersion: Int = 25

  /** Fail on a JDK that can't run the server, before anything is opened */
  def requireJdk(feature: Int = Runtime.version().feature()): Unit =
    if feature < MinJdkVersion then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"wvlet server start needs JDK ${MinJdkVersion} or later, but is running on JDK ${feature}. " +
            "Set JAVA_HOME to a newer JDK, or install a wvlet package that bundles a Java runtime"
        )

  /** The settings of the HTTP server, on the loopback address unless `host` says otherwise */
  private[server] def httpServerConfig(
      port: Int,
      handler: RxHttpHandler,
      host: String = "127.0.0.1",
      allowedHosts: Seq[String] = Nil
  ): HttpServerConfig =
    val server = Http
      .server
      .withName("wvlet-ui")
      .withHost(host)
      .withPort(port)
      .withRxHandler(handler)
      .withIdleTimeoutMillis(IdleConnectionMillis)
      // Bodies are read and decompressed before the token is checked, so both sizes are capped
      .withMaxContentLength(MaxRequestBodyBytes)
      .withMaxDecompressedRequestSize(MaxRequestBodyBytes)
    if allowedHosts.isEmpty then
      server
    else
      // Setting names replaces uni's default, the loopback names
      val loopback = server.withHost("127.0.0.1").effectiveAllowedHosts
      server.withAllowedHosts((loopback ++ allowedHosts)*)

  /** How long a server that has to start again may take to stop */
  private val StopMillis = 60_000L

  /** Runs the server until it is stopped, with the user's [[ServerFiles]] and these options */
  def startServer(options: WvletServerOptions): Unit =
    requireJdk()
    run(ServerFiles.ofUser().load(options))

  /** Runs the server until it is stopped. Tests replace bindings of its design with `customize` */
  private[server] def run(config: WvletServerConfig, customize: Design => Design = identity): Unit =
    val serverDesign = customize(design(config))
    ServerState.prepare(config)
    serverDesign
      .withProductionMode
      .withSession { session =>
        val server = session.build[HttpServer]
        val state  = session.build[StateStores]
        state.onBroken { () =>
          server.stop()
          // What still runs must not keep the server from starting again
          Thread.sleep(StopMillis)
          Runtime.getRuntime.halt(1)
        }
        info(s"- log file path: ${config.workEnv.logFile}")
        info(s"- error file path: ${config.workEnv.errorFile}")
        info(s"- query event log folder: ${config.queryEventLogFolder}")
        val shownHost =
          if isLoopback(config.host) then
            "localhost"
          else
            config.host
        info(s"Wvlet server started. Web UI: http://${shownHost}:${server.localPort}")
        info(s"Press ctrl+c to stop the server")

        if config.quitImmediately then
          warn(s"--quit-immediately is set. The server will quit immediately after starting.")
        else
          if OS.isMacOS && config.openBrowser then
            IO.run(s"open http://localhost:${server.localPort}")
          server.awaitTermination()
          state
            .brokenBecause
            .foreach { reason =>
              throw StatusCode.LOG_FENCED.newException(reason)
            }
      }

  end run

  /** The first free port from `start` on. The system chooses one for 0 */
  private[server] def unusedPortFrom(start: Int): Int =
    def isPortAvailable(port: Int): Boolean =
      Try(
        withResource(new java.net.ServerSocket(port)) { socket =>
          socket.close()
        }
      ).isSuccess

    if start < 0 || start > ServerFiles.MaxPort then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"${start} is not a port. Use one from 0 to ${ServerFiles.MaxPort}")
    val p = (start to ServerFiles.MaxPort)
      .find(isPortAvailable)
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"No port from ${start} to ${ServerFiles.MaxPort} is free")
      )
    if p > start then
      warn(s"port:${start} was already used. Trying port:${p}")
    p

  /**
    * The profile queries run with: the named one, or the in-process engine like `wvlet run` and
    * `wv`. With `--tpch`, its default connector (DuckDB or the wvlet engine) gets the TPC-H tables
    */
  def profileOf(config: WvletServerConfig): Profile =
    val profile = Profile.getProfile(
      config.profile,
      config.catalog,
      config.schema,
      Profile.defaultWvletProfile
    )
    if config.prepareTPCH then
      val c = profile.defaultEngine
      if !(c.`type`.equalsIgnoreCase("duckdb") || WvletEngineSession.isInProcess(c)) then
        warn(
          s"--tpch loads TPC-H tables only on DuckDB and the in-process wvlet engine, not on " +
            s"connector '${c.name}' (${c.`type`})"
        )
      profile.withProperty("prepareTPCH", true)
    else
      profile

  /** Deployed projects: their revisions, and the runs and schedules of their flows */
  private def projectDesign(
      projectsDir: String,
      access: AccessControl,
      authenticators: Seq[Authenticator]
  ): Design = Design
    .newSilentDesign
    .bindInstance[ProjectAuthorizer](
      ProjectAuthorizer.of(access, user => authenticators.flatMap(_.orgsOf(user)).toSet)
    )
    .bindInstance[AccessControl](access)
    .bindProvider { (authorizer: ProjectAuthorizer, machines: MachineTasks, state: StateStores) =>
      ProjectStore(
        projectsDir,
        authorizer,
        authorizeCommands = machines.requireDeploy,
        storage = state.store.map(StateProjectRecords(_, s"${projectsDir}/.state"))
      )
    }
    .bindImpl[ProjectApi, ProjectApiImpl]
    .bindSingleton[ProjectFlowRuns]

  /** The connectors of every session, and the cluster their wvlet-engine queries may run on */
  private def connectorDesign(cluster: Option[ServerClusterConfig]): Design = Design
    .newSilentDesign
    .bindInstance[ServerCluster](ServerCluster(cluster))
    .onShutdown(_.close())
    // Explicit provider: ConnectorProvider's `factories` parameter has a default the DI layer
    // shouldn't try to resolve
    .bindProvider { (workEnv: WorkEnv, cluster: ServerCluster, shared: SharedDatabasesOfServer) =>
      ConnectorProvider(workEnv, cluster = cluster.accelerator, sharedDatabases = shared.databases)
    }
    .add(sharedDatabaseDesign)

  // Reached with the settings of the engine that serves them
  private def sharedDatabaseDesign: Design = Design
    .newSilentDesign
    // The job store opens the state, which has the databases that users created
    .bindProvider { (conf: WvletServerConfig, profile: Profile, state: StateStores, _: JobStore) =>
      val engine = profile.connectors.find(WvletEngineSession.isInProcess)
      SharedDatabasesOfServer(
        conf
          .databases
          .map(p =>
            ServerDatabases(
              Path.of(p),
              engine.fold(S3Settings.default)(S3Settings.of),
              created = state.store.map(StateDatabases(_))
            )
          )
      )
    }
    .onShutdown(_.close())

  /**
    * Script runner sessions and the query service. A separate method from `design`, whose DI
    * expansion would pass the JVM's method size limit
    */
  private def queryDesign(
      resolvedConf: WvletServerConfig,
      queryConfig: QueryManagerConfig,
      access: AccessControl,
      audit: AccessAuditLog
  ): Design = Design
    .newSilentDesign
    .bindProvider[Profile, WvletScriptRunnerConfig] { (profile: Profile) =>
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = profile.defaultEngine.catalog,
        schema = profile.defaultEngine.schema,
        // Each session runs as the principal of its requests (ScriptRunnerSessions.withRunner)
        principal = Principal.admin,
        accessControl = access,
        accessAudit = audit
      )
    }
    .bindSingleton[SessionServices]
    // One script runner (compiler + executor) per client session, so concurrent sessions
    // racing `use` statements cannot corrupt each other's active engine (#1867). Explicit
    // provider: the idle-timeout parameter should not be DI-resolved
    .bindProvider {
      (
          workEnv: WorkEnv,
          config: WvletScriptRunnerConfig,
          connectorProvider: ConnectorProvider,
          services: SessionServices
      ) =>
        ScriptRunnerSessions(
          workEnv,
          config,
          connectorProvider,
          services.threads,
          services.taskQueue,
          ScriptRunnerSessions.DefaultIdleTimeout,
          // Canceling the query interrupts its flow
          services.machines.commandsOf(_, outlivesRun = false)
        )
    }
    // Durable server state: a restart marks the queries it interrupted as failed
    .bindProvider[WvletServerConfig, StateStores, JobStore] { (conf, state) =>
      val store = JobStore.open(conf.jobStoreConfig, () => state.open())
      // The cluster may go on with queries, once it runs ([[recoverQueries]])
      store.recover(
        java.time.Instant.now(),
        keep = conf.clusterExchange.isDefined && DurableQueries.isQuery(_)
      )
      store.start()
      store
    }
    .onShutdown(_.close())
    .add(queryServiceDesign(resolvedConf, queryConfig, access, audit))

  // Apart from `queryDesign` for the same reason
  private def queryServiceDesign(
      resolvedConf: WvletServerConfig,
      queryConfig: QueryManagerConfig,
      access: AccessControl,
      audit: AccessAuditLog
  ): Design = Design
    .newSilentDesign
    .bindSingleton[QueryCounters]
    // Explicit provider: the config, listener, and id generator have no DI bindings. Events go
    // to JSON lines next to the server log and to the job store
    .bindProvider {
      (
          sessions: ScriptRunnerSessions,
          jobs: JobStore,
          counters: QueryCounters,
          cluster: ServerCluster
      ) =>
        // Set when the service starts, not when the design is built: every in-process engine the
        // sessions create from now on shares the server's pool
        val memoryPool = queryConfig.newMemoryPool()
        MemoryPool.setProcessPool(memoryPool)
        info(s"Engine memory: ${memoryPool}")
        val usage   = resolvedConf.newUsageTracker(jobs)
        val queries = QueryService(
          sessions,
          queryConfig,
          QueryEventListener.all(
            UnrecordedUsers(
              resolvedConf.unrecordedUsers.toSet,
              QueryEventListener.all(
                JsonLinesQueryEventLogger(resolvedConf.queryEventLogFolder),
                JobRecorder(jobs)
              )
            ),
            counters,
            usage
          ),
          QueryIdGenerator(),
          memoryPool,
          access,
          // Disposable: a restarted server has no query to serve them for
          IOPath.of(resolvedConf.workEnv.targetFolder, "results"),
          Some(audit),
          cluster.checked(
            resolvedConf.loadQueueConfig().checkedPools(resolvedConf.loadMachineConfig())
          ),
          () => cluster.shortage,
          Option.when(cluster.hasExchange)(
            ClusterDurableQueries(cluster, access, Some(audit), resolvedConf.unrecordedUsers.toSet)
          ),
          jobs.runsOf(_),
          usage
        )
        cluster.watchWaiting { () =>
          val waits = queries.admission.heldBack
          WaitingJobs(
            withoutWorker = waits.getOrElse(JobResource.Workers, 0),
            shortOfMemory = waits.getOrElse(JobResource.WorkerMemory, 0)
          )
        }
        queries
    }

  // Apart from `design`, whose bytecode is near the JVM's limit for one method
  private def jobDesign(access: AccessControl, queryConfig: QueryManagerConfig): Design = Design
    .newSilentDesign
    .add(admissionDesign)
    .add(flowJobDesign(access, queryConfig))
    .add(workFolderDesign)
    .bindImpl[JobApi, JobApiImpl]
    .bindImpl[QueueApi, QueueApiImpl]

  private def workFolderDesign: Design = Design.newSilentDesign.bindSingleton[WorkFolderFlowRuns]

  // A provider takes five dependencies at most
  private case class MachineTaskParts(
      launchers: QuerierLaunchers,
      archiveOf: String => Option[TaskLogArchive]
  )

  private def machineDesign: Design = Design
    .newSilentDesign
    .bindProvider {
      (
          machines: MachineConfig,
          store: JobStore,
          access: AccessControl,
          audit: AccessAuditLog,
          parts: MachineTaskParts
      ) =>
        MachineTasks(
          store,
          machines,
          access,
          audit,
          launchers = parts.launchers.byPool,
          archiveOf = parts.archiveOf
        )
    }
    .onShutdown(_.close())
    .bindProvider { (launchers: QuerierLaunchers, state: StateStores) =>
      MachineTaskParts(launchers, name => state.store.map(_.taskLogs(name)))
    }
    .add(machineConfigDesign)
    .add(launcherDesign)
    .bindImpl[MachineApi, MachineApiImpl]

  private def machineConfigDesign: Design = Design
    .newSilentDesign
    .bindProvider((conf: WvletServerConfig) => conf.loadMachineConfig())

  private def launcherDesign: Design = Design
    .newSilentDesign
    .bindProvider { (conf: WvletServerConfig, machines: MachineConfig) =>
      QuerierLaunchers.of(machines, s"http://localhost:${conf.port}", conf.resolvedJobsDir)
    }

  // Each part is apart because the JVM limits the size of a method
  private def admissionDesign: Design = Design
    .newSilentDesign
    .bindProvider((queries: QueryService) => queries.admission)
    .bindProvider { (cluster: ServerCluster, profile: Profile) =>
      StageCluster(
        profile.connectors.exists(WvletEngineSession.isInProcess),
        () => cluster.accelerator
      )
    }
    .bindSingleton[QueueLimitStore]

  private def flowJobDesign(access: AccessControl, queryConfig: QueryManagerConfig): Design = Design
    .newSilentDesign
    .bindProvider((cluster: StageCluster, shared: SharedDatabasesOfServer) =>
      FlowResources(cluster, shared)
    )
    // Flow runs share the queues of the queries. Closed first, so that waiting runs stay waiting
    .bindProvider {
      (
          store: JobStore,
          admission: JobAdmission,
          threads: ThreadManager,
          machines: MachineTasks,
          resources: FlowResources
      ) =>
        FlowJobs(
          store,
          admission,
          access,
          threads,
          resources.cluster,
          machines.commandsOf(_, outlivesRun = true),
          MachineStagePools(machines),
          queryConfig.maxQueryRunTime,
          resources.shared.databases
        )
    }
    .onShutdown(_.close())

  // Apart from `design` for the same reason
  private def apiDesign: Design = Design
    .newSilentDesign
    .bindImpl[FrontendApi, FrontendApiImpl]
    .bindImpl[FileApi, FileApiImpl]
    .bindImpl[TaskApi, TaskApiImpl]
    .add(flowApiDesign)

  private def flowApiDesign: Design = Design.newSilentDesign.bindImpl[FlowApi, FlowApiImpl]

  private def monitorDesign: Design = Design
    .newSilentDesign
    .bindProvider(MonitorApiImpl.of)
    .onShutdown(_.close())

  // Go on with the durable queries that the last run of the server left, and end the others
  private def recoverQueries(jobs: JobStore, queries: QueryService): Unit =
    val (left, unreadable) = queries.leftOf(jobs.active().filter(DurableQueries.isQuery))
    jobs.recover(
      java.time.Instant.now(),
      keep = j => left.exists(_.query.queryId == j.jobId),
      why = j => unreadable.get(j.jobId)
    )
    left.foreach(queries.resume)

  // Before schedules and requests bring new jobs, the ones that waited take their places
  private def recoverJobs(session: Session, tokens: Option[ApiTokens]): Unit =
    session.build[JobStore]
    tokens.foreach(_.load())
    session.build[QueueLimitStore].load()
    recoverQueries(session.build[JobStore], session.build[QueryService])
    session.build[MachineTasks].start()
    val projectRuns    = session.build[ProjectFlowRuns]
    val workFolderRuns = session.build[WorkFolderFlowRuns]
    session
      .build[FlowJobs]
      .recover { job =>
        if job.spec.project.isDefined then
          projectRuns.bodyOf(job.spec)
        else
          workFolderRuns.bodyOf(job.spec)
      }

  // Reads the state that this server just took over, before anything asks for it
  private def startState(
      session: Session,
      access: AccessControl,
      audit: AccessAuditLog
  ): StateStores =
    val jobs  = session.build[JobStore]
    val state = session.build[StateStores]
    access match
      case a: StateAccessControl =>
        a.load()
      case _ =>
    audit.start()
    state.watch(jobs)
    state

  // Opens the OLTP stores that are mirrored or that several servers keep, so that they go on after a
  // restart without waiting for the first query
  private def openMirrors(session: Session): Unit =
    val provider = session.build[ConnectorProvider]
    session
      .build[Profile]
      .connectors
      .filter(c => c.properties.contains("mirror") || c.properties.contains("logNodes"))
      .foreach { c =>
        try
          provider.getConnector(c)
        catch
          case NonFatal(e) =>
            warn(
              s"Connector '${c.name}' could not be opened, so its store isn't kept up to date: " +
                e.getMessage
            )
      }

  // Apart from `design`, as each `build` expands to the description of its type
  private def clusterOf(session: Session): ServerCluster = session.build[ServerCluster]

  // Apart from `design` for the same reason
  private def rpcHandler(
      session: Session,
      frontendApi: FrontendApi,
      access: AccessControl,
      audit: AccessAuditLog
  ): MultiRpcHandler =
    val accessApi = AccessApiImpl(access, audit, session.build[ProjectStore])
    // Server files and the worker protocol have no grants yet. Projects and their flow runs
    // check grants per call (ProjectAuthorizer, ProjectFlowRuns.canSee)
    val adminOnly = Seq(
      RPCRouter.of[FileApi](session.build[FileApi]),
      RPCRouter.of[TaskApi](session.build[TaskApi])
    )
    MultiRpcHandler(
      Seq(
        RPCRouter.of[FrontendApi](frontendApi),
        RPCRouter.of[ProjectApi](session.build[ProjectApi]),
        RPCRouter.of[FlowApi](session.build[FlowApi]),
        RPCRouter.of[AccessApi](accessApi)
      ) ++ jobRouters(session) ++ adminOnly,
      adminOnly,
      access.isAdmin
    )

  end rpcHandler

  // The job history has the queries that the service doesn't hold any more
  private def queryHttpApi(session: Session): QueryHttpApi =
    val jobs = session.build[JobApi]
    QueryHttpApi(
      session.build[QueryService],
      (queryId, request) =>
        try
          Some(jobs.getJob(JobRequest(queryId), request.attributes))
        catch
          case e: ServiceException if e.status == ServiceStatus.NOT_FOUND_U5 =>
            None
    )

  private def jobRouters(session: Session): Seq[RPCRouter] = Seq(
    RPCRouter.of[JobApi](session.build[JobApi]),
    RPCRouter.of[QueueApi](session.build[QueueApi]),
    RPCRouter.of[MachineApi](session.build[MachineApi]),
    RPCRouter.of[MonitorApi](session.build[MonitorApiImpl])
  )

  def design(config: WvletServerConfig): Design =
    // Before anything can run a query or open a connector's tables. A server's queries come from
    // others, so this is never undone for the life of the process
    RemoteAccess.setProcessPolicy(config.remoteAccessPolicy)
    WebhookTargets.setProcess(config.webhookTargets)
    DuckDBFileAccess.setProcessAllowed(config.duckdbExternalAccess)
    if config.duckdbExternalAccess then
      warn(
        "Queries on DuckDB connectors may open any local or remote file with this server's access " +
          "(--duckdb-external-access)"
      )
    // Queries of others run no user code
    UdfPolicy.restrictProcess(UdfPolicy.server)
    JdbcDriver.setAutoInstall(config.allowDriverInstall)
    // A server would hold a GPU memory pool for its life: offload only with a connector's `gpu: true`
    Accelerators.setEnabledByDefault(false)
    if config.allowRemote.nonEmpty || config.locationConfig.paths.nonEmpty then
      info(s"Queries may read remote files under: ${config.remoteAccessPolicy}")
    if config.allowWebhooks.nonEmpty then
      info(s"Flows may post webhooks to: ${config.webhookTargets}")
    // Bind the actual port that was acquired so downstream consumers of
    // WvletServerConfig observe the same port the HTTP server is listening on.
    val port         = unusedPortFrom(config.port)
    val resolvedConf = config.copy(port = port)
    val queryConfig  = resolvedConf.queryManagerConfig
    val state        = resolvedConf.newStateStores()
    val access       = resolvedConf.loadAccessControl(state)
    val profile      = profileOf(resolvedConf)
    if !access.isAllowAll then
      info(s"Queries are checked against the access policy ${resolvedConf.accessPolicy.get}")
      // A catalog grant must name one connection
      profile.checkServedCatalogs()
    val authenticators = resolvedConf.loadAuthenticators()
    resolvedConf.checkAuthentication(authenticators, access)
    val cluster = resolvedConf.serverClusterConfig()
    if state.store.isDefined then
      // A server that can't start must not take the state from one that runs
      resolvedConf.loadQueueConfig().checkedPools(resolvedConf.loadMachineConfig())
      resolvedConf.databases.foreach(p => DatabaseConfig.read(Path.of(p)))
    // Without a policy nothing is checked, so there is nothing to audit
    val audit = AccessAuditLog(
      Option.when(!access.isAllowAll)(resolvedConf.accessEventLogFolder),
      archive =
        if access.isAllowAll then
          None
        else
          state.store.map(s => AuditArchive(s.storage(AuditArchive.Folder)))
    )
    // In the folder that the job store locks, and loaded only then, so that one server owns the file
    val tokens =
      Option.when(authenticators.exists(_.identifiesUsers))(
        ApiTokens(
          state
            .store
            .fold(FileTokenStore(Path.of(resolvedConf.resolvedJobsDir, WvletServer.TokenFile)))(
              StateTokenStore(_)
            ),
          authenticators,
          audit,
          maxLifetime = scala.concurrent.duration.Duration(resolvedConf.maxTokenDays, "days")
        )
      )
    Design
      .newSilentDesign
      .bindInstance[WvletServerConfig](resolvedConf)
      .bindInstance[WorkEnv](resolvedConf.workEnv)
      .bindInstance[Profile](profile)
      .bindInstance[StateStores](state)
      .onShutdown(_.close())
      .bindInstance[AccessAuditLog](audit)
      .onShutdown(_.close())
      .add(connectorDesign(cluster))
      .add(queryDesign(resolvedConf, queryConfig, access, audit))
      .add(apiDesign)
      .add(jobDesign(access, queryConfig))
      .add(machineDesign)
      .add(monitorDesign)
      .add(projectDesign(resolvedConf.resolvedProjectsDir, access, authenticators ++ tokens))
      // Durable by default: queued and in-flight attempts survive a server restart. They are in the
      // folder of the jobs, which the job store has locked, since a start offers them to workers
      .bindProvider[JobStore, StateStores, TaskQueue] { (jobs: JobStore, state: StateStores) =>
        val queue = TaskQueue(
          state
            .store
            .map(s => JournaledItemStore(s.itemJournal))
            .getOrElse(ItemStores.inFolder(Path.of(jobs.config.dir)))
        )
        queue.startLeaseSweeper(WvletServer.LeaseSweepIntervalMillis)
        queue
      }
      .onShutdown { queue =>
        queue.close()
        queue.store.close()
      }
      .bindSingleton[StaticContentApi]
      .bindProvider[Session, HttpServer] { (session: Session) =>
        val frontendApi = session.build[FrontendApi]
        // Listening before the server is ready, so that workers can join
        val cluster = clusterOf(session)
        cluster.start()
        val state = startState(session, access, audit)
        recoverJobs(session, tokens)
        openMirrors(session)
        session.build[ProjectFlowRuns].start()
        val staticApi = session.build[StaticContentApi]
        val rpc       = rpcHandler(session, frontendApi, access, audit)
        if authenticators.nonEmpty then
          info(s"RPC requests need a bearer token: ${authenticators.mkString(", ")}")
        val statements = StatementHandler(session.build[QueryService])
        val queryApi   = queryHttpApi(session)
        val tokenApi   = TokenHttpApi(tokens, access)
        val usageApi   = UsageHttpApi(session.build[QueryService].usage, access)
        val icebergApi = IcebergHttpApi(
          () =>
            ConnectorCatalogs.readableDatabases(
              session.build[ConnectorProvider],
              session.build[Profile]
            ),
          session
            .build[Profile]
            .connectors
            .find(WvletEngineSession.isInProcess)
            .fold(S3Settings.default)(S3Settings.of),
          access,
          audit
        )
        val counters         = session.build[QueryCounters]
        def scrape(): String = ServerMetrics.render(
          frontendApi.getClusterInfo,
          counters,
          cluster.cluster.map(_.coordinator.stats)
        )
        val api: RxHttpHandler =
          request =>
            if StatementHandler.handles(request.path) then
              statements.handle(request)
            else if QueryHttpApi.handles(request.path) then
              queryApi.handle(request)
            else if TokenHttpApi.handles(request.path) then
              tokenApi.handle(request)
            else if UsageHttpApi.handles(request.path) then
              usageApi.handle(request)
            else if IcebergHttpApi.handles(request.path) then
              icebergApi.handle(request)
            else if ServerMetrics.isScrape(request) then
              Rx.single(ServerMetrics.response(scrape()))
            else
              rpc.handle(request)
        val handler = withLoginConfig(
          withQueriers(
            withStaticFallback(withAuthentication(api, authenticators, tokens), staticApi),
            rpc,
            session.build[MachineTasks].launchedCaller
          ),
          resolvedConf.loginConfig
        )
        httpServerConfig(
          port,
          state.guard(
            ServerMetrics.withHealth(
              IcebergHttpApi.withErrorShape(
                JsonHttpApi.withErrorShape(
                  CrossSiteRequests.refuse(handler, resolvedConf.allowedHosts)
                )
              ),
              () => session.build[JobStore].failure
            )
          ),
          resolvedConf.host,
          resolvedConf.allowedHosts
        ).start()
      }
      .onShutdown(_.stop())

  end design

  private def newTestDir(name: String): String =
    val base = IOPath.of("target", s"test-${name}")
    FileSystem.createDirectoryIfNotExists(base)
    FileSystem.createTempDirectory(name, Some(base)).toString

  // Bind port = 0 so the design's unusedPortFrom helper acquires whichever local
  // port the OS hands back — same effect the dropped airframe IOUtil.unusedPort had.
  def testDesign: Design = testDesign(WvletServerConfig(port = 0))

  def testDesign(config: WvletServerConfig): Design = design(
    config.copy(
      port = 0,
      // One job store per server: a store folder is locked by the server that opens it
      jobsDir = config.jobsDir.orElse(Some(newTestDir(ServerState.Jobs))),
      projectsDir = config.projectsDir.orElse(Some(newTestDir(ServerState.Projects)))
    )
  ).bindProvider { (server: HttpServer) =>
    // Force the JVM HTTP channel factory before constructing the client.
    // HttpCompat (which auto-registers the factory) is package-private, so we
    // can't trigger its static init from outside wvlet.uni.http. Calling
    // setDefaultChannelFactory directly is idempotent and matches what
    // HttpCompat would do.
    Http.setDefaultChannelFactory(JVMHttpChannelFactory)
    FrontendRPC.newRPCSyncClient(
      Http.client.withBaseUri(s"http://localhost:${server.localPort}").newSyncClient
    )
  }

end WvletServer

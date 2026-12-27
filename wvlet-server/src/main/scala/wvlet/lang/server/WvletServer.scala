package wvlet.lang.server

import wvlet.lang.api.{StatusCode, UrlRedaction}
import wvlet.lang.compiler.remote.DuckDBFileAccess
import wvlet.lang.compiler.remote.{RemoteAccess, RemoteAccessPolicy, RemoteLocation}
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.access.AccessApi.LoginConfig
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.frontend.{FileApi, FrontendApi, FrontendRPC}
import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.task.TaskApi
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.OS
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.runner.engine.Accelerators
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.distributed.ClusterTls
import wvlet.lang.engine.distributed.ClusterTlsConfig
import wvlet.lang.engine.distributed.ClusterToken
import wvlet.lang.engine.distributed.ScalingPolicy
import wvlet.lang.engine.distributed.WaitingJobs
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.activity.{ItemStores, TaskQueue}
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.runner.{ThreadManager, WvletScriptRunnerConfig}
import wvlet.lang.runner.access.AccessControlRegistry
import wvlet.lang.access.{AccessControl, Principal}
import wvlet.lang.server.auth.{
  ApiKeyAuthenticator,
  Authenticator,
  OidcAuthenticator,
  OidcClaimMapping,
  StaticTokenAuthenticator
}
import wvlet.uni.auth.AuthFilter
import wvlet.uni.cli.launcher.option
import wvlet.uni.control.Control.withResource
import wvlet.uni.io.IO
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.lang.api.v1.job.JobApi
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
import wvlet.lang.server.job.MachineApiImpl
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.MachineStagePools
import wvlet.lang.server.job.MachineTasks
import wvlet.lang.server.job.QuerierLaunchers
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.server.monitor.MonitorApiImpl
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.server.job.QueueLimitStore
import wvlet.lang.server.job.StageCluster
import wvlet.lang.server.job.QueueApiImpl
import wvlet.lang.server.job.QueueConfig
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

import scala.concurrent.duration.Duration
import scala.concurrent.duration.FiniteDuration
import scala.util.Try
import scala.util.control.NonFatal

case class WvletServerConfig(
    @option(prefix = "-p,--port", description = "Web UI server port. default:9090")
    port: Int = 9090,
    @option(
      prefix = "--host",
      description =
        "Address to listen on. Other than loopback, it needs --oidc-issuer or --api-keys. default:127.0.0.1"
    )
    host: String = "127.0.0.1",
    @option(
      prefix = "--allowed-host",
      description =
        "Also answer requests for this host name, such as wvlet.example.com, which a proxy passes on. *.example.com allows every name under it. Repeatable. default: only localhost, or any name with another --host"
    )
    allowedHosts: Seq[String] = Nil,
    @option(prefix = "-w", description = "Working directory")
    workDir: String = ".",
    @option(prefix = "--profile", description = "Profile to use")
    profile: Option[String] = None,
    @option(prefix = "--catalog", description = "Context database catalog to use")
    catalog: Option[String] = None,
    @option(prefix = "--schema", description = "Context database schema to use")
    schema: Option[String] = None,
    @option(prefix = "--open", description = "Open the web UI in a browser (macOS)")
    openBrowser: Boolean = false,
    @option(
      prefix = "--quit-immediately",
      description = "Quit the server immediately after starting. Only for boot testing"
    )
    quitImmediately: Boolean = false,
    @option(
      prefix = "--tpch",
      description = "Load small demo TPC-H tables (scale factor 0.01, or tpchScaleFactor)"
    )
    prepareTPCH: Boolean = false,
    @option(
      prefix = "--auth-token",
      description =
        "Require this bearer token on RPC requests. Prefer the WVLET_SERVER_TOKEN environment variable to keep the secret out of the process list"
    )
    authToken: Option[String] = None,
    @option(
      prefix = "--api-keys",
      description =
        "Accept the API keys in this file (api-keys.json, SHA-256 hashes), each with its user, groups, and org"
    )
    apiKeys: Option[String] = None,
    @option(
      prefix = "--oidc-issuer",
      description =
        "Accept ID or access tokens (JWTs) of this OpenID Connect issuer, exactly as tokens carry it in iss"
    )
    oidcIssuer: Option[String] = None,
    @option(
      prefix = "--oidc-audience",
      description = "The audience (aud) OIDC tokens must carry, usually the client id"
    )
    oidcAudience: Option[String] = None,
    @option(
      prefix = "--oidc-client-id",
      description =
        "The public OAuth client (no secret) of browser sign-in; its ID tokens are accepted"
    )
    oidcClientId: Option[String] = None,
    @option(
      prefix = "--oidc-cli-client-id",
      description =
        "The public OAuth client of `wvlet login` (device flow). default: --oidc-client-id"
    )
    oidcCliClientId: Option[String] = None,
    @option(
      prefix = "--oidc-user-claim",
      description = "The token claim naming the user; sub if a token lacks it. default:email"
    )
    oidcUserClaim: String = "email",
    @option(
      prefix = "--oidc-groups-claim",
      description = "The token claim listing the user's groups. default:groups"
    )
    oidcGroupsClaim: String = "groups",
    @option(prefix = "--oidc-org-claim", description = "The token claim naming the user's org")
    oidcOrgClaim: Option[String] = None,
    @option(prefix = "--oidc-org", description = "The org of users whose tokens name none")
    oidcOrg: Option[String] = None,
    @option(
      prefix = "--max-running-queries",
      description = "Queries running at once; others wait in the queue. default: half the CPUs"
    )
    maxRunningQueries: Option[Int] = None,
    @option(
      prefix = "--max-queued-queries",
      description = "Queries waiting to run; submissions past it are rejected. default:1000"
    )
    maxQueuedQueries: Option[Int] = None,
    @option(
      prefix = "--queues",
      description =
        "Job queues and the rules that choose one for each query (queues.jsonc). default: the queues.jsonc beside --access-policy if there is one, else a single queue"
    )
    queues: Option[String] = None,
    @option(
      prefix = "--max-query-memory",
      description =
        "Memory one wvlet-engine query may hold (e.g. 2GB) before it fails. default: no limit"
    )
    maxQueryMemory: Option[String] = None,
    @option(
      prefix = "--memory-pool-size",
      description =
        "Memory wvlet-engine queries may hold together (e.g. 8GB) before queued queries wait. default: 70% of the heap"
    )
    memoryPoolSize: Option[String] = None,
    @option(
      prefix = "--low-memory-killer-delay",
      description =
        "How long wvlet-engine queries may stay over the memory pool size before the largest one fails (e.g. 10s, or off). default: 5s"
    )
    lowMemoryKillerDelay: Option[String] = None,
    @option(
      prefix = "--allow-remote",
      description =
        "Let queries read remote files under this prefix (e.g. s3://bucket/sales/ or https://data.example.com/). Repeatable. default: none"
    )
    allowRemote: Seq[String] = Nil,
    @option(
      prefix = "--duckdb-external-access",
      description =
        "Let queries on DuckDB connectors open local and remote files, attach databases, and load extensions, with the server's access. default: off"
    )
    duckdbExternalAccess: Boolean = false,
    @option(
      prefix = "--allow-driver-install",
      description =
        "Let queries install a missing JDBC driver (duckdb, snowflake) on first use. default: off"
    )
    allowDriverInstall: Boolean = false,
    @option(
      prefix = "--access-policy",
      description =
        "Check each query against the grants in this access policy file (access.json). default: none, every query may touch everything"
    )
    accessPolicy: Option[String] = None,
    @option(
      prefix = "--projects-dir",
      description =
        "Folder of deployed project revisions (durable server state). default: <work>/.wvlet/projects"
    )
    projectsDir: Option[String] = None,
    @option(
      prefix = "--jobs-dir",
      description =
        "Folder of the job store and its job history database (durable server state). default: <work>/.wvlet/jobs"
    )
    jobsDir: Option[String] = None,
    @option(
      prefix = "--job-retention",
      description = "How long finished jobs stay in the job history (e.g. 30d, 12h). default:90d"
    )
    jobRetention: Option[String] = None,
    @option(
      prefix = "--unrecorded-user",
      description =
        "Keep the successful queries and statements of this user out of the job history and the query event log, e.g. of a program that writes every few seconds. Repeatable. Needs --api-keys or --oidc-issuer. default: none"
    )
    unrecordedUsers: Seq[String] = Nil,
    @option(
      prefix = "--job-log",
      description =
        "Record jobs in a log under this object store folder (e.g. s3://bucket/wvlet-jobs) instead of --jobs-dir. One server at a time; needs a private bucket. default: none"
    )
    jobLog: Option[String] = None,
    @option(
      prefix = "--cluster-port",
      description =
        "Coordinate a cluster: `wvlet cluster worker` processes join on this port with the token in WVLET_CLUSTER_TOKEN or the file WVLET_CLUSTER_TOKEN_FILE. default: no cluster"
    )
    clusterPort: Option[Int] = None,
    @option(
      prefix = "--cluster-host",
      description =
        "Address the cluster port listens on; workers on other hosts need one they can reach (e.g. 0.0.0.0). default:127.0.0.1"
    )
    clusterHost: String = "127.0.0.1",
    @option(
      prefix = "--cluster-mode",
      description =
        "Where wvlet-engine queries run: auto (large ones on the cluster), local, or cluster. default:auto"
    )
    clusterMode: String = "auto",
    @option(
      prefix = "--cluster-workers",
      description =
        "Start and stop cluster workers, on this machine or with --cluster-worker-launcher elsewhere, as queries need them: at least and at most this many, e.g. 0-4. default: none, workers are started by hand"
    )
    clusterWorkers: Option[String] = None,
    @option(
      prefix = "--cluster-worker-idle",
      description =
        "How long a worker of --cluster-workers may be unneeded before it stops (e.g. 30s, 10m). default:5m"
    )
    clusterWorkerIdle: Option[String] = None,
    @option(
      prefix = "--cluster-worker-memory",
      description =
        "Heap of each worker of --cluster-workers (e.g. 8GB). default: half of the machine's memory, divided by the most workers"
    )
    clusterWorkerMemory: Option[String] = None,
    @option(
      prefix = "--cluster-worker-launcher",
      description =
        "Start the workers of --cluster-workers as containers on AWS ECS, with the settings in this JSON file. default: as processes on this machine"
    )
    clusterWorkerLauncher: Option[String] = None,
    @option(
      prefix = "--cluster-max-query-memory",
      description =
        "Memory one query may hold on all cluster workers together (e.g. 64GB) before it fails. default: no limit"
    )
    clusterMaxQueryMemory: Option[String] = None,
    @option(
      prefix = "--cluster-exchange",
      description =
        "Keep what the tasks of long cluster queries exchange in this object store folder (e.g. s3://bucket/wvlet-exchange), so that they go on after a worker is lost. Needs a private bucket. default: none"
    )
    clusterExchange: Option[String] = None,
    @option(
      prefix = "--cluster-durable-after",
      description =
        "The expected run time from which a query uses --cluster-exchange (e.g. 30m, 2h). default:1h"
    )
    clusterDurableAfter: Option[String] = None,
    @option(
      prefix = "--machines",
      description =
        "Run commands of users on the machines in this file (machines.jsonc), under a runner on each machine. Needs --auth-token, --api-keys, or --oidc-issuer. default: none, the server runs no commands"
    )
    machines: Option[String] = None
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
        durableAfter = clusterDurableAfter.map(WvletServerConfig.parseDurableAfter),
        workers = workers
      ).withMemoryLimits(
        clusterMaxQueryMemory.map(QueryManagerConfig.parseBytes),
        queryManagerConfig.lowMemoryKillerDelay
      )
    }

  private def serverWorkersConfig(isTls: => Boolean): Option[ServerWorkersConfig] =
    def bad(msg: String) = throw StatusCode.INVALID_ARGUMENT.newException(msg)
    if clusterWorkers.isDefined && clusterPort.isEmpty then
      bad("--cluster-workers needs a cluster: start the server with --cluster-port too")
    if clusterWorkers.isEmpty && (clusterWorkerIdle.isDefined || clusterWorkerMemory.isDefined) then
      bad("--cluster-worker-idle and --cluster-worker-memory need --cluster-workers")
    if clusterWorkers.isEmpty && clusterWorkerLauncher.isDefined then
      bad("--cluster-worker-launcher needs --cluster-workers")
    if clusterWorkerLauncher.isDefined && clusterWorkerMemory.isDefined then
      bad(
        "--cluster-worker-memory is for workers on this machine. The task definition sets the " +
          "memory of those that --cluster-worker-launcher starts"
      )
    val ecs = clusterWorkerLauncher.map(EcsWorkerConfig.load)
    ecs.foreach { c =>
      if ServerCluster.isLoopback(clusterHost) then
        bad(
          s"Workers on ECS can't reach --cluster-host ${clusterHost}. Use an address of this host " +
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
      bad("--cluster-exchange needs a cluster: start the server with --cluster-port too")
    if clusterDurableAfter.isDefined && clusterExchange.isEmpty then
      bad("--cluster-durable-after needs --cluster-exchange, where long queries keep their data")
    clusterExchange.foreach { uri =>
      WvletServerConfig.checkPrivateFolder(
        "--cluster-exchange",
        uri,
        "intermediate rows",
        allowRemote,
        duckdbExternalAccess
      )
      jobLog
        .filter(WvletServerConfig.overlaps(uri, _))
        .foreach(log =>
          bad(s"--cluster-exchange ${uri} overlaps --job-log ${log}. Use two folders")
        )
    }

  /** What the server's queries may read remotely: only the paths under `--allow-remote` */
  def remoteAccessPolicy: RemoteAccessPolicy = RemoteAccessPolicy.allowPrefixes(allowRemote)

  /** The folder of the daily query event logs (`query-events-yyyy-MM-dd.jsonl`) */
  def queryEventLogFolder: String = s"${workEnv.targetFolder}/logs"

  /**
    * The policy every session's statements are checked against. Opened once at startup, so a
    * missing or invalid policy stops the server instead of leaving it open
    */
  def loadAccessControl(): AccessControl = accessPolicy
    .map(AccessControlRegistry.load)
    .getOrElse(AccessControl.allowAll)

  /**
    * The server's queues: from `--queues`, else from a `queues.jsonc` beside the access policy,
    * else one `default` queue. An invalid file stops the server
    */
  def loadQueueConfig(): QueueConfig = queues
    .orElse(
      accessPolicy
        .map(p =>
          IOPath.parse(p.stripPrefix("file:")).parent.getOrElse(IOPath.of(".")) /
            QueueConfig.FileName
        )
        .filter(FileSystem.exists)
        .map(_.path)
    )
    .map(QueueConfig.load)
    .getOrElse(QueueConfig.default)

  /** The machines that run tasks; none without `--machines` */
  def loadMachineConfig(): MachineConfig = machines.fold(MachineConfig.none)(MachineConfig.load)

  /** The folder of the projects deployed with `wvlet deploy` */
  def resolvedProjectsDir: String = projectsDir.getOrElse(
    // Not under targetFolder: without .wv files it is a cache folder, and target/ is disposable
    s"${workDir.stripSuffix("/")}/.wvlet/projects"
  )

  /** The folder of the job store */
  def resolvedJobsDir: String = jobsDir.getOrElse(s"${workDir.stripSuffix("/")}/.wvlet/jobs")

  /** Where the job store lives and how long it keeps finished jobs */
  def jobStoreConfig: JobStoreConfig =
    val c = JobStoreConfig(resolvedJobsDir)
    val r = jobRetention.fold(c)(r => c.withRetention(WvletServerConfig.parseRetention(r)))
    jobLog.fold(r) { uri =>
      WvletServerConfig.checkJobLog(uri, allowRemote, duckdbExternalAccess)
      r.withLog(uri)
    }

  /** The effective bearer token: the explicit option, else the WVLET_SERVER_TOKEN env variable */
  def resolvedAuthToken: Option[String] = authToken.orElse(sys.env.get("WVLET_SERVER_TOKEN"))

  /** The audiences accepted in OIDC tokens: `--oidc-audience` and the sign-in clients */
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
            "--oidc-issuer needs --oidc-audience or --oidc-client-id, the client id tokens are " +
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
    if !WvletServer.isLoopback(host) && !identifies then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Listening on ${host} needs --oidc-issuer or --api-keys, so requests carry a user. " +
            "--auth-token alone gives every holder admin access"
        )
    allowedHosts.foreach(WvletServerConfig.checkAllowedHost)
    // Whoever reaches the proxy would be the admin
    if allowedHosts.nonEmpty && authenticators.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--allowed-host needs --auth-token, --api-keys, or --oidc-issuer: everyone who reaches " +
            "the server through a proxy would be its admin"
        )
    // Without a token, a web page open in a browser on this host could send commands to the port
    if machines.isDefined && authenticators.isEmpty then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--machines needs --auth-token, --api-keys, or --oidc-issuer: whoever reaches this port " +
            "could run commands on the machines"
        )
    if unrecordedUsers.nonEmpty && !identifies then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--unrecorded-user needs --api-keys or --oidc-issuer: without them, requests carry no user"
        )
    if identifies && access.isAllowAll then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "--oidc-issuer and --api-keys need --access-policy: without grants, every user could " +
            "read and change everything"
        )

  end checkAuthentication

end WvletServerConfig

object WvletServerConfig:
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
  ): Unit = checkPrivateFolder("--job-log", uri, "jobs", allowRemote, duckdbExternalAccess)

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
            s"${option} ${uri} overlaps --allow-remote ${p}: every user's queries could read the " +
              s"${data} of all users. Use another folder for one of them"
          )
      }

  /** Whether one of two folders of object stores is the other, or inside it */
  private[server] def overlaps(uri: String, other: String): Boolean =
    // `azure://` and `az://` name the same store
    def location(path: String) =
      val l = RemoteLocation.parse(s"${path.stripSuffix("/")}/")
      val s =
        if l.scheme == "azure" then
          "az"
        else
          l.scheme
      // The log's storage drops extra slashes at the ends of its folder
      (s, l.host, l.path.replaceAll("/+", "/"))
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

  /** A time such as `30m` or `1h`; `0s` for every query on the cluster */
  def parseDurableAfter(s: String): FiniteDuration = finiteDuration(s)
    .filter(_.toMillis >= 0)
    .getOrElse {
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid --cluster-durable-after: ${s} (use e.g. 30m or 1h)")
    }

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
        .newException(s"Invalid --cluster-worker-idle: ${s} (use e.g. 30s or 10m)")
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
        val body   = NullRequestIds.drop(request.content.asString.getOrElse(""))
        val args   = route.codec.decodeParams(body, attributes = request.attributes)
        val result = route.codec.method.call(instance, args*)
        result match
          case rx: Rx[?] =>
            rx.map(v => successResponse(v, route))
              .recover { case e =>
                errorResponse(e)
              }
          case value =>
            Rx.single(successResponse(value, route))
      catch
        case NonFatal(e) =>
          val msg = s"RPC error on ${request.path}: ${UrlRedaction.redact(e.getMessage)}"
          if UrlRedaction.quotesSecret(e) then
            warn(msg)
          else
            warn(msg, e)
          Rx.single(errorResponse(e))

    private def successResponse(value: Any, route: RPCRoute): Response = Response
      .ok
      .addHeader(HttpHeader.XRPCStatus, ServiceStatus.SUCCESS_S0.code.toString)
      .withJsonContent(route.codec.encodeResult(value))

    private def errorResponse(e: Throwable): Response =
      e match
        case rpc: ServiceException =>
          rpc.toResponse
        case _ =>
          ServiceStatus.INTERNAL_ERROR_I0.newException(e.getMessage, e).toResponse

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
      authenticators: Seq[Authenticator]
  ): RxHttpHandler =
    if authenticators.isEmpty then
      request =>
        if request.method != HttpMethod.POST then
          rpc.handle(request)
        else
          rpc.handle(request.withAttribute(Authenticator.identity, Principal.admin))
    else
      val filter = AuthFilter(Authenticator.identity, Authenticator.chain(authenticators))
        .withRealm("wvlet")
      request =>
        if request.method != HttpMethod.POST && !ServerMetrics.isScrape(request) then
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
  def isLoopback(host: String): Boolean =
    host == "localhost" || host == "::1" || host == "[::1]" || host.startsWith("127.")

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
          if resp.status == HttpStatus.NotFound_404 && !StatementHandler.handles(request.path) then
            Rx.single(staticContentApi.serve(request.path))
          else
            Rx.single(resp)
        }

  /** The oldest JDK the server runs on: uni's built-in HTTP server needs virtual threads (24+) */
  val MinJdkVersion: Int = 25

  /** Fail on a JDK that can't run the server, before anything is opened */
  def requireJdk(feature: Int = Runtime.version().feature()): Unit =
    if feature < MinJdkVersion then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"wvlet server needs JDK ${MinJdkVersion} or later, but is running on JDK ${feature}. " +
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
      // Bodies are read and decompressed before the token is checked, so both sizes are capped
      .withMaxContentLength(MaxRequestBodyBytes)
      .withMaxDecompressedRequestSize(MaxRequestBodyBytes)
    if allowedHosts.isEmpty then
      server
    else
      // Setting names replaces uni's default, the loopback names
      val loopback = server.withHost("127.0.0.1").effectiveAllowedHosts
      server.withAllowedHosts((loopback ++ allowedHosts)*)

  def startServer(config: WvletServerConfig): Unit =
    requireJdk()
    design(config)
      .withProductionMode
      .build[HttpServer] { server =>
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
      }

  private def unusedPortFrom(start: Int, counter: Int = 0): Int =
    def isPortAvailable(port: Int): Boolean =
      Try(
        withResource(new java.net.ServerSocket(port)) { socket =>
          socket.close()
        }
      ).isSuccess

    val p = start + counter
    if isPortAvailable(p) then
      if p > start then
        warn(s"port:${start} was already used. Trying port:${p}")
      p
    else
      unusedPortFrom(start, counter + 1)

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
  private def projectDesign(projectsDir: String, access: AccessControl): Design = Design
    .newSilentDesign
    .bindInstance[ProjectAuthorizer](ProjectAuthorizer.of(access))
    .bindInstance[AccessControl](access)
    .bindProvider { (authorizer: ProjectAuthorizer, machines: MachineTasks) =>
      ProjectStore(projectsDir, authorizer, authorizeCommands = machines.requireDeploy)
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
    .bindProvider { (workEnv: WorkEnv, cluster: ServerCluster) =>
      ConnectorProvider(workEnv, cluster = cluster.accelerator)
    }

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
        // Each session runs as the principal of its requests (ScriptRunnerSessions.runnerFor)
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
    .bindProvider[WvletServerConfig, JobStore] { (conf: WvletServerConfig) =>
      val store = JobStore.open(conf.jobStoreConfig)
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
            counters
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
          )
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
  private def jobDesign(access: AccessControl): Design = Design
    .newSilentDesign
    .add(admissionDesign)
    .add(flowJobDesign(access))
    .bindSingleton[WorkFolderFlowRuns]
    .bindImpl[JobApi, JobApiImpl]
    .bindImpl[QueueApi, QueueApiImpl]

  private def machineDesign: Design = Design
    .newSilentDesign
    .bindProvider {
      (
          machines: MachineConfig,
          store: JobStore,
          access: AccessControl,
          audit: AccessAuditLog,
          launchers: QuerierLaunchers
      ) =>
        MachineTasks(store, machines, access, audit, launchers = launchers.byPool)
    }
    .onShutdown(_.close())
    .bindProvider((conf: WvletServerConfig) => conf.loadMachineConfig())
    .bindProvider { (conf: WvletServerConfig, machines: MachineConfig) =>
      QuerierLaunchers.of(machines, s"http://localhost:${conf.port}", conf.resolvedJobsDir)
    }
    .bindImpl[MachineApi, MachineApiImpl]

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

  private def flowJobDesign(access: AccessControl): Design = Design
    .newSilentDesign
    // Flow runs share the queues of the queries. Closed first, so that waiting runs stay waiting
    .bindProvider {
      (
          store: JobStore,
          admission: JobAdmission,
          threads: ThreadManager,
          cluster: StageCluster,
          machines: MachineTasks
      ) =>
        FlowJobs(
          store,
          admission,
          access,
          threads,
          cluster,
          machines.commandsOf(_, outlivesRun = true),
          MachineStagePools(machines)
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
  private def recoverJobs(session: Session): Unit =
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
    if config.allowRemote.nonEmpty then
      info(s"Queries may read remote files under: ${config.remoteAccessPolicy}")
    // Bind the actual port that was acquired so downstream consumers of
    // WvletServerConfig observe the same port the HTTP server is listening on.
    val port         = unusedPortFrom(config.port)
    val resolvedConf = config.copy(port = port)
    val queryConfig  = resolvedConf.queryManagerConfig
    val access       = resolvedConf.loadAccessControl()
    val profile      = profileOf(resolvedConf)
    if !access.isAllowAll then
      info(s"Queries are checked against the access policy ${resolvedConf.accessPolicy.get}")
      // A catalog grant must name one connection
      profile.checkServedCatalogs()
    val authenticators = resolvedConf.loadAuthenticators()
    resolvedConf.checkAuthentication(authenticators, access)
    val cluster = resolvedConf.serverClusterConfig()
    // Without a policy nothing is checked, so there is nothing to audit
    val audit = AccessAuditLog(Option.when(!access.isAllowAll)(resolvedConf.accessEventLogFolder))
    Design
      .newSilentDesign
      .bindInstance[WvletServerConfig](resolvedConf)
      .bindInstance[WorkEnv](resolvedConf.workEnv)
      .bindInstance[Profile](profile)
      .bindInstance[AccessAuditLog](audit)
      .onShutdown(_.close())
      .add(connectorDesign(cluster))
      .add(queryDesign(resolvedConf, queryConfig, access, audit))
      .add(apiDesign)
      .add(jobDesign(access))
      .add(machineDesign)
      .add(monitorDesign)
      .add(projectDesign(resolvedConf.resolvedProjectsDir, access))
      // Durable by default: queued and in-flight attempts survive a server restart
      .bindProvider[WorkEnv, TaskQueue] { (workEnv: WorkEnv) =>
        val queue = TaskQueue(ItemStores.forWorkEnv(workEnv))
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
        recoverJobs(session)
        session.build[ProjectFlowRuns].start()
        val staticApi = session.build[StaticContentApi]
        val rpc       = rpcHandler(session, frontendApi, access, audit)
        if authenticators.nonEmpty then
          info(s"RPC requests need a bearer token: ${authenticators.mkString(", ")}")
        val statements       = StatementHandler(session.build[QueryService])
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
            else if ServerMetrics.isScrape(request) then
              Rx.single(ServerMetrics.response(scrape()))
            else
              rpc.handle(request)
        val handler = withLoginConfig(
          withQueriers(
            withStaticFallback(withAuthentication(api, authenticators), staticApi),
            rpc,
            session.build[MachineTasks].launchedCaller
          ),
          resolvedConf.loginConfig
        )
        httpServerConfig(
          port,
          ServerMetrics.withHealth(handler),
          resolvedConf.host,
          resolvedConf.allowedHosts
        ).start()
      }
      .onShutdown(_.stop())

  end design

  private def newTestJobsDir(): String =
    val base = IOPath.of("target", "test-jobs")
    FileSystem.createDirectoryIfNotExists(base)
    FileSystem.createTempDirectory("jobs", Some(base)).toString

  // Bind port = 0 so the design's unusedPortFrom helper acquires whichever local
  // port the OS hands back — same effect the dropped airframe IOUtil.unusedPort had.
  def testDesign: Design = testDesign(WvletServerConfig(port = 0))

  def testDesign(config: WvletServerConfig): Design = design(
    config.copy(
      port = 0,
      // One job store per server: a store folder is locked by the server that opens it
      jobsDir = config.jobsDir.orElse(Some(newTestJobsDir()))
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

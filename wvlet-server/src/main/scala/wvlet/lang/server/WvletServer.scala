package wvlet.lang.server

import wvlet.lang.api.{StatusCode, UrlRedaction}
import wvlet.lang.compiler.remote.{RemoteAccess, RemoteAccessPolicy}
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.frontend.{FileApi, FrontendApi, FrontendRPC}
import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.task.TaskApi
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.OS
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.runner.engine.Accelerators
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.runner.activity.{ItemStores, TaskQueue}
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.runner.{ThreadManager, WvletScriptRunnerConfig}
import wvlet.lang.runner.access.AccessControlRegistry
import wvlet.lang.access.{AccessControl, Principal}
import wvlet.uni.cli.launcher.option
import wvlet.uni.control.Control.withResource
import wvlet.uni.io.IO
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
import wvlet.uni.rx.Rx

import scala.util.Try
import scala.util.control.NonFatal

case class WvletServerConfig(
    @option(prefix = "-p,--port", description = "Web UI server port. default:9090")
    port: Int = 9090,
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
      prefix = "--allow-udf-dir",
      description =
        "Let queries run script functions (= native '<path>') in this folder, which the server's user must not be able to write. Repeatable. default: none, no user code runs"
    )
    allowUdfDirs: Seq[String] = Nil,
    @option(
      prefix = "--udf-env",
      description = "Pass this environment variable to script functions. Repeatable"
    )
    udfEnv: Seq[String] = Nil,
    @option(
      prefix = "--udf-launcher",
      description = "Run script functions under this command, e.g. an OS sandbox (split at spaces)"
    )
    udfLauncher: Option[String] = None,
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
    projectsDir: Option[String] = None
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

  /** What the server's queries may read remotely: only the paths under `--allow-remote` */
  def remoteAccessPolicy: RemoteAccessPolicy = RemoteAccessPolicy.allowPrefixes(allowRemote)

  /** Which user code the server's queries may run: only scripts under `--allow-udf-dir` */
  def udfPolicy: UdfPolicy = UdfPolicy.serverWith(
    allowUdfDirs,
    env = udfEnv,
    launcher = udfLauncher.toSeq.flatMap(_.trim.split("\\s+")).filter(_.nonEmpty)
  )

  /** The folder of the daily query event logs (`query-events-yyyy-MM-dd.jsonl`) */
  def queryEventLogFolder: String = s"${workEnv.targetFolder}/logs"

  /**
    * The policy every session's statements are checked against. Opened once at startup, so a
    * missing or invalid policy stops the server instead of leaving it open
    */
  def loadAccessControl(): AccessControl = accessPolicy
    .map(AccessControlRegistry.load)
    .getOrElse(AccessControl.allowAll)

  /** The folder of the projects deployed with `wvlet deploy` */
  def resolvedProjectsDir: String = projectsDir.getOrElse(
    // Not under targetFolder: without .wv files it is a cache folder, and target/ is disposable
    s"${workDir.stripSuffix("/")}/.wvlet/projects"
  )

  /** The effective bearer token: the explicit option, else the WVLET_SERVER_TOKEN env variable */
  def resolvedAuthToken: Option[String] = authToken.orElse(sys.env.get("WVLET_SERVER_TOKEN"))

end WvletServerConfig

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
  private class MultiRpcHandler(routers: Seq[RPCRouter]) extends RxHttpHandler with LogSupport:
    private val routeMap: Map[String, (RPCRoute, Any)] =
      routers.flatMap(r => r.routes.map(route => route.path -> (route, r.instance))).toMap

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
        case Some((route, instance)) =>
          handleRPC(request, route, instance)

    private def handleRPC(request: Request, route: RPCRoute, instance: Any): Rx[Response] =
      try
        val body   = request.content.asString.getOrElse("")
        val args   = route.codec.decodeParams(body)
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

  end MultiRpcHandler

  /**
    * Require `Authorization: Bearer <token>` on RPC (POST) requests. Non-POST requests pass through
    * untouched so the static Web UI assets stay reachable; every RPC endpoint — queries, files,
    * flows — rejects with UNAUTHENTICATED unless the token matches (constant-time comparison).
    */
  private def withBearerAuth(rpc: RxHttpHandler, token: String): RxHttpHandler =
    val expected = token.getBytes(java.nio.charset.StandardCharsets.UTF_8)
    (request) =>
      if request.method != HttpMethod.POST then
        rpc.handle(request)
      else
        val authorized = request
          .header(HttpHeader.Authorization)
          .exists { h =>
            h.startsWith("Bearer ") &&
            java
              .security
              .MessageDigest
              .isEqual(
                h.stripPrefix("Bearer ").getBytes(java.nio.charset.StandardCharsets.UTF_8),
                expected
              )
          }
        if authorized then
          rpc.handle(request)
        else
          Rx.single(
            ServiceStatus
              .UNAUTHENTICATED_U13
              .newException("Missing or invalid bearer token")
              .toResponse
          )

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
          if resp.status == HttpStatus.NotFound_404 then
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

  /** The settings of the HTTP server, which listens only on the loopback address */
  private[server] def httpServerConfig(port: Int, handler: RxHttpHandler): HttpServerConfig = Http
    .server
    .withName("wvlet-ui")
    .withPort(port)
    .withRxHandler(handler)
    // Bodies are read and decompressed before the token is checked, so both sizes are capped
    .withMaxContentLength(MaxRequestBodyBytes)
    .withMaxDecompressedRequestSize(MaxRequestBodyBytes)

  def startServer(config: WvletServerConfig): Unit =
    requireJdk()
    design(config)
      .withProductionMode
      .build[HttpServer] { server =>
        info(s"- log file path: ${config.workEnv.logFile}")
        info(s"- error file path: ${config.workEnv.errorFile}")
        info(s"- query event log folder: ${config.queryEventLogFolder}")
        info(s"Wvlet server started. Web UI: http://localhost:${server.localPort}")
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
  private def projectDesign(projectsDir: String): Design = Design
    .newSilentDesign
    .bindInstance[ProjectAuthorizer](ProjectAuthorizer.allowAll)
    .bindProvider[ProjectAuthorizer, ProjectStore] { (authorizer: ProjectAuthorizer) =>
      ProjectStore(projectsDir, authorizer)
    }
    .bindImpl[ProjectApi, ProjectApiImpl]
    .bindSingleton[ProjectFlowRuns]

  /**
    * Set what the server's queries may do, before anything can run a query or open a connector's
    * tables. A server's queries come from others, so this is never undone for the life of the
    * process
    */
  private def setProcessPolicies(config: WvletServerConfig): Unit =
    RemoteAccess.setProcessPolicy(config.remoteAccessPolicy)
    // Queries of others run no user code, except scripts in the folders the operator allows
    UdfPolicy.lockProcess(config.udfPolicy)
    JdbcDriver.setAutoInstall(config.allowDriverInstall)
    // A server would hold a GPU memory pool for its life: offload only with a connector's `gpu: true`
    Accelerators.setEnabledByDefault(false)
    if config.allowRemote.nonEmpty then
      info(s"Queries may read remote files under: ${config.remoteAccessPolicy}")
    if config.allowUdfDirs.nonEmpty then
      info(s"Queries may run script functions in: ${config.allowUdfDirs.mkString(", ")}")

  // Apart from design, whose bindings would pass the JVM's method size limit
  private def configDesign(conf: WvletServerConfig): Design = Design
    .newSilentDesign
    .bindInstance[WvletServerConfig](conf)
    .bindInstance[WorkEnv](conf.workEnv)
    .bindInstance[Profile](profileOf(conf))

  def design(config: WvletServerConfig): Design =
    setProcessPolicies(config)
    // Bind the actual port that was acquired so downstream consumers of
    // WvletServerConfig observe the same port the HTTP server is listening on.
    val port         = unusedPortFrom(config.port)
    val resolvedConf = config.copy(port = port)
    val queryConfig  = resolvedConf.queryManagerConfig
    val access       = resolvedConf.loadAccessControl()
    if !access.isAllowAll then
      info(s"Queries are checked against the access policy ${resolvedConf.accessPolicy.get}")
    configDesign(resolvedConf)
      .bindProvider[Profile, WvletScriptRunnerConfig] { (profile: Profile) =>
        WvletScriptRunnerConfig(
          interactive = false,
          profile = profile,
          catalog = profile.defaultEngine.catalog,
          schema = profile.defaultEngine.schema,
          // Until per-user identity lands, the static bearer token (or loopback access without
          // one) is the only way in, so every session runs as the admin principal
          principal = Principal.admin,
          accessControl = access
        )
      }
      // Explicit provider: ConnectorProvider's `factories` parameter has a default the DI layer
      // shouldn't try to resolve
      .bindProvider[WorkEnv, ConnectorProvider] { (workEnv: WorkEnv) =>
        ConnectorProvider(workEnv)
      }
      // One script runner (compiler + executor) per client session, so concurrent sessions
      // racing `use` statements cannot corrupt each other's active engine (#1867). Explicit
      // provider: the idle-timeout parameter should not be DI-resolved
      .bindProvider {
        (
            workEnv: WorkEnv,
            config: WvletScriptRunnerConfig,
            connectorProvider: ConnectorProvider,
            threadManager: ThreadManager,
            taskQueue: TaskQueue
        ) =>
          ScriptRunnerSessions(
            workEnv,
            config,
            connectorProvider,
            threadManager,
            taskQueue,
            ScriptRunnerSessions.DefaultIdleTimeout
          )
      }
      // Explicit provider: the config, listener, and id generator have no DI bindings. Events go
      // to JSON lines next to the server log
      .bindProvider { (sessions: ScriptRunnerSessions) =>
        // Set when the service starts, not when the design is built: every in-process engine the
        // sessions create from now on shares the server's pool
        val memoryPool = queryConfig.newMemoryPool()
        MemoryPool.setProcessPool(memoryPool)
        info(s"Engine memory: ${memoryPool}")
        QueryService(
          sessions,
          queryConfig,
          JsonLinesQueryEventLogger(resolvedConf.queryEventLogFolder),
          QueryIdGenerator(),
          memoryPool
        )
      }
      .bindImpl[FrontendApi, FrontendApiImpl]
      .bindImpl[FileApi, FileApiImpl]
      .bindImpl[FlowApi, FlowApiImpl]
      .bindImpl[TaskApi, TaskApiImpl]
      .add(projectDesign(resolvedConf.resolvedProjectsDir))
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
        val fileApi     = session.build[FileApi]
        val flowApi     = session.build[FlowApi]
        val taskApi     = session.build[TaskApi]
        val projectApi  = session.build[ProjectApi]
        session.build[ProjectFlowRuns].start()
        val staticApi = session.build[StaticContentApi]
        val rpc       = MultiRpcHandler(
          Seq(
            RPCRouter.of[FrontendApi](frontendApi),
            RPCRouter.of[FileApi](fileApi),
            RPCRouter.of[FlowApi](flowApi),
            RPCRouter.of[TaskApi](taskApi),
            RPCRouter.of[ProjectApi](projectApi)
          )
        )
        val guardedRpc = resolvedConf
          .resolvedAuthToken
          .map { token =>
            info("Bearer-token authentication is enabled for RPC requests")
            withBearerAuth(rpc, token)
          }
          .getOrElse(rpc)
        val handler = withStaticFallback(guardedRpc, staticApi)
        httpServerConfig(port, handler).start()
      }
      .onShutdown(_.stop())

  end design

  // Bind port = 0 so the design's unusedPortFrom helper acquires whichever local
  // port the OS hands back — same effect the dropped airframe IOUtil.unusedPort had.
  def testDesign: Design = testDesign(WvletServerConfig(port = 0))

  def testDesign(config: WvletServerConfig): Design = design(config.copy(port = 0)).bindProvider {
    (server: HttpServer) =>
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

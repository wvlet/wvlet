package wvlet.lang.server

import wvlet.uni.cli.launcher.option

/**
  * The command line of `wvlet server start`: what differs between starts. Each replaces its setting
  * in `server.jsonc`, where all the others are ([[ServerFiles]])
  */
case class WvletServerOptions(
    @option(prefix = "--port", description = "Server port. default:9090")
    port: Option[Int] = None,
    @option(
      prefix = "--host",
      description =
        "Address to listen on. Other than loopback, it needs oidcIssuer in server.jsonc, or api-keys.json. default:127.0.0.1"
    )
    host: Option[String] = None,
    @option(
      prefix = "--allowed-host",
      description =
        "Also answer requests for this host name, such as wvlet.example.com, which a proxy passes on. *.example.com allows every name under it. Repeatable. default: only localhost, or any name with another --host"
    )
    allowedHosts: Seq[String] = Nil,
    @option(prefix = "-w", description = "Working folder (default: the current one)")
    workDir: String = ".",
    @option(prefix = "-p,--profile", description = "Profile to use")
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
      prefix = "--max-query-memory",
      description =
        "Memory one wvlet-engine query may hold (e.g. 2GB) before it fails. default: the memory pool's size"
    )
    maxQueryMemory: Option[String] = None,
    @option(
      prefix = "--memory-pool-size",
      description =
        "Memory wvlet-engine queries may hold together (e.g. 8GB) before queued queries wait. default: 70% of the heap"
    )
    memoryPoolSize: Option[String] = None,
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
        "Let queries install a missing JDBC driver (duckdb, snowflake, hive) on first use. default: off"
    )
    allowDriverInstall: Boolean = false,
    @option(
      prefix = "--cluster-port",
      description =
        "Coordinate a cluster: `wvlet server worker` processes join on this port with the token in WVLET_CLUSTER_TOKEN or the file WVLET_CLUSTER_TOKEN_FILE. default: no cluster"
    )
    clusterPort: Option[Int] = None,
    @option(
      prefix = "--cluster-workers",
      description =
        "Start and stop cluster workers, on this machine or with workers.jsonc elsewhere, as queries need them: at least and at most this many, e.g. 0-4. default: none, workers are started by hand"
    )
    clusterWorkers: Option[String] = None
):
  /** The settings with these options over them */
  def over(c: WvletServerConfig): WvletServerConfig = c.copy(
    port = port.getOrElse(c.port),
    host = host.getOrElse(c.host),
    allowedHosts = orElse(allowedHosts, c.allowedHosts),
    workDir = workDir,
    profile = profile.orElse(c.profile),
    catalog = catalog.orElse(c.catalog),
    schema = schema.orElse(c.schema),
    openBrowser = openBrowser,
    quitImmediately = quitImmediately,
    prepareTPCH = prepareTPCH,
    authToken = authToken,
    maxRunningQueries = maxRunningQueries.orElse(c.maxRunningQueries),
    maxQueryMemory = maxQueryMemory.orElse(c.maxQueryMemory),
    memoryPoolSize = memoryPoolSize.orElse(c.memoryPoolSize),
    allowRemote = orElse(allowRemote, c.allowRemote),
    duckdbExternalAccess = duckdbExternalAccess || c.duckdbExternalAccess,
    allowDriverInstall = allowDriverInstall || c.allowDriverInstall,
    clusterPort = clusterPort.orElse(c.clusterPort),
    clusterWorkers = clusterWorkers.orElse(c.clusterWorkers)
  )

  private def orElse(option: Seq[String], setting: Seq[String]): Seq[String] =
    if option.isEmpty then
      setting
    else
      option

end WvletServerOptions

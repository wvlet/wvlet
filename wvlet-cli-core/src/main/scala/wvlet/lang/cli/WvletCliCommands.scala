package wvlet.lang.cli

import wvlet.uni.weaver.Weaver
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.analyzer.duckdb.QueryResultPrinter as CsvPrinter
import wvlet.lang.compiler.connector.QueryResult as XPQueryResult
import wvlet.lang.compiler.connector.QueryResultRow
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.ErrorResult
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.skill.SkillOption
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.log.LogLevel
import wvlet.uni.log.LogSupport

/**
  * The `wvlet` commands shared by every distribution: `version`, `compile`, `to_wvlet`, `skill`,
  * `run`, `repl`, `build`, and `install`. Each distribution implements only the platform hooks: how
  * to compile, how to run a query locally, which script runner the REPL uses, how to build models,
  * and (JVM only) what `install` installs. The JVM CLI (`WvletMain`) adds its JVM-only commands on
  * top.
  */
trait WvletCliCommands extends LogSupport:

  /** Compile a query to SQL of the target engine */
  protected def generateSQL(opt: WvletCliCompileOption): String

  /** Convert SQL (or Wvlet) to a Wvlet flow-style query */
  protected def generateWvlet(opt: WvletCliCompileOption): String

  /**
    * Run a query on this machine with the resolved `profile`, which already has the connection
    * flags applied. Remote wvlet servers are handled by [[run]] before this is called. With
    * `allRows`, the result has every row, not only the displayed ones.
    */
  protected def runLocally(
      opt: WvletCliCompileOption,
      profile: Profile,
      allRows: Boolean
  ): QueryResult

  /** Start the interactive REPL, or run its `-c`/`-f` commands */
  protected def startREPL(opt: WvletREPLOption): Unit

  /**
    * Build the planned models with the resolved `profile`: on the JVM, as a flow on the flow
    * executor; on npm and Native, one model at a time with [[wvlet.lang.runner.ModelBuilder]]
    */
  protected def executeBuild(
      opt: WvletBuildOption,
      plan: ModelBuildPlan,
      profile: Profile,
      workEnv: WorkEnv
  ): FlowExecutionResult

  /**
    * The profile used when neither `-t` nor `-p` is given: the in-process wvlet engine
    */
  protected def defaultRunProfile: Profile = Profile.defaultWvletProfile

  /**
    * Wrap the body of each command, e.g., to report user errors with an exit code
    */
  protected def handleCommand[U](body: => U): U = body

  @command(description = "show version", isDefault = true)
  def version: Unit = println(s"wvlet ${wvlet.lang.BuildInfo.version}")

  @command(description = "Compile .wv files to SQL")
  def compile(opt: WvletCliCompileOption): Unit = handleCommand(println(generateSQL(opt)))

  @command(description = "Convert SQL to Wvlet flow-style query")
  def to_wvlet(opt: WvletCliCompileOption): Unit = handleCommand(println(generateWvlet(opt)))

  @command(description =
    "Print the AI-agent skill for this wvlet version (SKILL.md, or a reference file), or install it with --install <dir>"
  )
  def skill(opt: SkillOption): Unit = handleCommand(SkillOption.execute(opt))

  /**
    * Install an optional component of the JVM CLI: a JDBC driver, or the GPU accelerator. npm and
    * Native have none, so they name the JVM CLI
    */
  protected def installComponent(name: Option[String], classifier: Option[String]): Unit =
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(
        s"${("wvlet install" +: name.toSeq).mkString(" ")} needs the JVM CLI" +
          ", which runs the JDBC drivers and the GPU accelerator. Install it with Homebrew or a " +
          "release package: https://wvlet.org/wvlet/docs/usage/install#homebrew-recommended"
      )

  @command(description =
    "Install a JDBC driver (duckdb, snowflake) or the GPU accelerator (gpu), or list them with no name"
  )
  def install(
      @argument(description = "What to install: duckdb, snowflake, or gpu")
      name: Option[String] = None,
      @option(
        prefix = "--classifier",
        description =
          "gpu: the cudf build (cuda12, cuda13, cuda12-arm64, cuda13-arm64); detected by default"
      )
      classifier: Option[String] = None
  ): Unit = handleCommand(installComponent(name, classifier))

  @command(description = "Start the interactive REPL (wv is an alias)")
  def repl(opt: WvletREPLOption, udf: WvletUdfOption = WvletUdfOption()): Unit = handleCommand {
    udf.configure()
    startREPL(opt)
  }

  @command(description = "Build materialized models in dependency order")
  def build(opt: WvletBuildOption, udf: WvletUdfOption = WvletUdfOption()): Unit = handleCommand {
    udf.configure()
    checkBuildOptions(opt)
    val workEnv = WorkEnv(opt.root, logLevel = buildLogLevel)
    val profile = opt.resolveProfile
    // Compile for the profile's engine, so the generated DDL (e.g. create or replace) fits it
    val plan = ModelBuildPlan.plan(
      opt.root,
      workEnv,
      opt.selectors,
      profile.defaultEngine.dbType,
      inProcess = WvletEngineSession.isInProcess(profile.defaultEngine)
    )
    if plan.graph.inlinedViews.nonEmpty then
      println(
        s"-- View models inlined into the models that read them (the wvlet engine has no views): ${plan
            .graph
            .inlinedViews
            .mkString(", ")}"
      )
    if opt.dryRun then
      val actions = plan.dryRunActions(profile, workEnv, opt.fullRefresh)
      plan
        .sqlStatements
        .foreach { (m, statements) =>
          val action = actions.get(m.name).map(a => s": ${a.describe}").getOrElse("")
          println(
            s"-- ${m.name} (${m.spec.materialization.configName} -> ${m.targetName})${action}"
          )
          statements.foreach(stmt => println(s"${stmt};"))
          println()
        }
    else
      val result = executeBuild(opt, plan, profile, workEnv)
      println(result.toPrettyBox())
      if result.hasError then
        val failed = result.stageResults.filter(_.state == StageState.Failed).map(_.name)
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(s"Failed to build models: ${failed.mkString(", ")}")
  }

  @command(description =
    "Upload the project (wvlet.json and its .wv/.sql files) to a wvlet server as a new revision"
  )
  def deploy(server: WvletProjectServerOption, opt: WvletDeployOption): Unit = handleCommand {
    WvletProjectCommand.deploy(server, opt)
  }

  @command(description = "Sign in to a wvlet server with its identity provider")
  def login(server: WvletProjectServerOption): Unit = handleCommand {
    val url = server.baseUri
    val me  = ServerLogin.login(url, msg => println(msg))
    println(s"Signed in to ${url} as ${WvletCliCommands.describe(me)}")
  }

  @command(description = "Forget the sign-in to a wvlet server")
  def logout(server: WvletProjectServerOption): Unit = handleCommand {
    val url = server.baseUri
    if ServerLogin.logout(url) then
      println(s"Signed out of ${url}")
    else
      println(s"Not signed in to ${url}")
  }

  @command(description = "Show who a wvlet server takes you for")
  def whoami(server: WvletProjectServerOption): Unit = handleCommand {
    val (url, token) = server.endpoint
    println(WvletCliCommands.describe(ServerLogin.whoAmI(url, token)))
  }

  /**
    * Reject build options this distribution doesn't support, before compiling (also for --dry-run)
    */
  protected def checkBuildOptions(opt: WvletBuildOption): Unit = ()

  /** The log level of build runs (the JVM CLI logs each statement to its log file) */
  protected def buildLogLevel: LogLevel = LogLevel.INFO

  @command(description =
    "Run a query on the in-process wvlet engine (default), DuckDB, Trino, or a remote wvlet server"
  )
  def run(
      opt: WvletCliCompileOption,
      runOpt: WvletCliRunOption,
      udf: WvletUdfOption = WvletUdfOption()
  ): Unit = handleCommand {
    udf.configure()
    runQuery(opt, runOpt)
  }

  @command(description =
    "Write an L-Store table's row changes after a version as JSON lines, one transaction at a time"
  )
  def changes(
      @argument(description = "The L-Store database folder, or its s3://, gs://, or az:// URI")
      database: String,
      @argument(description = "The table: orders, or sales.orders in schema sales")
      table: String,
      @option(prefix = "--from", description = "The last version you already have: read after it")
      from: Option[Long] = None,
      @option(prefix = "--to", description = "The last version to read (default: the latest)")
      to: Option[Long] = None,
      @option(prefix = "--profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = handleCommand {
    val start = from.getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "wvlet changes needs --from <version>: find one with show versions in <table>"
        )
    )
    val query  = WvletCliCommands.changesQuery(database, table, start, to, profile)
    val result = runLocally(WvletCliCompileOption().withQuery(query), defaultRunProfile, true)
    WvletCliCommands
      .firstError(result)
      .foreach {
        case e: wvlet.lang.api.WvletLangException =>
          throw e
        case e =>
          throw StatusCode.QUERY_EXECUTION_FAILURE.newException(e.getMessage, e)
      }
    WvletCliCommands
      .lastTableRows(result)
      .filter(_.rows.nonEmpty)
      .foreach(t => println(t.toJsonLines))
  }

  private def runQuery(opt: WvletCliCompileOption, runOpt: WvletCliRunOption): Unit =
    val result = execute(opt, runOpt)
    val output =
      runOpt.format.toLowerCase match
        case "csv" =>
          // CSV covers the final tabular result; test/command outcomes have no tabular shape
          val table = WvletCliCommands.lastTableRows(result)
          // A remote server returns at most its client's row limit
          table
            .filter(_.isTruncated)
            .foreach { t =>
              Console
                .err
                .println(f"Warning: wrote the first ${t.rows.size}%,d of ${t.rowCountText}")
            }
          table.map(WvletCliCommands.toCsv).getOrElse("")
        case "box" | "" =>
          result.toPrettyBox()
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Unknown --format: ${other} (supported: box, csv)")
    print(output)
    if output.nonEmpty && !output.endsWith("\n") then
      println()
    // Surface test failures and execution errors as a non-zero exit after showing all results
    WvletCliCommands
      .firstError(result)
      .foreach {
        case e: wvlet.lang.api.WvletLangException =>
          throw e
        case e =>
          throw StatusCode.QUERY_EXECUTION_FAILURE.newException(e.getMessage, e)
      }

  end runQuery

  /**
    * Run a query: on a remote wvlet server when the effective engine is `wvlet` with a host, and
    * through [[runLocally]] otherwise
    */
  protected def execute(opt: WvletCliCompileOption, runOpt: WvletCliRunOption): QueryResult =
    val profile = runOpt.applyTo(opt.resolveProfile(defaultRunProfile))
    val engine  = profile.defaultEngine
    if engine.`type`.equalsIgnoreCase("wvlet") && engine.host.isDefined then
      // The server compiles and runs the ORIGINAL wvlet text with its own profile, catalogs, and
      // credentials: no local engine or compilation involved
      WvletCliCommands.runOnRemoteServer(
        opt,
        engine,
        allRows = runOpt.format.equalsIgnoreCase("csv")
      )
    else
      runLocally(opt, profile, allRows = runOpt.format.equalsIgnoreCase("csv"))

end WvletCliCommands

object WvletCliCommands:
  /** `alice@example.com (org acme, groups analysts, server admin)` */
  def describe(me: wvlet.lang.api.v1.access.AccessApi.WhoAmI): String =
    val details =
      List(
        me.org.map(o => s"org ${o}"),
        Option.when(me.groups.nonEmpty)(s"groups ${me.groups.mkString(", ")}"),
        Option.when(me.serverAdmin)("server admin"),
        Option.when(me.orgAdmin && !me.serverAdmin)("org admin")
      ).flatten
    if details.isEmpty then
      me.user
    else
      s"${me.user} (${details.mkString(", ")})"

  /**
    * `wvlet` with no arguments on an interactive terminal opens the REPL, like `duckdb` or
    * `python`. Pipes, CI, and agents get the version instead, so a bare `wvlet` never waits for
    * input there.
    */
  def withDefaultCommand(args: Array[String]): Array[String] =
    if args.isEmpty && wvlet.uni.cli.TerminalIO.default.isTTY then
      Array("repl")
    else
      args

  /**
    * True for the exceptions that end a command successfully, such as `--version` and `--help`,
    * which the launchers report by throwing
    */
  def isSuccessfulExit(e: Throwable): Boolean =
    e match
      case e: wvlet.lang.api.WvletLangException =>
        e.statusCode.isSuccess
      case e: IllegalArgumentException if e.getCause != null =>
        isSuccessfulExit(e.getCause)
      case _ =>
        false

  /**
    * Send the query text to a wvlet server over its native query protocol, reading every row with
    * `allRows` (CSV output) and up to [[RemoteDisplayRows]] otherwise. Credentials come from the
    * profile only (with ${ENV} interpolation), never from CLI flags.
    */
  def runOnRemoteServer(
      opt: WvletCliCompileOption,
      engine: ConnectorConfig,
      allRows: Boolean = false
  ): QueryResult =
    val query =
      (opt.file, opt.query) match
        case (Some(f), None) =>
          wvlet.lang.compiler.SourceIO.readAsString(s"${opt.workFolder}/${f}".stripPrefix("./"))
        case (None, Some(q)) =>
          q
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("Specify either --file or a query argument")
    val baseUri = serverBaseUri(engine)
    val client  = WvletStatementClient(
      baseUri = baseUri,
      token = engine
        .properties
        .get("token")
        .map(_.toString)
        .orElse(ServerLogin.savedToken(baseUri)),
      // The server resolves this name in ITS profiles.json; unset runs on the server default
      profile = engine.properties.get("remoteProfile").map(_.toString)
    )
    try
      client.execute(query).toQueryResult(maxRows = Option.when(!allRows)(RemoteDisplayRows))
    catch
      case e: wvlet.lang.api.WvletLangException =>
        ErrorResult(e)
    finally
      client.close()

  end runOnRemoteServer

  /** The rows a remote query shows in a box: the server keeps the rest until the result closes */
  val RemoteDisplayRows: Int = 10000

  /** The URL of the wvlet server a connector names: its host, port, and `useHttps` */
  def serverBaseUri(engine: ConnectorConfig): String =
    val host = engine
      .host
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException("--host is required"))
    val useHttps = engine.useHttps.getOrElse(false)
    val port     = engine
      .port
      .getOrElse(
        if useHttps then
          443
        else
          // The wvlet server's default port
          9090
      )
    val scheme =
      if useHttps then
        "https"
      else
        "http"
    s"${scheme}://${host}:${port}"

  /**
    * The first error in a (possibly nested) query result. `PlanResult.getError` doesn't look into
    * its result, so a test failure under a plan would otherwise exit successfully
    */
  def firstError(r: QueryResult): Option[Throwable] =
    r match
      case l: QueryResultList =>
        l.list.iterator.flatMap(firstError).nextOption()
      case p: PlanResult =>
        firstError(p.result)
      case other =>
        other.getError

  /**
    * The query `wvlet changes` runs: import the database at `database` (with the AWS `profile`) and
    * read `changes(table, from: from[, to: to])`
    */
  def changesQuery(
      database: String,
      table: String,
      from: Long,
      to: Option[Long],
      profile: Option[String]
  ): String =
    def quoted(s: String) =
      if s.contains("'") then
        throw StatusCode.INVALID_ARGUMENT.newException(s"wvlet changes can't take a quote: ${s}")
      s"'${s}'"
    if !table.split("\\.").forall(_.matches("[A-Za-z_][A-Za-z0-9_]*")) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"wvlet changes takes a table name such as orders or sales.orders: ${table}")
    val withProfile = profile.fold("")(p => s" with profile: ${quoted(p)}")
    val range       = s"from: ${from}" + to.fold("")(t => s", to: ${t}")
    s"import database ${quoted(database)} as changes_db${withProfile}\n" +
      s"from changes(changes_db.${table}, ${range})"

  /** The last table in a (possibly nested) query result */
  def lastTableRows(r: QueryResult): Option[TableRows] =
    r match
      case t: TableRows =>
        Some(t)
      case l: QueryResultList =>
        l.list.reverseIterator.flatMap(x => lastTableRows(x)).nextOption()
      case p: PlanResult =>
        lastTableRows(p.result)
      case _ =>
        None

  /** Render a table as CSV with a header line. Lists, maps, and structs are JSON */
  def toCsv(t: TableRows): String =
    val columns = t.schema.fields.toList
    // A connector may key rows by name only, where a repeated name keeps one value
    val rows =
      t.positionalRows
        .getOrElse(t.rows.map(r => columns.map(c => r.getOrElse(c.name.name, null)).toIndexedSeq))
        .map(row => QueryResultRow(row.map(v => Option(v).map(csvCell)).toList))
        .toList
    CsvPrinter.toCsv(XPQueryResult(columns, rows))

  private val jsonCodec = summon[Weaver[Any]]

  private def csvCell(v: Any): String =
    v match
      case b: Array[Byte] =>
        java.util.Base64.getEncoder.encodeToString(b)
      case _: Map[?, ?] | _: Seq[?] | _: Array[?] =>
        jsonCodec.toJson(v)
      case other =>
        other.toString

end WvletCliCommands

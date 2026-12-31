package wvlet.lang.cli

import wvlet.uni.weaver.Weaver
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.analyzer.duckdb.QueryResultPrinter as CsvPrinter
import wvlet.lang.compiler.connector.QueryResult as XPQueryResult
import wvlet.lang.compiler.connector.QueryResultRow
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuildPreview
import wvlet.lang.runner.ModelBuildReport
import wvlet.lang.runner.PlanResult
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.QueryResultList
import wvlet.lang.runner.StageResult
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.ErrorResult
import wvlet.lang.runner.compat.Sleep
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.skill.SkillOption
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.json.JSON.{JSONArray, JSONLong, JSONObject, JSONString}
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
    * `readsBuiltModels`, models that `wvlet build` persisted are read from their tables, and with
    * `allRows`, the result has every row, not only the displayed ones.
    */
  protected def runLocally(
      opt: WvletCliCompileOption,
      profile: Profile,
      allRows: Boolean,
      readsBuiltModels: Boolean = false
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
    "Install a JDBC driver (duckdb, snowflake, hive) or the GPU accelerator (gpu), or list them"
  )
  def install(
      @argument(description = "What to install: duckdb, snowflake, hive, or gpu")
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

  @command(description = "Create a small project in a new folder, ready for `wvlet build`")
  def init(
      @argument(description = "The new folder of the project")
      folder: Option[String] = None
  ): Unit = handleCommand(println(WvletInitCommand.init(folder.getOrElse(""))))

  @command(description = "Build materialized models in dependency order")
  def build(opt: WvletBuildOption, udf: WvletUdfOption = WvletUdfOption()): Unit = handleCommand {
    val startedAt = System.currentTimeMillis()
    udf.configure()
    checkBuildOptions(opt)
    if opt.showSQL && !opt.dryRun then
      throw StatusCode.INVALID_ARGUMENT.newException("--sql needs --dry-run")
    if opt.compareRows && !opt.dryRun then
      throw StatusCode.INVALID_ARGUMENT.newException("--rows needs --dry-run")
    val workEnv = WorkEnv(opt.root, logLevel = buildLogLevel)
    val profile = opt.resolveProfile
    val plan    = ModelBuildPlan.planOn(
      profile,
      opt.root,
      workEnv,
      opt.selectors,
      runsTests = !opt.skipTests,
      variables = opt.variableValues,
      // A preview shows every model and test that a missing column breaks
      keepsColumnErrors = opt.dryRun
    )
    if plan.graph.inlinedViews.nonEmpty then
      println(
        s"-- View models inlined into the models that read them (the wvlet engine has no views): ${plan
            .graph
            .inlinedViews
            .mkString(", ")}"
      )
    plan.snapshotStorageWarning(profile, workEnv).foreach(w => warn(w))
    if opt.dryRun then
      previewBuild(opt, plan, profile, workEnv)
    else
      val result = executeBuild(opt, plan, profile, workEnv)
      val report = ModelBuildReport(
        plan,
        result,
        profile,
        elapsedMillis = System.currentTimeMillis() - startedAt,
        options = opt.sharedArgs ++ udf.args,
        root = opt.root
      )
      println(report.toText)
      if result.hasError then
        val (tests, models) = result
          .stageResults
          .filter(_.state == StageState.Failed)
          .partition(_.isTest)
        def names(kind: String, rs: List[StageResult]) =
          Option.when(rs.nonEmpty)(s"${kind}: ${rs.map(_.name).mkString(", ")}")
        val failures  = names("Failed to build models", models) ++ names("Failed data tests", tests)
        val cancelled = result.stageResults.find(_.state == StageState.Cancelled).flatMap(_.error)
        val code      =
          if cancelled.isDefined then
            StatusCode.QUERY_CANCELLED
          else
            StatusCode.QUERY_EXECUTION_FAILURE
        throw code.newException((cancelled.map(_.getMessage) ++ failures).mkString(". "))
    end if
  }

  private def previewBuild(
      opt: WvletBuildOption,
      plan: ModelBuildPlan,
      profile: Profile,
      workEnv: WorkEnv
  ): Unit =
    val actions = plan.dryRunActions(profile, workEnv, opt.fullRefresh)
    val preview = ModelBuildPreview.of(plan, profile, workEnv, actions, opt.compareRows)
    println(preview.toText)
    // The build of the selection would fail
    val selected = plan.selected.map(_.name).toSet
    plan.columnErrors.find(e => e.isTest || selected.contains(e.name)).foreach(e => throw e.error)
    preview
      .models
      .find(m => m.selected && m.errors.nonEmpty)
      .foreach(m =>
        throw StatusCode
          .INVALID_MODEL_CONFIG
          .newException(s"model ${m.name}: ${m.errors.mkString("; ")}")
      )
    if opt.showSQL then
      plan
        .sqlStatements
        .foreach { (m, statements) =>
          println(s"\n-- ${m.name} (${m.spec.materialization.configName} -> ${m.targetName})")
          statements.foreach(stmt => println(s"${stmt};"))
        }
    if plan.tests.nonEmpty then
      println(s"\nTests to run: ${plan.tests.map(_.name).mkString(", ")}")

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

  @command(description =
    "Show what you used on a wvlet server each day, or your org if you administer it"
  )
  def usage(
      server: WvletProjectServerOption,
      @option(prefix = "--from", description = "First day in UTC (default: 6 days before --to)")
      from: Option[String] = None,
      @option(prefix = "--to", description = "Last day in UTC (default: today)")
      to: Option[String] = None
  ): Unit = handleCommand {
    val (url, token) = server.endpoint
    val fields       = from.map("from" -> JSONString(_)).toSeq ++ to.map("to" -> JSONString(_))
    val answer       = ServerHttpApi.post(url, token, "/v1/usage", JSONObject(fields))
    WvletCliCommands.usageLines(answer).foreach(println)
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
    "Write an L-Store table's row changes after a version, or a subscription's, as JSON lines " +
      "or Debezium envelopes, one transaction at a time"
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
      @option(
        prefix = "--subscription",
        description =
          "Read after the version of this subscription, then advance it to the version read"
      )
      subscription: Option[String] = None,
      @option(
        prefix = "--follow",
        description = "With --subscription, keep waiting for new versions and writing their changes"
      )
      follow: Boolean = false,
      @option(
        prefix = "--format",
        description =
          "jsonl (default): one flat object per changed row; debezium: Debezium-style envelopes"
      )
      format: Option[String] = None,
      @option(
        prefix = "--sink",
        description =
          "Send each transaction's changes to an http(s):// webhook or kafka://<servers>/<topic> " +
            "instead of standard output"
      )
      sink: Option[String] = None,
      @option(prefix = "--aws-profile", description = "The AWS profile of an s3:// database")
      profile: Option[String] = None
  ): Unit = handleCommand {
    // Parse the format before opening a sink, which a failure would leave open
    val chosen     = format.map(WvletChangeFormat.of)
    val out        = sink.map(WvletChangeSink.open(_, table))
    val lineFormat = chosen.getOrElse(out.fold(WvletChangeFormat.Jsonl)(_.defaultFormat))
    def run(start: Long, end: Option[Long]): Unit =
      val query  = WvletCliCommands.changesQuery(database, table, start, end, profile)
      val result = runLocally(WvletCliCompileOption().withQuery(query), defaultRunProfile, true)
      WvletCliCommands.throwFirstError(result)
      WvletCliCommands
        .lastTableRows(result)
        .foreach { t =>
          // One transaction at a time, so a sink acknowledges whole transactions
          WvletChangeFormat
            .transactions(t.rows)
            .foreach { rows =>
              val lines = WvletChangeFormat.lines(lineFormat, database, table, rows)
              out.fold(println(lines.mkString("\n")))(_.send(lines))
            }
        }
      Console.out.flush()
    try changesLoop(run)
    finally out.foreach(_.close())

    def changesLoop(run: (Long, Option[Long]) => Unit): Unit =
      (from, subscription) match
        case (Some(start), None) if !follow =>
          run(start, to)
        case (None, Some(s)) if to.isEmpty =>
          val feed = WvletChangesFeed(database, table, s, profile)
          // At least once: the cursor moves only after the changes up to `head` are written
          def poll(): Boolean =
            feed
              .pending()
              .map { (cursor, head) =>
                // The range pending() checked, so the advance covers exactly what was written
                run(cursor, Some(head))
                // A PrintStream keeps its errors, such as of a reader that ended
                if out.isEmpty && Console.out.checkError() then
                  throw StatusCode
                    .TASK_FAILED
                    .newException(
                      s"Can't write the changes to standard output, so the subscription ${s} " +
                        "stays where it was"
                    )
                feed.advance(head)
              }
              .isDefined
          poll()
          while follow do
            if !poll() then
              Sleep.sleepMillis(WvletChangesFeed.PollIntervalMillis)
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              "wvlet changes needs --from <version> [--to <version>] or --subscription <name> " +
                "[--follow]: find a version with show versions in <table>"
            )
  }

  private def runQuery(opt: WvletCliCompileOption, runOpt: WvletCliRunOption): Unit =
    // Before the query runs, as it may write
    val isCsv =
      runOpt.format.toLowerCase match
        case "csv" =>
          true
        case "box" | "" =>
          false
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Unknown --format: ${runOpt.format} (supported: box, csv)")
    val result = QueryCancel.withTimeout(runOpt.timeoutMillis)(execute(opt, runOpt))
    val output =
      if isCsv then
        // CSV covers the final tabular result; test/command outcomes have no tabular shape
        val table = WvletCliCommands.lastTableRows(result)
        // A remote server returns at most its client's row limit
        table
          .filter(_.isTruncated)
          .foreach { t =>
            Console.err.println(f"Warning: wrote the first ${t.rows.size}%,d of ${t.rowCountText}")
          }
        table.map(WvletCliCommands.toCsv).getOrElse("")
      else
        result.toPrettyBox()
    print(output)
    if output.nonEmpty && !output.endsWith("\n") then
      println()
    // Surface test failures and execution errors as a non-zero exit after showing all results
    WvletCliCommands.throwFirstError(result)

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
      if opt.variables.nonEmpty then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException("--var needs a query compiled here, not on a wvlet server")
      // Only the options: the catalog of a profile may be meant for JDBC
      if opt.catalog.isDefined || opt.schema.isDefined then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            "--catalog and --schema have no effect on a wvlet server. Write the names in the query, " +
              "such as my_catalog.my_schema.my_table"
          )
      WvletCliCommands.runOnRemoteServer(
        opt,
        engine,
        allRows = runOpt.format.equalsIgnoreCase("csv"),
        queue = runOpt.queue,
        clientTag = runOpt.clientTag
      )
    else if runOpt.queue.isDefined || runOpt.clientTag.isDefined then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("--queue and --client-tag need a wvlet server (-t wvlet with --host)")
    else
      runLocally(
        opt,
        ModelBuildPlan.withBuiltTables(profile, opt.workFolder, opt.catalog, opt.schema),
        allRows = runOpt.format.equalsIgnoreCase("csv"),
        // Other variables than the build's may give the models other rows
        readsBuiltModels = !runOpt.inlinesModels && opt.variables.isEmpty
      )
    end if

  end execute

end WvletCliCommands

object WvletCliCommands:
  /** The lines of `wvlet usage`: tab-separated, "?" for a number that no engine reported */
  private[cli] def usageLines(answer: JSONObject): Seq[String] =
    def number(o: JSONObject, name: String): Option[Long] = o
      .get(name)
      .collect { case n: JSONLong =>
        n.v
      }
    // A sum without the queries that didn't report their part is a lower bound
    def sum(o: JSONObject, name: String, unknown: String): String =
      val n = number(o, name)
      n.fold("?")(_.toString) + (
        if n.isDefined && number(o, unknown).exists(_ > 0) then
          "+"
        else
          ""
      )
    val rows = answer
      .get("usage")
      .collect { case JSONArray(rows) =>
        rows.collect { case o: JSONObject =>
          Seq(
            ServerHttpApi.text(o, "day"),
            ServerHttpApi.text(o, "org"),
            ServerHttpApi.text(o, "user"),
            number(o, "queries").getOrElse(0L).toString,
            sum(o, "inputBytes", "queriesWithoutInputBytes"),
            sum(o, "cpuMillis", "queriesWithoutCpuMillis")
          ).mkString("\t")
        }
      }
      .getOrElse(Nil)
    "day\torg\tuser\tqueries\tinput_bytes\tcpu_millis" +: rows

  end usageLines

  /** Print why a command failed to standard error, in the same form in every distribution */
  def printError(e: Throwable): Unit =
    if !isReported(e) then
      Console.err.println(s"error: ${Option(e.getMessage).getOrElse(e.toString).trim}")

  /** A failure that the output of the command already describes. It only sets the exit code */
  class ReportedFailure(message: String) extends Exception(message)

  private def isReported(e: Throwable): Boolean =
    e match
      case _: ReportedFailure =>
        true
      case e: IllegalArgumentException if e.getCause != null =>
        isReported(e.getCause)
      case _ =>
        false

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
      allRows: Boolean = false,
      queue: Option[String] = None,
      clientTag: Option[String] = None
  ): QueryResult =
    val source  = opt.inputUnit().sourceFile
    val baseUri = serverBaseUri(engine)
    val token   = engine.properties.get("token").map(_.toString)
    val client  = WvletStatementClient(
      baseUri = baseUri,
      token = token,
      tokenSource = Option.when(token.isEmpty)(ServerLogin.tokenSource(baseUri)),
      // The server resolves this name in ITS profiles.json; unset runs on the server default
      profile = engine.properties.get("remoteProfile").map(_.toString),
      queue = queue,
      clientTag = clientTag,
      source = Some("wvlet-cli")
    )
    try
      client
        .execute(source.getContentAsString, language = Option.when(source.isSQL)("sql"))
        .toQueryResult(maxRows = Option.when(!allRows)(RemoteDisplayRows))
    catch
      case e: wvlet.lang.api.WvletLangException =>
        ErrorResult(e)
    finally
      client.close()

  end runOnRemoteServer

  /** The rows a remote query shows in a box: the server keeps the rest until the result closes */
  val RemoteDisplayRows: Int = 10000

  /**
    * The URL of the wvlet server a connector names: its host, port, and `useHttps`, which is on
    * unless the server is on this machine
    */
  def serverBaseUri(engine: ConnectorConfig): String =
    val host = engine
      .host
      .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException("--host is required"))
    val useHttps = engine.useHttps.getOrElse(ConnectorConfig.serverUsesHttps(host))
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
    // A single-quoted string takes '' for a quote, and a backquoted name any name without `
    def quoted(s: String) = s"'${s.replace("'", "''")}'"
    if table.isEmpty || table.contains('`') || table.split("\\.", -1).exists(_.isEmpty) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"wvlet changes takes a table name such as orders or sales.orders: ${table}")
    val name        = table.split("\\.").map(p => s"`${p}`").mkString(".")
    val withProfile = profile.fold("")(p => s" with profile: ${quoted(p)}")
    val range       = s"from: ${from}" + to.fold("")(t => s", to: ${t}")
    s"import database ${quoted(database)} as changes_db${withProfile}\n" +
      s"from changes(changes_db.${name}, ${range})"

  /** Throws the first error of a result, as a [[wvlet.lang.api.WvletLangException]] */
  def throwFirstError(r: QueryResult): Unit = firstError(r).foreach {
    case e: wvlet.lang.api.WvletLangException =>
      throw e
    case e =>
      throw StatusCode.QUERY_EXECUTION_FAILURE.newException(e.getMessage, e)
  }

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
    val rows    =
      t.valueRows.map(row => QueryResultRow(row.map(v => Option(v).map(csvCell)).toList)).toList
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

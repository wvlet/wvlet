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
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.StageResult
import wvlet.lang.runner.TableRows
import wvlet.lang.runner.ErrorResult
import wvlet.lang.runner.connector.WvletStatementClient
import wvlet.lang.skill.SkillOption
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.json.JSON.{JSONArray, JSONLong, JSONObject, JSONString}
import wvlet.uni.io.FileSystem
import wvlet.uni.log.LogLevel
import wvlet.uni.log.LogSupport

/**
  * The `wvlet` commands shared by every distribution: `compile`, `convert`, `skill`, `run`, `repl`,
  * `init`, and `build`. Each distribution implements only the platform hooks: how to compile, how
  * to run a query locally, which script runner the REPL uses, and how to build models. The JVM CLI
  * (`WvletMain`) adds its JVM-only commands on top.
  */
trait WvletCliCommands extends LogSupport:

  /** Compile a query to SQL of the target engine */
  protected def generateSQL(opt: WvletCliCompileOption): String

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

  @command(description =
    "Check every .wv file in this folder and below, or print the SQL of one query"
  )
  def compile(opt: WvletCliCompileOption): Unit = handleCommand {
    if opt.file.isDefined || opt.query.isDefined then
      println(generateSQL(opt))
    else
      checkFolder(opt)
  }

  private def checkFolder(opt: WvletCliCompileOption): Unit =
    if !FileSystem.isDirectory(opt.workFolder) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"No such folder: ${opt.workFolder}")
    val check = WvletCliCompiler(opt).checkFolder
    println(FolderCheckReport.text(check, opt.workFolder))
    if check.errors.nonEmpty then
      throw WvletCliCommands.ReportedFailure("The folder has errors")

  @command(description = "Rewrite a SQL query in Wvlet")
  def convert(opt: WvletCliConvertOption): Unit = handleCommand(println(opt.toWvlet))

  @command(description =
    "Print the AI-agent skill for this wvlet version (SKILL.md, or a reference file), or install it with --install <dir>"
  )
  def skill(opt: SkillOption): Unit = handleCommand(SkillOption.execute(opt))

  @command(description = "Open the interactive shell, as wv does")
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

  /** The result of a query on the in-process wvlet engine, with all rows */
  private[cli] def runOnWvletEngine(query: String): QueryResult = runLocally(
    WvletCliCompileOption().withQuery(query),
    Profile.defaultWvletProfile,
    allRows = true,
    readsBuiltModels = false
  )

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
        val table = result.lastTableRows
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
  /** The lines of `wvlet server usage`: tab-separated, "?" for a number that no engine reported */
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
    val source  = opt.inputUnit.sourceFile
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

  /** Throws the first error of a result, as a [[wvlet.lang.api.WvletLangException]] */
  def throwFirstError(r: QueryResult): Unit = r
    .getError
    .foreach {
      case e: wvlet.lang.api.WvletLangException =>
        throw e
      case e =>
        throw StatusCode.QUERY_EXECUTION_FAILURE.newException(e.getMessage, e)
    }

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

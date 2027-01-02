package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.cli.terminal.HeadlessTerminal
import wvlet.lang.cli.terminal.UniTerminal
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.ModelBuilder
import wvlet.lang.runner.PlanExecutor
import wvlet.lang.runner.PlanScriptRunner
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.cli.TerminalIO
import wvlet.uni.cli.launcher.CLArgument
import wvlet.uni.cli.launcher.CLOption
import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.cli.launcher.HelpPrinter
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.io.FileSystem

/**
  * The `wvlet` command of the npm and Native distributions: the shared [[WvletCliCommands]],
  * compiled by [[WvletCliCompiler]] and run through the cross-platform `SqlConnectorProvider` (the
  * in-process wvlet engine, DuckDB, and Trino).
  *
  * Each platform (JVM, Node.js, Native) wires its own `main` that reads argv and dispatches through
  * `Launcher.of[WvletCli]`. The JVM CLI's `WvletMain` implements the same commands with the JVM
  * connectors, runs the REPL, builds, and flows on them, and adds `server`.
  */
class WvletCli(opts: WvletCliGlobalOption) extends WvletCliCommands:

  override protected def generateSQL(opt: WvletCliCompileOption): String =
    WvletCliCompiler(opt).generateSQL

  override protected def generateWvlet(opt: WvletCliCompileOption): String =
    WvletCliCompiler(opt).generateWvlet

  override protected def runLocally(
      opt: WvletCliCompileOption,
      profile: Profile,
      allRows: Boolean,
      readsBuiltModels: Boolean
  ): QueryResult =
    val engine        = profile.defaultEngine
    val engineSession =
      Option.when(WvletEngineSession.isInProcess(engine))(
        WvletEngineSession(engine, opt.workFolder)
      )
    val provider = SqlConnectorProvider(profile)
    try
      // Compile with the EFFECTIVE engine's dialect: without this, `-p trino-profile` (no -t)
      // would compile DuckDB SQL and execute it on Trino
      val (unit, ctx) = WvletCliCompiler(opt, profile).compileForRun(engineSession)
      val executor    = PlanExecutor(
        provider,
        profile,
        // WARN keeps per-statement "Executing SQL" progress logs out of the CLI output;
        // query results and test outcomes are printed separately
        WorkEnv(opt.workFolder, logLevel = wvlet.uni.log.LogLevel.WARN),
        rowLimit =
          if allRows then
            Int.MaxValue
          else
            WvletCli.DisplayRows
        ,
        initialEngineSessions = engineSession.map(engine -> _).toMap
      ).setGroupPreview(!allRows).setReadsBuiltModels(readsBuiltModels)
      executor.executeSelectedStatement(
        unit,
        QuerySelection.All,
        unit.resolvedPlan.sourceLocation(using ctx).position,
        ctx
      )
    finally
      engineSession.foreach(_.close())
      provider.close()

  end runLocally

  /** Run a query on `profile`, from the tables of built models unless it `inlinesModels` */
  private[cli] def runOn(
      opt: WvletCliCompileOption,
      profile: Profile,
      inlinesModels: Boolean
  ): QueryResult = runLocally(
    opt,
    ModelBuildPlan.withBuiltTables(profile, opt.workFolder, opt.catalog, opt.schema),
    allRows = true,
    readsBuiltModels = !inlinesModels
  )

  /** Run a query on `profile` with every row, for commands that compare query results */
  def runAllRows(opt: WvletCliCompileOption, profile: Profile): QueryResult = runLocally(
    opt,
    profile,
    allRows = true
  )

  /**
    * Builds models one at a time on the caller with the cross-platform [[ModelBuilder]]
    */
  override protected def executeBuild(
      opt: WvletBuildOption,
      plan: ModelBuildPlan,
      profile: Profile,
      workEnv: WorkEnv
  ): FlowExecutionResult =
    val builder = ModelBuilder(profile, workEnv, recordsRun = !FileSystem.isNode)
    try builder.build(plan, opt.fullRefresh)
    finally builder.close()

  // The other run stores are databases of the JVM CLI
  override protected def checkBuildOptions(opt: WvletBuildOption): Unit =
    if opt.runStore.isDefined then
      throw StatusCode.INVALID_ARGUMENT.newException("--run-store needs the JVM wvlet CLI")

  // Without -l or --debug, keep the per-model progress logs out of the output: on Node.js they
  // print to the console instead of a log file
  override protected def buildLogLevel: wvlet.uni.log.LogLevel = opts.consoleLogLevel

  /**
    * The REPL over the cross-platform [[PlanScriptRunner]]. On Node.js this returns while the REPL
    * keeps reading inputs, and the REPL closes its resources when it ends
    */
  override protected def startREPL(opt: WvletREPLOption): Unit =
    val scripts       = opt.inputScripts
    val isInteractive = scripts.isEmpty
    // Without -l or --debug, keep the per-statement "Executing ..." logs out of the REPL: off the
    // JVM they print to the console instead of the log file
    val logLevel =
      if opts.debugMode || opts.logLevelName.isDefined then
        opts.logLevel
      else
        wvlet.uni.log.LogLevel.WARN
    val workEnv = WorkEnv(opt.workFolder, logLevel = logLevel)
    val runner  = PlanScriptRunner(
      workEnv,
      opt.resolveProjectProfile,
      interactive = isInteractive,
      // The prompt hides the temp file's name: "(END)" at the end, ":" otherwise
      pager = text => TextCommand.run(text, "less", "-FXRSn", "-Ps?e(END):\\:."),
      readsBuiltModels = !opt.inlinesModels
    )
    val terminal =
      if isInteractive then
        UniTerminal(workEnv, TerminalIO.default)
      else
        HeadlessTerminal()
    val repl = WvletREPL(runner, terminal, opt.timeoutMillis)
    REPLCompat.runToEnd(repl.start(scripts)) {
      try repl.close()
      finally runner.close()
    }

end WvletCli

object WvletCli:

  private[cli] val StoreDescription =
    "Look after a database of Wvlet's own storage, or read its changes"

  /** The launcher of the npm and Native CLIs */
  def launcher: Launcher = CommandTree.launcher[WvletCli](
    Seq(
      CommandTree.group[WvletFlowCoreCommand](
        "flow",
        "Run flows and show their runs (the scheduler, backfills, and changes of runs are in the JVM CLI)",
        Seq(
          CommandTree.group[WvletFlowSessionCoreCommand](
            "session",
            "See past and current flow runs (cancel, resume, and clean are in the JVM CLI)"
          )
        )
      ),
      CommandTree.group[WvletStoreCommand]("store", StoreDescription),
      CommandTree.group[WvletServerCoreCommand](
        "server",
        "Work with a wvlet server: sign in, deploy projects, and manage jobs (start and worker are in the JVM CLI)",
        serverGroups
      )
    ) ++ sharedGroups
  )

  /** The groups of commands that are the same in every CLI */
  private[cli] def sharedGroups: Seq[CommandLauncher] = Seq(
    CommandTree.group[WvletWorkspaceCommand](
      "workspace",
      "Keep files and notes in a database, with history, branches, and merges"
    ),
    CommandTree.group[WvletModelCommand](
      "model",
      "Propose shared models for the work that several queries repeat"
    )
  )

  /** The groups below `server`, the same in every CLI */
  private[cli] def serverGroups: Seq[CommandLauncher] = Seq(
    CommandTree.group[WvletProjectCommand](
      "project",
      "List deployed projects and their revisions, roll back, or run a flow"
    ),
    CommandTree.group[WvletJobCommand](
      "job",
      "List, show, cancel, and retry jobs, and run commands on the server's machines"
    ),
    CommandTree.group[WvletQueueCommand]("queue", "Show the job queues, and change their limits"),
    CommandTree.group[WvletTokenCommand]("token", "Make, list, and revoke API tokens")
  )

  /**
    * Run a command line. An unknown command or option is an error with the closest name. `wvlet`
    * and a group of commands without one of its commands print the same help as with `--help`
    */
  def execute(
      launcher: Launcher,
      args: Array[String],
      platformCommands: Seq[(String, String)] = Nil
  ): Unit =
    val prepared     = protectLeadingComment(args)
    val (path, rest) = CommandTree.resolve(launcher, prepared.toSeq)
    // Before the launcher, which answers `wvlet biuld -h` with the help of `wvlet`
    UnknownCommand.reject(launcher, path, rest)
    UnknownOption.reject(launcher, prepared.toSeq)
    val named  = launcher.withHelpPrinter(CommandHelp(path, platformCommands))
    val result = named.execute(prepared)
    if result.executedMethod.isEmpty && !result.showedHelp then
      named.execute(path :+ "--help")

  /**
    * The launcher's help, with the whole command in its usage line, such as `wvlet server job`, and
    * its commands under [[CommandHeadings]]
    *
    * @param platformCommands
    *   commands that the distribution adds to `wvlet`, with their descriptions
    */
  private class CommandHelp(path: Seq[String], platformCommands: Seq[(String, String)])
      extends HelpPrinter:
    override def render(
        commandName: String,
        description: String,
        usage: Option[String],
        options: Seq[CLOption],
        arguments: Seq[CLArgument],
        subCommands: Seq[(String, String)]
    ): String =
      val command  = ("wvlet" +: path).mkString(" ")
      val commands =
        if path.isEmpty then
          subCommands ++ platformCommands
        else
          subCommands.filterNot((name, _) => CommandHeadings.hidden.contains(path :+ name))
      val help =
        CommandHeadings.of(path) match
          case Nil =>
            HelpPrinter.default.render(command, description, usage, options, arguments, commands)
          case headings =>
            val head = HelpPrinter
              .default
              .render(
                command,
                description,
                Some(s"${command} [options] <command>"),
                options,
                arguments,
                Nil
              )
            head + CommandHeadings.sections(headings, commands)
      if path == Seq("server") then
        s"${help}\nCommands for a running server use that of --server <url>, -p <profile>, WVLET_SERVER_URL, or your " +
          s"last `wvlet server login`, or else ${ServerChoice.LocalUrl}\n"
      else
        help

    end render

  end CommandHelp

  private val queryCommands = Set("run", "compile", "convert")

  /**
    * The option parser takes every argument that starts with `-` for an option. A query may start
    * with a `-- comment`, which no option has, so put a line break before it
    */
  private[cli] def protectLeadingComment(args: Array[String]): Array[String] =
    if commandName(args).exists(queryCommands.contains) then
      args.map { a =>
        if a.startsWith("--") && a.lift(2).exists(_.isWhitespace) then
          s"\n${a}"
        else
          a
      }
    else
      args

  /** Commands that only the JVM CLI (`WvletMain`) has */
  val jvmOnlyCommands: Set[Seq[String]] = Set(
    Seq("server", "start"),
    Seq("server", "worker"),
    Seq("catalog"),
    Seq("plugin"),
    Seq("flow", "backfill"),
    Seq("flow", "scheduler"),
    Seq("flow", "session", "cancel"),
    Seq("flow", "session", "resume"),
    Seq("flow", "session", "clean")
  )

  /** The rows of the default box output, as the JVM CLI and the REPL show them */
  private[cli] val DisplayRows: Int = 40

  // The options of WvletCliGlobalOption that take a value, so their value is not taken for the
  // command name. Update together with WvletCliGlobalOption
  private val globalOptionsWithValue = Set("-l", "--loglevel", "-L")

  /**
    * The command name in the given argv: the first argument after the global options
    */
  def commandName(args: Array[String]): Option[String] =
    val it                  = args.iterator
    var cmd: Option[String] = None
    while cmd.isEmpty && it.hasNext do
      val arg = it.next()
      if globalOptionsWithValue.contains(arg) then
        if it.hasNext then
          it.next()
      else if !arg.startsWith("-") then
        cmd = Some(arg)
    cmd

  /**
    * Fail with a message naming the JVM CLI when argv selects one of its commands, instead of the
    * launcher's generic unknown-command error
    */
  def rejectJvmOnlyCommand(args: Array[String]): Unit =
    val (path, rest) = CommandTree.resolve(launcher, args.toSeq)
    rest
      .headOption
      .map(path :+ _)
      .filter(jvmOnlyCommands.contains)
      .foreach { command =>
        // `catalog check` is `store check`, which this CLI has
        if command == Seq("catalog") then
          rest
            .lift(1)
            .filterNot(Set("import", "diff").contains)
            .flatMap(UnknownCommand.moved(launcher, "catalog", _))
            .foreach(e => throw e)
        throw jvmOnly(("wvlet" +: command).mkString(" "))
      }

  /** The error of a command or option that only the JVM CLI has */
  private[cli] def jvmOnly(what: String): Throwable = StatusCode
    .INVALID_ARGUMENT
    .newException(
      s"${what} is in the JVM CLI. Install it with Homebrew or a release package: " +
        "https://wvlet.org/wvlet/docs/usage/install#homebrew-recommended"
    )

end WvletCli

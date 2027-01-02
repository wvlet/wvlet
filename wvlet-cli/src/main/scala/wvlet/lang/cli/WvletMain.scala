package wvlet.lang.cli

import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.cli.launcher.CommandLineTokenizer
import wvlet.uni.design.Design
import wvlet.uni.http.HttpException
import wvlet.uni.log.LogLevel
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.cli.WvletMain.handleError
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.connector.ConnectorProvider

object WvletMain:
  private[cli] def launcher: CommandLauncher = WvletCli.withModules(
    CommandLauncher.of[WvletMain]("", ""),
    Seq(
      CommandLauncher
        .of[WvletFlowCommand]("flow", "Run flows, and manage their schedules and runs")
        .addModule[WvletFlowSessionCommand](
          "session",
          "See past and current flow runs, and cancel, resume, or delete them"
        ),
      CommandLauncher.of[WvletCatalogCommand](
        "catalog",
        "Import the table schemas of a database as types, or compare them"
      ),
      CommandLauncher.of[WvletMainStoreCommand]("store", WvletCli.StoreDescription),
      WvletCli.withModules(
        CommandLauncher.of[WvletServerCommand](
          "server",
          "Start a wvlet server, or work with one: sign in, deploy projects, and manage jobs"
        ),
        WvletCli.serverGroups
      ),
      CommandLauncher.of[WvletPluginCommand](
        "plugin",
        "Install JDBC drivers and the GPU accelerator, or list them"
      )
    ) ++ WvletCli.sharedGroups
  )

  private[cli] def wrap(body: => Unit): Unit =
    try
      body
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
      // --version or --help: nothing more to report
      case e: IllegalArgumentException if e.getCause != null =>
        throw e.getCause

  def main(args: Array[String]): Unit =
    if GitRemoteHelper.isInvocation(args) then
      runGitRemoteHelper(args.tail)
    else
      runMain(WvletCli.execute(launcher, args))

  /** Run a command as the process: a failure ends it with a message and exit code 1 */
  private[cli] def runMain(body: => Unit): Unit =
    try
      wrap(body)
    catch
      // A server's refusal, or a failed task: a stack trace would bury the message
      case e: HttpException =>
        fail(e)
      case e: WvletCliCommands.ReportedFailure if !isInSbt =>
        fail(e)
      case e: WvletLangException
          if e.statusCode == StatusCode.TASK_FAILED || (!isInSbt && isReadable(e.statusCode)) =>
        fail(e)

  // The stack trace of a bug helps to report it
  private def isReadable(code: StatusCode): Boolean =
    code.isUserError || (!code.isSuccess && !code.isBug)

  private def fail(e: Throwable): Unit =
    WvletCliCommands.printError(e)
    sys.exit(1)

  // git reads a remote helper's errors from standard error and its exit code
  private def runGitRemoteHelper(args: Array[String]): Unit =
    try
      GitRemoteHelper.main(args)
    catch
      case e: Throwable =>
        WvletCliCommands.printError(e)
        sys.exit(1)

  def main(argLine: String): Unit = wrap(
    WvletCli.execute(launcher, CommandLineTokenizer.tokenize(argLine))
  )

  def isInSbt: Boolean = sys.props.getOrElse("wvlet.sbt.testing", "false").toBoolean

  /** Run `body`. In the CLI, print its error and end with exit code 1 */
  private[cli] def handleError[U](body: => U): U =
    try
      body
    catch
      case e: WvletLangException if !e.statusCode.isSuccess =>
        WvletCliCommands.printError(e)
        if !isInSbt then
          System.exit(1)
        throw e

end WvletMain

/**
  * The JVM `wvlet` command: the commands shared with the npm and Native distributions
  * ([[WvletCliCommands]]), run with the JVM connectors (`build` runs on the flow executor), plus
  * the JVM-only commands of `server`, `flow`, `store`, `catalog`, and `plugin`
  */
class WvletMain(opts: WvletCliGlobalOption) extends WvletCliCommands:

  /** Run `f` with a compiler for the options and the effective profile */
  private def withCompiler[A](compilerOption: WvletCliCompileOption, profile: Profile)(
      f: WvletCompiler => A
  ): A =
    val workEnv = WorkEnv(compilerOption.workFolder, opts.logLevel)
    Design
      .newSilentDesign
      .bindInstance(
        WvletCompiler(opts, compilerOption, workEnv, ConnectorProvider(workEnv), profile)
      )
      .run[WvletCompiler, A](f)

  // Compiling to SQL defaults to the DuckDB dialect (catalog `memory`)
  private def compileProfile(opt: WvletCliCompileOption): Profile = opt.resolveProfile(
    Profile.defaultDuckDBProfile
  )

  override protected def generateSQL(opt: WvletCliCompileOption): String =
    withCompiler(opt, compileProfile(opt))(_.generateSQL)

  override protected def generateWvlet(opt: WvletCliCompileOption): String =
    withCompiler(opt, compileProfile(opt))(_.generateWvlet)

  override protected def runLocally(
      opt: WvletCliCompileOption,
      profile: Profile,
      allRows: Boolean,
      readsBuiltModels: Boolean
  ): QueryResult = withCompiler(opt, profile)(_.execute(allRows, readsBuiltModels))

  override protected def startREPL(opt: WvletREPLOption): Unit = WvletREPLMain(opts, opt).repl()

  override protected def handleCommand[U](body: => U): U = handleError(body)

  override protected def executeBuild(
      opt: WvletBuildOption,
      plan: ModelBuildPlan,
      profile: Profile,
      workEnv: WorkEnv
  ): FlowExecutionResult = WvletFlowCommand(opts).executeBuild(opt, plan, profile, workEnv)

  override protected def buildLogLevel: LogLevel = opts.logLevel

end WvletMain

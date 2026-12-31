package wvlet.lang.cli

import wvlet.uni.cli.launcher.CommandLineTokenizer
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.command
import wvlet.uni.design.Design
import wvlet.uni.http.HttpException
import wvlet.uni.log.LogLevel
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.cli.WvletMain.isInSbt
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.JdbcDriver
import wvlet.lang.runner.FlowExecutionResult
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.GpuPlugin
import wvlet.lang.server.WvletServer
import wvlet.lang.server.WvletServerOptions

import java.nio.file.Files

object WvletMain:
  private[cli] def launcher: Launcher = Launcher
    .of[WvletMain]
    .addModule[WvletFlowCommand]("flow", "Manage and run flows")
    .addModule[WvletClusterCommand]("cluster", "Run a worker of a distributed query cluster")
    .addModule[WvletCatalogCommand](
      "catalog",
      "Import database table schemas as Wvlet type definitions, or compact L-Store databases"
    )
    .addModule[WvletWorkspaceCommand](
      "workspace",
      "List, read, and change the files of an L-Store workspace"
    )
    .addModule[WvletModelCommand](
      "model",
      "Propose shared models for the work that several queries repeat"
    )
    .addModule[WvletProjectCommand](
      "project",
      "List deployed projects and their revisions, or roll back"
    )
    .addModule[WvletJobCommand](
      "job",
      "List, show, cancel, and retry the jobs of a wvlet server, and run commands on its machines"
    )
    .addModule[WvletQueueCommand]("queue", "Show the job queues of a wvlet server")
    .addModule[WvletTokenCommand]("token", "Make, list, and revoke API tokens of a wvlet server")

  private[cli] def wrap(body: => Unit): Unit =
    try
      body
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
      // --version or --help: nothing more to report
      case e: IllegalArgumentException if e.getCause != null =>
        throw e.getCause

  /**
    * `wvlet` with no arguments on an interactive terminal opens the REPL, like `duckdb` or
    * `python`. Pipes, CI, and agents get the version instead, so a bare `wvlet` never waits for
    * input there.
    */
  def main(args: Array[String]): Unit =
    if GitRemoteHelper.isInvocation(args) then
      runGitRemoteHelper(args.tail)
    else if args.isEmpty && isInteractiveTerminal then
      WvletREPLMain.main(args)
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
          if e.statusCode == StatusCode.TASK_FAILED || (e.statusCode.isUserError && !isInSbt) =>
        fail(e)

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

  /**
    * True when stdin and stdout are a terminal. `System.console()` also exists for redirected
    * streams, so `Console.isTerminal` decides
    */
  def isInteractiveTerminal: Boolean = Option(System.console()).exists(_.isTerminal)

end WvletMain

/**
  * The JVM `wvlet` command: the commands shared with the npm and Native distributions
  * ([[WvletCliCommands]]), run with the JVM connectors (`build` runs on the flow executor), plus
  * the JVM-only `server`, `flow`, and `catalog` commands; `install` installs JDBC drivers and the
  * GPU accelerator here
  */
class WvletMain(opts: WvletCliGlobalOption) extends WvletCliCommands:

  override protected def installComponent(name: Option[String], classifier: Option[String]): Unit =
    if classifier.isDefined && !name.exists(_.equalsIgnoreCase(GpuPlugin.name)) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException("--classifier applies only to `wvlet install gpu`")
    name.map(_.toLowerCase) match
      case None =>
        JdbcDriver
          .all
          .foreach { d =>
            val jar    = d.installedJar()
            val status =
              if Files.isRegularFile(jar) then
                s"installed: ${jar}"
              else if d.isAvailable then
                "on the classpath"
              else
                "not installed"
            println(s"${d.name}\t${d.artifactId} ${d.version}\t${status}")
          }
        println(s"${GpuPlugin.name}\t${GpuPlugin.status}")
      case Some(GpuPlugin.name) =>
        val jar = GpuPlugin.install(classifier)
        println(jar)
      case Some(n) =>
        val d = JdbcDriver
          .find(n)
          .getOrElse {
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Unknown install target: ${n}. Available: ${(
                    JdbcDriver.all.map(_.name) :+ GpuPlugin.name
                  ).mkString(", ")}"
              )
          }
        println(JdbcDriver.install(d))
    end match

  end installComponent

  @command(description = "Start the wvlet server and its web UI")
  def server(options: WvletServerOptions): Unit =
    handleError(WvletServer.requireJdk())
    WvletServer.startServer(options)

  private def handleError[U](body: => U): U =
    try
      body
    catch
      case e: WvletLangException if !e.statusCode.isSuccess =>
        WvletCliCommands.printError(e)
        if !isInSbt then
          System.exit(1)
        throw e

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

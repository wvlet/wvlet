package wvlet.lang.cli

import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.cli.launcher.CommandLineTokenizer
import wvlet.uni.cli.launcher.LauncherConfig
import wvlet.uni.cli.launcher.command
import wvlet.uni.design.Design
import wvlet.lang.catalog.Profile
import wvlet.lang.cli.terminal.HeadlessTerminal
import wvlet.lang.cli.terminal.UniTerminal
import wvlet.uni.cli.TerminalIO
import wvlet.lang.cli.terminal.REPLTerminal
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.QueryExecutorConfig
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.activity.ItemStore
import wvlet.lang.runner.activity.ItemStores
import wvlet.lang.runner.connector.ConnectorProvider

/**
  * The `wv` command: the interactive shell, which `wvlet repl` opens too
  */
object WvletREPLMain:
  def launcher: CommandLauncher = CommandLauncher.of[WvletREPLMain]("", "")

  def main(args: Array[String]): Unit = WvletMain.runMain(execute(args))

  def main(argLine: String): Unit = WvletMain.wrap(execute(CommandLineTokenizer.tokenize(argLine)))

  private def execute(args: Array[String]): Unit = CommandTree.execute(
    launcher,
    args.toSeq,
    LauncherConfig().withProgramName("wv")
  )

@command(
  usage = "wv [options]",
  description = "The interactive shell of Wvlet, as wvlet repl opens it"
)
class WvletREPLMain(
    cliOption: WvletCliGlobalOption,
    replOpts: WvletREPLOption,
    udfOpts: WvletUdfOption = WvletUdfOption()
):

  @command(description = "Start REPL shell", isDefault = true)
  def repl(): Unit =
    udfOpts.configure()
    val inputScripts = replOpts.inputScripts
    replDesign(isInteractive = inputScripts.isEmpty).build[WvletREPL] { repl =>
      repl.start(inputScripts).await
    }

  end repl

  /**
    * The REPL components. Interactive sessions read from `TerminalIO`, which tests can override
    * with `TerminalIO.inMemory(...)`.
    */
  private[cli] def replDesign(isInteractive: Boolean): Design =
    val currentProfile: Profile = replOpts.resolveProjectProfile

    val selectedCatalog = currentProfile.defaultEngine.catalog
    val selectedSchema  = currentProfile.defaultEngine.schema

    // Only interactive sessions touch the native terminal, so that `-c` runs print no JVM
    // native-access warnings
    val terminalDesign =
      if isInteractive then
        Design
          .newSilentDesign
          .bindInstance[TerminalIO](TerminalIO.default)
          .bindProvider[WorkEnv, TerminalIO, REPLTerminal] { (workEnv: WorkEnv, io: TerminalIO) =>
            UniTerminal(workEnv, io)
          }
      else
        Design.newSilentDesign.bindInstance[REPLTerminal](HeadlessTerminal())

    terminalDesign
      .bindProvider[WvletScriptRunner, REPLTerminal, WvletREPL] {
        (runner: WvletScriptRunner, terminal: REPLTerminal) =>
          WvletREPL(runner, terminal, replOpts.timeoutMillis)
      }
      .bindInstance[Profile](currentProfile)
      .bindInstance[WorkEnv](WorkEnv(path = replOpts.workFolder, logLevel = cliOption.logLevel))
      // Explicit provider: ConnectorProvider's `factories` parameter has a default the DI layer
      // shouldn't try to resolve
      .bindProvider[WorkEnv, ConnectorProvider] { (workEnv: WorkEnv) =>
        ConnectorProvider(workEnv)
      }
      // Activity items of `run flow` survive the REPL, so a later resume reuses finished items
      .bindProvider[WorkEnv, ItemStore] { (workEnv: WorkEnv) =>
        ItemStores.forWorkEnv(workEnv)
      }
      .onShutdown(_.close())
      .bindProvider[ConnectorProvider, WorkEnv, ItemStore, QueryExecutor] {
        (connectorProvider: ConnectorProvider, workEnv: WorkEnv, itemStore: ItemStore) =>
          QueryExecutor(
            connectorProvider,
            currentProfile,
            workEnv,
            QueryExecutorConfig().withItemStore(itemStore)
          ).setGroupPreview(true).setReadsBuiltModels(!replOpts.inlinesModels)
      }
      .bindInstance[WvletScriptRunnerConfig](
        WvletScriptRunnerConfig(
          interactive = isInteractive,
          profile = currentProfile,
          catalog = selectedCatalog,
          schema = selectedSchema
        )
      )

  end replDesign

end WvletREPLMain

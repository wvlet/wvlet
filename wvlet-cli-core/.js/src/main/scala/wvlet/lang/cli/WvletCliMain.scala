package wvlet.lang.cli

import wvlet.uni.cli.launcher.Launcher

import java.io.PrintStream
import scala.scalajs.js

/**
  * Node.js entry for the wvlet CLI. Linked into a single ESModule JS file by Scala.js with
  * `scalaJSUseMainModuleInitializer := true`. Run via:
  * {{{
  *   node wvlet-cli-core/.js/target/scala-3.x/wvlet-cli-core-fastopt/main.js compile -f foo.wv
  * }}}
  */
object WvletCliMain:

  private def launcher: Launcher = WvletCli.launcher

  def main(args: Array[String]): Unit =
    // Scala.js's main initializer doesn't wire `process.argv` into `args` automatically — when
    // `scalaJSUseMainModuleInitializer` is true the linker calls `main(Array.empty)`. Pull the
    // real argv off `process.argv` (slicing past `[node, script]`).
    val argv     = js.Dynamic.global.process.argv.asInstanceOf[js.Array[String]]
    val realArgs = argv.toArray.drop(2)
    try
      WvletCli.rejectJvmOnlyCommand(realArgs)
      Console.withOut(PrintStream(FileDescriptorOutputStream(1), true, "UTF-8")) {
        // bin/wvlet.js runs `upgrade`
        WvletCli.execute(
          launcher,
          realArgs,
          Seq("upgrade" -> "Upgrade wvlet to the latest npm release")
        )
      }
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
      // --version: the version is already printed
      case e: Throwable =>
        WvletCliCommands.printError(e)
        js.Dynamic.global.process.exit(1)

package wvlet.lang.cli

import wvlet.uni.cli.launcher.Launcher

/**
  * Native entry for the wvlet CLI. Built into a standalone executable by Scala Native. Same command
  * surface ([[WvletCliCommands]]) as the JVM and Node entries.
  */
object WvletCliMain:

  private def launcher: Launcher = WvletCli.launcher

  def main(args: Array[String]): Unit =
    try
      if args.headOption.contains("native-check") then
        // The launcher of the JVM package asks this before it runs a command here
        NativeCommandRule
          .reasonForJvm(args.tail)
          .foreach { reason =>
            println(reason)
            sys.exit(1)
          }
        return
      if GitRemoteHelper.isInvocation(args) then
        GitRemoteHelper.main(args.tail)
        return
      WvletCli.rejectJvmOnlyCommand(args)
      WvletCli.execute(launcher, WvletCliCommands.withDefaultCommand(args))
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
      // --version: the version is already printed
      case e: Throwable =>
        WvletCliCommands.printError(e)
        sys.exit(1)

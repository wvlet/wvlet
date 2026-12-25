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
      if GitRemoteHelper.isInvocation(args) then
        GitRemoteHelper.main(args.tail)
        return
      WvletCli.rejectJvmOnlyCommand(args)
      WvletCli.execute(launcher, WvletCliCommands.withDefaultCommand(args))
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
      // --version: the version is already printed
      case e: Throwable =>
        Console.err.println(e.getMessage)
        sys.exit(1)

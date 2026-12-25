package wvlet.lang.cli

import wvlet.uni.cli.launcher.Launcher

/**
  * JVM entry for `wvlet-cli-core`. Useful for embedding the cross-platform CLI surface in JVM
  * tooling without dragging in `wvlet-runner` / `wvlet-server`. The full-featured `wvlet` command
  * (with `run` / `server` / REPL) still ships from `wvlet-cli`.
  */
object WvletCliMain:
  private def launcher: Launcher = WvletCli.launcher

  def main(args: Array[String]): Unit =
    try
      if GitRemoteHelper.isInvocation(args) then
        GitRemoteHelper.main(args.tail)
        return
      WvletCli.rejectJvmOnlyCommand(args)
      WvletCli.execute(launcher, args)
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
      // --version: the version is already printed
      case e: Throwable =>
        Console.err.println(e.getMessage)
        sys.exit(1)

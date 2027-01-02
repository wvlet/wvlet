package wvlet.lang.cli

/**
  * Native entry for the wvlet CLI. Built into a standalone executable by Scala Native. Same command
  * surface ([[WvletCliCommands]]) as the JVM and Node entries.
  */
object WvletCliMain:

  def main(args: Array[String]): Unit =
    val exitCode = run(args)
    if exitCode != 0 then
      sys.exit(exitCode)

  /** Runs a command and returns its exit code, for hosts that go on after a failure */
  def run(args: Array[String]): Int =
    try
      if args.headOption.contains("native-check") then
        // The launcher of the JVM package asks this before it runs a command here
        val reason = NativeCommandRule.reasonForJvm(args.tail)
        reason.foreach(println)
        if reason.isDefined then
          1
        else
          0
      else if GitRemoteHelper.isInvocation(args) then
        GitRemoteHelper.main(args.tail)
        0
      else
        WvletCli.rejectJvmOnlyCommand(args)
        WvletCli.execute(WvletCli.launcher, args)
        0
    catch
      case e: Throwable if WvletCliCommands.isSuccessfulExit(e) =>
        // --version: the version is already printed
        0
      case e: Throwable =>
        WvletCliCommands.printError(e)
        1

end WvletCliMain

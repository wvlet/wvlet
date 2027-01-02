package wvlet.lang.cli

import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.io.IO
import wvlet.uni.surface.Surface

import scala.util.control.ControlThrowable

/** Runs of the `wvlet` command in this process, and the folders they work in */
object CliRuns:

  /** What `body` prints */
  def printed(body: => Any): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out)(body)
    out.toString

  /** What a `wvlet` command line prints. It throws the error of the command */
  def runCli(args: String*): String = printed(WvletCli.execute(WvletCli.launcher, args.toArray))

  /** Check a command line as the CLI does, and stop before its command starts */
  def checkOnly(args: Seq[String]): Unit =
    val cli      = WvletCli.launcher
    val stopping = CommandLauncher(
      cli.info,
      Surface.of[StopBeforeCommand],
      cli.schema,
      cli.methods,
      cli.subCommands
    )
    try
      printed(WvletCli.execute(stopping, args.toArray))
    catch
      case Stopped =>

  private object Stopped extends ControlThrowable

  /** The launcher makes its instance after it checked the command line, and before any command */
  class StopBeforeCommand:
    throw Stopped

  /** A new folder with the files, given by name and text */
  def newFolder(files: (String, String)*): String =
    val dir = IO.createTempDirectory(prefix = "wvlet-cli-test").path
    files.foreach((name, text) => write(dir, name, text))
    dir

  def write(dir: String, name: String, text: String): Unit =
    val path = IO.path(s"${dir}/${name}")
    path.parent.foreach(IO.createDirectoryIfNotExists)
    IO.writeString(path, text)

end CliRuns

package wvlet.lang.cli

import wvlet.uni.io.IO

/** Runs of the `wvlet` command in this process, and the folders they work in */
object CliRuns:

  /** What `body` prints */
  def printed(body: => Any): String =
    val out = java.io.ByteArrayOutputStream()
    Console.withOut(out)(body)
    out.toString

  /** What a `wvlet` command line prints. It throws the error of the command */
  def runCli(args: String*): String = printed(WvletCli.launcher.execute(args.toArray))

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

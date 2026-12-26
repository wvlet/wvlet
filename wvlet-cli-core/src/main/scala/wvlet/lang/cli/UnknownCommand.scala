package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.cli.launcher.HelpPrinter
import wvlet.uni.cli.launcher.Launcher

import java.io.ByteArrayOutputStream

/** The error of a mistyped command or subcommand: one line with the closest name */
object UnknownCommand:
  private val prefix = "Unknown command: "

  /**
    * Run a command line. The launcher throws a plain IllegalArgumentException for an unknown
    * command, and wraps an exception of a command, which has a cause
    */
  def report[A](launcher: Launcher, args: Array[String])(body: => A): A =
    try
      body
    catch
      case e: IllegalArgumentException if e.getCause == null && isUnknownCommand(e) =>
        val name = e.getMessage.stripPrefix(prefix)
        throw StatusCode.INVALID_ARGUMENT.newException(message(launcher, args, name))

  private def isUnknownCommand(e: Throwable): Boolean = Option(e.getMessage).exists(
    _.startsWith(prefix)
  )

  private def message(launcher: Launcher, args: Array[String], name: String): String =
    // The group whose subcommand is unknown, such as `flow` of `wvlet flow lst`
    val group   = WvletCli.commandName(args).filter(commandsOf(launcher, Nil).contains).toSeq
    val command = ("wvlet" +: group).mkString(" ")
    val hint    = closest(name, commandsOf(launcher, group))
      .map(n => s" Did you mean `${command} ${n}`?")
      .getOrElse("")
    s"Unknown command: ${command} ${name}.${hint} `${command} --help` lists the commands"

  /** The commands of `wvlet`, or of a group, which the launcher gives only to its help printer */
  private def commandsOf(launcher: Launcher, group: Seq[String]): Seq[String] =
    val names                = Seq.newBuilder[String]
    val printer: HelpPrinter =
      (_, _, _, _, _, commands) =>
        names ++= commands.map(_._1)
        ""
    Console.withOut(ByteArrayOutputStream()) {
      launcher.withHelpPrinter(printer).execute(group :+ "--help")
    }
    names.result()

  /** The name with the fewest edits from the typed one, unless too much of it differs */
  private[cli] def closest(typed: String, names: Seq[String]): Option[String] = names
    .map(n => n -> distance(typed.toLowerCase, n))
    .filter(_._2 <= math.min(2, (typed.length + 1) / 3))
    .sortBy(_._2)
    .headOption
    .map(_._1)

  /** Insertions, deletions, replacements, and swaps of neighbors between two short names */
  private def distance(a: String, b: String): Int =
    val d = Array.tabulate(a.length + 1, b.length + 1)((i, j) => i.max(j))
    for
      i <- 1 to a.length
      j <- 1 to b.length
    do
      val cost =
        if a(i - 1) == b(j - 1) then
          0
        else
          1
      d(i)(j) = (d(i - 1)(j) + 1).min(d(i)(j - 1) + 1).min(d(i - 1)(j - 1) + cost)
      if i > 1 && j > 1 && a(i - 1) == b(j - 2) && a(i - 2) == b(j - 1) then
        d(i)(j) = d(i)(j).min(d(i - 2)(j - 2) + 1)
    d(a.length)(b.length)

end UnknownCommand

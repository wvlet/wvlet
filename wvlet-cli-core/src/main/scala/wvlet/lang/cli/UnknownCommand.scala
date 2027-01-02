package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.cli.launcher.UnknownCommandException

/** The error of a mistyped command: one line with the command that was most likely meant */
private[cli] object UnknownCommand:

  /**
    * The launcher's error, unless another group has a command with exactly this name. That is a
    * better hint than a similar name in this group, which the launcher prefers. The launcher may
    * also suggest a command that the help leaves out
    */
  def error(launcher: CommandLauncher, program: String, e: UnknownCommandException): Throwable =
    val hints =
      if e.name == "version" && e.commandPath.isEmpty then
        Seq(Seq("--version"))
      else
        sameName(launcher, e.name)
    val group                             = (program +: e.commandPath).mkString(" ")
    def quoted(path: Seq[String]): String = s"`${(program +: path).mkString(" ")}`"
    def error(hint: String): Throwable    = unknown(
      s"${group} ${e.name}.${hint} `${group} --help` lists the commands"
    )
    if hints.nonEmpty then
      error(s" Did you mean ${hints.map(quoted).mkString(" or ")}?")
    else if CommandHeadings.hidden.exists(h => e.getMessage.contains(quoted(h))) then
      error("")
    else
      StatusCode.INVALID_ARGUMENT.newException(e.getMessage)

  end error

  /** The error of a command that was in the JVM CLI's `group`, when every CLI has it elsewhere */
  def moved(launcher: CommandLauncher, group: String, name: String): Option[Throwable] = sameName(
    launcher,
    name
  ).headOption
    .map(p => unknown(s"wvlet ${group} ${name}. Did you mean `wvlet ${p.mkString(" ")}`?"))

  private def unknown(message: String): Throwable = StatusCode
    .INVALID_ARGUMENT
    .newException(s"Unknown command: ${message}")

  /** Nothing for a common name such as `list`, which says little about the group */
  private def sameName(launcher: CommandLauncher, name: String): Seq[Seq[String]] =
    val paths = CommandTree
      .paths(launcher)
      .filter(p => p.last == name && !CommandHeadings.hidden.contains(p))
    if paths.size <= 2 then
      paths
    else
      Nil

end UnknownCommand

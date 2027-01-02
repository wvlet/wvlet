package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.cli.launcher.Launcher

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
        // The group whose subcommand is unknown, such as `flow` of `wvlet flow lst`
        throw error(launcher, CommandTree.resolve(launcher, args.toSeq)._1, name)

  private def isUnknownCommand(e: Throwable): Boolean = Option(e.getMessage).exists(
    _.startsWith(prefix)
  )

  private def error(launcher: Launcher, group: Seq[String], name: String): Throwable =
    val command = ("wvlet" +: group).mkString(" ")
    val paths   = visiblePaths(launcher)
    // An exact name elsewhere is a better hint than a similar name in this group
    val hints =
      paths.filter(_.last == name) match
        case Nil if name == "version" && group.isEmpty =>
          Seq(Seq("--version"))
        case Nil =>
          closest(name, paths.filter(_.init == group).map(_.last)).map(group :+ _).toSeq match
            case Nil =>
              closest(name, paths.map(_.last).distinct)
                .toSeq
                .flatMap(n => fewOf(paths.filter(_.last == n)))
            case near =>
              near
        case same =>
          fewOf(same)
    val hint =
      if hints.isEmpty then
        ""
      else
        s" Did you mean ${hints.map(h => s"`wvlet ${h.mkString(" ")}`").mkString(" or ")}?"
    unknown(s"${command} ${name}.${hint} `${command} --help` lists the commands")

  /** The error of a command that was in the JVM CLI's `group`, when every CLI has it elsewhere */
  private[cli] def moved(launcher: Launcher, group: String, name: String): Option[Throwable] =
    fewOf(visiblePaths(launcher).filter(_.last == name))
      .headOption
      .map(p => unknown(s"wvlet ${group} ${name}. Did you mean `wvlet ${p.mkString(" ")}`?"))

  private def unknown(message: String): Throwable = StatusCode
    .INVALID_ARGUMENT
    .newException(s"${prefix}${message}")

  private def visiblePaths(launcher: Launcher): Seq[Seq[String]] = CommandTree
    .paths(launcher)
    .filterNot(CommandHeadings.hidden.contains)

  /** Nothing for a common name such as `list`, which says little about the group */
  private def fewOf(paths: Seq[Seq[String]]): Seq[Seq[String]] =
    if paths.size <= 2 then
      paths
    else
      Nil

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

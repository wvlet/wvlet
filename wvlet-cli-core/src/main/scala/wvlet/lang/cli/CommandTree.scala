package wvlet.lang.cli

import wvlet.uni.cli.launcher.ClassOptionSchema
import wvlet.uni.cli.launcher.CommandInfo
import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.LauncherConfig
import wvlet.uni.cli.launcher.OptionParser
import wvlet.uni.surface.Surface

/** The commands of `wvlet`, in groups that can hold other groups, such as `server job` */
private[cli] object CommandTree:

  /** A launcher of the commands of `A` and the groups below it */
  inline def launcher[A](groups: Seq[CommandLauncher]): Launcher = Launcher(
    LauncherConfig(),
    group[A]("", "", groups)
  )

  /**
    * A group with the `@command` methods of `A` and the groups below it. `Launcher.addModule` makes
    * only groups without others in them
    */
  inline def group[A](
      name: String,
      description: String,
      groups: Seq[CommandLauncher] = Nil
  ): CommandLauncher =
    val surface = Surface.of[A]
    CommandLauncher(
      info = CommandInfo(name, description, usage = "", isDefault = false),
      surface = surface,
      schema = ClassOptionSchema(surface),
      methods = Surface.methodsOf[A],
      subCommands = groups
    )

  /**
    * The command that a command line names, such as `server job list`, and the arguments that are
    * left for it. An unknown name is the first of them
    */
  def resolve(launcher: Launcher, args: Seq[String]): (Seq[String], Seq[String]) =
    def walk(path: Seq[String], args: Seq[String]): (Seq[String], Seq[String]) =
      val spec = CommandSpec.of(launcher, path)
      if spec.commands.isEmpty then
        (path, args)
      else
        val parsed = OptionParser(spec).parse(
          args.toArray,
          UnknownOption.helpPrefixes,
          deferHelpAfterCommand = true
        )
        val left = parsed.unusedArguments
        left.headOption match
          // For `server -h job`, the launcher prints the help of `server`
          case Some(name) if spec.commands.contains(name) && !parsed.showHelp =>
            walk(path :+ name, left.tail)
          case _ =>
            (path, left)
    try
      walk(Nil, args)
    catch
      // An option at the end without its value, which UnknownOption reports
      case _: IllegalArgumentException =>
        (Nil, args)

  /** Every command and group, as the names that lead to it */
  def paths(launcher: Launcher, path: Seq[String] = Nil): Seq[Seq[String]] = CommandSpec
    .of(launcher, path)
    .commands
    .flatMap { c =>
      val command = path :+ c
      command +: paths(launcher, command)
    }

end CommandTree

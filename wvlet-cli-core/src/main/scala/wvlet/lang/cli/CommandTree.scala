package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.cli.launcher.CLArgument
import wvlet.uni.cli.launcher.CLOption
import wvlet.uni.cli.launcher.CommandLauncher
import wvlet.uni.cli.launcher.LauncherConfig
import wvlet.uni.cli.launcher.MethodOptionSchema
import wvlet.uni.cli.launcher.OptionParser
import wvlet.uni.cli.launcher.OptionSchema
import wvlet.uni.cli.launcher.ParseResult
import wvlet.uni.cli.launcher.UnknownArgumentException
import wvlet.uni.cli.launcher.UnknownCommandException
import wvlet.uni.surface.Primitive
import wvlet.uni.surface.Surface

/** The options and arguments of a command, and the names of the commands below it */
private[cli] case class CommandSpec(
    options: Seq[CLOption],
    arguments: Seq[CLArgument],
    commands: Seq[String] = Nil
) extends OptionSchema

private[cli] object CommandSpec:
  /** The spec of the command at `path`, such as `flow run`. An empty path is `wvlet` itself */
  def of(launcher: CommandLauncher, path: Seq[String]): CommandSpec =
    val methods = launcher.methods.filter(_.hasAnnotation("command"))
    path match
      case name +: rest =>
        launcher
          .subCommands
          .find(_.info.name == name)
          .map(of(_, rest))
          .orElse(
            methods
              .find(_.name == name)
              .map { m =>
                val schema = MethodOptionSchema(m)
                CommandSpec(schema.options, schema.arguments)
              }
          )
          .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"No such command: ${name}"))
      case _ =>
        CommandSpec(
          launcher.schema.options,
          launcher.schema.arguments,
          launcher.subCommands.map(_.info.name) ++ methods.map(_.name)
        )

/** Runs and lists the commands that uni's launcher holds */
private[cli] object CommandTree:

  /** Run a command line. A mistyped command, option, or value is an error that names it */
  def execute(launcher: CommandLauncher, args: Seq[String], config: LauncherConfig): Unit =
    val program      = config.programName
    val (path, rest) = resolve(launcher, args, program)
    val commands     = CommandSpec.of(launcher, path).commands
    val unknown      = rest
      .headOption
      .filter(name => commands.nonEmpty && !name.startsWith("-") && !commands.contains(name))
    // Without the rest: the launcher answers `wvlet biuld -h` with the help of `wvlet`
    val commandLine = unknown.fold(args)(path :+ _)
    try
      launcher.execute(config.withRejectUnknownArgs(true), commandLine)
    catch
      case e: UnknownCommandException =>
        throw UnknownCommand.error(launcher, program, e)
      case e: UnknownArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage)

  /**
    * The command that a command line names, such as `server job list`, and the arguments that are
    * left for it. An unknown name is the first of them. Fails when an option has no value or one of
    * the wrong type, since the launcher's errors for these don't name the command or the option
    */
  def resolve(
      launcher: CommandLauncher,
      args: Seq[String],
      program: String = "wvlet"
  ): (Seq[String], Seq[String]) =
    val helpPrefixes = LauncherConfig().helpPrefixes

    def walk(path: Seq[String], args: Seq[String]): (Seq[String], Seq[String]) =
      val spec = CommandSpec.of(launcher, path)

      def missingValue(message: String): Throwable =
        val command = (program +: path).mkString(" ")
        StatusCode
          .INVALID_ARGUMENT
          .newException(s"${message}. `${command} --help` lists the options")

      val parsed =
        try
          OptionParser(spec).parse(
            args.toArray,
            helpPrefixes,
            deferHelpAfterCommand = spec.commands.nonEmpty
          )
        catch
          // An option at the end without its value
          case e: IllegalArgumentException =>
            throw missingValue(e.getMessage)
      val left = parsed.unusedArguments
      if !parsed.showHelp && !left.exists(helpPrefixes.contains) then
        valuesOf(spec, parsed).foreach { (name, surface, value) =>
          // The launcher takes this for a request for help, and runs the command without an instance
          if helpPrefixes.contains(value) then
            throw missingValue(s"Option ${name} requires a value")
          checkValue(name, surface, value)
        }
      left.headOption match
        // For `server -h job`, the launcher prints the help of `server`
        case Some(name) if spec.commands.contains(name) && !parsed.showHelp =>
          walk(path :+ name, left.tail)
        case _ =>
          (path, left)
    end walk

    walk(Nil, args)

  end resolve

  /** Every command and group, as the names that lead to it */
  def paths(launcher: CommandLauncher, path: Seq[String] = Nil): Seq[Seq[String]] = CommandSpec
    .of(launcher, path)
    .commands
    .flatMap { c =>
      val command = path :+ c
      command +: paths(launcher, command)
    }

  private def valuesOf(spec: CommandSpec, parsed: ParseResult): Seq[(String, Surface, String)] =
    val params =
      spec.options.flatMap(o => o.param.map(o.prefixes.last -> _)) ++
        spec.arguments.flatMap(a => a.param.map(a.name -> _))
    for
      (name, param) <- params
      value         <- parsed.optionValues.getOrElse(param.name, Nil)
    yield (name, param.surface, value)

  private def checkValue(name: String, surface: Surface, value: String): Unit =
    val single =
      if surface.isOption || surface.isSeq then
        surface.typeArgs.headOption.getOrElse(surface)
      else
        surface
    val expected =
      single match
        case Primitive.Int if value.toIntOption.isEmpty =>
          Some("a whole number")
        case Primitive.Long if value.toLongOption.isEmpty =>
          Some("a whole number")
        case Primitive.Double if value.toDoubleOption.isEmpty =>
          Some("a number")
        case Primitive.Boolean if value.toBooleanOption.isEmpty =>
          Some("true or false")
        case _ =>
          None
    expected.foreach { what =>
      throw StatusCode.INVALID_ARGUMENT.newException(s"${name} must be ${what}, but is ${value}")
    }

end CommandTree

package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.cli.launcher.CLArgument
import wvlet.uni.cli.launcher.CLOption
import wvlet.uni.cli.launcher.HelpPrinter
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.OptionParser
import wvlet.uni.cli.launcher.OptionSchema
import wvlet.uni.cli.launcher.ParseResult
import wvlet.uni.surface.Primitive

import java.io.ByteArrayOutputStream

/**
  * The options, arguments, and subcommands of a command, which the launcher gives only to its help
  * printer
  */
private[cli] case class CommandSpec(
    options: Seq[CLOption] = Nil,
    arguments: Seq[CLArgument] = Nil,
    commands: Seq[String] = Nil
) extends OptionSchema

private[cli] object CommandSpec:
  /** The spec of the command at `path`, such as `flow run`. An empty path is `wvlet` itself */
  def of(launcher: Launcher, path: Seq[String]): CommandSpec =
    var spec                 = CommandSpec()
    val printer: HelpPrinter =
      (_, _, _, options, arguments, commands) =>
        spec = CommandSpec(options, arguments, commands.map(_._1))
        ""
    Console.withOut(ByteArrayOutputStream()) {
      launcher.withHelpPrinter(printer).execute(path :+ "--help")
    }
    spec

/**
  * The error of an option or argument that a command doesn't have. The launcher ignores it, so that
  * `wvlet build --dry-rn` would build
  */
object UnknownOption:
  private[cli] val helpPrefixes = Seq("-h", "--help")

  /** Fail when the command line has an option or argument that its command doesn't take */
  def reject(launcher: Launcher, args: Seq[String], program: String = "wvlet"): Unit = check(
    launcher,
    program,
    Nil,
    args
  )

  private def check(
      launcher: Launcher,
      program: String,
      path: Seq[String],
      args: Seq[String]
  ): Unit =
    val spec    = CommandSpec.of(launcher, path)
    val command = (program +: path).mkString(" ")
    val parsed  =
      try
        OptionParser(spec).parse(
          args.toArray,
          helpPrefixes,
          deferHelpAfterCommand = spec.commands.nonEmpty
        )
      catch
        // An option at the end without its value
        case e: IllegalArgumentException =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${e.getMessage}. `${command} --help` lists the options")
    if !parsed.showHelp then
      checkValues(spec, parsed)
    // `--` separates options from arguments by convention
    val unused = parsed.unusedArguments.filter(_ != "--")
    if !parsed.showHelp && !unused.exists(helpPrefixes.contains) then
      unused.headOption match
        case Some(name) if spec.commands.contains(name) =>
          check(launcher, program, path :+ name, unused.tail)
        // UnknownCommand.reject reports an unknown command
        case Some(name) if spec.commands.nonEmpty && !name.startsWith("-") =>
        case Some(first)                                                   =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(message(command, spec, unused.find(_.startsWith("-")).getOrElse(first)))
        case None =>

  end check

  // The launcher would fail with the exception of the conversion, which doesn't name the option
  private def checkValues(spec: CommandSpec, parsed: ParseResult): Unit =
    val params =
      spec.options.flatMap(o => o.param.map(o.prefixes.last -> _)) ++
        spec.arguments.flatMap(a => a.param.map(a.name -> _))
    for
      (name, param) <- params
      value         <- parsed.optionValues.getOrElse(param.name, Nil)
    do
      val surface = param.surface
      val single  =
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

  end checkValues

  private def message(command: String, spec: CommandSpec, arg: String): String =
    if arg.startsWith("-") then
      // Without a value, which may be a secret
      val name = arg.takeWhile(c => c != '=' && c != ':')
      val hint = suggestion(name, spec.options.flatMap(_.prefixes))
        .map(n => s" Did you mean `${n}`?")
        .getOrElse("")
      s"Unknown option: ${command} ${name}.${hint} `${command} --help` lists the options"
    else
      s"Unexpected argument of ${command}: ${arg}. `${command} --help` shows what it takes"

  /** The closest option, or one that only adds a word in front, as `--aws-profile` does */
  private def suggestion(typed: String, names: Seq[String]): Option[String] =
    val longNames = names.filter(_.startsWith("--"))
    UnknownCommand
      .closest(typed, longNames)
      .orElse(
        longNames.find(n => typed.startsWith("--") && typed.length > 3 && n.endsWith(typed.drop(1)))
      )

end UnknownOption

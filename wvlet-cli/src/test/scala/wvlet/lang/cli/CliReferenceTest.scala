package wvlet.lang.cli

import wvlet.uni.cli.launcher.CLOption
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*

/**
  * Compares the CLI reference with the commands and options that the launcher has:
  *
  *   - Every command has a usage line in a `title="Usage"` block, which names exactly its options.
  *     `[options]` stands for the option tables of the section, and `[<name> options]` for those of
  *     the section `<Name> Options`
  *   - Every option is described in the section, with the default that `--help` names. Commands
  *     that share a section share its descriptions, so this doesn't tell which of them one is about
  *   - The `wvlet` command lines of the docs, the README, and the bundled skill use only commands
  *     and options that exist
  */
class CliReferenceTest extends UniTest:
  import CliReferenceTest.*

  private lazy val commands: Map[String, CommandSpec] = commandsOf(Nil).toMap
  private lazy val globalPrefixes: Seq[String]        = commands("").options.flatMap(_.prefixes)
  private lazy val reference: Seq[Section]            = sectionsOf(Files.readString(referencePage))
  private lazy val usages: Seq[Usage]                 = reference.flatMap(
    usagesOf(_, c => isCommand(c) && !isGroup(c))
  )

  private lazy val launcherUsages: Seq[Usage] = usages.filter(u => isCommand(u.command))

  private def commandsOf(path: Seq[String]): Seq[(String, CommandSpec)] =
    val spec = CommandSpec.of(WvletMain.launcher, path)
    (path.mkString(" ") -> spec) +: spec.commands.flatMap(c => commandsOf(path :+ c))

  private def isCommand(path: String): Boolean = commands.contains(path)
  private def isGroup(path: String): Boolean   = commands(path).commands.nonEmpty

  /** The options that the reference must list for a command */
  private def publicOptions(command: String): Seq[CLOption] = commands(command)
    .options
    .filterNot(_.prefixes.exists(globalPrefixes.contains))
    .filterNot(_.prefixes.exists(p => internalOptions.contains(command -> p)))

  private def sharedSection(name: String): Section = reference
    .find(_.title.equalsIgnoreCase(name))
    .getOrElse(fail(s"${referencePage} has no section '${name}', which a usage line names"))

  /** The options that a usage line names, itself or through option tables */
  private def optionsOf(u: Usage): Seq[NamedOption] =
    val tables =
      Option.when(u.hasOptionTable)(u.section).toSeq ++ u.sharedOptions.map(sharedSection)
    optionsIn(u.text) ++ tables.flatMap(_.tableOptions)

  private def reportAll(problems: Iterable[String]): Unit =
    if problems.nonEmpty then
      fail(problems.toSeq.distinct.mkString("\n  ", "\n  ", ""))

  test("every command has a usage line, and every usage line a command") {
    // Enough to know that the launcher and the page were read
    commands.size > 50 shouldBe true
    usages.size > 50 shouldBe true
    val expected = commands
      .keySet
      .filterNot(c => isGroup(c) || c.endsWith(" help") || internalCommands.contains(c))
    val documented = usages.map(_.command).toSet
    reportAll(
      (expected ++ npmCommands -- documented).map(c =>
        s"${referencePage} has no usage line of wvlet ${c}"
      ) ++
        (documented -- expected -- npmCommands).map(c =>
          s"${referencePage}: wvlet ${c} is no command to document"
        )
    )
  }

  test("usage lines name exactly the options of their commands") {
    reportAll(
      for
        (command, lines) <- launcherUsages.groupBy(_.command).toSeq.sortBy(_._1)
        named    = lines.flatMap(optionsOf)
        expected = publicOptions(command)
        problem <-
          expected
            .filterNot(o => named.exists(n => o.prefixes.contains(n.prefix)))
            .map(o => s"the reference lacks ${o.prefixString}") ++
            named.flatMap { n =>
              expected.find(_.prefixes.contains(n.prefix)) match
                case None =>
                  Some(s"the reference names ${n.prefix}, which the command doesn't take")
                case Some(o) if o.takesArgument && !n.takesValue =>
                  Some(s"the reference shows ${n.prefix} without its value")
                case Some(o) if !o.takesArgument && n.takesValue =>
                  Some(s"the reference shows ${n.prefix} with a value, which it doesn't take")
                case _ =>
                  None
            }
      yield s"wvlet ${command}: ${problem}"
    )
  }

  test("every option is described with its default") {
    reportAll(
      for
        u <- launcherUsages
        lines = (u.section +: u.sharedOptions.map(sharedSection)).flatMap(_.textLines)
        o <- publicOptions(u.command)
        described = lines.filter(l => o.prefixes.exists(mentions(l, _)))
        problem <-
          o.prefixes
            .filterNot(p => described.exists(mentions(_, p)))
            .map(p => s"the reference doesn't describe ${p}") ++
            defaultOf(o.description)
              .filterNot(d => described.exists(l => l.contains("default") && mentions(l, d)))
              .map(d => s"the reference lacks the default of ${o.prefixString}: ${d}")
      yield s"wvlet ${u.command}: ${problem}"
    )
  }

  test("the wv alias takes the options of wvlet repl") {
    val wv = CommandSpec.of(WvletREPLMain.launcher, Nil).options.flatMap(_.prefixes).toSet
    wv shouldBe (globalPrefixes ++ commands("repl").options.flatMap(_.prefixes)).toSet
  }

  test("the lists of internal commands and options name existing ones") {
    internalCommands.keySet.filterNot(isCommand) shouldBe Set.empty
    internalOptions
      .keySet
      .filterNot((c, p) => isCommand(c) && commands(c).options.exists(_.prefixes.contains(p)))
      .shouldBe(Set.empty)
  }

  test("command lines of the docs use commands and options that exist") {
    val lines = docFiles.flatMap(f => commandLinesOf(Files.readString(f)).map(f -> _))
    // Enough to know that the command lines were found
    lines.size > 300 shouldBe true
    reportAll(lines.flatMap((file, line) => problemsOf(line).map(p => s"${file}: ${p}: ${line}")))
  }

  test("should find an unknown command or option in a command line") {
    problemsOf("wvlet build --dry-run -s m+") shouldBe Nil
    problemsOf("wvlet -l debug flow run|list -w dir") shouldBe Nil
    problemsOf("wvlet run 'select --no-such'") shouldBe Nil
    problemsOf("wvlet build --dry-rn") shouldBe Seq("wvlet build has no option --dry-rn")
    problemsOf("wvlet workspace put db docs a.md --theirs") shouldBe
      Seq("wvlet workspace put has no option --theirs")
    problemsOf("wvlet flow lst") shouldBe Seq("wvlet flow has no command lst")
  }

  private def problemsOf(line: String): Seq[String] =
    def check(path: String, words: List[String]): Seq[String] =
      words match
        case ("-l" | "--loglevel" | "-L") :: _ :: rest if path.isEmpty =>
          check(path, rest)
        case option :: rest if path.isEmpty && globalPrefixes.contains(option) =>
          check(path, rest)
        // A placeholder, as in `wvlet catalog <command> --aws-profile <name>`
        case name :: _ if isGroup(path) && name.startsWith("<") =>
          Nil
        // One command, or several as in `flow run|list` and `workspace (status|diff)`
        case names :: rest if isGroup(path) && names.matches("[(]?[a-z][a-z_|-]*[)]?") =>
          names
            .split("[|()]")
            .toSeq
            .filter(_.nonEmpty)
            .flatMap { name =>
              val command = s"${path} ${name}".trim
              if npmCommands.contains(command) then
                Nil
              else if isCommand(command) then
                check(command, rest)
              else
                Seq(s"${s"wvlet ${path}".trim} has no command ${name}")
            }
        case _ =>
          val known = commands(path).options.flatMap(_.prefixes) ++ Seq("-h", "--help")
          optionsIn(words.mkString(" "))
            .map(_.prefix)
            .filterNot(known.contains)
            .map(p => s"${s"wvlet ${path}".trim} has no option ${p}")

    check("", withoutQuotes(line).split("\\s+").toList.drop(1))
  end problemsOf

end CliReferenceTest

object CliReferenceTest:
  // Tests run in the root of the repository or in the folder of the module
  private val root: Path =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .find(d => Files.isDirectory(d.resolve("website/docs")))
      .get

  private val referencePage: Path = root.resolve("website/docs/usage/cli-reference.md")

  private def docFiles: Seq[Path] = Seq(
    "website/docs",
    "plugins/wvlet/skills/wvlet",
    "README.md",
    "sdks/cli-node/README.md"
  ).flatMap { p =>
    Files.walk(root.resolve(p)).iterator().asScala.filter(_.toString.matches(".*\\.mdx?")).toSeq
  }

  /** Commands that `sdks/cli-node/bin/wvlet.js` adds to those of the launcher */
  val npmCommands: Set[String] = Set("upgrade")

  /** Commands that the reference leaves out, with the reason */
  val internalCommands: Map[String, String] = Map(
    "flow stage" -> "the server starts it on the machines of a pool"
  )

  /** Options that the reference leaves out, with the reason */
  val internalOptions: Map[(String, String), String] = Map(
    ("server", "--quit-immediately")         -> "boot tests of the package use it",
    ("cluster worker", "--heartbeat-millis") ->
      "for tests: the server's own interval has no setting, and the two must agree"
  )

  /** An option as a page writes it, such as `--at <version>` */
  case class NamedOption(prefix: String, takesValue: Boolean)

  /** A line of a usage block, such as `wvlet flow run [flow options] <flow>` */
  case class Usage(section: Section, command: String, text: String):
    def hasOptionTable: Boolean = text.contains("[options]")

    /** The titles of the sections that `[query options]` and the like name */
    def sharedOptions: Seq[String] =
      """\[([^\[\]]+ options)]""".r.findAllMatchIn(text).map(_.group(1)).toSeq

  /** A line of a page. `fence` is the info string of the code block that it is in */
  case class Line(text: String, fence: Option[String]):
    def isUsage: Boolean = fence.exists(_.contains("title=\"Usage\""))

  /** A heading with the lines up to the next one, and those of the headings below it */
  case class Section(title: String, own: Seq[Line], nested: Seq[Line]):
    /** What describes the options: the text and tables, not the usage lines and examples */
    lazy val textLines: Seq[String] = (own ++ nested).filter(_.fence.isEmpty).map(_.text)

    /** The options of the tables whose first column is `Option` */
    lazy val tableOptions: Seq[NamedOption] =
      val cells = own.map(l =>
        Option.when(l.fence.isEmpty && l.text.startsWith("|"))(l.text.split('|').lift(1).mkString)
      )
      cells
        .scanLeft((false, "")) {
          case (_, None) =>
            (false, "")
          case ((inTable, _), Some(cell)) =>
            (inTable || cell.trim == "Option", cell)
        }
        .collect { case (true, cell) =>
          cell
        }
        .flatMap(codeSpans)
        .flatMap(optionsIn)

  end Section

  private val heading     = """(#+) (.+?)(?: \{#[\w-]+})?""".r
  private val optionNames = """(?<![\w<-])(--?[A-Za-z][\w-]*(?:, --?[A-Za-z][\w-]*)*)([ =]"?<)?""".r
  private val helpDefault = """default: ?([\w.:-]*\w)(?=[);]|$)""".r
  private val codeSpan    = "`([^`]+)`".r
  private val shellFences = Set("bash", "sh", "shell", "console", "yaml", "yml")
  private val commandStart = """(?:- )?(?:run: )?(?:\$ )?(?:[A-Z_]+=\S* )*(wvlet(?: .*)?)""".r

  private def linesOf(markdown: String): Seq[Line] =
    var fence: Option[String] = None
    markdown
      .linesIterator
      .map { text =>
        if text.trim.startsWith("```") then
          fence =
            if fence.isEmpty then
              Some(text.trim.stripPrefix("```"))
            else
              None
          Line("", fence)
        else
          Line(text, fence)
      }
      .toSeq

  def sectionsOf(markdown: String): Seq[Section] =
    val lines    = linesOf(markdown)
    val headings = lines
      .zipWithIndex
      .collect { case (Line(heading(level, title), None), i) =>
        (level.length, title.replace("`", ""), i)
      }
    headings.map { (level, title, i) =>
      val next   = headings.find(_._3 > i).fold(lines.size)(_._3)
      val parent = headings.find(h => h._3 > i && h._1 <= level).fold(lines.size)(_._3)
      Section(title, lines.slice(i + 1, next), lines.slice(next, parent))
    }

  /** The usage lines of a section, with the longest command that each one starts with */
  def usagesOf(section: Section, isCommand: String => Boolean): Seq[Usage] = joinContinued(
    section.own.filter(_.isUsage).map(_.text)
  ).collect { case commandStart(text) =>
    val words = text.split("\\s+").toSeq.drop(1).takeWhile(_.matches("[a-z][a-z_-]*"))
    // An unknown command stays as it is written, for the test to report
    val command = words.inits.map(_.mkString(" ")).find(isCommand).filter(_.nonEmpty)
    Usage(section, command.getOrElse(words.mkString(" ")), text)
  }

  /** The `wvlet` command lines in the shell examples and the code spans of a page */
  def commandLinesOf(markdown: String): Seq[String] =
    val (code, prose) = linesOf(markdown).partition(_.fence.isDefined)
    val examples      = code
      .filter(l => l.fence.exists(f => shellFences.contains(f.takeWhile(_ != ' '))) && !l.isUsage)
      .map(_.text)
    (joinContinued(examples) ++ prose.flatMap(l => codeSpans(l.text.replace("\\|", "|"))))
      .map(_.trim)
      .collect { case commandStart(line) =>
        // Up to a pipe, a redirect, the next command, or a comment
        withoutQuotes(line).split(" [|>#] | && |;| 2>").head
      }

  /** Joins the lines that end in a backslash with the next ones */
  private def joinContinued(lines: Seq[String]): Seq[String] =
    lines.mkString("\n").replaceAll("""\\\n\s*""", " ").linesIterator.toSeq

  private def codeSpans(text: String): Seq[String] =
    codeSpan.findAllMatchIn(text).map(_.group(1)).toSeq

  /** The options in a text. In `-p, --profile <name>`, both take the value */
  def optionsIn(text: String): Seq[NamedOption] =
    optionNames
      .findAllMatchIn(text)
      .flatMap(m => m.group(1).split(", ").map(NamedOption(_, m.group(2) != null)))
      .toSeq

  def withoutQuotes(line: String): String = line.replaceAll("'[^']*'|\"[^\"]*\"", "_")

  /** Whether a line has an option or a value as a whole word */
  def mentions(line: String, word: String): Boolean =
    s"(?<![\\w-])${Pattern.quote(word)}(?![\\w-])".r.findFirstIn(line).isDefined

  /** The default that the help text of an option names in one word */
  def defaultOf(description: String): Option[String] = helpDefault
    .findFirstMatchIn(description)
    .map(_.group(1))

end CliReferenceTest

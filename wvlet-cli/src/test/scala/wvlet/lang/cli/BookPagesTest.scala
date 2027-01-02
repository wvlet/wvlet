package wvlet.lang.cli

import wvlet.lang.compiler.WvletHome
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.test.DocBlock
import wvlet.lang.test.DocSetup
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.Callable
import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
  * Follows each chapter of the book (`website/docs/book`) as a reader does: writes the files that
  * the pages show, runs their commands in one folder, and compares what the pages say that they
  * print. `spec/docs/book/<page>.sh` has the edits that a page asks for in its text.
  */
class BookPagesTest extends UniTest:
  import BookPagesTest.*

  test("should list only blocks of the book") {
    val blocks = chapters.flatMap(_._2).toMap
    (
      (notRun ++ otherOutput).map((page, text, _) => page -> text) ++
        described.map(d => d.page -> d.text)
    ).filterNot { (page, text) =>
      blocks.get(page).exists(_.exists(_.code.contains(text)))
    } shouldBe Nil
  }

  // Most of the time is the start of a JVM for each command
  private lazy val failures: Map[String, List[String]] =
    val threads: ExecutorService = Executors.newFixedThreadPool(4)
    try
      val runs = chapters.map { (name, pages) =>
        val task: Callable[List[String]] = () => Chapter(pages).failures()
        name -> threads.submit(task)
      }
      runs.map((name, run) => name -> run.get()).toMap
    finally
      threads.shutdownNow()

  for (name, _) <- chapters do
    test(s"should print what the chapter ${name} shows") {
      if failures(name).nonEmpty then
        fail(failures(name).mkString("\n", "\n----\n", ""))
    }

end BookPagesTest

object BookPagesTest:

  /** Blocks that don't run here: the page, a text in the block, and why */
  private val notRun: List[(String, String, String)] = List(
    ("book/getting-started/installation.md", "brew install", "Installs the CLI"),
    ("book/getting-started/installation.md", "npm install", "Installs the CLI"),
    (
      "book/table-flow/line-order.md",
      "where price > 2\nadd price * qty as total",
      "The `wvlet run` block below it has the same query"
    ),
    ("book/other-engines/connectors.md", "wvlet run -p dev", "Needs Trino"),
    ("book/other-engines/queries-across-databases.md", "wvlet run -p dev", "Needs Trino")
  )

  /** Commands whose output differs in each run, and why */
  private val otherOutput: List[(String, String, String)] = List(
    ("book/naming-queries/models.md", "wvlet run -f dice.wv", "Prints random numbers"),
    ("book/getting-started/installation.md", "wvlet --version", "Prints the version")
  )

  /**
    * A block that doesn't run as it is, because the page describes the rest of the query in words
    *
    * @param text
    *   a text of the block, or of the output below it
    * @param query
    *   the query to run, from the code of the block
    * @param output
    *   a line that it prints, when the page has it only in words
    */
  private case class Described(
      page: String,
      text: String,
      query: String => String,
      output: Option[String] = None
  )

  /** The definitions at the top of a file that a page shows */
  private def valsOf(page: String, file: String): String =
    DocBlock
      .extract(Files.readString(DocBlock.docs.resolve(page)))
      .find(_.title.contains(file))
      .map(_.code.linesIterator.takeWhile(!_.startsWith("from ")).mkString("\n"))
      .get

  private val described: List[Described] = List(
    Described(
      "book/arrays-and-structs/structs.md",
      "Could not find key",
      _ => "from [[{name: 'Ann', city: 'Oslo'}]] as t(buyer)\nselect buyer.town"
    ),
    Described(
      "book/common-concepts/data-types.md",
      "Could not convert",
      _ => "select 'abc'::int as n"
    ),
    Described(
      "book/writing-tests/how-to-write-tests.md",
      "join orders on id = customer_id\ntest _.size should be 2",
      code => s"${valsOf("book/writing-tests/how-to-write-tests.md", "points.wv")}\n${code}",
      Some("3 was not equal to 2")
    )
  )

  /** The pages of each chapter, in the order of the site's sidebar */
  private val chapters: List[(String, List[(String, List[DocBlock])])] =
    val blocks  = DocBlock.ofPages().toMap
    val sidebar = Files.readString(Path.of("website/sidebars.ts"))
    val pages = """'(book/[^']+)'""".r.findAllMatchIn(sidebar).map(m => s"${m.group(1)}.md").toList
    pages
      .distinct
      .groupBy(_.split('/')(1).stripSuffix(".md"))
      .toList
      .sortBy(_._1)
      .map((name, ps) => name -> ps.map(p => p -> blocks(p)))

  private def isListed(list: List[(String, String, String)], page: String, b: DocBlock): Boolean =
    list.exists((p, text, _) => p == page && b.code.contains(text))

  /** The first words of a block of commands. Other `bash` blocks show an output */
  private val command = """^(wvlet|mkdir|cat|echo|rm|chmod|brew|npm)( [^\n]*)?(\n|$)""".r.unanchored

  private def isCommand(b: DocBlock): Boolean =
    b.lang == "bash" && b.title.isEmpty && command.matches(b.code)

  /** A block that shows what the block above it printed */
  private def isOutput(b: DocBlock): Boolean =
    b.title.isEmpty && !isCommand(b) && Set("", "bash", "sql", "csv", "text")(b.lang)

  /** What commands printed, and what went wrong if they failed */
  private case class Ran(text: String, failure: Option[String])

  private class Chapter(pages: List[(String, List[DocBlock])]):
    private val base = Files.createTempDirectory("wv-book")
    private val work = Files.createDirectory(base.resolve("work"))
    private val home = Files.createDirectory(base.resolve("home"))
    private val bin  = Files.createDirectory(base.resolve("bin"))

    // The command `wvlet` of the shell
    private val wvlet =
      val java = ProcessHandle.current().info().command().get()
      val cp   = WorkerLauncher.LocalProcess.currentClasspath
      val file = Files.writeString(
        bin.resolve("wvlet"),
        s"""#!/bin/sh
           |exec '${java}' -XX:TieredStopAtLevel=1 --enable-native-access=ALL-UNNAMED -cp '${cp}' wvlet.lang.cli.WvletMain "$$@"
           |""".stripMargin
      )
      file.toFile.setExecutable(true)

    /** The output of the commands. With an error that isn't expected, also what failed */
    private def shell(script: String): Ran =
      val log = Files.createTempFile(base, "out", ".log")
      val pb  = ProcessBuilder("bash", "-e", "-c", script)
        .directory(work.toFile)
        .redirectErrorStream(true)
        .redirectOutput(log.toFile)
      pb.environment().put("PATH", s"${bin}:${pb.environment().get("PATH")}")
      pb.environment().put(WvletHome.EnvName, home.toString)
      pb.environment().put("WVLET_HISTORY", "off")
      val p = pb.start()
      try
        if !p.waitFor(120, TimeUnit.SECONDS) then
          Ran(Files.readString(log), Some("timed out"))
        else
          val code = p.exitValue()
          Ran(Files.readString(log), Option.when(code != 0)(s"ended with exit code ${code}"))
      finally p.destroyForcibly()

    private def write(title: String, code: String): Unit =
      val file =
        if title.startsWith("~/.wvlet/") then
          home.resolve(title.stripPrefix("~/.wvlet/"))
        else
          work.resolve(title)
      Files.createDirectories(file.getParent)
      Files.writeString(file, s"${code}\n")

    def failures(): List[String] = pages.flatMap { (page, blocks) =>
      var setup = DocSetup.of(page, ".sh")
      blocks
        .zipWithIndex
        .flatMap { (b, i) =>
          val (due, later) = setup.partition(s => b.code.contains(s.before))
          setup = later
          val setupErrors = due.flatMap { d =>
            val ran = shell(d.code)
            ran.failure.map(e => s"spec/docs: ${e}: ${d.code}\n${ran.text}")
          }
          // Typed in the shell. A page shows its output only to explain a mistake
          def typed(query: String): Ran =
            Files.writeString(base.resolve("typed.wv"), query)
            shell(s"""wvlet run "$$(cat '${base}/typed.wv')"""")

          val output    = blocks.lift(i + 1).filter(isOutput).map(_.code)
          val explained = described.find(d =>
            d.page == page && (b +: blocks.lift(i + 1).toList).exists(_.code.contains(d.text))
          )
          val errors: Option[String] =
            if b.title.exists(_.contains('.')) then
              write(b.title.get, b.code)
              None
            else if isListed(notRun, page, b) || b.code == "wvlet" then
              None
            else if isCommand(b) then
              errorOf(shell(b.code), output.filterNot(_ => isListed(otherOutput, page, b)))
            else if b.lang != "wvlet" || b.title.isDefined || b.hasMark("run") || b.hasMark("skip")
            then
              None
            else
              explained match
                case Some(d) =>
                  errorOf(typed(d.query(b.code)), d.output.orElse(output))
                case None if output.isDefined =>
                  errorOf(typed(b.code), output)
                case None =>
                  Some("neither has an output nor is listed in `notRun` or `described`")
          setupErrors ++ errors.map(e => s"${page}:${b.line}: ${e}")
        } ++ setup.map(s => s"spec/docs: no block of ${page} has '${s.before}'")
    }

  end Chapter

  private def linesOf(text: String): List[String] =
    text
      .replaceAll("\u001b\\[[0-9;]*m", "")
      // The ids, times, and durations of a run
      .replaceAll("\\b01[0-9a-z]{24}\\b", "<id>")
      .replaceAll("\\d{4}-\\d\\d-\\d\\dT[\\d:.]+Z", "<time>")
      .replaceAll("\\b\\d+(\\.\\d+)?(ms|s)\\b", "<duration>")
      .linesIterator
      .map(_.replaceAll("[ ─]+", " ").trim)
      .filter(_.nonEmpty)
      .toList

  /**
    * What is wrong with a run whose page shows the output, if any. A shown output may be an error
    */
  private def errorOf(ran: Ran, shown: Option[String]): Option[String] =
    val error =
      shown match
        case Some(lines) =>
          firstMissing(lines, ran.text)
            .map(l => s"'${l}' isn't in the output, or not in this order")
            .orElse(ran.failure.filter(_ == "timed out"))
        case None =>
          ran.failure
    error.map(e => s"${e}:\n${ran.text}")

  /** The first line that a page shows and the command didn't print. A page may leave out lines */
  private def firstMissing(shown: String, printed: String): Option[String] =
    var rest = linesOf(printed)
    linesOf(shown).find { line =>
      // An error follows words such as `error:`
      rest = rest.dropWhile(l => l != line && !(line.length > 10 && l.endsWith(line)))
      val isMissing = rest.isEmpty
      rest = rest.drop(1)
      isMissing
    }

end BookPagesTest

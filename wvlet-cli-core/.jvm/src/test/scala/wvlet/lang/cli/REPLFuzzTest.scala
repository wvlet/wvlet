package wvlet.lang.cli

import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.cli.terminal.UniTerminal
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.lsp.CompletionItem
import wvlet.lang.compiler.lsp.CompletionProvider
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.compiler.QueryPlacement
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.runner.LastOutput
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ResultSink
import wvlet.lang.runner.ScriptRunner
import wvlet.uni.cli.DisplayWidth
import wvlet.uni.cli.TerminalIO
import wvlet.uni.cli.TerminalSize
import wvlet.uni.io.IO
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest
import wvlet.uni.test.check.Gen

import java.io.OutputStream
import scala.util.Random

/**
  * Any keys typed into the REPL must leave it running, or end it as Ctrl-C and Ctrl-D do. Nothing
  * typed runs: queries, shell commands, and the clipboard are stubs. See design/testing.md
  */
class REPLFuzzTest extends UniTest:
  import REPLFuzzTest.*

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(5000)
    .withCorpusDir("wvlet-cli-core/src/test/resources/fuzz")

  private val folder  = IO.createTempDirectory(prefix = "repl-fuzz").path
  private val workEnv =
    // With a .wv file, the history stays in this folder
    IO.writeString(IO.path(folder, "it's a \"file\".wv"), "-- placeholder\n")
    WorkEnv(path = folder)

  private val replLogger = Logger("wvlet.lang.cli.WvletREPL")
  private val logLevel   = replLogger.getLogLevel

  override def beforeAll: Unit = replLogger.setLogLevel(LogLevel.OFF)

  override def afterAll: Unit =
    replLogger.setLogLevel(logLevel)
    IO.deleteRecursively(IO.path(folder))

  private class Ran:
    var queries = 0
    var shell   = 0
    var clips   = 0
    val errors  = List.newBuilder[Throwable]

  private class StubRunner(ran: Ran) extends ScriptRunner:
    private var limit                                         = 40
    private def output(q: String, r: QueryResult, width: Int) =
      ran.queries += 1
      LastOutput(q, q.take(width), r)

    override def runStatement(request: QueryRequest, placement: Option[QueryPlacement])(using
        QueryProgressMonitor
    ): QueryResult = QueryResult.empty

    override def runStatementInto(
        request: QueryRequest,
        sink: ResultSink,
        placement: Option[QueryPlacement]
    )(using QueryProgressMonitor): QueryResult = QueryResult.empty

    override def complete(statement: String, offset: Int): List[CompletionItem] = Nil

    override def displayOutput(q: String, r: QueryResult, width: Int): LastOutput = output(
      q,
      r,
      width
    )

    override def renderOutput(q: String, r: QueryResult, width: Int): LastOutput = output(
      q,
      r,
      width
    )

    override def getResultRowLimit: Int          = limit
    override def setResultRowLimit(n: Int): Unit = limit = n
    override def getMaxColWidth: Int             = 150
    override def setMaxColWidth(size: Int): Unit = ()
    override def getCurrentCatalog: String       = "memory"
    override def getCurrentSchema: String        = "main"
    override def close(): Unit                   = ()

  end StubRunner

  private def typeKeys(chunks: Seq[Array[Byte]], size: TerminalSize = TerminalSize.default): Ran =
    val ran  = Ran()
    val io   = TerminalIO.inMemory(chunks, size)
    val repl =
      new WvletREPL(StubRunner(ran), UniTerminal(workEnv, io)):
        override protected def runShellCommand(command: String): Unit = ran.shell += 1
        override protected def copyToClipboard(text: String): Unit    = ran.clips += 1
        override protected def reportError(e: Throwable): Unit        = ran.errors += e
    try
      Console.withOut(OutputStream.nullOutputStream()) {
        repl.start()
      }
    finally repl.close()
    io.isRawMode shouldBe false
    ran
      .errors
      .result()
      .foreach {
        case e: WvletLangException if CommandLineFuzzTest.isExpected(e) =>
        case e                                                          =>
          throw IllegalStateException(s"The REPL failed with ${e}", e)
      }
    // The next test input starts without the lines of this one
    IO.deleteIfExists(IO.path(workEnv.cacheFolder, UniTerminal.HistoryFileName))
    ran

  test("should refuse the number of a command in the words of its author") {
    val errors = List.newBuilder[String]
    val repl   =
      new WvletREPL(StubRunner(Ran()), UniTerminal(workEnv, TerminalIO.inMemory(Nil))):
        override protected def reportError(e: Throwable): Unit = errors += e.getMessage
    repl.start(
      List("rows abc", "col-width 0", "rows 99999999999", "rows", "rows ;", "col-width", "rows 5 ;")
    )
    errors.result() shouldBe
      List(
        "The limit must be a positive number, but is abc",
        "The column width must be a positive number, but is 0",
        "The limit must be a positive number, but is 99999999999"
      )
  }

  test("should never run what is typed") {
    val ran = typeKeys(Seq("! ls\r", "git push\r", "from t;\r", "clip\r").map(_.getBytes("UTF-8")))
    (ran.shell, ran.queries, ran.clips) shouldBe (2, 1, 1)
  }

  test("should survive any keys") {
    var queries, shell, clips = 0
    fuzzGen("repl-keys", Gen(p => keys(using Random(p.rng.nextLong())))) { (text, columns) =>
      val ran = typeKeys(
        text.grouped(7).map(_.getBytes("UTF-8")).toSeq,
        TerminalSize(columns, 1 + columns % 30)
      )
      queries += ran.queries
      shell += ran.shell
      clips += ran.clips
    }
    info(s"${queries} queries, ${shell} shell commands, and ${clips} copies reached the stubs")
    Seq(queries, shell, clips).min >= 5 shouldBe true
  }

  test("should survive any bytes") {
    fuzz("repl-bytes")
      .withMaxLength(512)
      .withSeedBytes(words.map(_.getBytes("UTF-8"))*) { bytes =>
        typeKeys(Seq(bytes))
      }
  }

  test("should color, complete, and end any input") {
    val items     = CompletionProvider.keywordItems
    val completer = InputCompleter(
      LocalFileCompleter(workEnv),
      NameCompleter((_, _) => items, Set("help", "clip-result"))
    )
    fuzzString("repl-input").withSeeds(words*) { text =>
      WvletREPL.isInputComplete(text)
      val colored = WvletREPL.highlight(text)
      // Escape sequences typed or pasted are cut by the colors
      if !text.contains('\u001b') then
        DisplayWidth.stripAnsi(colored) shouldBe text
      for cursor <- Seq(0, text.length / 2, text.length) do
        val start = completer.complete(text, cursor).start
        (0 <= start && start <= cursor) shouldBe true
    }
  }

end REPLFuzzTest

object REPLFuzzTest:
  val words: IndexedSeq[String] = IndexedSeq(
    "from [[1, 'x']] as t(id, name)",
    "select 1 as a;",
    "where id > 1",
    "model m(x: int) = {",
    "}",
    "s\"${",
    "\"\"\"",
    "'",
    "`",
    "-- c",
    "from 'it",
    "from \"it",
    "from 'a/../",
    "rows 10",
    "rows -1",
    "rows abc",
    "col-width 99999999999",
    "timeout 5s",
    "timeout x",
    "context",
    "help",
    "clear",
    "clip",
    "clip-query",
    "clip-result",
    "! ls",
    "git status",
    ";",
    " ",
    "日本語𝕏e\u0301👩‍👩‍👧",
    "\u001b[31mred"
  )

  private val statements: IndexedSeq[String] = IndexedSeq("from t;\r", "clip\r", "git log\r")

  // Enter, the chords of the REPL, the keys of the line editor, arrows, and unfinished escapes
  private val controls: IndexedSeq[String] =
    IndexedSeq(
      "\r",
      "\r",
      "\r",
      ";\r",
      ";\r",
      "\t",
      "\n\u0001",
      "\n\u0005",
      "\n\u0012",
      "\n\u0004",
      "\n\u0014"
    ) ++
      (1 to 31).filterNot(Set(3, 4)).map(_.toChar.toString) ++
      IndexedSeq("\u007f", "\u001b", "\u001b[", "\u001b[A", "\u001b[B", "\u001b[C", "\u001b[D") ++
      IndexedSeq("\u001b[H", "\u001b[F", "\u001b[3~", "\u001b[1;5C", "\u001bb", "\u001bf") ++
      IndexedSeq("\u001b[200~", "\u001b[201~", "\u001b[999999999999A", "\u001bOA", "\u001b[?")

  private def keys(using r: Random): (String, Int) =
    def pick[A](xs: IndexedSeq[A]): A = xs(r.nextInt(xs.size))
    val text                          = StringBuilder()
    (0 to r.nextInt(12)).foreach { _ =>
      r.nextInt(10) match
        case 0 =>
          text ++= pick(words).take(r.nextInt(8))
        case n if n < 5 =>
          text ++= pick(words)
        case 5 =>
          text ++= pick(statements)
        case _ =>
          text ++= pick(controls)
    }
    (text.result(), pick(IndexedSeq(1, 2, 5, 20, 80, 200)))

end REPLFuzzTest

/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.cli

import wvlet.uni.cli.CliEnv
import wvlet.uni.cli.LineAction
import wvlet.uni.cli.LineEditor
import wvlet.uni.cli.LineResult
import wvlet.uni.io.IO
import wvlet.uni.io.ProcessConfig
import wvlet.uni.log.AnsiColorPalette
import wvlet.uni.rx.Rx
import wvlet.uni.util.Count
import wvlet.uni.util.ElapsedTime
import wvlet.lang.api.LinePosition
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection.All
import wvlet.lang.api.v1.query.QuerySelection.Describe
import wvlet.lang.cli.terminal.REPLTerminal
import wvlet.lang.compiler.parser.*
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.QueryTimeout
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.connector.QueryStats
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.plan.QueryStatement
import wvlet.lang.runner.ErrorResult
import wvlet.lang.runner.LastOutput
import wvlet.lang.runner.QueryResult
import wvlet.lang.runner.ScriptRunner
import wvlet.uni.log.LogSupport

import scala.io.AnsiColor
import scala.util.Failure
import scala.util.Success

/**
  * Wvlet REPL with pluggable terminal implementation
  *
  * The same REPL runs on the JVM, Node.js, and Native; only the script runner and how queries run
  * (see [[REPLQueries]]) differ.
  *
  * @param runner
  *   Script runner for executing queries
  * @param terminal
  *   Terminal implementation (UniTerminal for interactive, HeadlessTerminal for non-interactive)
  */
class WvletREPL(
    runner: ScriptRunner,
    terminal: REPLTerminal,
    initialTimeoutMillis: Option[Long] = None
) extends AutoCloseable
    with LogSupport:
  import WvletREPL.*

  // How long each query may take (`--timeout`, the timeout command)
  private var timeoutMillis: Option[Long] = initialTimeoutMillis

  // A statement past the timeout fails like any other, so that its error is shown and kept for clip
  private def runStatement(request: QueryRequest)(using QueryProgressMonitor): QueryResult =
    try
      QueryCancel.withTimeout(timeoutMillis)(runner.runStatement(request))
    catch
      case e: WvletLangException if e.statusCode == StatusCode.OPERATION_TIMED_OUT =>
        ErrorResult(e)

  private val queries: REPLQueries = REPLCompat.newQueries()

  private given progressMonitor: QueryProgressMonitor =
    new QueryProgressMonitor:
      private var lines      = 0
      private val CLEAR_LINE =
        if terminal.isRealTerminal then
          "\u001b[2K"
        else
          "\r"

      private var lastUpdateTimeMillis = 0L

      private def printLine(line: String): Unit =
        if terminal.isRealTerminal then
          terminal.write(s"\r${Color.GRAY}${CLEAR_LINE}${line}${Color.RESET}")
          terminal.flush()
          lines = 1

      override def close(): Unit =
        if lines > 0 then
          terminal.write(s"${CLEAR_LINE}\r")
          terminal.flush()
          lines = 0

      override def startCompile(unit: CompilationUnit): Unit = printLine("Query compiling...")

      override def newQuery(sql: String): Unit = printLine(f"Query starting...")

      override def engineProgressMillis: Option[Long] = Option.when(terminal.isRealTerminal)(100L)

      override def reportProgress(metric: QueryMetric): Unit =
        metric match
          case stats: QueryStats =>
            val t = System.currentTimeMillis()
            // Show report every 300ms
            if t - lastUpdateTimeMillis > 300 then
              lastUpdateTimeMillis = t
              val elapsed = stats.elapsedMs.getOrElse(0L)
              val rows    = stats.rowsProcessed.getOrElse(0L)
              // Only a cluster such as Trino's has splits
              val splits = stats
                .splitsTotal
                .map(total => s" ${stats.splitsCompleted.getOrElse(0)}/${total}")
                .getOrElse("")
              val msg =
                f"Query ${stats.state.toString.toLowerCase} ${ElapsedTime.succinctMillis(
                    elapsed
                  )}%6s [${Count.succinct(rows)} rows]${splits}"
              printLine(msg)
          case _ =>

  override def close(): Unit =
    terminal.close()
    queries.close()

  private var lastOutput: Option[LastOutput] = None

  // The width set by `col-width`, for output that is not on a terminal
  private var maxColWidth = DefaultColWidth

  // Whether an input failed, or was cancelled
  private var hasFailure = false

  /**
    * Run a query so that Ctrl-C can cancel it, where the platform allows. Returns None when
    * cancelled.
    */
  private def withNewThread[Result](body: => Result): Option[Result] = queries.run(terminal)(body)

  /**
    * Run a query from a key binding. The input is edited in raw mode, where Ctrl-C is a key, so
    * leave raw mode while the query runs to let Ctrl-C cancel it.
    */
  private def runFromKeyBinding[Result](body: => Result): Option[Result] = terminal
    .withInterruptSignal {
      withNewThread(body)
    }

  private def runStmt(trimmedLine: String): Unit =
    if trimmedLine.nonEmpty then
      val shown =
        queries.runThen(terminal) {
          runStatement(QueryRequest(query = trimmedLine, querySelection = All, isDebugRun = true))
        } { result =>
          if result.hasError then
            hasFailure = true
          // Display output and save for clip commands
          val output =
            if terminal.isRealTerminal then
              runner.displayOutput(trimmedLine, result, terminal.width)
            else
              // In headless mode, print to stdout
              val outputStr = result.toPrettyBox(maxColWidth = maxColWidth)
              if outputStr.trim.nonEmpty then
                println(outputStr)
              LastOutput(trimmedLine, outputStr, result)
          lastOutput = Some(output)
        }
      if shown.isEmpty then
        hasFailure = true

  private def trimLine(line: String): String = line.trim.stripSuffix(";")

  /**
    * Run a shell command, e.g., `! ls`, and show its output. Ctrl-C stops the command, not the REPL
    */
  protected def runShellCommand(command: String): Unit =
    if command.isEmpty then
      warn("Usage: ! <shell command>")
    else
      val shown = queries
        .run(terminal) {
          IO.run(shellCommand(command), ProcessConfig.default.withRedirectErrorToOutput(true))
        }
        .map { result =>
          if result.stdout.nonEmpty then
            terminal.write(result.stdout.replace("\r\n", "\n").replace("\n", "\r\n"))
            if !result.stdout.endsWith("\n") then
              terminal.write("\r\n")
            terminal.flush()
          if !result.isSuccess then
            hasFailure = true
            warn(s"Exit code ${result.exitCode}: ${command}")
        }
      if shown.isEmpty then
        hasFailure = true

  protected def copyToClipboard(text: String): Unit = Clipboard.saveToClipboard(text)

  /** Show an error; its stack trace only when it may be a bug, not the user's mistake */
  protected def reportError(e: Throwable): Unit =
    e match
      case w: WvletLangException if w.statusCode.isUserError && !w.statusCode.isBug =>
        error(w.getMessage)
      case _ =>
        error(e)

  private def moveToTop = LineAction.Custom("move-to-top", _.moveCursor(0))

  private def moveToEnd = LineAction.Custom(
    "move-to-end",
    editor => editor.moveCursor(editor.buffer.length)
  )

  private def enterStmt = LineAction.Custom(
    "enter-statement",
    editor =>
      editor.moveCursor(editor.buffer.length)
      if !editor.buffer.trim.endsWith(";") then
        editor.insert(";")
      editor.accept()
  )

  /**
    * The input up to the end of the cursor line, which is a query fragment to describe or run
    */
  private def extractQueryFragment(editor: LineEditor): String =
    val lastCursor = editor.cursor
    editor.run(LineAction.EndOfLine)
    val queryFragment = trimLine(editor.buffer.substring(0, editor.cursor))
    // Move back cursor
    editor.moveCursor(lastCursor)
    queryFragment

  private def describeLine = LineAction.Custom(
    "describe-line",
    editor =>
      // Run (query fragment) describe to show the schema
      val queryFragment = extractQueryFragment(editor)
      val lines         = queryFragment.split("\n")
      val lastLine      = lines.lastOption.getOrElse("")
      val lineNum       = lines.size
      runFromKeyBinding {
        runStatement(
          QueryRequest(
            query = queryFragment,
            querySelection = Describe,
            linePosition = LinePosition(lineNum, 1),
            isDebugRun = true
          )
        )(using QueryProgressMonitor.noOp) // Hide progress for describe query
      }.foreach { result =>
        val str = result.toPrettyBox()
        editor.printAbove(
          s"${Color.GREEN}describe${Color.RESET} ${Color.BLUE}(line:${lineNum})${Color
              .RESET}: ${Color.BRIGHT_RED}${lastLine}\n${Color.GRAY}${str}${AnsiColor.RESET}"
        )
      }
  )

  private def subqueryRun = LineAction.Custom(
    "subquery-run",
    editor =>
      val queryFragment = extractQueryFragment(editor)
      terminal.addHistory(queryFragment)
      val lines         = queryFragment.split("\n")
      val lastLine      = lines.lastOption.getOrElse("")
      val lineNum       = lines.size
      val samplingQuery = s"${queryFragment}\nlimit ${runner.getResultRowLimit}"
      runFromKeyBinding {
        runStatement(QueryRequest(query = samplingQuery, querySelection = All, isDebugRun = true))(
          using QueryProgressMonitor.noOp
        ) // Progress lines would break the input being edited
      }.foreach { result =>
        // The input is being edited, so print the result above it instead of paging it
        val output = runner.renderOutput(samplingQuery, result, terminal.width)
        lastOutput = Some(output)
        editor.printAbove(
          s"${Color.GREEN}debug${Color.RESET} ${Color.BLUE}(line:${lineNum})${Color.RESET}: ${Color
              .BRIGHT_RED}${lastLine}${AnsiColor.RESET}\n${output.output}"
        )
      }
  )

  /**
    * Run the given commands, or read and run inputs until the user exits. Completes when the REPL
    * ends: on the JVM and Native, before this returns; on Node.js, later, as inputs are read
    * asynchronously. When a given command failed, the others still run, and the result is a
    * [[WvletCliCommands.ReportedFailure]]
    */
  def start(commands: List[String] = Nil): Rx[Unit] =
    if commands.nonEmpty then
      // If commands are given, run them in order, stopping at an exit command
      commands
        .iterator
        .map { line =>
          println(s"wv> ${line}")
          eval(line)
        }
        .takeWhile(identity)
        .foreach(_ => ())
      if hasFailure then
        Rx.exception(WvletCliCommands.ReportedFailure("A command of the REPL failed"))
      else
        Rx.single(())
    else
      terminal.bindKeys(
        Seq(
          "^J^A" -> moveToTop,
          "^J^E" -> moveToEnd,
          "^J^R" -> enterStmt,
          "^J^D" -> describeLine,
          "^J^T" -> subqueryRun
        )
      )
      terminal.completeNamesWith(files =>
        NameCompleter(
          (text, offset) => runFromKeyBinding(runner.complete(text, offset)).getOrElse(Nil),
          knownCommands,
          files
        )
      )
      readLoop()

  /**
    * Read and evaluate inputs until exit, Ctrl-C, or Ctrl-D on an empty line. [[REPLCompat.loop]]
    * keeps the stack flat however long the session is.
    */
  private def readLoop(): Rx[Unit] = REPLCompat.loop { () =>
    try
      terminal
        .readLine("wv> ")
        .transform {
          case Success(LineResult.Line(line)) =>
            eval(line)
          case Success(LineResult.Interrupted(_) | LineResult.EndOfInput) =>
            false
          case Failure(e) =>
            // e.g., an error in a key binding. Keep the REPL running
            reportError(e)
            true
        }
    catch
      case e: Exception =>
        reportError(e)
        Rx.single(true)
  }

  /**
    * Evaluate one input. Returns false when the REPL should exit
    */
  private def eval(line: String): Boolean =
    val trimmedLine = trimLine(line)
    val cmd         = trimmedLine.split("\\s+").headOption.getOrElse("")
    try
      cmd match
        case _ if trimmedLine.startsWith("!") =>
          runShellCommand(line.trim.stripPrefix("!").trim)
          true
        case "exit" | "quit" =>
          false
        case "clear" =>
          terminal.clearScreen()
          true
        case "help" =>
          println(helpMessage)
          true
        case "git" | "gh" =>
          runShellCommand(trimmedLine)
          true
        case "clip" =>
          lastOutput match
            case Some(output) =>
              copyToClipboard(s"""[wv:query]\n${output.line}\n\n${output.output}""")
            case None =>
              warn("No output to clip")
          true
        case "clip-query" =>
          lastOutput match
            case Some(output) =>
              copyToClipboard(output.line)
            case None =>
              warn("No output to clip")
          true
        case "clip-result" =>
          lastOutput match
            case Some(output) =>
              copyToClipboard(output.result.toTSV)
            case None =>
              warn("No output to clip")
          true
        case "rows" =>
          val limit = positiveNumber(trimmedLine, 40, "limit")
          runner.setResultRowLimit(limit)
          info(s"Set the result row limit to: ${limit}")
          true
        case "col-width" =>
          val width = positiveNumber(trimmedLine, DefaultColWidth, "column width")
          maxColWidth = width
          runner.setMaxColWidth(width)
          info(s"Set the column width to: ${width}")
          true
        case "timeout" =>
          trimmedLine.split("\\s+", 2).lift(1) match
            case Some("off") =>
              timeoutMillis = None
            case Some(t) =>
              timeoutMillis = Some(QueryTimeout.parseMillis(t))
            case None =>
          info(s"Query timeout: ${timeoutMillis.map(QueryTimeout.format).getOrElse("off")}")
          true
        case "context" =>
          val catalog = runner.getCurrentCatalog
          val schema  = runner.getCurrentSchema
          info(s"Current context: catalog=${catalog}, schema=${schema}")
          true
        case stmt =>
          runStmt(trimmedLine)
          true
      end match
    catch
      case e: InterruptedException =>
        hasFailure = true
        false
      case e: Exception =>
        hasFailure = true
        reportError(e)
        true
    end try

  end eval

end WvletREPL

object WvletREPL extends LogSupport:
  private val DefaultColWidth = 150

  /** The number after a REPL command such as `rows 100` */
  private def positiveNumber(line: String, default: Int, what: String): Int =
    line.trim.split("\\s+", 2).lift(1) match
      case None =>
        default
      case Some(text) =>
        text
          .toIntOption
          .filter(_ > 0)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"The ${what} must be a positive number, but is ${text}")
          )

  /** Run the command line with the platform's shell, so that pipes and globs work */
  private def shellCommand(command: String): Seq[String] =
    if CliEnv.isWindows then
      Seq("cmd", "/c", command)
    else
      Seq("sh", "-c", command)

  private def knownCommands = Set(
    "exit",
    "quit",
    "clear",
    "help",
    "git",
    "gh",
    "clip",
    "clip-result",
    "clip-query",
    "rows",
    "col-width",
    "timeout",
    "context"
  )

  private def helpMessage: String =
    """[commands]
      | help       : Show this help message
      | quit/exit  : Exit the REPL
      | clear      : Clear the screen
      | context    : Show current database context (catalog and schema)
      | clip       : Clip the last query and result to the clipboard
      | clip-result: Clip the last result to the clipboard in TSV format
      | clip-query : Clip the last query to the clipboard
      | rows       : Set the maximum number of query result rows to display (default: 40)
      | col-width  : Set the maximum column width to display (default: 150)
      | timeout    : Stop queries that take longer, e.g., timeout 30s, or timeout off (default)
      | git        : Run a git command in the shell
      | gh         : Run a GitHub command in the shell
      | ! (command): Run a shell command, e.g., ! ls
      |""".stripMargin

  object Keys:
    val Alt: String = "\u001b"
    val ShiftUp     = Alt + "[1;2A"
    val ShiftDown   = Alt + "[1;2B"
    val ShiftRight  = Alt + "[1;2C"
    val ShiftLeft   = Alt + "[1;2D"
    val AltUp       = Alt * 2 + "[A"
    val AltDown     = Alt * 2 + "[B"
    val AltRight    = Alt * 2 + "[C"
    val AltLeft     = Alt * 2 + "[D"

  object Color extends AnsiColorPalette

  private def countTripleQuotes(s: String): Int =
    s.indexOf("\"\"\"") match
      case -1 =>
        0
      case i =>
        1 + countTripleQuotes(s.substring(i + 3))

  /**
    * Whether the REPL input is a complete statement to run on Enter. Otherwise, Enter starts a new
    * line, e.g., for unclosed braces or triple-quoted strings, and queries not ending with `;`.
    */
  private[cli] def isInputComplete(line: String): Boolean =
    val cmd     = line.trim
    val cmdName = cmd.split("\\s").headOption.getOrElse("")
    // Count the number of triple quote `"""` characters to accept incomplete multiline strings
    val needsMoreString = countTripleQuotes(cmd) % 2 == 1
    val needsMoreInput  = cmd.count(_ == '{') > cmd.count(_ == '}')
    if cmd.startsWith("!") then
      true
    else if needsMoreString then
      false
    else if cmdName.isEmpty || knownCommands.contains(cmdName) || cmd.endsWith(";") then
      true
    else if needsMoreInput then
      false
    else
      val unit = CompilationUnit.fromWvletString(line)
      try
        // Test whether the statement is a complete statement
        WvletParser(unit).statement() match
          case q: QueryStatement =>
            // QueryStatement might have additional operators, so it needs to end with ";"
            false
          case _ =>
            true
      catch
        case e: WvletLangException =>
          // Move to the secondary prompt until seeing a semicolon
          false

  end isInputComplete

  /**
    * Color keywords, literals, and comments of the REPL input with ANSI escape sequences
    */
  private[cli] def highlight(buffer: String): String =
    val builder = StringBuilder()
    val src     = SourceFile.fromWvletString(buffer)
    val scanner = WvletScanner(
      src,
      ScannerConfig(skipComments = false, skipWhiteSpace = false, reportErrorToken = true)
    )

    def colored(s: String, color: String): Unit = builder.append(s"${color}${s}${AnsiColor.RESET}")

    var toContinue = true
    var lastOffset = 0
    while toContinue do
      val t = scanner.nextToken()

      // Extract the raw string between the last offset and the current token
      val rawString: String = src.getContent.slice(lastOffset, t.offset + t.length).mkString
      lastOffset = t.offset + t.length

      t.token match
        case WvletToken.EOF =>
          toContinue = false
        case WvletToken.ERROR =>
          builder.append(rawString)
        case WvletToken.COMMENT =>
          colored(rawString, AnsiColor.YELLOW)
        case WvletToken.DOC_COMMENT =>
          colored(rawString, AnsiColor.BLUE)
        case token if token.isLiteral =>
          colored(rawString, AnsiColor.GREEN)
        case token if token.isKeyword =>
          colored(rawString, AnsiColor.CYAN)
        case WvletToken.IDENTIFIER =>
          colored(rawString, AnsiColor.WHITE)
        case _ =>
          builder.append(rawString)
    end while

    builder.toString

  end highlight

end WvletREPL

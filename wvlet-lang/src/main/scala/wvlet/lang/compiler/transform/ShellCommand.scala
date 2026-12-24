package wvlet.lang.compiler.transform

import wvlet.lang.api.StatusCode

/**
  * A shell command of an `sh"..."` stage: text with holes, where the values of `${...}` go.
  *
  * A value never becomes a part of the script's text. [[render]] assigns it to a variable ahead of
  * the command, and a hole becomes a reference to that variable. A hole is refused wherever the
  * shell would read the reference as something else than one word of data, or where this class
  * can't tell.
  *
  * @param texts
  *   the text around the holes: one more than there are holes
  * @param inDoubleQuotes
  *   for each hole, whether the command's own double quotes are around it
  */
case class ShellCommand private (texts: List[String], inDoubleQuotes: List[Boolean]):
  def holeCount: Int = inDoubleQuotes.size

  /**
    * The script that runs the command with these values, one per hole. Fails if a value can't be
    * passed safely
    */
  def render(values: Seq[String]): String =
    require(values.size == holeCount, s"${holeCount} values expected, but got ${values.size}")
    values.foreach(ShellCommand.checkValue)
    val script = StringBuilder(ShellCommand.Header)
    values
      .zipWithIndex
      .foreach { (v, i) =>
        script.append(s"${ShellCommand.variable(i)}=${ShellCommand.quote(v)}\n")
      }
    script.append(texts.head)
    inDoubleQuotes
      .zip(texts.tail)
      .zipWithIndex
      .foreach { case ((quoted, text), i) =>
        val ref = s"$${${ShellCommand.variable(i)}}"
        script.append(
          if quoted then
            ref
          else
            s"\"${ref}\""
        )
        script.append(text)
      }
    script.result()

end ShellCommand

object ShellCommand:
  // A failed line in the middle must fail the command
  private val Header = "set -eo pipefail\n"

  private val VariablePrefix = "__wv_"

  private def variable(i: Int): String = s"${VariablePrefix}${i + 1}"

  private def quote(v: String): String = s"'${v.replace("'", "'\\''")}'"

  /**
    * A command can hand a value to arithmetic, `declare`, `read`, or `[[ -eq ]]` long after the
    * hole, and these run a command substitution that they find in a variable's value. All forms of
    * it need one of these characters
    */
  private def checkValue(v: String): Unit = v
    .find(c => c == '$' || c == '`' || c == '\u0000')
    .foreach { c =>
      val name =
        if c == '\u0000' then
          "a NUL character"
        else
          s"'${c}'"
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"A value of a shell command must not contain ${name}, as the shell may run it"
        )
    }

  /** Why a hole is refused, and the index of the hole. -1 is the command itself */
  case class Refused(hole: Int, reason: String)

  /** Reads the text around the holes, and checks that each hole is at a place for a value */
  def parse(texts: List[String]): Either[Refused, ShellCommand] =
    require(texts.nonEmpty)
    if texts.exists(_.contains(VariablePrefix)) then
      Left(Refused(-1, s"names that start with ${VariablePrefix} are reserved"))
    else if texts.exists(_.contains('\u0000')) then
      Left(Refused(-1, "a command can't contain a NUL character"))
    else if texts.size == 1 then
      Right(ShellCommand(texts, Nil))
    else
      ShellLexer(texts).run().map(quoted => ShellCommand(texts, quoted))

end ShellCommand

/**
  * Finds out what is around each hole of a bash command. It isn't a shell parser: it follows a
  * small part of the language, and refuses every hole after anything else. A construct that is
  * missing here costs a clear error, but one that is followed wrongly can run a value.
  */
private class ShellLexer(texts: List[String]):
  import ShellLexer.*

  private val input: String         = texts.mkString(Hole.toString)
  private val holeOffsets: Set[Int] =
    texts.init.scanLeft(-1)((at, t) => at + 1 + t.length).tail.toSet

  private var pos                     = 0
  private var quoted                  = List.empty[Boolean]
  private var refused: Option[String] = None
  // A construct that isn't followed. Nothing after it is known
  private var lost: Option[String] = None
  // What is left open at the end of the command, which can't run then
  private var unclosed: Option[String] = None

  // The word being read
  private var inWord    = false
  private var wordStart = 0
  // Whether the next word is the program, an assignment before it, or a keyword
  private var isCommand  = true
  private var isRedirect = false
  private var isTest     = false
  private var program    = ""

  // An end that no text has, also in the place of a hole
  private def ch(offset: Int = 0): Char =
    val at = pos + offset
    if at < input.length && !holeOffsets.contains(at) then
      input.charAt(at)
    else
      End

  private def isHole: Boolean = holeOffsets.contains(pos)

  private def isActive: Boolean =
    pos < input.length && refused.isEmpty && lost.isEmpty && unclosed.isEmpty

  def run(): Either[ShellCommand.Refused, List[Boolean]] =
    while isActive do
      plain()
    if refused.isEmpty && quoted.size < holeOffsets.size then
      refused = lost.map(what => s"it comes after ${what}")
    refused
      .map(reason => ShellCommand.Refused(quoted.size, reason))
      .orElse(unclosed.map(what => ShellCommand.Refused(-1, s"it has unclosed ${what}")))
      .toLeft(quoted.reverse)

  private def refuse(reason: String): Unit = refused = Some(reason)

  private def lose(what: String): Unit = lost = Some(what)

  private def hole(inQuotes: Boolean): Unit =
    startWord()
    val word = input.substring(wordStart, pos)
    if isTest then
      refuse("it is inside [[ ]]")
    else if isRedirect then
      accept(inQuotes)
    else if isCommand && !isAssignment(word) then
      refuse(
        if word.contains('[') then
          "it is inside [ ] of a word"
        else
          "it would choose the program to run"
      )
    else if !isCommand && Evaluators.contains(program) then
      refuse(s"${program} could run it, or set a variable that it chooses")
    else if !isCommand && Declarations.contains(program) && !isAssignment(word) then
      refuse(s"${program} would set a variable that it chooses")
    else
      accept(inQuotes)

  private def accept(inQuotes: Boolean): Unit =
    quoted = inQuotes :: quoted
    pos += 1

  private def isAssignment(word: String): Boolean =
    val eq = word.indexOf('=')
    eq > 0 && isName(word.substring(0, eq).stripSuffix("+"))

  private def startWord(): Unit =
    if !inWord then
      inWord = true
      wordStart = pos

  private def endWord(): Unit =
    if inWord then
      inWord = false
      val word = input.substring(wordStart, pos)
      if isTest then
        if word == "]]" then
          isTest = false
          startCommand()
      else if isRedirect then
        isRedirect = false
      else if word == "[[" then
        isTest = true
      else if Keywords.contains(word) then
        startCommand()
      else if isCommand && !isAssignment(word) && !Prefixes.contains(word) && !word.startsWith("-")
      then
        isCommand = false
        // "eval" and \\eval are eval
        program = word.filterNot(c => c == '"' || c == '\'' || c == '\\')
        // The shell makes other words of these
        if word != "[" && word.exists(c => "{}[]*?".contains(c)) then
          lose("a program name with { }, [ ], *, or ?")

  private def startCommand(): Unit =
    isCommand = true
    isRedirect = false
    program = ""

  /** Outside of quotes */
  private def plain(): Unit =
    if isHole then
      hole(inQuotes = false)
    else
      ch() match
        case ' ' | '\t' =>
          endWord()
          pos += 1
        case '&' if ch(1) == '>' =>
          redirect()
        case '\n' | ';' | '&' | '|' | ')' =>
          endWord()
          startCommand()
          pos += 1
        case '(' =>
          if inWord then
            // An array, a function, or a pattern
            lose("a ( inside a word")
          else if ch(1) == '(' then
            pos += 2
            arithmetic("(( ))")
          else
            startCommand()
            pos += 1
        case '#' if !inWord =>
          skipTo("a comment", '\n')
        case '<' | '>' =>
          redirect()
        case '\\' if ch(1) == '\n' =>
          // The shell joins the lines before it reads words and operators
          if inWord || (pos > 0 && !" \t\n".contains(input.charAt(pos - 1))) then
            lose("a word or an operator that is split over lines")
          else
            pos += 2
        case '\\' =>
          startWord()
          escaped()
        case '\'' =>
          startWord()
          pos += 1
          skipTo("single quotes", '\'')
          pos += 1
        case '"' =>
          startWord()
          doubleQuotes()
        case '`' =>
          lose("backquotes")
        case '$' =>
          startWord()
          if ch(1) == '\'' || ch(1) == '"' then
            lose("a $ before a quote")
          else
            dollar()
        case _ =>
          startWord()
          pos += 1

  private def redirect(): Unit =
    // The 2 of 2> is no word
    if inWord && input.substring(wordStart, pos).forall(c => c >= '0' && c <= '9') then
      inWord = false
    endWord()
    val from = pos
    while "<>&|".contains(ch()) do
      pos += 1
    val operator = input.substring(from, pos)
    if ch() == '(' then
      lose("a process substitution")
    else if operator == "<<" then
      lose("a heredoc")
    else if !Redirections.contains(operator) then
      lose(s"the operator ${operator}")
    else
      isRedirect = true

  /** Skips text in which only `end` has a meaning */
  private def skipTo(what: String, end: Char): Unit =
    while pos < input.length && !isHole && ch() != end do
      pos += 1
    if isHole then
      refuse(s"it is inside ${what}")
    else if pos >= input.length && end != '\n' then
      unclosed = Some(what)

  private def escaped(): Unit =
    pos += 1
    if isHole then
      refuse("it follows a backslash")
    else if pos >= input.length then
      unclosed = Some("backslash")
    else
      pos += 1

  private def doubleQuotes(): Unit =
    pos += 1
    while isActive && ch() != '"' do
      if isHole then
        hole(inQuotes = true)
      else
        ch() match
          case '\\' if ch(1) == '\n' =>
            lose("a line that is continued inside double quotes")
          case '\\' =>
            escaped()
          case '`' =>
            lose("backquotes")
          case '$' =>
            dollar()
          case _ =>
            pos += 1
    if refused.isEmpty && lost.isEmpty then
      if pos >= input.length then
        unclosed = Some("double quotes")
      else
        pos += 1

  /** `$x`, `${x}`, `$(command)`, and `$((1 + 2))`, or a $ that is only a character */
  private def dollar(): Unit =
    pos += 1
    if isHole then
      refuse("it follows a $")
    else if ch() == '(' && ch(1) == '(' then
      pos += 2
      arithmetic("$(( ))")
    else if ch() == '(' then
      pos += 1
      substitution()
    else if ch() == '{' then
      pos += 1
      skipSimple("${ }", '}', "'\"\\`{($\n")
    else if ch() == '[' then
      lose("$[ ]")
    else if ch() == '\\' then
      lose("a $ before a backslash")
    else if ch() == '$' then
      pos += 1

  /** Skips to `end`, or gives up at one of `others`, which could move the end */
  private def skipSimple(what: String, end: Char, others: String): Unit =
    while pos < input.length && !isHole && ch() != end && !others.contains(ch()) do
      pos += 1
    if isHole then
      refuse(s"it is inside ${what}")
    else if pos >= input.length then
      unclosed = Some(what)
    else if ch() == end then
      pos += 1
    else
      loseInside(what)

  /** Gives up inside of a construct, where a hole is refused for being there */
  private def loseInside(what: String): Unit = lose(
    s"the start of a ${what} that is too complex to follow"
  )

  private def arithmetic(what: String): Unit =
    val from = pos
    skipSimple(what, ')', "'\"\\`{($\n")
    if isActiveOrEnd then
      // 16#ff is a number, but a # after a space isn't arithmetic
      if ch() == ')' && !input.substring(from, pos).contains(" #") then
        pos += 1
      else
        loseInside(what)

  private def isActiveOrEnd: Boolean = refused.isEmpty && lost.isEmpty && unclosed.isEmpty

  /** `$(command)` of plain words, `$x`, `${x}`, and quotes around these */
  private def substitution(): Unit =
    val what = "$( )"
    val from = pos
    // The quote that is open, if any
    var quote = End
    var isEnd = false
    while !isEnd && isActiveOrEnd do
      if isHole then
        refuse(s"it is inside ${what}")
      else if pos >= input.length then
        unclosed = Some(what)
      else
        val c = ch()
        if quote == End && c == ')' then
          isEnd = true
        else if "\\`(){}#<\n".contains(c) then
          loseInside(what)
        else if c == '$' && quote != '\'' then
          if ch(1) == '{' then
            pos += 2
            skipSimple("${ }", '}', "'\"\\`{($\n")
          else if isNamePart(ch(1)) then
            pos += 1
          else
            loseInside(what)
        else
          if c == quote then
            quote = End
          else if quote == End && (c == '"' || c == '\'') then
            quote = c
          pos += 1
    if isEnd then
      // A pattern of a case ends with a )
      if input.substring(from, pos).contains("case") then
        loseInside(what)
      pos += 1

  end substitution

end ShellLexer

private object ShellLexer:
  private val Hole = '\uFFFC'
  private val End  = '\u0000'

  private val Redirections = Set("<", ">", ">>", ">|", "<>", ">&", "<&", "&>", "&>>", "<<<")

  // A command can begin after these, wherever they are: `for i do x`, `function f { x`
  private val Keywords = Set(
    "{",
    "}",
    "if",
    "then",
    "elif",
    "else",
    "fi",
    "do",
    "done",
    "while",
    "until",
    "esac"
  )

  // A command goes on after these
  private val Prefixes = Set("!", "time", "coproc")

  // Programs of the shell that run or load an argument, or set the variable that it names
  private val Evaluators = Set(
    ".",
    "alias",
    "bind",
    "builtin",
    "command",
    "compgen",
    "complete",
    "compopt",
    "enable",
    "eval",
    "exec",
    "fc",
    "getopts",
    "hash",
    "history",
    "jobs",
    "let",
    "mapfile",
    "read",
    "readarray",
    "source",
    "trap",
    "unalias",
    "unset"
  )

  // Programs of the shell that take assignments
  private val Declarations = Set("declare", "export", "local", "readonly", "typeset")

  private def isNamePart(c: Char): Boolean = c == '_' || (c < 128 && c.isLetterOrDigit)

  private def isName(s: String): Boolean = s.nonEmpty && !s.head.isDigit && s.forall(isNamePart)

end ShellLexer

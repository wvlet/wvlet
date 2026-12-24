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
  * Follows the quotes and the words of a bash command as far as needed to tell what is around each
  * hole. It isn't a shell parser: a construct it doesn't follow makes every later hole refused.
  */
private class ShellLexer(texts: List[String]):
  import ShellLexer.*

  // A hole is one Hole character in `input`, and `isHole` tells it from the same character in a text
  private val input: String         = texts.mkString(Hole.toString)
  private val holeOffsets: Set[Int] =
    texts.init.scanLeft(-1)((at, t) => at + 1 + t.length).tail.toSet

  private var pos                     = 0
  private var quoted                  = List.empty[Boolean]
  private var refused: Option[String] = None
  // Set at a construct whose end the lexer doesn't find
  private var lost: Option[String] = None

  // What is left open at the end of the command, which can't run then
  private var unclosed: Option[String] = None

  // The word being read. Quoted parts are left out of `word`
  private val word      = StringBuilder()
  private var inWord    = false
  private var isCommand = true
  private var program   = ""
  private var isTest    = false
  // Where the word starts, and whether it is the file of a redirection
  private var wordStart  = 0
  private var isRedirect = false

  private def ch(offset: Int = 0): Char =
    if pos + offset < input.length then
      input.charAt(pos + offset)
    else
      End

  private def isHole: Boolean = holeOffsets.contains(pos)

  def run(): Either[ShellCommand.Refused, List[Boolean]] =
    while pos < input.length && refused.isEmpty do
      plain()
    refused
      .map(reason => ShellCommand.Refused(quoted.size, reason))
      .orElse(unclosed.map(what => ShellCommand.Refused(-1, s"it has unclosed ${what}")))
      .toLeft(quoted.reverse)

  private def refuse(reason: String): Unit =
    if refused.isEmpty then
      refused = Some(reason)

  private def hole(inQuotes: Boolean): Unit =
    val before =
      if pos > 0 && !holeOffsets.contains(pos - 1) then
        input.charAt(pos - 1)
      else
        End
    if lost.nonEmpty then
      refuse(s"it comes after ${lost.get}")
    else if before == '$' then
      refuse("it follows a $")
    else if isTest then
      refuse("it is inside [[ ]]")
    else if word.contains('[') then
      refuse("it is inside [ ] of a word")
    else if isCommand && !isAssignment && !isRedirect then
      refuse("it would choose the program to run")
    else if !isCommand && Evaluators.contains(program) then
      refuse(s"${program} would run it")
    else if !isCommand && Declarations.contains(program) && !isAssignment then
      refuse(s"${program} would set a variable that it chooses")
    else
      quoted = inQuotes :: quoted
      startWord()
    pos += 1

  private def startWord(): Unit =
    if !inWord then
      inWord = true
      wordStart = pos

  private def isAssignment: Boolean =
    val eq = word.indexOf("=")
    eq > 0 && isName(word.substring(0, eq).stripSuffix("+"))

  private def endWord(): Unit =
    if inWord then
      val w = word.result()
      if w == "[[" then
        isTest = true
      else if w == "]]" then
        isTest = false
      // `then ${x}` is a command again, and so is `A=1 ${x}`
      if isRedirect then
        isRedirect = false
      else if isCommand && !isAssignment && !Introducers.contains(w) && !w.startsWith("-") then
        isCommand = false
        // "eval" and \eval are eval
        program = input.substring(wordStart, pos).filterNot(c => "\"'\\\n".contains(c))
      word.clear()
      inWord = false

  private def startCommand(): Unit =
    endWord()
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
          endWord()
          pos += 1
        case '\n' | ';' | '&' | '|' | ')' =>
          startCommand()
          pos += 1
        case '(' =>
          if ch(1) == '(' then
            endWord()
            nested("(( ))", '(', ')')
          else
            startCommand()
            pos += 1
        case '#' if !inWord =>
          opaque("a comment", 1, "\n", includeEnd = false)
        case '<' if ch(1) == '<' && ch(2) != '<' =>
          lost = Some("a heredoc")
          pos += 2
        case '<' | '>' =>
          // The 2 of 2> is no word
          if inWord && input.substring(wordStart, pos).forall(_.isDigit) then
            word.clear()
            inWord = false
          endWord()
          while "<>&|".contains(ch()) do
            pos += 1
          isRedirect = true
          if ch() == '(' then
            lost = Some("a process substitution")
        case '\\' if ch(1) == '\n' =>
          continuedLine()
        case '\\' =>
          startWord()
          escaped()
        case '\'' =>
          startWord()
          opaque("single quotes", 1, "'")
        case '"' =>
          startWord()
          pos += 1
          doubleQuotes()
        case '`' =>
          startWord()
          backticks()
        case '$' =>
          startWord()
          if ch(1) == '\'' then
            ansiQuotes()
          else
            dollar(inQuotes = false)
        case c =>
          startWord()
          word.append(c)
          pos += 1

  /** The shell drops a backslash and a newline before it reads operators, so `$\` + `(` is `$(` */
  private def continuedLine(): Unit =
    if pos > 0 && "$<>&|(".contains(input.charAt(pos - 1)) then
      lost = Some("an operator that is split over lines")
    pos += 2

  private def escaped(): Unit =
    if ch(1) == '\n' && !holeOffsets.contains(pos + 1) then
      continuedLine()
    else
      escapedChar()

  private def escapedChar(): Unit =
    pos += 1
    if isHole then
      refuse("it follows a backslash")
    else if pos >= input.length then
      unclosed = Some("backslash")
    else
      pos += 1

  private def doubleQuotes(): Unit =
    while pos < input.length && refused.isEmpty && (isHole || ch() != '"') do
      if isHole then
        hole(inQuotes = true)
      else
        ch() match
          case '\\' =>
            escaped()
          case '`' =>
            backticks()
          case '$' =>
            dollar(inQuotes = true)
          case _ =>
            pos += 1
    close("double quotes")

  private def close(what: String): Unit =
    if refused.isEmpty then
      if pos >= input.length then
        unclosed = Some(what)
      else
        pos += 1

  /** Skips a part that has no escapes and must have no holes */
  private def opaque(what: String, start: Int, end: String, includeEnd: Boolean = true): Unit =
    pos += start
    while pos < input.length && refused.isEmpty && (isHole || !input.startsWith(end, pos)) do
      if isHole then
        refuse(s"it is inside ${what}")
      else
        pos += 1
    if refused.isEmpty && includeEnd then
      if pos >= input.length then
        unclosed = Some(what)
      else
        pos += end.length

  private def ansiQuotes(): Unit =
    pos += 2
    skipEscaped("$' '", '\'')

  private def backticks(): Unit =
    pos += 1
    skipEscaped("backticks", '`')

  private def skipEscaped(what: String, end: Char): Unit =
    while pos < input.length && refused.isEmpty && (isHole || ch() != end) do
      if isHole then
        refuse(s"it is inside ${what}")
      else if ch() == '\\' then
        escaped()
      else
        pos += 1
    close(what)

  private def dollar(inQuotes: Boolean): Unit =
    pos += 1
    if !isHole then
      ch() match
        case '(' =>
          nested(
            if ch(1) == '(' then
              "$(( ))"
            else
              "$( )"
            ,
            '(',
            ')'
          )
        case '{' =>
          nested("${ }", '{', '}', inQuotes)
        case '[' =>
          nested("$[ ]", '[', ']')
        case '$' =>
          // $$ is the process id
          pos += 1
        case _ =>

  /**
    * Skips `$( )`, `${ }`, or `$[ ]`, which must have no holes. Inside, only quotes and nesting are
    * followed. A comment, a heredoc, or a `case` can hold a bracket that closes nothing, so nothing
    * after them is trusted
    */
  private def nested(what: String, open: Char, end: Char, inQuotes: Boolean = false): Unit =
    val from = pos
    pos += 1
    var depth = 1
    while pos < input.length && refused.isEmpty && depth > 0 do
      if isHole then
        refuse(s"it is inside ${what}")
      else
        ch() match
          case '\\' =>
            escaped()
          case '\'' =>
            // Inside "${x:-it's}" it is a character, and inside "${x#'a'}" a quote
            if inQuotes then
              lost = Some("a ' inside \"${ }\"")
              pos += 1
            else
              opaque("single quotes", 1, "'")
          case '"' =>
            pos += 1
            nestedDoubleQuotes(what)
          case '`' =>
            backticks()
          case '$' =>
            dollar(inQuotes = false)
          case c =>
            if c == open then
              depth += 1
            else if c == end then
              depth -= 1
            pos += 1
    if refused.isEmpty then
      if depth > 0 then
        unclosed = Some(what)
      val body = input.substring(from, pos)
      // In $(( )) and (( )), # is also a base and << a shift
      val isUnclear =
        what match
          case "$( )" =>
            Seq("#", "<<", "case").exists(body.contains)
          case "$(( ))" | "(( ))" =>
            !body.endsWith("))") || Comment.findFirstIn(body).nonEmpty || body.contains("case")
          case _ =>
            false
      if isUnclear then
        lost = Some(s"a ${what} with a comment, a heredoc, a case, or other commands")

  end nested

  private def nestedDoubleQuotes(what: String): Unit =
    while pos < input.length && refused.isEmpty && (isHole || ch() != '"') do
      if isHole then
        refuse(s"it is inside ${what}")
      else
        ch() match
          case '\\' =>
            escaped()
          case '`' =>
            backticks()
          case '$' =>
            dollar(inQuotes = true)
          case _ =>
            pos += 1
    close("double quotes")

end ShellLexer

private object ShellLexer:
  private val Hole = '\uFFFC'
  private val End  = '\u0000'

  // Words after which another command begins
  private val Introducers = Set(
    "!",
    "{",
    "}",
    "if",
    "then",
    "elif",
    "else",
    "do",
    "while",
    "until",
    "time",
    "coproc",
    "fi",
    "done",
    "esac"
  )

  // Programs of the shell that run their arguments as code, or as another program
  private val Evaluators = Set(
    "eval",
    "trap",
    "source",
    ".",
    "exec",
    "command",
    "builtin",
    "let",
    "alias"
  )

  // Programs of the shell that set the variable an argument names, such as PATH
  private val Declarations = Set("export", "declare", "typeset", "local", "readonly")

  private val Comment = """(^|[\s;(])#""".r

  private def isName(s: String): Boolean =
    s.nonEmpty && !s.head.isDigit && s.forall(c => c == '_' || (c < 128 && c.isLetterOrDigit))

end ShellLexer

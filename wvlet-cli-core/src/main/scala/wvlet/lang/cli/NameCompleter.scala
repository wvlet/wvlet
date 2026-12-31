package wvlet.lang.cli

import wvlet.lang.compiler.lsp.CompletionItem
import wvlet.lang.compiler.lsp.CompletionItemKind
import wvlet.lang.compiler.lsp.CompletionProvider
import wvlet.lang.model.expr.NameExpr
import wvlet.uni.cli.Candidate
import wvlet.uni.cli.Completer
import wvlet.uni.cli.Completion

/**
  * Completes REPL inputs: file paths with `files` inside string literals, nothing in comments, and
  * the rest with `names`
  */
class InputCompleter(files: Completer, names: Completer) extends Completer:
  override def complete(input: String, cursor: Int): Completion =
    CompletionProvider.openQuoteAt(input, cursor) match
      case Some('\'' | '"') =>
        files.complete(input, cursor)
      case Some('-') =>
        Completion(cursor, Seq.empty)
      case _ =>
        names.complete(input, cursor)

/**
  * Completes the keyword or name before the cursor, and the REPL commands at the start of the input
  *
  * @param itemsAt
  *   the candidates at an offset of the input, the likeliest first
  * @param commands
  *   the names of the REPL commands
  */
class NameCompleter(itemsAt: (String, Int) => List[CompletionItem], commands: Set[String])
    extends Completer:
  import NameCompleter.*

  override def complete(input: String, cursor: Int): Completion =
    val firstWord = input.trim.takeWhile(!_.isWhitespace)
    if firstWord.startsWith("!") ||
      (commands.contains(firstWord) && input.indexOf(firstWord) + firstWord.length < cursor)
    then
      // The arguments of a command
      Completion(cursor, Seq.empty)
    else
      var wordStart = cursor
      while wordStart > 0 && isNameChar(input.charAt(wordStart - 1)) do
        wordStart -= 1
      val inBackquote = CompletionProvider.openQuoteAt(input, cursor).contains('`')
      val start       =
        if inBackquote then
          input.lastIndexOf('`', cursor - 1)
        else
          wordStart
      val word = input.substring(start, cursor).stripPrefix("`")

      // A command such as clip-result has a dash
      val beforeCursor      = input.substring(0, cursor)
      val commandCandidates =
        if beforeCursor.nonEmpty && beforeCursor.forall(c => isNameChar(c) || c == '-') then
          commands.toSeq.sorted.filter(_.startsWith(beforeCursor)).map(Candidate(_))
        else
          Seq.empty
      if beforeCursor.contains('-') && commandCandidates.nonEmpty then
        Completion(0, commandCandidates)
      else
        // An open backquote would hide the rest of the query, so look the names up without the word
        val closesQuote = inBackquote && input.startsWith("`", cursor)
        val items       =
          if inBackquote then
            itemsAt(
              s"${input.substring(0, start)}${input.substring(cursor).stripPrefix("`")}",
              start
            )
          else
            itemsAt(input, cursor)
        val names = items
          .filter(i => i.label.toLowerCase.startsWith(word.toLowerCase))
          .filter(i => !inBackquote || isName(i))
          .map { i =>
            if closesQuote then
              Candidate(s"`${i.label}", complete = false)
            else
              candidateOf(i, inBackquote)
          }
        Completion(start, cut((commandCandidates ++ names).distinctBy(_.value)))
    end if

  end complete

end NameCompleter

object NameCompleter:
  /** The most candidates to list, so that the input stays on the screen */
  private[cli] val maxCandidates = 60

  private def isNameChar(c: Char): Boolean = c.isLetterOrDigit || c == '_'

  // Of a column, table, or value, which can have any text as its name
  private def isName(i: CompletionItem): Boolean =
    i.kind == CompletionItemKind.Field || i.kind == CompletionItemKind.Struct ||
      i.kind == CompletionItemKind.Variable

  private def candidateOf(i: CompletionItem, inBackquote: Boolean): Candidate =
    val needsQuotes =
      isName(i) && (!NameExpr.isPlainName(i.label) || NameExpr.isWvletReserved(i.label))
    val text =
      if inBackquote then
        s"`${i.label}`"
      else if needsQuotes then
        NameExpr.quotedInWvlet(i.label)
      else
        i.label
    // A name is often followed by a comma, a dot, or a parenthesis
    Candidate(text, complete = i.kind == CompletionItemKind.Keyword)

  private def cut(candidates: Seq[Candidate]): Seq[Candidate] =
    if candidates.size <= maxCandidates then
      candidates
    else
      val (shown, rest) = candidates.splitAt(maxCandidates)
      // The editor inserts what all values have in common, which the hidden ones must have too
      val common = candidates
        .map(_.value)
        .reduce((a, b) => a.zip(b).takeWhile(_ == _).map(_._1).mkString)
      shown :+ Candidate(common, display = s"... ${rest.size} more", complete = false)

end NameCompleter

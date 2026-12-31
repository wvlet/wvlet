package wvlet.lang.cli

import wvlet.lang.compiler.analyzer.DataFilePath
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
  * Completes the keyword or name before the cursor, the REPL commands at the start of the input,
  * and data files where a relation is read
  *
  * @param itemsAt
  *   the candidates at an offset of the input, the likeliest first
  * @param commands
  *   the names of the REPL commands
  * @param files
  *   completes a path after its opening quote
  */
class NameCompleter(
    itemsAt: (String, Int) => List[CompletionItem],
    commands: Set[String],
    files: Completer = Completer.empty
) extends Completer:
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
        val matched = items
          .filter(i => i.label.toLowerCase.startsWith(word.toLowerCase))
          .filter(i => !inBackquote || isName(i))
        def candidates(items: List[CompletionItem]): List[Candidate] = items.map { i =>
          if closesQuote then
            Candidate(s"`${i.label}", complete = false)
          else
            candidateOf(i, inBackquote)
        }
        val names =
          // After a dot come the members of a schema or catalog only
          if !inBackquote && !input.startsWith(".", start - 1) &&
            CompletionProvider.isRelationAt(input, start)
          then
            val (namespaces, relations) = matched
              .filter(CompletionProvider.isRelationItem)
              .partition(_.kind == CompletionItemKind.Module)
            val readable =
              candidates(relations) ++ dataFiles(input.substring(0, start), word) ++
                candidates(namespaces)
            // Such as a function that returns a table
            if readable.isEmpty && word.nonEmpty then
              candidates(matched)
            else
              readable
          else
            candidates(matched)
        Completion(start, cut((commandCandidates ++ names).distinctBy(_.value)))
      end if
    end if

  end complete

  // The files whose rows a query can read, and the folders except that of logs and caches, as
  // quoted paths
  private def dataFiles(before: String, word: String): Seq[Candidate] =
    val quoted = s"${before}'${word}"
    files
      .complete(quoted, quoted.length)
      .candidates
      .filter(_.value != "target/")
      .filter(c => c.value.endsWith("/") || DataFilePath.parse(c.value.stripSuffix("'")).isDefined)
      .map(c => c.copy(value = s"'${c.value}", display = s"'${c.value}"))

end NameCompleter

object NameCompleter:
  /** The most candidates to list, so that the input stays on the screen */
  private[cli] val maxCandidates = 60

  private def isNameChar(c: Char): Boolean = c.isLetterOrDigit || c == '_'

  // Of a column, table, model, value, or schema, which can have any text as its name
  private def isName(i: CompletionItem): Boolean =
    i.kind == CompletionItemKind.Class || i.kind == CompletionItemKind.Field ||
      i.kind == CompletionItemKind.Struct || i.kind == CompletionItemKind.Variable ||
      i.kind == CompletionItemKind.Module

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
    if i.kind == CompletionItemKind.Module then
      Candidate(s"${text}.", complete = false)
    else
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
